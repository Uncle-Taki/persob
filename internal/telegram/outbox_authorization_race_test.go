//go:build audit

package telegram

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/identity"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// These tests exercise the real authorization mutation paths rather than
// direct SQL. Each mutation takes the exclusive send boundary, so it must wait
// for an in-flight fake transport to record its outcome. Once it commits, the
// queued follow-up is cancelled and no later transport call may occur.

func seedQueuedOutbox(t *testing.T, f *outboxFixture) uuid.UUID {
	t.Helper()
	_, id := f.addQueuedBoundPrompt(t, "second bound synthetic prompt")
	return id
}

// waitForAdvisoryWaiterKey proves a concrete mutation reached the peer-lock
// coordination point while a transport RPC owns the lock.
func waitForAdvisoryWaiterKey(t *testing.T, db *postgres.DB, key string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiters int
		err := db.Pool.QueryRow(context.Background(), `
			WITH boundary AS (SELECT hashtextextended($1, 0) AS key)
			SELECT count(*) FROM pg_locks, boundary
			WHERE locktype='advisory' AND NOT granted AND objsubid=1
			  AND classid::bigint=((boundary.key >> 32) & 4294967295)
			  AND objid::bigint=(boundary.key & 4294967295)`, key).Scan(&waiters)
		if err != nil {
			t.Fatal(err)
		}
		if waiters > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("mutation did not reach the peer lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func blockedDispatch(t *testing.T, f *outboxFixture) (<-chan struct{}, chan struct{}, <-chan error) {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	f.collector.mockClient.SetSendBlocker(started, release)
	done := make(chan error, 1)
	go func() { done <- f.collector.dispatchOne(context.Background()) }()
	<-started
	return started, release, done
}

// waitForBoundaryWaiter observes the exclusive send-boundary request queued in
// PostgreSQL behind the shared boundary held by the in-flight fake send. This
// proves the authorization mutation reached the coordination point before the
// sender is released, instead of inferring it from an elapsed timeout.
func waitForBoundaryWaiter(t *testing.T, db *postgres.DB) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiters int
		err := db.Pool.QueryRow(context.Background(), `
			WITH boundary AS (
				SELECT hashtextextended('persop:outreach-send-boundary', 0) AS key
			)
			SELECT count(*)
			FROM pg_locks, boundary
			WHERE locktype = 'advisory'
			  AND NOT granted
			  AND objsubid = 1
			  AND classid::bigint = ((boundary.key >> 32) & 4294967295)
			  AND objid::bigint = (boundary.key & 4294967295)
		`).Scan(&waiters)
		if err != nil {
			t.Fatal(err)
		}
		if waiters > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("authorization mutation did not reach the send boundary")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertNotCompleted(t *testing.T, label string, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s completed while an RPC owned the send boundary: %v", label, err)
	default:
	}
}

func assertRequestNotCompleted(t *testing.T, label string, done <-chan int) {
	t.Helper()
	select {
	case status := <-done:
		t.Fatalf("%s completed while an RPC owned the send boundary: status %d", label, status)
	default:
	}
}

func assertSentOnceAndQueuedCancelled(t *testing.T, f *outboxFixture, queued uuid.UUID) {
	t.Helper()
	status, _, sent := f.status(t)
	if sent != 1 || status != "sent" {
		t.Fatalf("in-flight send outcome: sent=%d status=%q", sent, status)
	}
	var queuedStatus string
	if err := f.db.Pool.QueryRow(context.Background(), `SELECT status FROM outbound_messages WHERE id=$1`, queued).Scan(&queuedStatus); err != nil {
		t.Fatal(err)
	}
	if queuedStatus != "cancelled" {
		t.Fatalf("queued prompt after mutation=%q", queuedStatus)
	}
	f.collector.mockClient.sentMsgs = nil
	f.collector.mockClient.SetSendBlocker(nil, nil)
	if err := f.collector.dispatchOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, sent = f.status(t); sent != 0 {
		t.Fatalf("mutation allowed %d later send(s)", sent)
	}
}

func TestSourceDisablementSerializesWithSendStart(t *testing.T) {
	f := newOutboxFixture(t)
	second := seedQueuedOutbox(t, f)
	_, release, dispatchDone := blockedDispatch(t, f)

	inactive := false
	disableDone := make(chan error, 1)
	go func() {
		disableDone <- postgres.NewTelegramSourceRepo(f.db).UpdateStatus(
			context.Background(), f.source.ID, domain.IngestionStatusPaused, &inactive)
	}()
	waitForBoundaryWaiter(t, f.db)
	assertNotCompleted(t, "source disablement", disableDone)

	close(release)
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	if err := <-disableDone; err != nil {
		t.Fatal(err)
	}
	assertSentOnceAndQueuedCancelled(t, f, second)
	var active bool
	var ingestion string
	if err := f.db.Pool.QueryRow(context.Background(),
		`SELECT is_active,ingestion_status FROM telegram_sources WHERE id=$1`, f.source.ID).Scan(&active, &ingestion); err != nil {
		t.Fatal(err)
	}
	if active || ingestion != string(domain.IngestionStatusPaused) {
		t.Fatalf("source state active=%v ingestion=%q", active, ingestion)
	}
}

type raceAdmin struct {
	client *http.Client
	csrf   string
	base   string
}

func newRaceAdmin(t *testing.T, db *postgres.DB) *raceAdmin {
	t.Helper()
	service := identity.New(db.Pool, false)
	if err := service.Bootstrap(context.Background(), uuid.New(), "raceadmin", "race-test-password-123"); err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Post("/api/v1/auth/login", service.Login)
	r.Group(func(r chi.Router) {
		r.Use(service.Middleware)
		r.Put("/api/v1/sources/{id}/assignments", service.SourceAssignments)
		r.Patch("/api/v1/users/{id}", service.UpdateUser)
	})
	server := httptest.NewServer(r)
	t.Cleanup(server.Close)

	jar, _ := cookiejar.New(nil)
	client := &http.Client{Jar: jar}
	login, _ := http.NewRequest(http.MethodPost, server.URL+"/api/v1/auth/login",
		strings.NewReader(`{"username":"raceadmin","password":"race-test-password-123"}`))
	login.Header.Set("Content-Type", "application/json")
	response, err := client.Do(login)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("admin login status=%d", response.StatusCode)
	}
	var payload struct {
		Data struct {
			CSRFToken string `json:"csrf_token"`
		} `json:"data"`
	}
	if err := json.NewDecoder(response.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if payload.Data.CSRFToken == "" {
		t.Fatal("admin login returned no CSRF token")
	}
	return &raceAdmin{client: client, csrf: payload.Data.CSRFToken, base: server.URL}
}

func (a *raceAdmin) request(t *testing.T, method, path, body string) int {
	t.Helper()
	request, _ := http.NewRequest(method, a.base+path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-CSRF-Token", a.csrf)
	response, err := a.client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	return response.StatusCode
}

func (a *raceAdmin) asyncRequest(method, path, body string) <-chan int {
	done := make(chan int, 1)
	go func() {
		request, _ := http.NewRequest(method, a.base+path, strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-CSRF-Token", a.csrf)
		response, err := a.client.Do(request)
		if err != nil {
			done <- 0
			return
		}
		response.Body.Close()
		done <- response.StatusCode
	}()
	return done
}

func TestAssignmentRemovalSerializesWithSendStart(t *testing.T) {
	f := newOutboxFixture(t)
	second := seedQueuedOutbox(t, f)
	admin := newRaceAdmin(t, f.db)
	_, release, dispatchDone := blockedDispatch(t, f)

	removeDone := admin.asyncRequest(http.MethodPut,
		"/api/v1/sources/"+f.source.ID.String()+"/assignments",
		`{"buyer_ids":[],"version":0}`)
	waitForBoundaryWaiter(t, f.db)
	assertRequestNotCompleted(t, "assignment removal", removeDone)

	close(release)
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	if status := <-removeDone; status != http.StatusOK {
		t.Fatalf("assignment removal status=%d", status)
	}
	assertSentOnceAndQueuedCancelled(t, f, second)
	var assignments int
	if err := f.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM source_assignments WHERE source_id=$1`, f.source.ID).Scan(&assignments); err != nil {
		t.Fatal(err)
	}
	if assignments != 0 {
		t.Fatalf("assignment removal left %d grant(s)", assignments)
	}
}

func TestBuyerDeactivationSerializesWithSendStart(t *testing.T) {
	f := newOutboxFixture(t)
	second := seedQueuedOutbox(t, f)
	admin := newRaceAdmin(t, f.db)
	_, release, dispatchDone := blockedDispatch(t, f)

	deactivateDone := admin.asyncRequest(http.MethodPatch,
		"/api/v1/users/"+f.owner.String(), `{"active":false}`)
	waitForBoundaryWaiter(t, f.db)
	assertRequestNotCompleted(t, "buyer deactivation", deactivateDone)

	close(release)
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	if status := <-deactivateDone; status != http.StatusOK {
		t.Fatalf("buyer deactivation status=%d", status)
	}
	assertSentOnceAndQueuedCancelled(t, f, second)
	var active bool
	if err := f.db.Pool.QueryRow(context.Background(),
		`SELECT active FROM users WHERE id=$1`, f.owner).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active {
		t.Fatal("buyer remains active after deactivation")
	}
}
