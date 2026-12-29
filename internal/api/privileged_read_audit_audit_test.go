//go:build audit

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/perso/perso-mind/internal/api"
	"github.com/perso/perso-mind/internal/identity"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func auditDatabase(t *testing.T) *postgres.DB {
	t.Helper()
	raw := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	if raw == "" {
		t.Skip("PERSO_AUDIT_DATABASE_URL unavailable")
	}
	cfg, err := pgxpool.ParseConfig(raw)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConnConfig.Host != "127.0.0.1" || cfg.ConnConfig.Port != 55439 || cfg.ConnConfig.Database != "perso_audit" {
		t.Fatal("refusing non-audit PostgreSQL endpoint")
	}
	ctx := context.Background()
	admin, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	schema := "privread_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	db := &postgres.DB{Pool: pool}
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return db
}

type readAuditBrowser struct {
	client *http.Client
	base   string
	csrf   string
}

func (b *readAuditBrowser) request(t *testing.T, method, path string, body any) int {
	t.Helper()
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	req, _ := http.NewRequest(method, b.base+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	if b.csrf != "" {
		req.Header.Set("X-CSRF-Token", b.csrf)
	}
	resp, err := b.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if method == http.MethodPost && path == "/api/v1/auth/login" && resp.StatusCode == http.StatusOK {
		var result struct {
			Data struct {
				CSRF string `json:"csrf_token"`
			} `json:"data"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&result)
		b.csrf = result.Data.CSRF
	} else if resp.StatusCode >= 300 {
		payload, _ := io.ReadAll(resp.Body)
		t.Logf("%s %s -> %d %s", method, path, resp.StatusCode, payload)
	}
	return resp.StatusCode
}

func (b *readAuditBrowser) login(t *testing.T, name, password string) {
	t.Helper()
	if code := b.request(t, http.MethodPost, "/api/v1/auth/login",
		map[string]string{"username": name, "password": password}); code != http.StatusOK {
		t.Fatalf("login status %d", code)
	}
}

// B24: administrator reads of the archive surfaces are audited before the
// handler runs. A failed audit write fails the read. Buyer reads and ordinary
// buyer-owned routes do not create privileged-read rows.
func TestPrivilegedReadAudit(t *testing.T) {
	ctx := context.Background()
	db := auditDatabase(t)
	service := identity.New(db.Pool, false)
	adminID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	const password = "privileged-read-password-123"
	if err := service.Bootstrap(ctx, adminID, "auditowner", password); err != nil {
		t.Fatal(err)
	}
	served := make(chan string, 8)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served <- r.URL.Path
		w.WriteHeader(http.StatusOK)
	})
	r := chi.NewRouter()
	r.Use(chimiddleware.RequestID)
	r.Post("/api/v1/auth/login", service.Login)
	r.Group(func(r chi.Router) {
		r.Use(service.Middleware)
		r.Use(api.PrivilegedReadAudit(db.Pool))
		r.Post("/api/v1/users", service.CreateUser)
		r.Get("/api/v1/users", handler)
		r.Get("/api/v1/requirements", handler)
	})
	server := httptest.NewServer(r)
	t.Cleanup(server.Close)

	newBrowser := func() *readAuditBrowser {
		jar, _ := cookiejar.New(nil)
		return &readAuditBrowser{client: &http.Client{Jar: jar}, base: server.URL}
	}
	admin := newBrowser()
	admin.login(t, "auditowner", password)
	if code := admin.request(t, http.MethodPost, "/api/v1/users", map[string]string{
		"username": "auditbuyer", "password": password, "role": "buyer"}); code != http.StatusCreated {
		t.Fatalf("create buyer status=%d", code)
	}
	buyer := newBrowser()
	buyer.login(t, "auditbuyer", password)

	count := func() int {
		var n int
		if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_logs WHERE action='privileged.read'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	if code := admin.request(t, http.MethodGet, "/api/v1/users", nil); code != http.StatusOK {
		t.Fatalf("admin read status=%d", code)
	}
	if got := <-served; got != "/api/v1/users" {
		t.Fatalf("handler saw %q", got)
	}
	if n := count(); n != 1 {
		t.Fatalf("privileged read rows=%d, want 1", n)
	}
	var actor, entityType, entityID string
	var payload []byte
	if err := db.Pool.QueryRow(ctx, `SELECT actor_id,entity_type,entity_id,payload FROM audit_logs
		WHERE action='privileged.read'`).Scan(&actor, &entityType, &entityID, &payload); err != nil {
		t.Fatal(err)
	}
	if actor != adminID.String() || entityType != "http_route" || entityID != "/api/v1/users" {
		t.Fatalf("audit row actor=%q entity=%q/%q", actor, entityType, entityID)
	}
	var fields map[string]any
	_ = json.Unmarshal(payload, &fields)
	if fields["method"] != "GET" || fields["route"] != "/api/v1/users" {
		t.Fatalf("audit payload=%s", payload)
	}

	if code := admin.request(t, http.MethodGet, "/api/v1/requirements", nil); code != http.StatusOK {
		t.Fatalf("admin buyer route status=%d", code)
	}
	<-served
	if n := count(); n != 1 {
		t.Fatalf("buyer-owned admin read was audited as privileged: rows=%d", n)
	}

	if code := buyer.request(t, http.MethodGet, "/api/v1/users", nil); code != http.StatusOK {
		t.Fatalf("buyer read status=%d", code)
	}
	<-served
	if n := count(); n != 1 {
		t.Fatalf("buyer read was audited as privileged: rows=%d", n)
	}

	// A read cannot be served when its audit record cannot be written.
	if _, err := db.Pool.Exec(ctx, `DROP TABLE audit_logs CASCADE`); err != nil {
		t.Fatal(err)
	}
	if code := admin.request(t, http.MethodGet, "/api/v1/users", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("read without audit status=%d, want 503", code)
	}
	select {
	case path := <-served:
		t.Fatalf("handler ran without an audit record: %s", path)
	default:
	}
}
