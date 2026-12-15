package identity_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/api"
	"github.com/perso/perso-mind/internal/api/handlers"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func TestSourceCrawlAPIAuthenticationAuthorizationAndRecovery(t *testing.T) {
	db, service, _, _ := setup(t)
	server := httptest.NewServer(api.NewRouter(&api.Handlers{
		Identity:              service,
		TelegramSourceHandler: handlers.NewTelegramSourceHandler(postgres.NewTelegramSourceRepo(db), nil),
	}))
	defer server.Close()
	owner := newBrowser(server.URL)
	owner.login(t, "owner", password)
	buyerID := accountID(t, owner, "crawlbuyer", "buyer")
	buyer := newBrowser(server.URL)
	buyer.login(t, "crawlbuyer", password)
	source := sourceFixture(t, db, buyerID, -1000000000881)
	if _, err := db.Pool.Exec(context.Background(), `UPDATE telegram_sources SET capabilities='{"can_read_history":true}' WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/sources/" + source.ID.String() + "/crawls"
	newBrowser(server.URL).request(t, "GET", path+"/latest", nil, 401)
	newBrowser(server.URL).request(t, "POST", path, map[string]string{"start_date": "2026-01-01"}, 401)
	buyer.request(t, "GET", path+"/latest", nil, 403)
	buyer.request(t, "POST", path, map[string]string{"start_date": "2026-01-01"}, 403)
	if data := owner.request(t, "GET", path+"/latest", nil, 200); string(data["job"]) != "null" {
		t.Fatalf("empty latest is not explicit: %s", data["job"])
	}
	csrf := owner.csrf
	owner.csrf = ""
	owner.request(t, "POST", path, map[string]string{"start_date": "2026-01-01"}, 403)
	owner.csrf = csrf
	for _, body := range []any{
		map[string]string{}, map[string]string{"start_date": "2026-02-30"},
		map[string]string{"start_date": "9999-01-01"}, map[string]string{"start_date": "2026-01-01", "end_at": "2026-01-02"},
	} {
		owner.request(t, "POST", path, body, 400)
	}
	data := owner.request(t, "POST", path, map[string]string{"start_date": "2026-01-01"}, 202)
	var job domain.SourceCrawl
	if err := json.Unmarshal(mustJSON(data), &job); err != nil {
		t.Fatal(err)
	}
	if job.Status != "queued" || job.StartAt.UTC().Format(time.RFC3339) != "2025-12-31T20:30:00Z" || time.Since(job.EndAt) > time.Minute {
		t.Fatalf("incorrect range: %+v", job)
	}
	if _, ok := data["claim_token"]; ok {
		t.Fatal("lease token exposed")
	}
	owner.request(t, "POST", path, map[string]string{"start_date": "2026-01-01"}, 409)
	control := path + "/" + job.ID.String()
	for _, action := range []string{"pause", "resume", "cancel", "retry"} {
		buyer.request(t, "POST", control+"/"+action, nil, 403)
	}
	owner.csrf = ""
	owner.request(t, "POST", control+"/pause", nil, 403)
	owner.csrf = csrf
	owner.request(t, "POST", control+"/pause", nil, 200)
	owner.request(t, "POST", control+"/pause", nil, 409)
	owner.request(t, "POST", control+"/resume", nil, 200)
	claim, err := postgres.NewCrawlRepo(db).Claim(context.Background())
	if err != nil || claim == nil {
		t.Fatalf("claim: %v %v", claim, err)
	}
	if _, err = postgres.NewCrawlRepo(db).Fail(context.Background(), claim, "Unavailable"); err != nil {
		t.Fatal(err)
	}
	data = owner.request(t, "POST", control+"/retry", nil, 200)
	var retry domain.SourceCrawl
	if err := json.Unmarshal(mustJSON(data), &retry); err != nil || !retry.EndAt.Equal(job.EndAt) {
		t.Fatalf("retry changed end time: %v %+v", err, retry)
	}
	owner.request(t, "POST", control+"/cancel", nil, 200)
	owner.request(t, "POST", control+"/resume", nil, 409)
	owner.request(t, "POST", "/api/v1/sources/"+uuid.NewString()+"/crawls/"+job.ID.String()+"/retry", nil, 404)
	// Move this source to another workspace to exercise handlers' workspace fence.
	otherWorkspace := uuid.New()
	// The installation currently permits one workspace. Relax only this
	// isolated test schema to exercise the application's workspace boundary.
	if _, err := db.Pool.Exec(context.Background(), `ALTER TABLE workspaces DROP CONSTRAINT workspaces_id_check`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(context.Background(), `INSERT INTO workspaces(id,name) VALUES($1,'other')`, otherWorkspace); err != nil {
		t.Fatal(err)
	}
	other := sourceFixture(t, db, buyerID, -1000000000882)
	if _, err := db.Pool.Exec(context.Background(), `UPDATE telegram_sources SET workspace_id=$2 WHERE id=$1`, other.ID, otherWorkspace); err != nil {
		t.Fatal(err)
	}
	otherPath := "/api/v1/sources/" + other.ID.String() + "/crawls"
	owner.request(t, "GET", otherPath+"/latest", nil, 404)
	owner.request(t, "POST", otherPath, map[string]string{"start_date": "2026-01-01"}, 404)
}
