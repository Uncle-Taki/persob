//go:build audit

package audit_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// H01: owner inbox read-state mutation is authenticated, owner-scoped,
// idempotent, preserves the first read timestamp, and fails closed for
// unauthenticated, invalid-CSRF, inactive, and non-buyer callers.
func TestP1HOwnerInboxReadWorkflow(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1hadmin", "P1hAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1hadmin", "P1hAdminPass123!")
	ownerA := createP1CUser(t, admin, "buyer", "p1h_buyer_a", "P1hBuyerPass123!")
	ownerB := createP1CUser(t, admin, "buyer", "p1h_buyer_b", "P1hBuyerPass123!")
	buyerA := newP1CBrowser(t, base)
	buyerA.login(t, "p1h_buyer_a", "P1hBuyerPass123!")
	buyerB := newP1CBrowser(t, base)
	buyerB.login(t, "p1h_buyer_b", "P1hBuyerPass123!")

	productRepo := postgres.NewProductRepo(db)
	phone := &domain.Product{ID: uuid.New(), Name: "آیفون ۱۵ پرو", NormalizedName: "آیفون ۱۵ پرو", Model: "15 Pro"}
	if err := productRepo.Create(ctx, phone); err != nil {
		t.Fatal(err)
	}
	reqA, _ := confirmedRequirement(t, db, ownerA, "خرید ۲ عدد آیفون ۱۵ پرو نو تا ۱۰۰ تومان تهران", []domain.Product{*phone})
	// Production shortlist route creates the owner-scoped inbox notification.
	p1dBuildShortlist(t, buyerA, reqA.ID)

	getInbox := func(b *p1cHTTPBrowser) []map[string]any {
		t.Helper()
		code, body := b.do(t, http.MethodGet, "/api/v1/inbox", nil)
		if code != http.StatusOK {
			t.Fatalf("GET /inbox status=%d body=%s", code, body)
		}
		var out []map[string]any
		decodeP1CData(t, body, &out)
		return out
	}
	inboxA := getInbox(buyerA)
	if len(inboxA) != 1 || inboxA[0]["read_at"] != nil || inboxA[0]["requirement_id"] != reqA.ID.String() {
		t.Fatalf("initial owner A inbox=%+v", inboxA)
	}
	notificationID := uuid.MustParse(inboxA[0]["id"].(string))
	subject, _ := inboxA[0]["subject"].(string)
	bodyText, _ := inboxA[0]["body"].(string)
	if len(getInbox(buyerB)) != 0 {
		t.Fatal("buyer B saw buyer A inbox notification")
	}

	// Authentication and CSRF are enforced before mutation.
	anon := newP1CBrowser(t, base)
	code, _ := anon.do(t, http.MethodGet, "/api/v1/inbox", nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("anonymous inbox list status=%d, want 401", code)
	}
	code, _ = anon.do(t, http.MethodPost, "/api/v1/inbox/"+notificationID.String()+"/read", nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("anonymous mark read status=%d, want 401", code)
	}
	savedCSRF := buyerA.csrf
	buyerA.csrf = "invalid-csrf-token"
	code, body := buyerA.do(t, http.MethodPost, "/api/v1/inbox/"+notificationID.String()+"/read", nil)
	buyerA.csrf = savedCSRF
	if code != http.StatusForbidden {
		t.Fatalf("invalid CSRF mark read status=%d body=%s, want 403", code, body)
	}
	code, _ = buyerA.do(t, http.MethodPost, "/api/v1/inbox/not-a-uuid/read", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("invalid inbox ID status=%d, want 400", code)
	}
	if inbox := getInbox(buyerA); inbox[0]["read_at"] != nil {
		t.Fatalf("rejected requests changed read_at=%v", inbox[0]["read_at"])
	}

	// Another buyer and an unknown ID are indistinguishable 404s without data leakage.
	code, body = buyerB.do(t, http.MethodPost, "/api/v1/inbox/"+notificationID.String()+"/read", nil)
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer mark read status=%d body=%s, want 404", code, body)
	}
	if strings.Contains(string(body), subject) || strings.Contains(string(body), bodyText) {
		t.Fatalf("cross-buyer error leaked notification data: %s", body)
	}
	code, _ = buyerA.do(t, http.MethodPost, "/api/v1/inbox/"+uuid.NewString()+"/read", nil)
	if code != http.StatusNotFound {
		t.Fatalf("unknown notification mark read status=%d, want 404", code)
	}

	// Owner marks own notification read; timestamp persists across repeat GET/POST.
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/inbox/"+notificationID.String()+"/read", nil)
	if code != http.StatusOK {
		t.Fatalf("owner mark read status=%d body=%s", code, body)
	}
	var updated map[string]any
	decodeP1CData(t, body, &updated)
	firstRead, ok := updated["read_at"].(string)
	if !ok || firstRead == "" || updated["requirement_id"] != reqA.ID.String() {
		t.Fatalf("updated notification=%+v", updated)
	}
	time.Sleep(20 * time.Millisecond)
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/inbox/"+notificationID.String()+"/read", nil)
	if code != http.StatusOK {
		t.Fatalf("repeat mark read status=%d body=%s", code, body)
	}
	var repeated map[string]any
	decodeP1CData(t, body, &repeated)
	if repeated["read_at"] != firstRead {
		t.Fatalf("repeat mark changed first read timestamp: first=%s repeat=%v", firstRead, repeated["read_at"])
	}
	persisted := getInbox(buyerA)
	var count int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM owner_inbox WHERE owner_id=$1 AND read_at IS NOT NULL`, ownerA).Scan(&count); err != nil || count != 1 {
		t.Fatalf("persisted read count=%d err=%v", count, err)
	}
	if persisted[0]["read_at"] != firstRead {
		t.Fatalf("list read_at=%v, want %s", persisted[0]["read_at"], firstRead)
	}

	// Downgrade while an existing session stays live: middleware admits the active
	// non-buyer role, but the mutation boundary must fail closed.
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='admin' WHERE id=$1`, ownerA); err != nil {
		t.Fatal(err)
	}
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/inbox/"+notificationID.String()+"/read", nil)
	if code != http.StatusForbidden {
		t.Fatalf("downgraded owner mark read status=%d body=%s, want 403", code, body)
	}
	if inbox := getInbox(buyerA); len(inbox) != 0 {
		t.Fatalf("downgraded buyer list leaked=%+v", inbox)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='buyer' WHERE id=$1`, ownerA); err != nil {
		t.Fatal(err)
	}

	// Deactivation invalidates the live session at middleware and the repository
	// boundary independently.
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET active=false WHERE id=$1`, ownerA); err != nil {
		t.Fatal(err)
	}
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/inbox/"+notificationID.String()+"/read", nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("inactive owner mark read status=%d body=%s, want 401", code, body)
	}
	repo := postgres.NewOwnerRequestRepo(db)
	if _, err := repo.MarkInboxRead(ctx, ownerA, notificationID); !errors.Is(err, postgres.ErrBuyerNotActive) {
		t.Fatalf("inactive repository mark read err=%v, want ErrBuyerNotActive", err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET active=true WHERE id=$1`, ownerA); err != nil {
		t.Fatal(err)
	}

	// Repository ownership and role checks are fail-closed too.
	if _, err := repo.MarkInboxRead(ctx, ownerB, notificationID); !errors.Is(err, postgres.ErrInboxNotFound) {
		t.Fatalf("cross-buyer repository mark read err=%v, want ErrInboxNotFound", err)
	}
	if _, err := repo.MarkInboxRead(ctx, ownerA, uuid.New()); !errors.Is(err, postgres.ErrInboxNotFound) {
		t.Fatalf("unknown repository mark read err=%v, want ErrInboxNotFound", err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='admin' WHERE id=$1`, ownerA); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.MarkInboxRead(ctx, ownerA, notificationID); !errors.Is(err, postgres.ErrBuyerNotActive) {
		t.Fatalf("non-buyer repository mark read err=%v, want ErrBuyerNotActive", err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='buyer' WHERE id=$1`, ownerA); err != nil {
		t.Fatal(err)
	}
	var storedFirst *time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT read_at FROM owner_inbox WHERE id=$1`, notificationID).Scan(&storedFirst); err != nil {
		t.Fatal(err)
	}
	if storedFirst == nil {
		t.Fatal("read_at was not persisted")
	}
}
