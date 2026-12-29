//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/api/handlers"
	"github.com/perso/perso-mind/internal/api/httputil"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// B18: the preview response must carry the persisted version identity so the
// owner page confirms exactly what the server validates, without activating it.
func TestPreviewCarriesConfirmationIdentity(t *testing.T) {
	db := database(t, true)
	activeBuyer(t, db, buyerID, "review_preview")
	product(t, db, "آیفون ۱۵ پرو")
	h := handlers.NewBuyerHandler(postgres.NewOwnerRequestRepo(db), postgres.NewProductRepo(db), nil, nil, nil, nil)
	req := httptest.NewRequest("POST", "/api/v1/requirements/preview", strings.NewReader(`{"text":"خرید ۲ عدد آیفون ۱۵ پرو تهران تا ۳ روز با بودجه ۹۸ میلیون تومان"}`))
	req = req.WithContext(context.WithValue(req.Context(), httputil.UserContextKey, buyerID))
	w := httptest.NewRecorder()
	h.Preview(w, req)
	if w.Code != 200 {
		t.Fatalf("preview status %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Data struct {
			Preview     map[string]any `json:"preview"`
			Requirement struct {
				ID             uuid.UUID `json:"id"`
				CurrentVersion int       `json:"current_version"`
			} `json:"requirement"`
		} `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	version, _ := out.Data.Preview["version"].(float64)
	digest, _ := out.Data.Preview["digest"].(string)
	if int(version) != out.Data.Requirement.CurrentVersion || digest == "" {
		t.Fatalf("preview identity version=%v digest=%q; current version=%d", out.Data.Preview["version"], digest, out.Data.Requirement.CurrentVersion)
	}
	var confirmed int
	if err := db.Pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM owner_requirements WHERE id=$1 AND status='confirmed'`, out.Data.Requirement.ID).Scan(&confirmed); err != nil {
		t.Fatal(err)
	}
	if confirmed != 0 {
		t.Fatal("preview activated the requirement without confirmation")
	}
	if _, err := postgres.NewOwnerRequestRepo(db).Confirm(context.Background(), buyerID, out.Data.Requirement.ID, int(version), digest); err != nil {
		t.Fatalf("server rejected the identity it returned: %v", err)
	}
	if _, err := postgres.NewOwnerRequestRepo(db).Confirm(context.Background(), buyerID, out.Data.Requirement.ID, int(version), digest+"tampered"); err == nil {
		t.Fatal("tampered digest confirmed the requirement")
	}
}

// B20: conflicting seller evidence invalidates prior verification and the
// verified reader fails closed until a human reviews the new evidence.
func TestConflictingClaimFailsClosedUntilReviewed(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "review_claim")
	p := product(t, db, "آیفون ۱۵ پرو")
	s := buyerSource(t, db, buyerID, -1009901, "review source")
	o := listing(t, db, p, s.ID, "review_claim", 901, price(100), domain.CurrencyToman, "unit", nil, 1, domain.ListingStatusActive)
	c := buyerConversation(t, db, buyerID, o, 901, domain.ConvStateAwaitingApproval)
	r := postgres.NewEvidenceRepo(db)
	a := &domain.SellerClaim{ConversationID: c.ID, OwnerID: buyerID, OfferID: o.ID, SellerID: 901, SourceMessageID: o.SourceMessageID, Field: "availability", ValueText: "available", EvidenceMessageID: "review-a"}
	if err := r.CreateClaim(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReviewClaimVersion(ctx, buyerID, a.ID, currentClaimVersion(t, db, a.ID), true, "review"); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := r.VerifiedValue(ctx, buyerID, c.ID, "availability"); err != nil || !ok || value != "available" {
		t.Fatalf("approved evidence not verified: %q %v %v", value, ok, err)
	}
	b := &domain.SellerClaim{ConversationID: c.ID, OwnerID: buyerID, OfferID: o.ID, SellerID: 901, SourceMessageID: o.SourceMessageID, Field: "availability", ValueText: "unavailable", EvidenceMessageID: "review-b"}
	if err := r.CreateClaim(ctx, b); err != nil {
		t.Fatal(err)
	}
	rows, err := r.ListClaims(ctx, buyerID, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	demoted := false
	for _, row := range rows {
		if row.ID == a.ID && row.Status == domain.ClaimStatusPending && row.Conflict {
			demoted = true
		}
	}
	if !demoted {
		t.Fatalf("conflicting evidence left prior approval verified: %+v", rows)
	}
	if value, ok, err := r.VerifiedValue(ctx, buyerID, c.ID, "availability"); err != nil || ok {
		t.Fatalf("conflicting evidence still returned verified: %q %v %v", value, ok, err)
	}
	if _, err := r.ReviewClaimVersion(ctx, buyerID, b.ID, currentClaimVersion(t, db, b.ID), true, "reviewed conflict"); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := r.VerifiedValue(ctx, buyerID, c.ID, "availability"); err != nil || !ok || value != "unavailable" {
		t.Fatalf("reviewed conflict not authoritative: %q %v %v", value, ok, err)
	}
}

// B12/B13: a valid repricing keeps the live match and draft bound to the stored
// offer; an exact replay repairs missing derived rows without duplicating them.
func TestRepricingKeepsCurrentMatchAndReplayRepairs(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002599, 599)
	source := fmt.Sprintf("%d_%d", f.msg.TelegramChatID, f.msg.TelegramMessageID)
	process := func(id string, m *domain.TelegramMessage) {
		t.Helper()
		if err := f.proc.ProcessStreamMessage(ctx, id, &queue.StreamPayload{Message: m}); err != nil {
			t.Fatal(err)
		}
	}
	count := func() (live int) {
		t.Helper()
		if err := f.db.Pool.QueryRow(ctx, `SELECT count(*) FROM offer_match_results m JOIN offers o ON o.id=m.offer_id WHERE o.source_message_id=$1 AND m.invalidated_at IS NULL`, source).Scan(&live); err != nil {
			t.Fatal(err)
		}
		return
	}
	process("review-v1", f.msg)
	if live := count(); live != 1 {
		t.Fatalf("v1 fixture live tally=%d", live)
	}
	v2 := *f.msg
	v2.MessageText = strings.Replace(v2.MessageText, "۹۸", "۹۹", 1)
	revision := f.msg.MessageDate.Add(time.Minute)
	v2.EditedDate = &revision
	if err := f.messages.UpsertMessage(ctx, &v2); err != nil {
		t.Fatal(err)
	}
	process("review-v2", &v2)
	if live := count(); live != 1 {
		t.Fatalf("valid repricing lost the live match: %d", live)
	}
	if _, err := f.db.Pool.Exec(ctx, `DELETE FROM offer_match_results WHERE offer_id IN (SELECT id FROM offers WHERE source_message_id=$1)`, source); err != nil {
		t.Fatal(err)
	}
	process("review-v2-replay", &v2)
	if live := count(); live != 1 {
		t.Fatalf("exact replay did not repair the live match: %d", live)
	}
	var mismatched int
	if err := f.db.Pool.QueryRow(ctx, `SELECT count(*) FROM offer_match_results m JOIN offers o ON o.id=m.offer_id WHERE o.source_message_id=$1 AND m.offer_id<>o.id`, source).Scan(&mismatched); err != nil {
		t.Fatal(err)
	}
	if mismatched != 0 {
		t.Fatalf("match still points at a provisional offer identity: %d", mismatched)
	}
}

// B15: an uncertain transport outcome needs one authenticated, audited
// disposition and cannot be resolved twice in conflicting ways.
func TestUncertainDeliveryDispositionIsAuditedAndIdempotent(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "review_delivery")
	p := product(t, db, "آیفون ۱۵ پرو")
	s := buyerSource(t, db, buyerID, -1009902, "delivery source")
	o := listing(t, db, p, s.ID, "review_delivery", 902, price(100), domain.CurrencyToman, "unit", nil, 1, domain.ListingStatusActive)
	c := buyerConversation(t, db, buyerID, o, 902, domain.ConvStatePaused)
	repo := postgres.NewConversationRepo(db)
	insert := func(id uuid.UUID, state string) {
		t.Helper()
		if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,uncertain_reason)
			VALUES($1,$2,902,'synthetic prompt','uncertain','transport outcome unknown')`, id, c.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_exchanges(id,telegram_account_id,peer_id,outbound_id,state)
			VALUES($1,7,902,$2,'uncertain')`, id, id); err != nil {
			t.Fatal(err)
		}
	}
	sentID, unsentID := uuid.New(), uuid.New()
	insert(sentID, "uncertain")
	insert(unsentID, "uncertain")
	status, idempotent, err := repo.ResolveDeliveryDisposition(ctx, buyerID, c.ID, sentID, "sent", "transport ledger reviewed")
	if err != nil || status != "sent" || idempotent {
		t.Fatalf("resolve sent: %q idempotent=%v err=%v", status, idempotent, err)
	}
	var messageStatus, exchangeState string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, sentID).Scan(&messageStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, sentID).Scan(&exchangeState); err != nil {
		t.Fatal(err)
	}
	if messageStatus != "sent" || exchangeState != "sent" {
		t.Fatalf("sent disposition message=%q exchange=%q", messageStatus, exchangeState)
	}
	if _, idempotent, err = repo.ResolveDeliveryDisposition(ctx, buyerID, c.ID, sentID, "sent", "transport ledger reviewed"); err != nil || !idempotent {
		t.Fatalf("repeat sent disposition idempotent=%v err=%v", idempotent, err)
	}
	if _, _, err = repo.ResolveDeliveryDisposition(ctx, buyerID, c.ID, sentID, "not_sent", "conflicting"); err == nil {
		t.Fatal("conflicting disposition overwrote a resolved delivery")
	}
	var audits int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs WHERE action='outbound.delivery_disposition' AND entity_id=$1`, sentID.String()).Scan(&audits); err != nil {
		t.Fatal(err)
	}
	if audits != 1 {
		t.Fatalf("disposition audit rows=%d", audits)
	}
	status, idempotent, err = repo.ResolveDeliveryDisposition(ctx, buyerID, c.ID, unsentID, "not_sent", "no effect in transport ledger")
	if err != nil || status != "cancelled" || idempotent {
		t.Fatalf("resolve not_sent: %q idempotent=%v err=%v", status, idempotent, err)
	}
	var cancelReason string
	if err := db.Pool.QueryRow(ctx, `SELECT COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, unsentID).Scan(&cancelReason); err != nil {
		t.Fatal(err)
	}
	if cancelReason != "operator_confirmed_unsent" {
		t.Fatalf("unsent disposition reason=%q", cancelReason)
	}
}

// exhausted revision itself must not reset it.
// B25: a new raw revision gets a fresh bounded recovery budget; replaying the
// exhausted revision itself must not reset it.
func TestNewRevisionGetsFreshRecoveryBudget(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002598, 598)
	t.Cleanup(func() {
		iter := f.redis.Rdb.Scan(context.Background(), 0, f.stream+"*", 0).Iterator()
		for iter.Next(context.Background()) {
			f.redis.Rdb.Del(context.Background(), iter.Val())
		}
	})
	f.rec.SetMaxAttempts(1)
	f.setDispatch(t, "1-1")
	if report, err := f.rec.Reconcile(ctx, time.Now(), 20); err != nil || report.Republished != 1 {
		t.Fatalf("initial reconcile: %+v %v", report, err)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.redis.Rdb.XDel(ctx, f.stream, stored.DispatchStreamID).Err(); err != nil {
		t.Fatal(err)
	}
	if report, err := f.rec.Reconcile(ctx, time.Now(), 20); err != nil || report.Exhausted != 1 {
		t.Fatalf("exhaustion: %+v %v", report, err)
	}
	if err := f.messages.UpsertMessage(ctx, f.msg); err != nil {
		t.Fatal(err)
	}
	if report, err := f.rec.Reconcile(ctx, time.Now(), 20); err != nil || report.Republished != 0 {
		t.Fatalf("replaying the exhausted revision reset its budget: %+v %v", report, err)
	}
	v2 := *f.msg
	v2.MessageText += " (edited)"
	revision := f.msg.MessageDate.Add(time.Minute)
	v2.EditedDate = &revision
	if err := f.messages.UpsertMessage(ctx, &v2); err != nil {
		t.Fatal(err)
	}
	if _, err := f.rec.ReplayDeadLetters(ctx, 10); err != nil {
		t.Fatal(err)
	}
	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Republished != 1 {
		t.Fatalf("replacement raw revision remains excluded from recovery: %+v", report)
	}
}
