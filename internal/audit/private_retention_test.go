//go:build audit

package audit_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// Private replies are retained only under the exact source's contact grant.
// Expiry is per row, so an open conversation cannot keep the answer forever,
// and a revoked or expired grant denies new private writes.
func TestPrivateReplyRetentionExpiresAndDeniesAfterRevocation(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "Retention sensor")
	o := offer(t, db, p, "-1020_1", 100, domain.CurrencyToman)
	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1001020,
		Title: "retention fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		query string
		args  []any
	}{
		{"UPDATE users SET role='buyer',active=true WHERE id=$1", []any{buyerID}},
		{"UPDATE offers SET source_id=$1 WHERE id=$2", []any{source.ID, o.ID}},
		{"INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", []any{source.ID, buyerID}},
	} {
		if _, err := db.Pool.Exec(ctx, step.query, step.args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := postgres.NewInterestRepo(db).Create(ctx, &domain.Interest{
		UserID: buyerID, ProductID: p.ID, BuyEnabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	grantContact(t, db, source.ID, buyerID)
	repo := postgres.NewConversationRepo(db)
	c := &domain.Conversation{ID: uuid.New(), OwnerID: &buyerID, OfferID: &o.ID,
		ProductID: &p.ID, SellerID: o.SellerID, State: domain.ConvStateAwaitingApproval}
	if err := repo.Create(ctx, c); err != nil {
		t.Fatal(err)
	}
	approved, err := repo.ApproveConversation(ctx, c.ID, buyerID, false, 9100, "retention prompt")
	if err != nil {
		t.Fatal(err)
	}
	approved.ConsentGranted = true
	approved.State = domain.ConvStateActive
	approved.CollectedData = map[string]any{"price_amount": int64(175)}
	inbound := postgres.WithInboundAccount(ctx, 9100, o.SellerID, 700, "private retention answer")
	inbound = postgres.WithClaimFields(inbound, []string{"price_amount"})
	if err = repo.SaveProgress(inbound, approved, ""); err != nil {
		t.Fatalf("store private reply: %v", err)
	}

	var receiptDays, claimDays, conversationDays float64
	if err = db.Pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (expires_at-NOW()))/86400 FROM inbound_receipts WHERE conversation_id=$1`, c.ID).Scan(&receiptDays); err != nil {
		t.Fatal(err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (expires_at-NOW()))/86400 FROM conversation_claims WHERE conversation_id=$1`, c.ID).Scan(&claimDays); err != nil {
		t.Fatal(err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (private_data_expires_at-NOW()))/86400 FROM conversations WHERE id=$1`, c.ID).Scan(&conversationDays); err != nil {
		t.Fatal(err)
	}
	for name, days := range map[string]float64{"receipt": receiptDays, "claim": claimDays, "conversation copy": conversationDays} {
		if days < 29 || days > 30.1 {
			t.Fatalf("%s retention = %.2f days, want the approved 30", name, days)
		}
	}

	// Age every private copy past its row expiry instead of sleeping.
	for _, query := range []string{
		`UPDATE inbound_receipts SET expires_at=NOW()-INTERVAL '1 minute' WHERE conversation_id=$1`,
		`UPDATE conversation_claims SET expires_at=NOW()-INTERVAL '1 minute' WHERE conversation_id=$1`,
		`UPDATE conversations SET private_data_expires_at=NOW()-INTERVAL '1 minute' WHERE id=$1`,
	} {
		if _, err = db.Pool.Exec(ctx, query, c.ID); err != nil {
			t.Fatal(err)
		}
	}
	receipts, claims, conversations, err := postgres.NewPrivateDataRetentionRepo(db).PurgeExpired(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if receipts != 1 || claims != 1 || conversations != 1 {
		t.Fatalf("purged receipts=%d claims=%d conversations=%d, want 1/1/1", receipts, claims, conversations)
	}
	var remaining int
	if err = db.Pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1)
		+(SELECT COUNT(*) FROM conversation_claims WHERE conversation_id=$1)
		+(SELECT COUNT(*) FROM conversations WHERE id=$1 AND collected_data<>'{}'::jsonb)`, c.ID).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("%d private copies survived purge", remaining)
	}
	// Expiry is not deletion of the conversation or shared listing evidence.
	var state string
	var price int64
	if err = db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, c.ID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT price_amount FROM offers WHERE id=$1`, o.ID).Scan(&price); err != nil {
		t.Fatal(err)
	}
	if state != string(domain.ConvStateActive) || price != 100 {
		t.Fatalf("purge changed conversation/listing: state=%q price=%d", state, price)
	}

	// Revoked authority denies a new private write entirely.
	if err = postgres.NewSourcePermissionRepo(db).Revoke(ctx, source.ID, "contact"); err != nil {
		t.Fatal(err)
	}
	current, err := repo.GetByID(ctx, c.ID)
	if err != nil || current == nil {
		t.Fatalf("reload conversation: %v", err)
	}
	current.CollectedData = map[string]any{"price_amount": int64(190)}
	if err = repo.SaveProgress(postgres.WithClaimFields(
		postgres.WithInboundAccount(ctx, 9100, o.SellerID, 701, "denied private answer"),
		[]string{"price_amount"}), current, ""); !errors.Is(err, postgres.ErrPromptReplyUnmatched) {
		t.Fatalf("revoked contact write = %v, want ErrPromptReplyUnmatched", err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1`, c.ID).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("revoked authority stored %d receipts", remaining)
	}

	// Expired authority fails the same way as revocation.
	grantContact(t, db, source.ID, buyerID)
	if _, err = db.Pool.Exec(ctx, `UPDATE source_permissions SET expires_at=NOW()-INTERVAL '1 minute' WHERE source_id=$1 AND purpose='contact'`, source.ID); err != nil {
		t.Fatal(err)
	}
	current, err = repo.GetByID(ctx, c.ID)
	if err != nil || current == nil {
		t.Fatalf("reload conversation: %v", err)
	}
	current.CollectedData = map[string]any{"price_amount": int64(195)}
	if err = repo.SaveProgress(postgres.WithInboundAccount(ctx, 9100, o.SellerID, 702, "expired private answer"), current, ""); !errors.Is(err, postgres.ErrPromptReplyUnmatched) {
		t.Fatalf("expired contact write = %v, want ErrPromptReplyUnmatched", err)
	}
}

// A grant on the parent channel never authorizes content observed in a
// separately registered linked discussion, even when the parent grant is live.
func TestParentSourcePermissionDoesNotAuthorizeLinkedDiscussion(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	const linkedPeer = int64(-1001021)
	parent := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1001020,
		Title: "parent channel", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive, LinkedDiscussionPeerID: ptrInt64(linkedPeer),
		ExternalLLMAllowed: true}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, parent); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewSourcePermissionRepo(db).Grant(ctx, parent.ID, "external_processing", 30, "", buyerID, nowPlusDay()); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewTelegramSourceRepo(db)
	exact, err := repo.SourceForPeer(ctx, linkedPeer)
	if err != nil {
		t.Fatal(err)
	}
	if exact != nil {
		t.Fatal("linked discussion peer inherited the parent source identity")
	}
	allowed, err := repo.AllowWorkspaceExternalProcessing(ctx, linkedPeer)
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("parent workspace switch authorized linked-discussion content")
	}

	// Registering the discussion separately still requires its own grant.
	linked := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: linkedPeer,
		Title: "linked discussion", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive, ExternalLLMAllowed: true}
	if err = repo.Create(ctx, linked); err != nil {
		t.Fatal(err)
	}
	exact, err = repo.SourceForPeer(ctx, linkedPeer)
	if err != nil || exact == nil || *exact != linked.ID {
		t.Fatalf("exact linked source = %v, %v; want %s", exact, err, linked.ID)
	}
	ok, err := postgres.NewSourcePermissionRepo(db).Allows(ctx, *exact, "external_processing")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("linked discussion used the parent's external-processing grant")
	}
}

func ptrInt64(v int64) *int64 { return &v }

func nowPlusDay() time.Time { return time.Now().Add(24 * time.Hour) }
