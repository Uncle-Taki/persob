//go:build audit

package audit_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// An approval must name its executor before it can queue work. Follow-up
// prompts inherit that exact account and peer, and a later contact-permission
// revocation invalidates the delivered prompt before a reply can be written.
func TestApprovalBindsAccountAndFollowUpsInheritIt(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "Approval binding sensor")
	o := offer(t, db, p, "-1010_1", 100, domain.CurrencyToman)
	source := &domain.TelegramSource{
		OwnerID: buyerID, TelegramPeerID: -1001010,
		Title: "approval binding fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive,
	}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		query string
		args  []any
	}{
		{"UPDATE users SET role='buyer',active=true WHERE id=$1", []any{buyerID}},
		{"INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", []any{source.ID, buyerID}},
		{"UPDATE offers SET source_id=$1 WHERE id=$2", []any{source.ID, o.ID}},
	}
	for _, step := range steps {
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

	// A missing authenticated account fails closed and leaves no queued work.
	if _, err := repo.ApproveConversation(ctx, c.ID, buyerID, false, 0, "must not queue"); err == nil {
		t.Fatal("approval without an authenticated account was accepted")
	}
	var queued int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1`, c.ID).Scan(&queued); err != nil || queued != 0 {
		t.Fatalf("unbound approval queued %d prompts, %v", queued, err)
	}

	approved, err := repo.ApproveConversation(ctx, c.ID, buyerID, false, 9100, "first prompt")
	if err != nil {
		t.Fatal(err)
	}
	if approved.ApprovalTelegramAccountID != 9100 || approved.ApprovalPeerID != o.SellerID ||
		approved.ApprovalLegacy || approved.ApprovalExpiresAt == nil {
		t.Fatalf("approval binding = account:%d peer:%d legacy:%v expires:%v",
			approved.ApprovalTelegramAccountID, approved.ApprovalPeerID,
			approved.ApprovalLegacy, approved.ApprovalExpiresAt)
	}

	approved.ConsentGranted = true
	approved.State = domain.ConvStateWaitingForReply
	if err := repo.SaveProgress(ctx, approved, "second prompt"); err != nil {
		t.Fatalf("follow-up: %v", err)
	}
	rows, err := db.Pool.Query(ctx, `SELECT telegram_account_id,seller_id FROM outbound_messages
		WHERE conversation_id=$1 ORDER BY created_at,id`, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	var count int
	for rows.Next() {
		var account, peer int64
		if err := rows.Scan(&account, &peer); err != nil {
			t.Fatal(err)
		}
		if account != 9100 || peer != o.SellerID {
			t.Fatalf("queued prompt binding = account:%d peer:%d", account, peer)
		}
		count++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("queued prompts=%d, want greeting and follow-up", count)
	}

	// Deliver the first prompt, then revoke contact authority. The delivered
	// row remains evidence but cannot authorize a reply write.
	var promptID uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 ORDER BY created_at,id LIMIT 1`, c.ID).Scan(&promptID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET status='sent',telegram_message_id=501,sent_at=NOW() WHERE id=$1`, promptID); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewSourcePermissionRepo(db).Revoke(ctx, source.ID, "contact"); err != nil {
		t.Fatal(err)
	}
	approved.State = domain.ConvStateWaitingForReply
	err = repo.SaveProgress(postgres.WithPromptReply(ctx, 9100, o.SellerID, 502, 501, "private answer"), approved, "")
	if !errors.Is(err, postgres.ErrPromptReplyUnmatched) {
		t.Fatalf("reply after contact revocation = %v, want ErrPromptReplyUnmatched", err)
	}
	var receipts int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1`, c.ID).Scan(&receipts); err != nil || receipts != 0 {
		t.Fatalf("revoked reply receipts=%d err=%v", receipts, err)
	}
	var responded *string
	if err := db.Pool.QueryRow(ctx, `SELECT responded_at::text FROM outbound_messages WHERE id=$1`, promptID).Scan(&responded); err != nil || responded == nil {
		t.Fatalf("revoked prompt was not closed: %v %v", responded, err)
	}
}
