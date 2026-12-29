//go:build audit

package telegram

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// TestTwoBuyersSameSellerSequence proves the one-live-exchange rule on the real
// outbox: two buyers share one offer and seller, the second prompt cannot start
// while the first is unanswered, and replies advance only their own thread.
func TestTwoBuyersSameSellerSequence(t *testing.T) {
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	if dsn == "" {
		t.Skip("PERSO_AUDIT_DATABASE_URL unavailable")
	}
	if dsn != "postgres://postgres@127.0.0.1:55439/perso_audit?sslmode=disable" {
		t.Fatal("refusing non-audit PostgreSQL endpoint")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "twobuyer_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	db := &postgres.DB{Pool: pool}
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	first, second := uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{first, second} {
		if _, err = pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,$2,'buyer',true)", id, "two-buyer-"+uuid.NewString()); err != nil {
			t.Fatal(err)
		}
	}
	product := &domain.Product{ID: uuid.New(), Name: "Two buyer shared sensor", NormalizedName: "shared sensor", Category: "test"}
	if err = postgres.NewProductRepo(db).Create(ctx, product); err != nil {
		t.Fatal(err)
	}
	const seller = int64(6161)
	amount := int64(100)
	o := &domain.Offer{ProductID: &product.ID, SourceMessageID: "shared-offer", SellerID: seller,
		Condition: domain.ConditionNew, Quantity: 1, PriceAmount: &amount,
		PriceCurrency: domain.CurrencyToman, PriceBasis: "unit",
		ListingStatus: domain.ListingStatusActive, SellerCity: "تهران"}
	if err = postgres.NewOfferRepo(db).Create(ctx, o); err != nil {
		t.Fatal(err)
	}
	source := &domain.TelegramSource{OwnerID: first, TelegramPeerID: -1006161,
		Title: "two buyer shared source", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err = postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE offers SET source_id=$1 WHERE id=$2", source.ID, o.ID); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uuid.UUID{first, second} {
		if _, err = pool.Exec(ctx, "INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", source.ID, id); err != nil {
			t.Fatal(err)
		}
		if err = postgres.NewInterestRepo(db).Create(ctx, &domain.Interest{UserID: id, ProductID: product.ID, BuyEnabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = pool.Exec(ctx, `INSERT INTO source_permissions(source_id,purpose,retention_days,contact_basis,approved_by,expires_at)
		VALUES($1,'contact',30,'synthetic fixture consent',$2,NOW()+INTERVAL '30 days')`, source.ID, first); err != nil {
		t.Fatal(err)
	}

	repo := postgres.NewConversationRepo(db)
	makeApproved := func(owner uuid.UUID, greeting string) *domain.Conversation {
		t.Helper()
		c := &domain.Conversation{ID: uuid.New(), OwnerID: &owner, OfferID: &o.ID,
			ProductID: &product.ID, SellerID: seller, State: domain.ConvStateAwaitingApproval,
			DraftKey: "two-buyer:" + uuid.NewString()}
		if err = repo.Create(ctx, c); err != nil {
			t.Fatal(err)
		}
		approved, err := repo.ApproveConversation(ctx, c.ID, owner, false, 7001, greeting)
		if err != nil {
			t.Fatal(err)
		}
		return approved
	}
	cA := makeApproved(first, "question for the shared seller from buyer A")
	cB := makeApproved(second, "question for the shared seller from buyer B")
	// Make dispatch order deterministic.
	if _, err = pool.Exec(ctx, `UPDATE outbound_messages SET created_at=NOW()-INTERVAL '1 second' WHERE conversation_id=$1`, cA.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `UPDATE outbound_messages SET created_at=NOW()+INTERVAL '1 second' WHERE conversation_id=$1`, cB.ID); err != nil {
		t.Fatal(err)
	}
	collector := newOutboxCollector(t, db, 7001)
	dispatch := func() {
		t.Helper()
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := collector.dispatchOne(callCtx); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
	}
	dispatch()
	if len(collector.mockClient.sentMsgs) != 1 {
		t.Fatalf("first dispatch sent %d messages, want 1", len(collector.mockClient.sentMsgs))
	}
	var promptA, promptB int64
	if err = pool.QueryRow(ctx, `SELECT COALESCE(telegram_message_id,0) FROM outbound_messages WHERE conversation_id=$1`, cA.ID).Scan(&promptA); err != nil {
		t.Fatal(err)
	}
	if promptA == 0 {
		t.Fatal("buyer A prompt was not recorded as sent")
	}
	// The same-seller outstanding exchange blocks buyer B; the row stays queued.
	dispatch()
	if len(collector.mockClient.sentMsgs) != 1 {
		t.Fatalf("second buyer sent while the first exchange was outstanding: %d", len(collector.mockClient.sentMsgs))
	}
	var blockedStatus string
	if err = pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE conversation_id=$1`, cB.ID).Scan(&blockedStatus); err != nil {
		t.Fatal(err)
	}
	if blockedStatus != "queued" {
		t.Fatalf("blocked buyer message status = %q", blockedStatus)
	}
	if got, err := repo.FindBySentPrompt(ctx, 7001, seller, promptA); err != nil || got == nil || got.ID != cA.ID {
		t.Fatalf("buyer A prompt lookup = %+v, %v", got, err)
	}
	if got, err := repo.FindBySentPrompt(ctx, 7002, seller, promptA); err != nil || got != nil {
		t.Fatalf("wrong-account lookup = %+v, %v; want nil", got, err)
	}

	// Answer buyer A. This consumes A's receipt exactly once and releases the
	// per-peer exchange so buyer B may send.
	cA.ConsentGranted = true
	cA.State = domain.ConvStateActive
	cA.CollectedData = map[string]any{"price_amount": int64(175)}
	replyA := postgres.WithClaimFields(
		postgres.WithPromptReply(ctx, 7001, seller, 601, promptA, "private answer for buyer A"),
		[]string{"price_amount"})
	if err = repo.SaveProgress(replyA, cA, ""); err != nil {
		t.Fatalf("buyer A reply: %v", err)
	}
	// The blocked prompt was deferred by the outbox backoff; advance the
	// controllable clock so the next tick may try it.
	if _, err = pool.Exec(ctx, `UPDATE outbound_messages SET available_at=NOW() WHERE conversation_id=$1`, cB.ID); err != nil {
		t.Fatal(err)
	}
	dispatch()
	if len(collector.mockClient.sentMsgs) != 2 {
		t.Fatalf("buyer B did not send after the first exchange closed: %d", len(collector.mockClient.sentMsgs))
	}
	if err = pool.QueryRow(ctx, `SELECT COALESCE(telegram_message_id,0) FROM outbound_messages WHERE conversation_id=$1`, cB.ID).Scan(&promptB); err != nil {
		t.Fatal(err)
	}
	if promptB == 0 || promptB == promptA {
		t.Fatalf("buyer B prompt id = %d, A = %d", promptB, promptA)
	}

	// A delayed/reordered reply to A's already-consumed prompt is quarantined,
	// not applied to A or B.
	cA, err = repo.GetByID(ctx, cA.ID)
	if err != nil || cA == nil {
		t.Fatalf("reload buyer A: %v", err)
	}
	staleCtx := postgres.WithPromptReply(ctx, 7001, seller, 602, promptA, "stale answer for buyer A")
	if err = repo.SaveProgress(staleCtx, cA, ""); !errors.Is(err, postgres.ErrPromptReplyUnmatched) {
		t.Fatalf("stale reply = %v, want ErrPromptReplyUnmatched", err)
	}
	// The second buyer answers its own prompt in the same sequence.
	cB.ConsentGranted = true
	cB.State = domain.ConvStateActive
	cB.CollectedData = map[string]any{"price_amount": int64(185)}
	replyB := postgres.WithClaimFields(
		postgres.WithPromptReply(ctx, 7001, seller, 603, promptB, "private answer for buyer B"),
		[]string{"price_amount"})
	if err = repo.SaveProgress(replyB, cB, ""); err != nil {
		t.Fatalf("buyer B reply: %v", err)
	}

	var receiptA, receiptB, claimsA, claimsB int
	for _, tc := range []struct {
		conversation uuid.UUID
		message      int64
		receipts     *int
		claims       *int
	}{
		{cA.ID, 601, &receiptA, &claimsA},
		{cB.ID, 603, &receiptB, &claimsB},
	} {
		if err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1 AND message_id=$2", tc.conversation, tc.message).Scan(tc.receipts); err != nil {
			t.Fatal(err)
		}
		if err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM conversation_claims WHERE conversation_id=$1", tc.conversation).Scan(tc.claims); err != nil {
			t.Fatal(err)
		}
	}
	if receiptA != 1 || receiptB != 1 || claimsA != 1 || claimsB != 1 {
		t.Fatalf("receipts A/B=%d/%d claims A/B=%d/%d", receiptA, receiptB, claimsA, claimsB)
	}
	if err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1 AND message_id=602", cA.ID).Scan(&receiptA); err != nil || receiptA != 0 {
		t.Fatalf("stale reply stored a receipt: %d, %v", receiptA, err)
	}

	// Shared offer and public price history are untouched by private answers.
	var price int64
	if err = pool.QueryRow(ctx, "SELECT price_amount FROM offers WHERE id=$1", o.ID).Scan(&price); err != nil || price != 100 {
		t.Fatalf("shared offer price = %d, %v", price, err)
	}
	var observations int
	if err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM price_observations WHERE offer_id=$1", o.ID).Scan(&observations); err != nil || observations != 1 {
		t.Fatalf("shared price history rows = %d, %v", observations, err)
	}
}
