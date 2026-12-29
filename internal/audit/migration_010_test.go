//go:build audit

package audit_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// TestMigration010DoesNotFabricateLegacyBinding rehearses the supported upgrade
// path. A legacy approval must stay historical evidence, not become usable with
// current listing terms; duplicate historical sent rows must survive without a
// fabricated account identity or a failed unique index.
func TestMigration010DoesNotFabricateLegacyBinding(t *testing.T) {
	ctx := context.Background()
	db := database(t, false)
	dir := filepath.Join("..", "storage", "postgres", "migrations")
	for _, name := range []string{
		"001_initial_schema.sql", "002_telegram_sources_and_marketplace.sql",
		"003_reliable_pipeline.sql", "004_identity.sql", "005_shared_sources.sql",
		"006_healthcare_catalog.sql", "007_offer_price_basis.sql", "008_source_crawls.sql",
		"009_history_continuation.sql",
	} {
		body, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Pool.Exec(ctx, string(body)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}

	userID, productID, offerID, conversationID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	firstOutbound, secondOutbound, queuedOutbound := uuid.New(), uuid.New(), uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username) VALUES($1,'legacy_owner')`, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO products(id,name,normalized_name,brand,model,category)
		VALUES($1,'Legacy sensor','legacy sensor','A','M','test')`, productID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO offers(id,product_id,source_message_id,seller_id,condition,quantity,price_amount,price_currency,listing_status)
		VALUES($1,$2,'legacy_1',4242,'new',1,100,'IRR_TOMAN','active')`, offerID, productID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO conversations(id,offer_id,seller_id,product_id,state,approved_by_user_id,approved_at)
		VALUES($1,$2,4242,$3,'AWAITING_CONSENT',$4,NOW()-INTERVAL '1 hour')`, conversationID, offerID, productID, userID); err != nil {
		t.Fatal(err)
	}
	// Two historical sent rows for one seller, including a duplicate provider
	// message id, both still unanswered. The old index assumptions cannot hold.
	for _, id := range []uuid.UUID{firstOutbound, secondOutbound} {
		if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,telegram_message_id,sent_at)
			VALUES($1,$2,4242,'legacy prompt','sent',77,NOW()-INTERVAL '50 minutes')`, id, conversationID); err != nil {
			t.Fatal(err)
		}
	}
	// A queued prompt under the same unbound approval must be invalidated by
	// 012, while the sent rows above remain untouched delivery evidence.
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status)
		VALUES($1,$2,4242,'legacy queued prompt','queued')`, queuedOutbound, conversationID); err != nil {
		t.Fatal(err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "010_reply_and_dispatch_binding.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, string(body)); err != nil {
		t.Fatalf("apply 010: %v", err)
	}
	// The current release continues through 011 and 012. Reply lookup now
	// verifies the account-bound approval columns added by 012, so rehearse the
	// same supported path a real 010 deployment takes.
	for _, name := range []string{"011_update_state.sql", "012_approval_account_binding.sql"} {
		next, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Pool.Exec(ctx, string(next)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}

	var legacy bool
	var expires *string
	if err := db.Pool.QueryRow(ctx, `SELECT approval_legacy,approval_expires_at::text FROM conversations WHERE id=$1`, conversationID).Scan(&legacy, &expires); err != nil {
		t.Fatal(err)
	}
	if !legacy || expires != nil {
		t.Fatalf("legacy approval = legacy:%v expires:%v, want true/NULL", legacy, expires)
	}
	var rows, unanswered, accountZero int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*),COUNT(*) FILTER (WHERE status='sent' AND responded_at IS NULL),COUNT(*) FILTER (WHERE telegram_account_id=0)
		FROM outbound_messages WHERE conversation_id=$1`, conversationID).Scan(&rows, &unanswered, &accountZero); err != nil {
		t.Fatal(err)
	}
	if rows != 3 || unanswered != 0 || accountZero != 3 {
		t.Fatalf("legacy rows = %d unanswered=%d account0=%d, want 3/0/3", rows, unanswered, accountZero)
	}
	var queuedStatus, cancelReason string
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, queuedOutbound).Scan(&queuedStatus, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if queuedStatus != "cancelled" || cancelReason != "legacy_approval" {
		t.Fatalf("legacy queued prompt = %q/%q, want cancelled/legacy_approval", queuedStatus, cancelReason)
	}
	var sentRows int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='sent'`, conversationID).Scan(&sentRows); err != nil || sentRows != 2 {
		t.Fatalf("historical sent rows after 012 = %d, %v", sentRows, err)
	}

	repo := postgres.NewConversationRepo(db)
	if got, err := repo.FindBySentPrompt(ctx, 4242, 4242, 77); err != nil || got != nil {
		t.Fatalf("legacy prompt bound a reply: %+v, %v", got, err)
	}

	// Unbound account zero rows are outside the unique predicates, so a later
	// stop or reconciliation insert cannot fail on historical data.
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,telegram_message_id)
		VALUES($1,$2,4242,'late legacy row','sent',77)`, uuid.New(), conversationID); err != nil {
		t.Fatalf("account-zero history collided: %v", err)
	}
	// Authenticated rows are uniquely bound, and one live exchange is enforced.
	boundID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,telegram_message_id,telegram_account_id)
		VALUES($1,$2,4242,'bound prompt','sent',77,9100)`, boundID, conversationID); err != nil {
		t.Fatalf("account-bound prompt insert: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,telegram_message_id,telegram_account_id)
		VALUES($1,$2,4242,'duplicate bound prompt','sent',77,9100)`, uuid.New(), conversationID); err == nil {
		t.Fatal("duplicate account-bound prompt id was accepted")
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,telegram_message_id,telegram_account_id)
		VALUES($1,$2,4242,'second active exchange','sent',78,9100)`, uuid.New(), conversationID); err == nil {
		t.Fatal("second unanswered exchange for one account and peer was accepted")
	}

	// Re-running the migration must be safe for restart idempotency.
	if _, err := db.Pool.Exec(ctx, string(body)); err != nil {
		t.Fatalf("re-apply 010: %v", err)
	}
	var claimsTable bool
	if err := db.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='conversation_claims')`).Scan(&claimsTable); err != nil || !claimsTable {
		t.Fatalf("conversation_claims missing: %v %v", claimsTable, err)
	}
}
