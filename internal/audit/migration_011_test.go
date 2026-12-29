//go:build audit

package audit_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/gotd/td/telegram/updates"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// TestMigration011AdoptsExistingStateWithoutLoss rehearses the supported
// 010 -> 011 upgrade over realistic legacy rows. The update-position tables and
// reconciliation fence are additive: existing sources, conversations and
// outbound rows remain readable and untouched, and the new state storage works
// against the upgraded schema.
func TestMigration011AdoptsExistingStateWithoutLoss(t *testing.T) {
	ctx := context.Background()
	db := database(t, false)
	dir := filepath.Join("..", "storage", "postgres", "migrations")
	through010 := []string{
		"001_initial_schema.sql", "002_telegram_sources_and_marketplace.sql",
		"003_reliable_pipeline.sql", "004_identity.sql", "005_shared_sources.sql",
		"006_healthcare_catalog.sql", "007_offer_price_basis.sql", "008_source_crawls.sql",
		"009_history_continuation.sql", "010_reply_and_dispatch_binding.sql",
	}
	// Seed the ledger exactly as a released 010 deployment would have it, so
	// db.Migrate exercises only the 010 -> 011 step instead of replaying
	// non-idempotent historical DDL.
	if _, err := db.Pool.Exec(ctx, `CREATE TABLE schema_migrations (name TEXT PRIMARY KEY, checksum TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		t.Fatal(err)
	}
	for _, name := range through010 {
		body, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Pool.Exec(ctx, string(body)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
		sum := fmt.Sprintf("%x", sha256.Sum256(body))
		if _, err := db.Pool.Exec(ctx, `INSERT INTO schema_migrations(name,checksum) VALUES($1,$2)`, "migrations/"+name, sum); err != nil {
			t.Fatal(err)
		}
	}
	userID, productID, sourceID, offerID, conversationID, outboundID := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	const channelID, peerID = int64(9001), int64(-1000000000000) - 9001
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'legacy_state','buyer',true)`, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO products(id,name,normalized_name,brand,model,category)
		VALUES($1,'Legacy state sensor','legacy state sensor','A','M','test')`, productID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO telegram_sources(id,owner_id,telegram_peer_id,title,source_type,detected_type,capabilities,is_active,ingestion_status)
		VALUES($1,$2,$3,'legacy source','supergroup','supergroup','{"can_read_history":true}',true,'active')`, sourceID, userID, peerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO offers(id,product_id,source_id,seller_id,source_message_id,listing_status)
		VALUES($1,$2,$3,4242,'legacy_state_1','active')`, offerID, productID, sourceID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO conversations(id,owner_id,offer_id,product_id,seller_id,state)
		VALUES($1,$2,$3,$4,4242,'AWAITING_APPROVAL')`, conversationID, userID, offerID, productID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status)
		VALUES($1,$2,4242,'legacy queued prompt','queued')`, outboundID, conversationID); err != nil {
		t.Fatal(err)
	}

	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("upgrade through 011: %v", err)
	}
	var sourceCount, conversationCount, outboundCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM telegram_sources WHERE id=$1`, sourceID).Scan(&sourceCount); err != nil || sourceCount != 1 {
		t.Fatalf("legacy source lost: %d %v", sourceCount, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversations WHERE id=$1`, conversationID).Scan(&conversationCount); err != nil || conversationCount != 1 {
		t.Fatalf("legacy conversation lost: %d %v", conversationCount, err)
	}
	// Migration 020 later fences unbound legacy queued work because it cannot
	// prove exact owner authorization. The row stays as evidence, cancelled.
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE id=$1 AND status='cancelled'
		AND cancel_reason='approval_binding_migrated'`, outboundID).Scan(&outboundCount); err != nil || outboundCount != 1 {
		t.Fatalf("legacy outbound migration fence: %d %v", outboundCount, err)
	}
	var fenced *string
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at::text FROM telegram_sources WHERE id=$1`, sourceID).Scan(&fenced); err != nil || fenced != nil {
		t.Fatalf("legacy source was unexpectedly fenced: %v %v", fenced, err)
	}

	states := postgres.NewUpdateStateRepo(db)
	if err := states.SetState(ctx, 7001, updates.State{Pts: 10, Qts: 2, Date: 3, Seq: 4}); err != nil {
		t.Fatalf("write migrated update state: %v", err)
	}
	if err := states.SetChannelPts(ctx, 7001, channelID, 99); err != nil {
		t.Fatalf("write migrated channel state: %v", err)
	}
	state, found, err := states.GetState(ctx, 7001)
	if err != nil || !found || state.Pts != 10 || state.Qts != 2 || state.Date != 3 || state.Seq != 4 {
		t.Fatalf("migrated update state = %+v found=%v %v", state, found, err)
	}
	if pts, found, err := states.GetChannelPts(ctx, 7001, channelID); err != nil || !found || pts != 99 {
		t.Fatalf("migrated channel pts = %d found=%v %v", pts, found, err)
	}

	// The reconciliation fence and idempotent crawl enqueue work against a
	// source that predates migration 011.
	if err := postgres.NewTelegramSourceRepo(db).MarkUpdateGap(ctx, channelID); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at::text FROM telegram_sources WHERE id=$1`, sourceID).Scan(&fenced); err != nil || fenced == nil {
		t.Fatalf("gap did not fence migrated source: %v %v", fenced, err)
	}
	var crawls int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_crawls WHERE source_id=$1 AND status NOT IN ('completed','failed','cancelled')`, sourceID).Scan(&crawls); err != nil || crawls != 1 {
		t.Fatalf("migrated source reconciliation jobs = %d %v", crawls, err)
	}
}
