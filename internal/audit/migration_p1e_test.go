//go:build audit

package audit_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestMigration018Through025UpgradePreservesRepresentativeState applies the
// released 017 schema, seeds state that predates 018-025, then runs the real
// migrator to verify additive columns, backfills, draft release and data
// preservation through the final migration.
func TestMigration018Through025UpgradePreservesRepresentativeState(t *testing.T) {
	ctx := context.Background()
	db := database(t, false)
	dir := filepath.Join("..", "storage", "postgres", "migrations")
	through017 := []string{
		"001_initial_schema.sql", "002_telegram_sources_and_marketplace.sql",
		"003_reliable_pipeline.sql", "004_identity.sql", "005_shared_sources.sql",
		"006_healthcare_catalog.sql", "007_offer_price_basis.sql", "008_source_crawls.sql",
		"009_history_continuation.sql", "010_reply_and_dispatch_binding.sql",
		"011_update_state.sql", "012_approval_account_binding.sql",
		"013_private_data_retention.sql", "014_listing_revision_fence.sql",
		"015_buyer_workflow.sql", "016_raw_revision_identity.sql",
		"017_reconciliation_generation.sql",
	}
	if _, err := db.Pool.Exec(ctx, `CREATE TABLE schema_migrations (name TEXT PRIMARY KEY, checksum TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		t.Fatal(err)
	}
	for _, name := range through017 {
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

	userID, productID, sourceID, offerID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	terminalID, invalidatedID, liveID := uuid.New(), uuid.New(), uuid.New()
	crawlID, requirementID, claimID, quoteID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	approvalID, outboundID := uuid.New(), uuid.New()
	const channelID, peerID = int64(9101), int64(-1000000000000) - 9101
	revisionAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'legacy_p1e','buyer',true)`, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO products(id,name,normalized_name,brand,model,category)
		VALUES($1,'Legacy P1E sensor','legacy p1e sensor','A','M','test')`, productID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO telegram_sources(id,owner_id,telegram_peer_id,title,source_type,detected_type,capabilities,is_active,ingestion_status)
		VALUES($1,$2,$3,'legacy p1e source','supergroup','supergroup','{"can_read_history":true}',true,'active')`, sourceID, userID, peerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_crawls(id,workspace_id,source_id,requested_by,start_at,end_at,status)
		VALUES($1,'00000000-0000-4000-8000-000000000001',$2,$3,$4::timestamptz,$4::timestamptz + interval '1 day','completed')`, crawlID, sourceID, userID, revisionAt); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO offers(id,product_id,source_id,seller_id,source_message_id,listing_status,source_revision_at,price_amount,price_currency)
		VALUES($1,$2,$3,4242,'legacy_p1e_1','active',$4,50000000,'IRR_TOMAN')`, offerID, productID, sourceID, revisionAt); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		id, state, draft, invalidated string
	}{
		{terminalID.String(), "COMPLETED", "legacy-terminal-draft", ""},
		{invalidatedID.String(), "AWAITING_APPROVAL", "legacy-invalidated-draft", revisionAt.Add(time.Hour).Format(time.RFC3339)},
		{liveID.String(), "AWAITING_APPROVAL", "legacy-live-draft", ""},
	} {
		var invalidated any
		if row.invalidated != "" {
			invalidated = row.invalidated
		}
		if _, err := db.Pool.Exec(ctx, `INSERT INTO conversations(id,owner_id,offer_id,product_id,seller_id,state,draft_key,invalidated_at)
			VALUES($1,$2,$3,$4,4242,$5,$6,$7)`, row.id, userID, offerID, productID, row.state, row.draft, invalidated); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO owner_requirements(id,owner_id,status,current_version,confirmed_version)
		VALUES($1,$2,'confirmed',1,1)`, requirementID, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO owner_requirement_versions(requirement_id,version,raw_text,digest,status,confirmed_at)
		VALUES($1,1,'legacy requirement','digest-018','confirmed',$2)`, requirementID, revisionAt); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO seller_claims(id,conversation_id,owner_id,offer_id,seller_id,source_message_id,field,value_text,provenance)
		VALUES($1,$2,$3,$4,4242,'claim-old','availability','in stock','seller_message')`, claimID, liveID, userID, offerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO seller_quotes(id,conversation_id,owner_id,seller_id,version,direction,price_amount,price_currency)
		VALUES($1,$2,$3,4242,1,'seller',51000000,'IRR_TOMAN')`, quoteID, liveID, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO action_approvals(id,owner_id,action_type,conversation_id,action_digest,status,expires_at)
		VALUES($1,$2,'contact',$3,'legacy-digest','pending',$4)`, approvalID, userID, liveID, revisionAt.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status)
		VALUES($1,$2,4242,'legacy queued P1E prompt','queued')`, outboundID, liveID); err != nil {
		t.Fatal(err)
	}

	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("upgrade 017 -> 025 failed: %v", err)
	}

	var applied int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations WHERE name = ANY($1)`, []string{
		"migrations/018_linked_discussion_history.sql", "migrations/019_source_crawl_observations.sql",
		"migrations/020_p1c_delivery_approval_binding.sql", "migrations/021_p1d_evidence_review_state.sql",
		"migrations/022_p1d_quote_scope.sql", "migrations/023_p1d_requirement_basis.sql",
		"migrations/024_p1d_release_terminal_draft_key.sql", "migrations/025_p1d_release_invalidated_draft_key.sql",
	}).Scan(&applied); err != nil || applied != 8 {
		t.Fatalf("migrations 018-025 applied=%d err=%v", applied, err)
	}
	var linkedAccessHash int64
	var linkedOffset int
	var parentComplete, linkedComplete bool
	if err := db.Pool.QueryRow(ctx, `SELECT linked_discussion_access_hash FROM telegram_sources WHERE id=$1`, sourceID).Scan(&linkedAccessHash); err != nil || linkedAccessHash != 0 {
		t.Fatalf("source column migration: %d %v", linkedAccessHash, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT linked_offset_id,parent_complete,linked_complete FROM source_crawls WHERE id=$1`, crawlID).Scan(&linkedOffset, &parentComplete, &linkedComplete); err != nil || linkedOffset != 0 || parentComplete || linkedComplete {
		t.Fatalf("crawl column migration: %d %v %v %v", linkedOffset, parentComplete, linkedComplete, err)
	}
	var crawlCount int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM source_crawl_observations`).Scan(&crawlCount); err != nil {
		t.Fatal(err)
	}
	var terminalDraft, invalidatedDraft, liveDraft *string
	if err := db.Pool.QueryRow(ctx, `SELECT draft_key FROM conversations WHERE id=$1`, terminalID).Scan(&terminalDraft); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT draft_key FROM conversations WHERE id=$1`, invalidatedID).Scan(&invalidatedDraft); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT draft_key FROM conversations WHERE id=$1`, liveID).Scan(&liveDraft); err != nil {
		t.Fatal(err)
	}
	if terminalDraft != nil || invalidatedDraft != nil || liveDraft == nil || *liveDraft != "legacy-live-draft" {
		t.Fatalf("draft_key migration terminal=%v invalidated=%v live=%v", terminalDraft, invalidatedDraft, liveDraft)
	}
	var claimRevision time.Time
	var claimVersion int64
	var claimUpdated *time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT listing_revision,version,updated_at FROM seller_claims WHERE id=$1`, claimID).Scan(&claimRevision, &claimVersion, &claimUpdated); err != nil || !claimRevision.Equal(revisionAt) || claimVersion != 1 || claimUpdated == nil {
		t.Fatalf("seller claim migration: revision=%v version=%d updated=%v err=%v", claimRevision, claimVersion, claimUpdated, err)
	}
	var quoteAmount int64
	var quoteCurrency, quoteUnit string
	var quoteProduct, quoteRevision, quoteExpires *string
	if err := db.Pool.QueryRow(ctx, `SELECT price_amount,price_currency,product_id::text,listing_revision::text,expires_at::text,unit FROM seller_quotes WHERE id=$1`, quoteID).Scan(&quoteAmount, &quoteCurrency, &quoteProduct, &quoteRevision, &quoteExpires, &quoteUnit); err != nil ||
		quoteAmount != 51000000 || quoteCurrency != "IRR_TOMAN" || quoteProduct != nil || quoteRevision != nil || quoteExpires != nil || quoteUnit != "" {
		t.Fatalf("seller quote migration: amount=%d currency=%q product=%v revision=%v expires=%v unit=%q err=%v", quoteAmount, quoteCurrency, quoteProduct, quoteRevision, quoteExpires, quoteUnit, err)
	}
	var rawText, digest, priceBasis string
	if err := db.Pool.QueryRow(ctx, `SELECT raw_text,digest,price_basis FROM owner_requirement_versions WHERE requirement_id=$1 AND version=1`, requirementID).Scan(&rawText, &digest, &priceBasis); err != nil || rawText != "legacy requirement" || digest != "digest-018" || priceBasis != "" {
		t.Fatalf("requirement migration: raw=%q digest=%q basis=%q err=%v", rawText, digest, priceBasis, err)
	}
	var approvalStatus string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, approvalID).Scan(&approvalStatus); err != nil || approvalStatus != "revoked" {
		t.Fatalf("legacy approval fence: status=%q err=%v", approvalStatus, err)
	}
	var outboundStatus, cancelReason, text string
	if err := db.Pool.QueryRow(ctx, `SELECT status,cancel_reason,text FROM outbound_messages WHERE id=$1`, outboundID).Scan(&outboundStatus, &cancelReason, &text); err != nil || outboundStatus != "cancelled" || cancelReason != "approval_binding_migrated" || text != "legacy queued P1E prompt" {
		t.Fatalf("legacy outbound fence: status=%q reason=%q text=%q err=%v", outboundStatus, cancelReason, text, err)
	}
}
