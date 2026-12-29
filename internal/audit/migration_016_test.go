//go:build audit

package audit_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestMigration016UpgradesPriorCandidate simulates the schema ledger at 015,
// including an existing watermark, then verifies the current migrator adds the
// revision identity without losing committed status or timestamp.
func TestMigration016UpgradesPriorCandidate(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	workspaceID := uuid.New()
	revisionAt := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_message_revisions(
		source_message_id,workspace_id,revision_at,content_digest,status,review_reason,committed_at)
		VALUES('prior-candidate-message', $1, $2, 'digest-015', 'applied', '', $2)`, workspaceID, revisionAt); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `DELETE FROM schema_migrations WHERE name='migrations/016_raw_revision_identity.sql'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `ALTER TABLE source_message_revisions DROP COLUMN raw_revision_key`); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("upgrade from prior candidate failed: %v", err)
	}
	var gotAt time.Time
	var digest, key, status string
	if err := db.Pool.QueryRow(ctx, `SELECT revision_at,content_digest,raw_revision_key,status
		FROM source_message_revisions WHERE source_message_id='prior-candidate-message'`).
		Scan(&gotAt, &digest, &key, &status); err != nil {
		t.Fatal(err)
	}
	if !gotAt.Equal(revisionAt) || digest != "digest-015" || key != "" || status != "applied" {
		t.Fatalf("prior watermark changed during migration: at=%v digest=%q key=%q status=%q", gotAt, digest, key, status)
	}
	var applied int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations
		WHERE name='migrations/016_raw_revision_identity.sql'`).Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if applied != 1 {
		t.Fatalf("migration 016 ledger rows=%d, want 1", applied)
	}
}
