//go:build audit

package audit_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// currentClaimVersion returns the claim version the owner must explicitly
// present when reviewing evidence. Legacy helpers no longer review implicitly.
func currentClaimVersion(t *testing.T, db *postgres.DB, claimID uuid.UUID) int64 {
	t.Helper()
	var version int64
	if err := db.Pool.QueryRow(context.Background(),
		`SELECT version FROM seller_claims WHERE id=$1`, claimID).Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}
