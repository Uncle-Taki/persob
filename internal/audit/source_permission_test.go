//go:build audit

package audit_test

import (
	"context"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// Source use and contact are separate, explicit, expiring grants. A missing,
// revoked or expired row must fail closed, and contact cannot exist without a
// recorded basis.
func TestSourcePermissionsFailClosedAndExpire(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1004001,
		Title: "permission fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	perms := postgres.NewSourcePermissionRepo(db)
	allowed := func(purpose string) bool {
		t.Helper()
		ok, err := perms.Allows(ctx, source.ID, purpose)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if allowed("external_processing") || allowed("contact") {
		t.Fatal("missing permission was allowed")
	}
	if err := perms.Grant(ctx, source.ID, "external_processing", 30, "", buyerID, time.Now().Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if !allowed("external_processing") {
		t.Fatal("granted external processing was denied")
	}
	days, err := perms.Retention(ctx, source.ID, "external_processing")
	if err != nil || days != 30 {
		t.Fatalf("approved retention = %d, %v, want 30", days, err)
	}
	if allowed("contact") {
		t.Fatal("external processing grant implied contact permission")
	}
	if err := perms.Grant(ctx, source.ID, "contact", 30, "", buyerID, time.Now().Add(24*time.Hour)); err == nil {
		t.Fatal("contact grant without a basis was accepted")
	}
	if err := perms.Grant(ctx, source.ID, "contact", 30, "synthetic platform review", buyerID, time.Now().Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if !allowed("contact") {
		t.Fatal("granted contact was denied")
	}
	if err := perms.Revoke(ctx, source.ID, "contact"); err != nil {
		t.Fatal(err)
	}
	if allowed("contact") {
		t.Fatal("revoked contact permission was allowed")
	}
	if days, err = perms.Retention(ctx, source.ID, "contact"); err != nil || days != 0 {
		t.Fatalf("revoked contact retention = %d, %v, want zero", days, err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE source_permissions SET expires_at=NOW()-INTERVAL '1 minute' WHERE source_id=$1 AND purpose='external_processing'", source.ID); err != nil {
		t.Fatal(err)
	}
	if allowed("external_processing") {
		t.Fatal("expired permission was allowed")
	}
	if days, err = perms.Retention(ctx, source.ID, "external_processing"); err != nil || days != 0 {
		t.Fatalf("expired retention = %d, %v, want zero", days, err)
	}
	if _, err := perms.Allows(ctx, source.ID, "unspecified"); err == nil {
		t.Fatal("unspecified purpose was accepted")
	}
}
