//go:build audit

package audit_test

import (
	"context"
	"testing"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// Buyer offer reads must follow the same live grant as conversation access.
// Revoking the assignment, deactivating the account, or disabling/pausing the
// source removes both list and direct-ID visibility; administrators retain
// workspace-wide archive visibility.
func TestBuyerOfferVisibilityRequiresLiveAccountAndSource(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "Visibility fixture sensor")
	o := offer(t, db, p, "-1003_visibility", 100, domain.CurrencyToman)
	source := &domain.TelegramSource{
		OwnerID: buyerID, TelegramPeerID: -1001003,
		Title: "visibility fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive,
	}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		query string
		args  []any
	}{
		{"UPDATE users SET role='buyer', active=true WHERE id=$1", []any{buyerID}},
		{"INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", []any{source.ID, buyerID}},
		{"UPDATE offers SET source_id=$1 WHERE id=$2", []any{source.ID, o.ID}},
	} {
		if _, err := db.Pool.Exec(ctx, step.query, step.args...); err != nil {
			t.Fatal(err)
		}
	}
	repo := postgres.NewOfferRepo(db)
	visible := func() (bool, bool) {
		t.Helper()
		list, _, err := repo.List(ctx, postgres.OfferFilter{AssignedUserID: &buyerID})
		if err != nil {
			t.Fatal(err)
		}
		listed := false
		for _, candidate := range list {
			if candidate.ID == o.ID {
				listed = true
			}
		}
		detail, err := repo.GetByIDForUser(ctx, o.ID, buyerID)
		if err != nil {
			t.Fatal(err)
		}
		return listed, detail != nil
	}
	requireVisibility := func(wantListed, wantDetail bool, state string) {
		t.Helper()
		listed, detail := visible()
		if listed != wantListed || detail != wantDetail {
			t.Fatalf("%s: listed=%v detail=%v, want %v/%v", state, listed, detail, wantListed, wantDetail)
		}
	}

	requireVisibility(true, true, "live grant")

	if _, err := db.Pool.Exec(ctx, `UPDATE users SET active=false WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}
	requireVisibility(false, false, "deactivated account")

	if _, err := db.Pool.Exec(ctx, `UPDATE users SET active=true WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}
	requireVisibility(true, true, "reactivated account")

	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='admin' WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}
	requireVisibility(false, false, "non-buyer role")
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='buyer' WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET is_active=false WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	requireVisibility(false, false, "disabled source")

	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET is_active=true,ingestion_status='paused' WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	requireVisibility(false, false, "paused source")

	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET ingestion_status='active' WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	requireVisibility(true, true, "restored source")

	if _, err := db.Pool.Exec(ctx, `DELETE FROM source_assignments WHERE source_id=$1 AND buyer_id=$2`, source.ID, buyerID); err != nil {
		t.Fatal(err)
	}
	requireVisibility(false, false, "revoked assignment")

	// Workspace reads are the administrator path and keep archive visibility.
	workspace := source.WorkspaceID
	list, total, err := repo.List(ctx, postgres.OfferFilter{WorkspaceID: &workspace})
	if err != nil || total != 1 || len(list) != 1 {
		t.Fatalf("administrator workspace read = %d/%d %v", total, len(list), err)
	}
}
