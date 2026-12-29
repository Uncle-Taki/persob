//go:build audit

package audit_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// Buyer constraints have three outcomes. Unknown must be persisted for review
// but never surface as a buyer match or an outreach draft; excluded rows stay
// out as well. The decision written by ingestion is the same assessment the
// draft path consumes.
func TestUnknownAndExcludedBuyerConstraintsNeverSurfaceAsMatches(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "Constraint sensor")
	o := offer(t, db, p, "constraint_1", 100, domain.CurrencyToman)
	// The listing does not state a quantity. Change it in place to model the
	// source edit without inventing a conflicting same-second revision.
	o.Quantity = 0
	if _, err := db.Pool.Exec(ctx, "UPDATE offers SET quantity=0 WHERE id=$1", o.ID); err != nil {
		t.Fatal(err)
	}
	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1003001,
		Title: "constraint fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE users SET role='buyer',active=true WHERE id=$1", buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", source.ID, buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE offers SET source_id=$1 WHERE id=$2", source.ID, o.ID); err != nil {
		t.Fatal(err)
	}
	minimum := 2
	interest := &domain.Interest{UserID: buyerID, ProductID: p.ID, BuyEnabled: true, MinQuantity: &minimum}
	interests := postgres.NewInterestRepo(db)
	if err := interests.Create(ctx, interest); err != nil {
		t.Fatal(err)
	}
	loaded, err := interests.FindAssignedInterestsByProductID(ctx, p.ID, source.ID)
	if err != nil || len(loaded) != 1 {
		t.Fatalf("assigned interests = %d, %v", len(loaded), err)
	}
	assessment := policy.EvaluateInterest(loaded[0], o)
	if assessment.Decision != policy.DecisionUnknown {
		t.Fatalf("decision = %q, want unknown", assessment.Decision)
	}
	matches := postgres.NewMatchResultRepo(db)
	persist := func(decision policy.MatchDecision, reason string) {
		t.Helper()
		if err := matches.Create(ctx, &domain.OfferMatchResult{
			OfferID: o.ID, InterestID: &loaded[0].ID, UserID: buyerID, ProductID: p.ID,
			Decision: string(decision), DecisionReason: reason,
		}); err != nil {
			t.Fatal(err)
		}
	}
	persist(assessment.Decision, assessment.Reason)
	if rows, err := matches.ListByUserID(ctx, buyerID, 10, 0); err != nil || len(rows) != 0 {
		t.Fatalf("unknown decision surfaced: %d, %v", len(rows), err)
	}

	o.Quantity = 1
	assessment = policy.EvaluateInterest(loaded[0], o)
	if assessment.Decision != policy.DecisionExcluded {
		t.Fatalf("decision = %q, want excluded", assessment.Decision)
	}
	persist(assessment.Decision, assessment.Reason)
	if rows, err := matches.ListByUserID(ctx, buyerID, 10, 0); err != nil || len(rows) != 0 {
		t.Fatalf("excluded decision surfaced: %d, %v", len(rows), err)
	}

	o.Quantity = 3
	if _, err := db.Pool.Exec(ctx, "UPDATE offers SET quantity=3 WHERE id=$1", o.ID); err != nil {
		t.Fatal(err)
	}
	assessment = policy.EvaluateInterest(loaded[0], o)
	if assessment.Decision != policy.DecisionEligible {
		t.Fatalf("decision = %q, want eligible", assessment.Decision)
	}
	persist(assessment.Decision, assessment.Reason)
	rows, err := matches.ListByUserID(ctx, buyerID, 10, 0)
	if err != nil || len(rows) != 1 {
		t.Fatalf("eligible decision missing: %d, %v", len(rows), err)
	}
	if rows[0].Decision != string(policy.DecisionEligible) || rows[0].DecisionReason != assessment.Reason {
		t.Fatalf("stored decision = %q/%q, want %q/%q", rows[0].Decision, rows[0].DecisionReason, policy.DecisionEligible, assessment.Reason)
	}
}

// TestRepricedListingCannotSurfaceThroughAnOldEligibleMatch proves match reads
// re-evaluate the live requirement. The stale row must not consume a page slot
// and expose a listing the buyer can no longer act on.
func TestRepricedListingCannotSurfaceThroughAnOldEligibleMatch(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "Reprice sensor")
	old := offer(t, db, p, "reprice_old", 100, domain.CurrencyToman)
	newer := offer(t, db, p, "reprice_new", 200, domain.CurrencyToman)
	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1003002,
		Title: "reprice fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='buyer',active=true WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, source.ID, buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET source_id=$1 WHERE id=ANY($2::uuid[])`, source.ID, []uuid.UUID{old.ID, newer.ID}); err != nil {
		t.Fatal(err)
	}
	capAmount := int64(150)
	interest := &domain.Interest{UserID: buyerID, ProductID: p.ID, BuyEnabled: true, MaxPriceAmount: &capAmount}
	if err := postgres.NewInterestRepo(db).Create(ctx, interest); err != nil {
		t.Fatal(err)
	}
	matches := postgres.NewMatchResultRepo(db)
	for i, o := range []*domain.Offer{old, newer} {
		if err := matches.Create(ctx, &domain.OfferMatchResult{
			OfferID: o.ID, InterestID: &interest.ID, UserID: buyerID, ProductID: p.ID,
			MatchScore: float64(i + 1), Decision: string(policy.DecisionEligible),
		}); err != nil {
			t.Fatal(err)
		}
		// Ensure the newer, now-stale row sorts first.
		if _, err := db.Pool.Exec(ctx, `UPDATE offer_match_results SET created_at=NOW()+($2 * INTERVAL '1 second') WHERE offer_id=$1`, o.ID, i+1); err != nil {
			t.Fatal(err)
		}
	}
	// The stored rows were eligible when written. The live cap now excludes the
	// newer listing, so the first page must still contain the older match.
	rows, err := matches.ListByUserID(ctx, buyerID, 1, 0)
	if err != nil || len(rows) != 1 || rows[0].OfferID != old.ID {
		t.Fatalf("stale match consumed the page: rows=%+v err=%v", rows, err)
	}
	// An edit that leaves the cap satisfied but changes a typed requirement is
	// also evaluated live.
	required := []byte(`{"condition":"used_good"}`)
	if _, err := db.Pool.Exec(ctx, `UPDATE interests SET required_attributes=$2::jsonb WHERE id=$1`, interest.ID, required); err != nil {
		t.Fatal(err)
	}
	if rows, err := matches.ListByUserID(ctx, buyerID, 10, 0); err != nil || len(rows) != 0 {
		t.Fatalf("unchanged condition surfaced against edited requirement: %d %v", len(rows), err)
	}
	// A pending update gap suspends listing reads until reconciliation.
	if _, err := db.Pool.Exec(ctx, `UPDATE interests SET required_attributes='{}'::jsonb WHERE id=$1`, interest.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET reconciliation_required_at=NOW() WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	if rows, err := matches.ListByUserID(ctx, buyerID, 10, 0); err != nil || len(rows) != 0 {
		t.Fatalf("unreconciled source surfaced stale matches: %d %v", len(rows), err)
	}
}
