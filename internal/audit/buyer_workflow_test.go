//go:build audit

package audit_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/api/handlers"
	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func activeBuyer(t *testing.T, db *postgres.DB, id uuid.UUID, username string) {
	t.Helper()
	if _, err := db.Pool.Exec(context.Background(),
		`INSERT INTO users(id,username,role,active) VALUES($1,$2,'buyer',true)
		 ON CONFLICT(id) DO UPDATE SET role='buyer',active=true`, id, username); err != nil {
		t.Fatal(err)
	}
}

func buyerSource(t *testing.T, db *postgres.DB, owner uuid.UUID, peer int64, title string) *domain.TelegramSource {
	t.Helper()
	ctx := context.Background()
	s := &domain.TelegramSource{OwnerID: owner, TelegramPeerID: peer, Title: title,
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: true, IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, s.ID, owner); err != nil {
		t.Fatal(err)
	}
	return s
}

func listing(t *testing.T, db *postgres.DB, p *domain.Product, sourceID uuid.UUID, key string,
	seller int64, amount *int64, currency domain.Currency, basis string, pack *int, quantity int,
	status domain.ListingStatus) *domain.Offer {
	t.Helper()
	o := &domain.Offer{ProductID: &p.ID, SourceID: &sourceID, SourceMessageID: "buyer_" + key,
		SourceItemKey: key, SourceRevisionAt: time.Now().UTC().Add(-time.Hour), SellerID: seller,
		Brand: "Apple", Model: p.Name, Condition: domain.ConditionNew, Quantity: quantity,
		PriceAmount: amount, PriceCurrency: currency, PriceBasis: basis, PackSize: pack,
		PriceConfidence: 0.9, ExtractionConfidence: 0.9, SellerCity: "تهران", ListingStatus: status}
	if err := postgres.NewOfferRepo(db).Create(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	return o
}

func price(v int64) *int64 { return &v }
func size(v int) *int      { return &v }

func buyerConversation(t *testing.T, db *postgres.DB, owner uuid.UUID, o *domain.Offer,
	seller int64, state domain.ConversationState) *domain.Conversation {
	t.Helper()
	c := &domain.Conversation{ID: uuid.New(), OwnerID: &owner, OfferID: &o.ID, ProductID: o.ProductID,
		SellerID: seller, State: state, DraftKey: owner.String() + ":" + o.ID.String(),
		OriginKey: owner.String() + ":" + o.ID.String() + ":fixture"}
	if err := postgres.NewConversationRepo(db).Create(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	return c
}

func confirmedRequirement(t *testing.T, db *postgres.DB, owner uuid.UUID, text string,
	products []domain.Product) (*domain.OwnerRequirement, *buyerworkflow.Preview) {
	t.Helper()
	ctx := context.Background()
	preview := buyerworkflow.ParseRequest(text, products,
		time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	if !preview.Ready() {
		t.Fatalf("fixture request is not ready: %+v", preview.Clarifications)
	}
	repo := postgres.NewOwnerRequestRepo(db)
	req, err := repo.CreateVersion(ctx, owner, preview)
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := repo.Confirm(ctx, owner, req.ID, req.CurrentVersion, req.Current.Digest)
	if err != nil {
		t.Fatal(err)
	}
	return confirmed, preview
}

// B18: preview is deterministic and non-activating, edits are immutable
// versions, confirmation of ambiguous or stale versions fails, and another
// buyer cannot read or confirm the requirement.
func TestOwnerRequirementPreviewVersioningAndActivation(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "b18_owner")
	p1 := product(t, db, "آیفون ۱۵ پرو")
	p2 := product(t, db, "سامسونگ گلکسی اس ۲۴")
	products := []domain.Product{*p1, *p2}
	repo := postgres.NewOwnerRequestRepo(db)

	preview := buyerworkflow.ParseRequest(
		"خرید ۲ عدد آیفون ۱۵ پرو تا ۹۸۰۰۰۰۰۰ تومان تهران تا ۳ روز", products,
		time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	if preview.ProductID == nil || *preview.ProductID != p1.ID || preview.Quantity == nil || *preview.Quantity != 2 ||
		preview.Unit != "unit" || preview.Location != "تهران" || preview.MaxPriceAmount == nil ||
		*preview.MaxPriceAmount != 98_000_000 || preview.MaxPriceCurrency != domain.CurrencyToman ||
		preview.Deadline == nil || preview.Deadline.Format("2006-01-02") != "2026-12-20" {
		t.Fatalf("unexpected deterministic preview: %+v", preview)
	}
	req, err := repo.CreateVersion(ctx, buyerID, preview)
	if err != nil {
		t.Fatal(err)
	}
	if req.Status != domain.RequirementStatusDraft || req.CurrentVersion != 1 || req.ConfirmedVersion != nil {
		t.Fatalf("new request is not an unconfirmed draft: %+v", req)
	}
	var interests int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM interests WHERE user_id=$1`, buyerID).Scan(&interests); err != nil || interests != 0 {
		t.Fatalf("creating a preview activated %d interests, err=%v", interests, err)
	}

	// An edit that names two catalog products stays a draft and cannot be
	// confirmed until the owner chooses exactly one product.
	ambiguous := buyerworkflow.ParseRequest(
		"خرید آیفون ۱۵ پرو و سامسونگ گلکسی اس ۲۴ ۲ عدد تهران", products,
		time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	req2, err := repo.AddVersion(ctx, buyerID, req.ID, ambiguous)
	if err != nil {
		t.Fatal(err)
	}
	if req2.CurrentVersion != 2 || req2.Current.ProductID != nil || len(req2.Current.ProductCandidates) != 2 {
		t.Fatalf("ambiguous edit was not retained as an explicit draft: %+v", req2.Current)
	}
	_, err = repo.Confirm(ctx, buyerID, req.ID, 2, req2.Current.Digest)
	var incomplete *postgres.IncompleteRequirementError
	if !errors.As(err, &incomplete) || len(incomplete.Clarifications) == 0 {
		t.Fatalf("ambiguous confirmation = %v, want structured clarifications", err)
	}

	other := uuid.New()
	activeBuyer(t, db, other, "b18_other")
	if _, err = repo.Get(ctx, other, req.ID); !errors.Is(err, postgres.ErrRequirementNotFound) {
		t.Fatalf("other buyer read requirement: %v", err)
	}
	if _, err = repo.Confirm(ctx, other, req.ID, 2, req2.Current.Digest); !errors.Is(err, postgres.ErrRequirementNotFound) {
		t.Fatalf("other buyer confirmed requirement: %v", err)
	}

	// A corrected revision activates exactly one interest.
	fixed := buyerworkflow.ParseRequest(
		"خرید ۲ عدد آیفون ۱۵ پرو تهران", products,
		time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	req3, err := repo.AddVersion(ctx, buyerID, req.ID, fixed)
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := repo.Confirm(ctx, buyerID, req.ID, 3, req3.Current.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if confirmed.ConfirmedVersion == nil || *confirmed.ConfirmedVersion != 3 ||
		confirmed.Current.ActivatedInterestID == nil || confirmed.Current.ActivatedInterestVersion == nil {
		t.Fatalf("confirmation did not activate an interest: %+v", confirmed)
	}
	var interestVersion int64
	if err = db.Pool.QueryRow(ctx, `SELECT version FROM interests WHERE user_id=$1 AND product_id=$2`,
		buyerID, p1.ID).Scan(&interestVersion); err != nil {
		t.Fatal(err)
	}
	again, err := repo.Confirm(ctx, buyerID, req.ID, 3, req3.Current.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if again.CurrentVersion != 3 {
		t.Fatalf("duplicate confirmation changed version: %+v", again)
	}
	var afterDuplicate int64
	if err = db.Pool.QueryRow(ctx, `SELECT version FROM interests WHERE user_id=$1 AND product_id=$2`,
		buyerID, p1.ID).Scan(&afterDuplicate); err != nil || afterDuplicate != interestVersion {
		t.Fatalf("duplicate confirmation bumped interest version %d -> %d, err=%v", interestVersion, afterDuplicate, err)
	}
	if _, err = repo.Confirm(ctx, buyerID, req.ID, 2, req2.Current.Digest); err == nil {
		t.Fatal("stale version 2 was accepted after version 3 became current")
	}

	// A new confirmed version supersedes the old one; the prior version remains
	// historical and cannot remain the confirmed authority.
	edited := buyerworkflow.ParseRequest(
		"خرید ۵ عدد سامسونگ گلکسی اس ۲۴ تهران", products,
		time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	req4, err := repo.AddVersion(ctx, buyerID, req.ID, edited)
	if err != nil {
		t.Fatal(err)
	}
	confirmed4, err := repo.Confirm(ctx, buyerID, req.ID, 4, req4.Current.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if confirmed4.ConfirmedVersion == nil || *confirmed4.ConfirmedVersion != 4 {
		t.Fatalf("confirmation did not advance: %+v", confirmed4)
	}
	var confirmedRows, oldStatus int
	var oneConfirmed int
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM owner_requirement_versions
		WHERE requirement_id=$1 AND status='confirmed'`, req.ID).Scan(&oneConfirmed); err != nil || oneConfirmed != 1 {
		t.Fatalf("confirmed versions=%d err=%v, want exactly one", oneConfirmed, err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM owner_requirement_versions
		WHERE requirement_id=$1`, req.ID).Scan(&confirmedRows); err != nil || confirmedRows != 4 {
		t.Fatalf("version history=%d err=%v, want 4 immutable versions", confirmedRows, err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM owner_requirement_versions
		WHERE requirement_id=$1 AND version=3 AND status='superseded'`, req.ID).Scan(&oldStatus); err != nil || oldStatus != 1 {
		t.Fatalf("prior confirmed version was not superseded: %d %v", oldStatus, err)
	}
}

// B19: the shortlist is deterministic, version-bound, keeps incompatible
// price cohorts separate, excludes expired/unavailable listings, and persists a
// historical run plus an inbox notification per build.
func TestShortlistDeterminismCohortsAndVersionBinding(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "b19_owner")
	p := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, buyerID, -1001919, "b19 source")
	offers := []*domain.Offer{
		listing(t, db, p, source.ID, "b19_a", 201, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b19_b", 202, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b19_c", 203, price(120), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b19_d", 204, price(1200), domain.CurrencyRial, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b19_e", 205, price(300), domain.CurrencyToman, "pack", size(2), 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b19_f", 206, price(80), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET listing_status='expired' WHERE id=$1`, offers[5].ID); err != nil {
		t.Fatal(err)
	}
	req, preview := confirmedRequirement(t, db, buyerID, "خرید ۲ عدد آیفون ۱۵ پرو تهران", []domain.Product{*p})
	if req.ConfirmedVersion == nil || *req.ConfirmedVersion != 1 {
		t.Fatalf("requirement fixture not confirmed: %+v", req)
	}
	if preview.Quantity == nil || *preview.Quantity != 2 {
		t.Fatalf("fixture quantity: %+v", preview)
	}

	repo := postgres.NewShortlistRepo(db)
	first, err := repo.Build(ctx, buyerID, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if first.Abstained {
		t.Fatalf("shortlist abstained: %s", first.Reason)
	}
	if first.RequirementVersion != 1 || first.CohortKey != "IRR_TOMAN|unit|0" {
		t.Fatalf("run binding = version %d cohort %q", first.RequirementVersion, first.CohortKey)
	}
	if len(first.Items) != 3 {
		t.Fatalf("items=%d, want the three comparable active Toman unit offers: %+v", len(first.Items), first.Items)
	}
	seen := map[uuid.UUID]bool{}
	for _, item := range first.Items {
		seen[item.OfferID] = true
		if item.OfferID == offers[3].ID || item.OfferID == offers[4].ID || item.OfferID == offers[5].ID {
			t.Fatalf("incompatible or expired offer entered the selected cohort: %+v", item)
		}
	}
	if !seen[offers[0].ID] || !seen[offers[1].ID] || !seen[offers[2].ID] {
		t.Fatalf("comparable offers missing: %+v", first.Items)
	}
	if first.Items[0].Rank != 1 || first.Items[1].Rank != 1 || !first.Items[0].Tied || !first.Items[1].Tied {
		t.Fatalf("tied lowest price was not represented honestly: %+v", first.Items[:2])
	}
	if !strings.Contains(first.Uncertainty, "tied") || len(first.Alternatives) != 3 {
		t.Fatalf("uncertainty/alternatives = %q %+v", first.Uncertainty, first.Alternatives)
	}
	for _, alt := range first.Alternatives {
		if alt.Key == "IRR_RIAL|unit|0" || alt.Key == "IRR_TOMAN|pack|2" {
			continue
		}
		if alt.SampleSize != 3 {
			t.Fatalf("unexpected alternative cohort: %+v", alt)
		}
	}

	second, err := repo.Build(ctx, buyerID, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Items) != len(first.Items) {
		t.Fatalf("non-deterministic item count %d vs %d", len(first.Items), len(second.Items))
	}
	for i := range first.Items {
		if first.Items[i].OfferID != second.Items[i].OfferID || first.Items[i].Rank != second.Items[i].Rank {
			t.Fatalf("non-deterministic order at %d: %+v vs %+v", i, first.Items[i], second.Items[i])
		}
	}
	var runs, inbox int
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM shortlist_runs WHERE requirement_id=$1`, req.ID).Scan(&runs); err != nil || runs != 2 {
		t.Fatalf("shortlist history=%d err=%v", runs, err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM owner_inbox WHERE requirement_id=$1`, req.ID).Scan(&inbox); err != nil || inbox != 2 {
		t.Fatalf("inbox notifications=%d err=%v", inbox, err)
	}

	// A price change is read live, never from a cached match, and a newly
	// confirmed requirement version uses the same existing offers.
	if _, err = db.Pool.Exec(ctx, `UPDATE offers SET price_amount=80 WHERE id=$1`, offers[2].ID); err != nil {
		t.Fatal(err)
	}
	edited := buyerworkflow.ParseRequest("خرید ۲ عدد آیفون ۱۵ پرو تهران", []domain.Product{*p},
		time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	ownerRepo := postgres.NewOwnerRequestRepo(db)
	req2, err := ownerRepo.AddVersion(ctx, buyerID, req.ID, edited)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ownerRepo.Confirm(ctx, buyerID, req.ID, req2.CurrentVersion, req2.Current.Digest); err != nil {
		t.Fatal(err)
	}
	third, err := repo.Build(ctx, buyerID, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if third.RequirementVersion != 2 || len(third.Items) != 3 || third.Items[0].OfferID != offers[2].ID ||
		third.Items[0].UnitPriceToman == nil || *third.Items[0].UnitPriceToman != 80 {
		t.Fatalf("new requirement did not bind to live revised offers: %+v", third)
	}

	// A requirement whose activated interest has moved on must abstain rather
	// than assemble a shortlist from an unconfirmed version.
	if _, err = db.Pool.Exec(ctx, `UPDATE interests SET version=version+1
		WHERE user_id=$1 AND product_id=$2`, buyerID, p.ID); err != nil {
		t.Fatal(err)
	}
	stale, err := repo.Build(ctx, buyerID, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !stale.Abstained || !strings.Contains(stale.Reason, "requirement changed") {
		t.Fatalf("stale interest did not abstain: %+v", stale)
	}
}

// B20: seller statements are scoped claims, conflicting claims require review,
// only an approved unexpired value is verified, and an approved unavailable
// claim removes the offer from that owner's shortlist without rewriting it.
func TestScopedSellerClaimsConflictAndAvailability(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "b20_owner")
	other := uuid.New()
	activeBuyer(t, db, other, "b20_other")
	p := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, buyerID, -1002020, "b20 source")
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, source.ID, other); err != nil {
		t.Fatal(err)
	}
	offers := []*domain.Offer{
		listing(t, db, p, source.ID, "b20_a", 211, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b20_b", 212, price(110), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b20_c", 213, price(120), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
	}
	req, _ := confirmedRequirement(t, db, buyerID, "خرید ۲ عدد آیفون ۱۵ پرو تهران", []domain.Product{*p})
	conv := buyerConversation(t, db, buyerID, offers[0], 211, domain.ConvStateAwaitingApproval)
	convOther := buyerConversation(t, db, other, offers[0], 211, domain.ConvStateAwaitingApproval)
	repo := postgres.NewEvidenceRepo(db)

	if err := repo.CreateClaim(ctx, &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID,
		OfferID: offers[0].ID, SellerID: 211, SourceMessageID: "not-the-listing",
		Field: "availability", ValueText: "available", EvidenceMessageID: "bad"}); err == nil {
		t.Fatal("claim with unrelated source message was accepted")
	}
	if err := repo.CreateClaim(ctx, &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID,
		OfferID: offers[0].ID, SellerID: 211, SourceMessageID: offers[0].SourceMessageID,
		Field: "private_price", ValueText: "1", EvidenceMessageID: "bad-field"}); err == nil {
		t.Fatal("claim with unsupported field was accepted")
	}

	available := &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID,
		OfferID: offers[0].ID, SellerID: 211, SourceMessageID: offers[0].SourceMessageID,
		Field: "availability", ValueText: "available", EvidenceMessageID: "b20-msg-1"}
	if err := repo.CreateClaim(ctx, available); err != nil {
		t.Fatal(err)
	}
	unavailable := &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID,
		OfferID: offers[0].ID, SellerID: 211, SourceMessageID: offers[0].SourceMessageID,
		Field: "availability", ValueText: "unavailable", EvidenceMessageID: "b20-msg-2"}
	if err := repo.CreateClaim(ctx, unavailable); err != nil {
		t.Fatal(err)
	}
	claims, err := repo.ListClaims(ctx, buyerID, conv.ID)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims=%d err=%v", len(claims), err)
	}
	if !claims[0].Conflict || !claims[1].Conflict {
		t.Fatalf("opposing claims were not both marked conflicting: %+v", claims)
	}
	if value, ok, err := repo.VerifiedValue(ctx, buyerID, conv.ID, "availability"); err != nil || ok || value != "" {
		t.Fatalf("pending claim was verified: %q %v %v", value, ok, err)
	}
	if _, err = repo.ReviewClaimVersion(ctx, other, available.ID, currentClaimVersion(t, db, available.ID), true, "not my claim"); err == nil {
		t.Fatal("another owner reviewed the claim")
	}
	// Claims share a created timestamp in fast fixtures; resolve the exact rows
	// by value instead of relying on their listing order.
	var availableRow, unavailableRow *domain.SellerClaim
	for i := range claims {
		switch claims[i].ValueText {
		case "available":
			availableRow = &claims[i]
		case "unavailable":
			unavailableRow = &claims[i]
		}
	}
	if availableRow == nil || unavailableRow == nil {
		t.Fatalf("fixture claims not found: %+v", claims)
	}

	// The other buyer's available claim stays in a separate scope and cannot
	// resolve this owner's conflict.
	otherClaim := &domain.SellerClaim{ConversationID: convOther.ID, OwnerID: other,
		OfferID: offers[0].ID, SellerID: 211, SourceMessageID: offers[0].SourceMessageID,
		Field: "availability", ValueText: "available", EvidenceMessageID: "b20-other-1"}
	if err = repo.CreateClaim(ctx, otherClaim); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.ReviewClaimVersion(ctx, other, otherClaim.ID, currentClaimVersion(t, db, otherClaim.ID), true, "other owner verifies own claim"); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.ReviewClaimVersion(ctx, buyerID, availableRow.ID, currentClaimVersion(t, db, availableRow.ID), true, "confirmed with seller"); err != nil {
		t.Fatal(err)
	}
	value, ok, err := repo.VerifiedValue(ctx, buyerID, conv.ID, "availability")
	if err != nil || !ok || value != "available" {
		t.Fatalf("approved value = %q %v %v", value, ok, err)
	}
	otherValue, otherOK, err := repo.VerifiedValue(ctx, other, convOther.ID, "availability")
	if err != nil || !otherOK || otherValue != "available" {
		t.Fatalf("other owner's claim was not isolated: %q %v %v", otherValue, otherOK, err)
	}
	if _, err = repo.ReviewClaimVersion(ctx, buyerID, unavailableRow.ID, currentClaimVersion(t, db, unavailableRow.ID), true, "stale"); err == nil {
		t.Fatal("superseded claim was reviewable")
	}

	// An expired claim can be stored as evidence but never approved.
	expired := &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID,
		OfferID: offers[0].ID, SellerID: 211, SourceMessageID: offers[0].SourceMessageID,
		Field: "condition", ValueText: "new", EvidenceMessageID: "b20-expired",
		ExpiresAt: func() *time.Time { v := time.Now().Add(-time.Hour); return &v }()}
	if err = repo.CreateClaim(ctx, expired); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.ReviewClaimVersion(ctx, buyerID, expired.ID, currentClaimVersion(t, db, expired.ID), true, "expired"); err == nil {
		t.Fatal("expired claim was approved")
	}

	// The approved unavailable statement excludes the offer from this owner's
	// shortlist even though the shared offer still says active.
	repoShortlist := postgres.NewShortlistRepo(db)
	before, err := repoShortlist.Build(ctx, buyerID, req.ID)
	if err != nil || before.Abstained || len(before.Items) != 3 {
		t.Fatalf("baseline shortlist=%+v err=%v", before, err)
	}
	unavailableNow := &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID,
		OfferID: offers[0].ID, SellerID: 211, SourceMessageID: offers[0].SourceMessageID,
		Field: "availability", ValueText: "unavailable", EvidenceMessageID: "b20-msg-3"}
	if err = repo.CreateClaim(ctx, unavailableNow); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.ReviewClaimVersion(ctx, buyerID, unavailableNow.ID, currentClaimVersion(t, db, unavailableNow.ID), true, "seller says sold"); err != nil {
		t.Fatal(err)
	}
	after, err := repoShortlist.Build(ctx, buyerID, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Abstained || len(after.Items) != 2 {
		t.Fatalf("unavailable offer shortlist=%+v", after)
	}
	for _, item := range after.Items {
		if item.OfferID == offers[0].ID {
			t.Fatalf("approved unavailable offer remained in shortlist: %+v", item)
		}
	}
	var offerPrice int64
	if err = db.Pool.QueryRow(ctx, `SELECT price_amount FROM offers WHERE id=$1`, offers[0].ID).Scan(&offerPrice); err != nil || offerPrice != 100 {
		t.Fatalf("claim rewrote the shared offer price: %d %v", offerPrice, err)
	}
	// A later seller revision does not erase or auto-resolve the owner's
	// verified private claim.
	if err = postgres.NewOfferRepo(db).Create(ctx, &domain.Offer{ProductID: &p.ID, SourceID: &source.ID,
		SourceMessageID: offers[0].SourceMessageID, SourceItemKey: offers[0].SourceItemKey,
		SourceRevisionAt: time.Now().UTC().Add(time.Hour), SellerID: 211, Brand: "Apple",
		Model: p.Name, Condition: domain.ConditionNew, Quantity: 10, PriceAmount: price(130),
		PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", SellerCity: "تهران",
		ListingStatus: domain.ListingStatusActive}); err != nil {
		t.Fatal(err)
	}
	value, ok, err = repo.VerifiedValue(ctx, buyerID, conv.ID, "availability")
	if err != nil || !ok || value != "unavailable" {
		t.Fatalf("seller revision changed verified claim: %q %v %v", value, ok, err)
	}
}

// B21: approvals are owner-bound, digest-bound, one-use, expiring, revocable,
// audited, and cannot be consumed while the central halt is active.
func TestOneUseApprovalsDigestExpiryRevocationAndHalt(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "b21_owner")
	other := uuid.New()
	activeBuyer(t, db, other, "b21_other")
	repo := postgres.NewActionApprovalRepo(db)

	create := func(digest string, expires time.Time, action string) *domain.ActionApproval {
		t.Helper()
		a := &domain.ActionApproval{OwnerID: buyerID, ActionType: action, ActionDigest: digest,
			Terms: []byte(`{"synthetic":true}`), ExpiresAt: expires}
		if err := repo.CreateRequest(ctx, a); err != nil {
			t.Fatal(err)
		}
		return a
	}

	a := create("digest-a", time.Now().Add(time.Hour), "contact")
	if _, err := repo.Approve(ctx, other, a.ID, "digest-a"); !errors.Is(err, postgres.ErrApprovalNotFound) {
		t.Fatalf("wrong actor approval = %v", err)
	}
	if _, err := repo.Approve(ctx, buyerID, a.ID, "different-bytes"); !errors.Is(err, postgres.ErrApprovalDigest) {
		t.Fatalf("changed digest approval = %v", err)
	}
	if _, err := repo.Approve(ctx, buyerID, a.ID, "digest-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Consume(ctx, buyerID, a.ID, "different-bytes"); !errors.Is(err, postgres.ErrApprovalDigest) {
		t.Fatalf("changed digest consumption = %v", err)
	}
	if _, err := repo.Consume(ctx, buyerID, a.ID, "digest-a"); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, a.ID).Scan(&status); err != nil || status != domain.ApprovalStatusUsed {
		t.Fatalf("approval status=%q err=%v", status, err)
	}

	// A restarted process still sees the used row and cannot replay it.
	restarted := postgres.NewActionApprovalRepo(db)
	if _, err := restarted.Consume(ctx, buyerID, a.ID, "digest-a"); !errors.Is(err, postgres.ErrApprovalUsed) {
		t.Fatalf("replay after restart = %v", err)
	}

	expiring := create("digest-expire", time.Now().Add(time.Hour), "outcome")
	if _, err := db.Pool.Exec(ctx, `UPDATE action_approvals SET expires_at=NOW()-INTERVAL '1 second' WHERE id=$1`, expiring.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Approve(ctx, buyerID, expiring.ID, "digest-expire"); !errors.Is(err, postgres.ErrApprovalExpired) {
		t.Fatalf("expired approval = %v", err)
	}

	revoked := create("digest-revoke", time.Now().Add(time.Hour), "disclosure")
	if err := repo.Revoke(ctx, buyerID, revoked.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Approve(ctx, buyerID, revoked.ID, "digest-revoke"); !errors.Is(err, postgres.ErrApprovalNotReady) {
		t.Fatalf("revoked approval = %v", err)
	}
	if _, err := repo.Consume(ctx, buyerID, revoked.ID, "digest-revoke"); !errors.Is(err, postgres.ErrApprovalNotReady) {
		t.Fatalf("revoked approval consumption = %v", err)
	}

	// Exactly one concurrent consumer wins the single-use transition.
	once := create("digest-once", time.Now().Add(time.Hour), "availability")
	if _, err := repo.Approve(ctx, buyerID, once.ID, "digest-once"); err != nil {
		t.Fatal(err)
	}
	const consumers = 8
	var wg sync.WaitGroup
	errs := make(chan error, consumers)
	for i := 0; i < consumers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := postgres.NewActionApprovalRepo(db).Consume(ctx, buyerID, once.ID, "digest-once")
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	accepted := 0
	for err := range errs {
		if err == nil {
			accepted++
			continue
		}
		if !errors.Is(err, postgres.ErrApprovalUsed) && !errors.Is(err, postgres.ErrApprovalNotReady) {
			t.Fatalf("unexpected concurrent consume error: %v", err)
		}
	}
	if accepted != 1 {
		t.Fatalf("single-use approval accepted %d consumers", accepted)
	}

	// Central halt permanently invalidates outstanding approved actions. Clearing
	// the halt never reactivates the stale approval; a fresh approval is needed.
	halted := create("digest-halt", time.Now().Add(time.Hour), "counter")
	if _, err := repo.Approve(ctx, buyerID, halted.ID, "digest-halt"); err != nil {
		t.Fatal(err)
	}
	if err := repo.SetHalt(ctx, buyerID, true, "synthetic incident"); err != nil {
		t.Fatal(err)
	}
	if enabled, reason, err := repo.HaltStatus(ctx); err != nil || !enabled || reason != "synthetic incident" {
		t.Fatalf("halt status = %v %q %v", enabled, reason, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, halted.ID).Scan(&status); err != nil ||
		status != domain.ApprovalStatusRevoked {
		t.Fatalf("halted approval status=%q err=%v, want revoked", status, err)
	}
	if _, err := repo.Consume(ctx, buyerID, halted.ID, "digest-halt"); !errors.Is(err, postgres.ErrApprovalNotReady) {
		t.Fatalf("consume during halt = %v", err)
	}
	if err := repo.SetHalt(ctx, buyerID, false, "cleared"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Consume(ctx, buyerID, halted.ID, "digest-halt"); !errors.Is(err, postgres.ErrApprovalNotReady) {
		t.Fatalf("consume after halt cleared revived stale approval: %v", err)
	}

	// Concurrent halt: an in-flight halt transaction holds the control row; a
	// consumer that started before the halt commits must observe the new halt
	// state and leave the approval unconsumed.
	racing := create("digest-racing-halt", time.Now().Add(time.Hour), "contact")
	if _, err := repo.Approve(ctx, buyerID, racing.ID, "digest-racing-halt"); err != nil {
		t.Fatal(err)
	}
	haltTx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer haltTx.Rollback(ctx)
	var haltLocked bool
	if err = haltTx.QueryRow(ctx, `SELECT enabled FROM system_controls
		WHERE name='outreach_halt' FOR UPDATE`).Scan(&haltLocked); err != nil {
		t.Fatal(err)
	}
	if haltLocked {
		t.Fatal("fixture expected halt to be disabled before the race")
	}
	raceResult := make(chan error, 1)
	go func() {
		_, consumeErr := postgres.NewActionApprovalRepo(db).Consume(ctx, buyerID, racing.ID, "digest-racing-halt")
		raceResult <- consumeErr
	}()
	select {
	case err := <-raceResult:
		t.Fatalf("consumer completed while the halt transaction held the control row: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	if _, err = haltTx.Exec(ctx, `UPDATE system_controls SET enabled=true,reason='racing stop',updated_at=NOW()
		WHERE name='outreach_halt'`); err != nil {
		t.Fatal(err)
	}
	if err = haltTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-raceResult:
		if !errors.Is(err, postgres.ErrApprovalHalted) {
			t.Fatalf("consumer that raced a committed halt = %v, want ErrApprovalHalted", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not observe the committed halt")
	}
	if err = db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, racing.ID).Scan(&status); err != nil ||
		status != domain.ApprovalStatusApproved {
		t.Fatalf("racing halt consumed approval: %q %v", status, err)
	}
	if err := repo.SetHalt(ctx, buyerID, false, "race cleared"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Consume(ctx, buyerID, racing.ID, "digest-racing-halt"); err != nil {
		t.Fatalf("unconsumed approval could not proceed after halt cleared: %v", err)
	}

	var approvedAudits, usedAudits, revokedAudits, haltAudits int
	queries := []struct {
		action string
		count  *int
	}{
		{"action_approval.approved", &approvedAudits},
		{"action_approval.used", &usedAudits},
		{"action_approval.revoked", &revokedAudits},
		{"system.halt_enabled", &haltAudits},
	}
	for _, q := range queries {
		if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs WHERE action=$1`, q.action).Scan(q.count); err != nil {
			t.Fatal(err)
		}
	}
	if approvedAudits < 3 || usedAudits < 2 || revokedAudits < 1 || haltAudits < 1 {
		t.Fatalf("approval audit coverage: approved=%d used=%d revoked=%d halt=%d",
			approvedAudits, usedAudits, revokedAudits, haltAudits)
	}
}

// B22: quotes are versioned and nonbinding, counters consume one approval and
// respect the owner cap and round limit, a changed seller quote revokes stale
// approvals, and exactly one outcome is recorded.
func TestNegotiationApprovalsRoundsAndSingleOutcome(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "b22_owner")
	p := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, buyerID, -1002222, "b22 source")
	offers := []*domain.Offer{
		listing(t, db, p, source.ID, "b22_a", 301, price(95), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b22_b", 302, price(95), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, p, source.ID, "b22_c", 303, price(95), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
	}
	_, _ = confirmedRequirement(t, db, buyerID, "خرید ۲ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", []domain.Product{*p})
	quoteRepo := postgres.NewQuoteRepo(db)
	approvalRepo := postgres.NewActionApprovalRepo(db)
	convA := buyerConversation(t, db, buyerID, offers[0], 301, domain.ConvStateAwaitingApproval)
	convB := buyerConversation(t, db, buyerID, offers[1], 302, domain.ConvStateAwaitingApproval)
	convC := buyerConversation(t, db, buyerID, offers[2], 303, domain.ConvStateAwaitingApproval)

	sellerQuote, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: convA.ID,
		OwnerID: buyerID, SellerID: 301, PriceAmount: 95, PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	if sellerQuote.Version != 1 || sellerQuote.Round != 1 || sellerQuote.Direction != "seller" ||
		!sellerQuote.Nonbinding {
		t.Fatalf("seller quote = %+v", sellerQuote)
	}
	digest := buyerworkflow.QuoteDigest(convA.ID, sellerQuote.ID, 80, string(domain.CurrencyToman),
		"unit", nil, nil, 2)
	counter := &domain.ActionApproval{OwnerID: buyerID, ActionType: "counter", ConversationID: &convA.ID,
		ActionDigest: digest, Terms: []byte(`{"amount":80}`), ExpiresAt: time.Now().Add(time.Hour)}
	if err = approvalRepo.CreateRequest(ctx, counter); err != nil {
		t.Fatal(err)
	}
	if _, err = approvalRepo.Approve(ctx, buyerID, counter.ID, digest); err != nil {
		t.Fatal(err)
	}
	buyerQuote, err := quoteRepo.ProposeCounter(ctx, buyerID, convA.ID, counter.ID, sellerQuote.ID,
		80, domain.CurrencyToman, "unit", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if buyerQuote.Version != 2 || buyerQuote.Round != 2 || buyerQuote.Direction != "buyer" ||
		!buyerQuote.Nonbinding || buyerQuote.Status != domain.QuoteStatusPending {
		t.Fatalf("buyer counter = %+v", buyerQuote)
	}
	var sellerStatus, approvalStatus string
	if err = db.Pool.QueryRow(ctx, `SELECT status FROM seller_quotes WHERE id=$1`, sellerQuote.ID).Scan(&sellerStatus); err != nil ||
		sellerStatus != domain.QuoteStatusCountered {
		t.Fatalf("seller quote status=%q err=%v", sellerStatus, err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, counter.ID).Scan(&approvalStatus); err != nil ||
		approvalStatus != domain.ApprovalStatusUsed {
		t.Fatalf("counter approval status=%q err=%v", approvalStatus, err)
	}

	// A changed seller quote appends a new version, invalidates stale reviewed
	// actions, and moves the conversation back to review.
	revised, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: convA.ID,
		OwnerID: buyerID, SellerID: 301, PriceAmount: 92, PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	if revised.Version != 3 || revised.Round != 2 || revised.Direction != "seller" {
		t.Fatalf("revised seller quote = %+v", revised)
	}
	staleDigest := buyerworkflow.QuoteDigest(convA.ID, revised.ID, 70, string(domain.CurrencyToman),
		"unit", nil, nil, 3)
	stale := &domain.ActionApproval{OwnerID: buyerID, ActionType: "counter", ConversationID: &convA.ID,
		ActionDigest: staleDigest, Terms: []byte(`{"amount":70}`), ExpiresAt: time.Now().Add(time.Hour)}
	if err = approvalRepo.CreateRequest(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if _, err = approvalRepo.Approve(ctx, buyerID, stale.ID, staleDigest); err != nil {
		t.Fatal(err)
	}
	// A further seller revision revokes the approved counter before it is used.
	if _, err = quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: convA.ID,
		OwnerID: buyerID, SellerID: 301, PriceAmount: 91, PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit"}); err != nil {
		t.Fatal(err)
	}
	if _, err = quoteRepo.ProposeCounter(ctx, buyerID, convA.ID, stale.ID, sellerQuote.ID,
		70, domain.CurrencyToman, "unit", nil, nil); err == nil {
		t.Fatal("stale approval and stale quote were accepted")
	}
	if err = db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, stale.ID).Scan(&approvalStatus); err != nil ||
		approvalStatus != domain.ApprovalStatusRevoked {
		t.Fatalf("stale approval status=%q err=%v", approvalStatus, err)
	}

	// Round cap: the seller's latest quote is round 2, so the next buyer round
	// would be 3 and must be rejected before any approval is consumed.
	var latest domain.SellerQuote
	if err = db.Pool.QueryRow(ctx, `SELECT id,version,round FROM seller_quotes
		WHERE conversation_id=$1 ORDER BY version DESC LIMIT 1`, convA.ID).Scan(&latest.ID, &latest.Version, &latest.Round); err != nil {
		t.Fatal(err)
	}
	capDigest := buyerworkflow.QuoteDigest(convA.ID, latest.ID, 70, string(domain.CurrencyToman),
		"unit", nil, nil, 3)
	overRound := &domain.ActionApproval{OwnerID: buyerID, ActionType: "counter", ConversationID: &convA.ID,
		ActionDigest: capDigest, Terms: []byte(`{"amount":70}`), ExpiresAt: time.Now().Add(time.Hour)}
	if err = approvalRepo.CreateRequest(ctx, overRound); err != nil {
		t.Fatal(err)
	}
	if _, err = approvalRepo.Approve(ctx, buyerID, overRound.ID, capDigest); err != nil {
		t.Fatal(err)
	}
	if _, err = quoteRepo.ProposeCounter(ctx, buyerID, convA.ID, overRound.ID, latest.ID,
		70, domain.CurrencyToman, "unit", nil, nil); err == nil || !strings.Contains(err.Error(), "round limit") {
		t.Fatalf("round cap = %v", err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, overRound.ID).Scan(&approvalStatus); err != nil ||
		approvalStatus != domain.ApprovalStatusApproved {
		t.Fatalf("round-cap rejection consumed approval: %q %v", approvalStatus, err)
	}

	// Owner cap is enforced on a fresh conversation before a buyer quote exists.
	sellerB, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: convB.ID,
		OwnerID: buyerID, SellerID: 302, PriceAmount: 95, PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	overCapDigest := buyerworkflow.QuoteDigest(convB.ID, sellerB.ID, 120, string(domain.CurrencyToman),
		"unit", nil, nil, 2)
	overCap := &domain.ActionApproval{OwnerID: buyerID, ActionType: "counter", ConversationID: &convB.ID,
		ActionDigest: overCapDigest, Terms: []byte(`{"amount":120}`), ExpiresAt: time.Now().Add(time.Hour)}
	if err = approvalRepo.CreateRequest(ctx, overCap); err != nil {
		t.Fatal(err)
	}
	if _, err = approvalRepo.Approve(ctx, buyerID, overCap.ID, overCapDigest); err != nil {
		t.Fatal(err)
	}
	if _, err = quoteRepo.ProposeCounter(ctx, buyerID, convB.ID, overCap.ID, sellerB.ID,
		120, domain.CurrencyToman, "unit", nil, nil); err == nil || !strings.Contains(err.Error(), "cap") {
		t.Fatalf("owner cap = %v", err)
	}
	if err = db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, overCap.ID).Scan(&approvalStatus); err != nil ||
		approvalStatus != domain.ApprovalStatusApproved {
		t.Fatalf("over-cap rejection consumed approval: %q %v", approvalStatus, err)
	}
	quotesB, err := quoteRepo.ListQuotes(ctx, buyerID, convB.ID)
	if err != nil || len(quotesB) != 1 || quotesB[0].Version != 1 {
		t.Fatalf("rejected counter was persisted: %+v %v", quotesB, err)
	}

	// An under-cap counter for the second synthetic seller succeeds.
	bDigest := buyerworkflow.QuoteDigest(convB.ID, sellerB.ID, 85, string(domain.CurrencyToman),
		"unit", nil, nil, 2)
	bApproval := &domain.ActionApproval{OwnerID: buyerID, ActionType: "counter", ConversationID: &convB.ID,
		ActionDigest: bDigest, Terms: []byte(`{"amount":85}`), ExpiresAt: time.Now().Add(time.Hour)}
	if err = approvalRepo.CreateRequest(ctx, bApproval); err != nil {
		t.Fatal(err)
	}
	if _, err = approvalRepo.Approve(ctx, buyerID, bApproval.ID, bDigest); err != nil {
		t.Fatal(err)
	}
	if _, err = quoteRepo.ProposeCounter(ctx, buyerID, convB.ID, bApproval.ID, sellerB.ID,
		85, domain.CurrencyToman, "unit", nil, nil); err != nil {
		t.Fatal(err)
	}
	quotesB, err = quoteRepo.ListQuotes(ctx, buyerID, convB.ID)
	if err != nil || len(quotesB) != 2 || quotesB[0].SellerID != 302 || quotesB[1].SellerID != 302 {
		t.Fatalf("second seller quotes: %+v %v", quotesB, err)
	}

	// Exactly one outcome per conversation and one bought outcome per
	// owner/product.
	bought, err := quoteRepo.FinalizeOutcome(ctx, buyerID, convA.ID, domain.OutcomeBought, "synthetic purchase")
	if err != nil || bought.Outcome != domain.OutcomeBought {
		t.Fatalf("first outcome = %+v %v", bought, err)
	}
	if _, err = quoteRepo.FinalizeOutcome(ctx, buyerID, convA.ID, domain.OutcomeDeclined, "second"); err == nil {
		t.Fatal("duplicate outcome was accepted")
	}
	if _, err = quoteRepo.FinalizeOutcome(ctx, buyerID, convC.ID, domain.OutcomeBought, "duplicate purchase"); err == nil {
		t.Fatal("second bought outcome for the same owner/product was accepted")
	}
	if _, err = quoteRepo.FinalizeOutcome(ctx, buyerID, convB.ID, domain.OutcomeDeclined, "declined"); err != nil {
		t.Fatal(err)
	}
	if _, err = quoteRepo.FinalizeOutcome(ctx, buyerID, convB.ID, domain.OutcomeBought, "cannot change"); err == nil {
		t.Fatal("declined outcome was overwritten")
	}
	var outcomes, boughtRows int
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*),COUNT(*) FILTER (WHERE outcome='bought')
		FROM conversation_outcomes WHERE owner_id=$1`, buyerID).Scan(&outcomes, &boughtRows); err != nil ||
		outcomes != 2 || boughtRows != 1 {
		t.Fatalf("outcomes=%d bought=%d err=%v", outcomes, boughtRows, err)
	}
	if got, err := quoteRepo.Outcome(ctx, buyerID, convA.ID); err != nil || got == nil ||
		got.Outcome != domain.OutcomeBought || got.Notes != "synthetic purchase" {
		t.Fatalf("stored outcome = %+v %v", got, err)
	}
}

// B18: buyer requests arrive only through an authenticated owner endpoint.
// Telegram group text cannot reach this path without a buyer session and
// therefore cannot activate a purchasing requirement.
func TestUnauthenticatedGroupTextCannotActivateRequirement(t *testing.T) {
	db := database(t, true)
	handler := handlers.NewBuyerHandler(postgres.NewOwnerRequestRepo(db), postgres.NewProductRepo(db),
		nil, nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/requirements/preview",
		strings.NewReader(`{"text":"خرید ۲ عدد آیفون ۱۵ پرو تهران"}`))
	recorder := httptest.NewRecorder()
	handler.Preview(recorder, request)
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated preview status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var count int
	if err := db.Pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM owner_requirements`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("unauthenticated group text created %d requirements, err=%v", count, err)
	}
}

// B20: an availability question is the only non-price unknown the policy
// permits, and it never authorizes a definitive exclusion.
func TestAvailabilityPurposePolicy(t *testing.T) {
	qty := 2
	interest := domain.Interest{UserID: buyerID, BuyEnabled: true, MinQuantity: &qty}
	unknownQuantity := &domain.Offer{ListingStatus: domain.ListingStatusActive}
	assessment := policy.EvaluateInterest(interest, unknownQuantity)
	if assessment.Decision != policy.DecisionUnknown || !policy.AuthorizesPurpose(domain.PurposeAvailabilityCheck, assessment) {
		t.Fatalf("unknown quantity did not authorize availability check: %+v", assessment)
	}
	excluded := policy.EvaluateInterest(interest, &domain.Offer{ListingStatus: domain.ListingStatusActive, Quantity: 1})
	if excluded.Decision != policy.DecisionExcluded || policy.AuthorizesPurpose(domain.PurposeAvailabilityCheck, excluded) {
		t.Fatalf("definitive exclusion authorized availability check: %+v", excluded)
	}
	if !policy.AuthorizesPurpose(domain.PurposeListingIntake, policy.Assessment{Decision: policy.DecisionEligible}) {
		t.Fatal("eligible listing did not authorize intake")
	}
	_ = fmt.Sprintf("%v", interest)
}
