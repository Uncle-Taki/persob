//go:build audit

package audit_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func TestP1FF05ExactRawReplayCannotRecreateCancelledDraft(t *testing.T) {
	f := newListingLifecycleFixture(t, -1009000001888, 32)
	ctx := context.Background()
	f.run(t, f.msg)
	offer := f.onlyOffer(t)
	old := f.activeDraft(t, offer.ID)
	if err := postgres.NewConversationRepo(f.db).Cancel(ctx, old); err != nil {
		t.Fatal(err)
	}
	f.run(t, f.msg)
	var active, total int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FILTER(WHERE state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED') AND invalidated_at IS NULL),COUNT(*) FROM conversations WHERE offer_id=$1`, offer.ID).Scan(&active, &total); err != nil {
		t.Fatal(err)
	}
	if active != 0 || total != 1 {
		t.Fatalf("exact raw replay after cancellation produced active=%d total=%d for same offer/revision", active, total)
	}
}

func TestP1FF05ConcurrentDuplicateWorkerProcessingIsIdempotent(t *testing.T) {
	f := newListingLifecycleFixture(t, -1009000001889, 33)
	ctx := context.Background()
	if _, err := f.messages.UpsertMessageWithOutcome(ctx, f.msg); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- f.processor.ProcessStreamMessage(ctx, "p1f-concurrent", &queue.StreamPayload{
				Message: f.msg, TelegramChatID: f.msg.TelegramChatID, TelegramMessageID: f.msg.TelegramMessageID,
			})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var offers, active, total int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offers`).Scan(&offers); err != nil {
		t.Fatal(err)
	}
	offer := f.onlyOffer(t)
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FILTER(WHERE state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED') AND invalidated_at IS NULL),COUNT(*) FROM conversations WHERE offer_id=$1`, offer.ID).Scan(&active, &total); err != nil {
		t.Fatal(err)
	}
	if offers != 1 || active != 1 || total != 1 {
		t.Fatalf("duplicate concurrent processing offers=%d active=%d total=%d", offers, active, total)
	}
}

func TestP1FF05NewerListingRevisionMayCreateNewDraftAfterCancellation(t *testing.T) {
	f := newListingLifecycleFixture(t, -1009000001890, 34)
	ctx := context.Background()
	f.run(t, f.msg)
	offer := f.onlyOffer(t)
	old := f.activeDraft(t, offer.ID)
	if err := postgres.NewConversationRepo(f.db).Cancel(ctx, old); err != nil {
		t.Fatal(err)
	}
	newer := f.msg.MessageDate.Add(5 * time.Minute)
	edited := *f.msg
	edited.MessageText = "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۵ میلیون تومان تهران موجودی ۳ عدد"
	edited.EditedDate = &newer
	f.run(t, &edited)
	updated := f.onlyOffer(t)
	if !updated.SourceRevisionAt.Equal(newer) || updated.ID != offer.ID {
		t.Fatalf("newer revision not applied to canonical offer: old=%s new=%s id=%s/%s", offer.SourceRevisionAt, updated.SourceRevisionAt, offer.ID, updated.ID)
	}
	var active, total int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FILTER(WHERE state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED') AND invalidated_at IS NULL),COUNT(*) FROM conversations WHERE offer_id=$1`, offer.ID).Scan(&active, &total); err != nil {
		t.Fatal(err)
	}
	if active != 1 || total != 2 {
		t.Fatalf("newer revision after cancellation active=%d total=%d, want 1/2", active, total)
	}
}

func TestP1FF03RequirementProductCorrectionRetiresPreviousIntent(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_product_edit")
	phone := product(t, db, "آیفون ۱۵ پرو")
	rice := product(t, db, "برنج طارم ایرانی")
	products := []domain.Product{*phone, *rice}
	req, _ := confirmedRequirement(t, db, buyerID, "خرید ۱ عدد آیفون ۱۵ پرو تهران", products)
	repo := postgres.NewOwnerRequestRepo(db)
	preview := buyerworkflow.ParseRequest("خرید ۲ کیلو برنج طارم ایرانی تهران", products, time.Now())
	edited, err := repo.AddVersion(ctx, buyerID, req.ID, preview)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Confirm(ctx, buyerID, req.ID, edited.CurrentVersion, edited.Current.Digest); err != nil {
		t.Fatal(err)
	}
	var oldEnabled, newEnabled bool
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE user_id=$1 AND product_id=$2`, buyerID, phone.ID).Scan(&oldEnabled); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE user_id=$1 AND product_id=$2`, buyerID, rice.ID).Scan(&newEnabled); err != nil {
		t.Fatal(err)
	}
	if oldEnabled {
		t.Fatal("superseded requirement left previous product buying interest enabled")
	}
	if !newEnabled {
		t.Fatal("corrected requirement did not activate new product buying interest")
	}
}

func TestP1FF03IndependentRequirementForOldProductIsPreserved(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_product_two")
	phone := product(t, db, "آیفون ۱۵ پرو")
	rice := product(t, db, "برنج طارم ایرانی")
	products := []domain.Product{*phone, *rice}
	req1, _ := confirmedRequirement(t, db, buyerID, "خرید ۱ عدد آیفون ۱۵ پرو تهران", products)
	req2, _ := confirmedRequirement(t, db, buyerID, "خرید ۲ عدد آیفون ۱۵ پرو تهران", products)
	if req1.ID == req2.ID {
		t.Fatal("fixture requirements unexpectedly equal")
	}
	repo := postgres.NewOwnerRequestRepo(db)
	preview := buyerworkflow.ParseRequest("خرید ۲ کیلو برنج طارم ایرانی تهران", products, time.Now())
	edited, err := repo.AddVersion(ctx, buyerID, req1.ID, preview)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Confirm(ctx, buyerID, req1.ID, edited.CurrentVersion, edited.Current.Digest); err != nil {
		t.Fatal(err)
	}
	var phoneEnabled bool
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE user_id=$1 AND product_id=$2`, buyerID, phone.ID).Scan(&phoneEnabled); err != nil {
		t.Fatal(err)
	}
	if !phoneEnabled {
		t.Fatal("correcting one requirement disabled independently confirmed requirement for old product")
	}
	var status string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM owner_requirements WHERE id=$1`, req2.ID).Scan(&status); err != nil || status != string(domain.RequirementStatusConfirmed) {
		t.Fatalf("independent requirement status=%q err=%v", status, err)
	}
}

func TestP1FF04ConfirmedPackCapPersistsAndSurfacesAgree(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_pack_cap")
	needle := product(t, db, "سرنگ استریل")
	req, preview := confirmedRequirement(t, db, buyerID,
		"خرید ۲ بسته سرنگ استریل هر بسته تا ۱۰۰ تومان تهران", []domain.Product{*needle})
	if preview.PriceBasis != "pack" || preview.MaxPriceAmount == nil || *preview.MaxPriceAmount != 100 {
		t.Fatalf("fixture preview basis/amount=%q/%v", preview.PriceBasis, preview.MaxPriceAmount)
	}
	if req.Current.PriceBasis != "pack" {
		t.Fatalf("confirmed requirement lost pack basis: %+v", req.Current)
	}

	// Query only the historical columns, as an independent reader might, and
	// verify the internal activation marker still preserves the pack basis.
	var legacy domain.Interest
	if err := db.Pool.QueryRow(ctx, `SELECT id,user_id,product_id,buy_enabled,max_price_amount,min_quantity,
		COALESCE(preferred_city,''),required_attributes,version
		FROM interests WHERE user_id=$1 AND product_id=$2`, buyerID, needle.ID).Scan(
		&legacy.ID, &legacy.UserID, &legacy.ProductID, &legacy.BuyEnabled, &legacy.MaxPriceAmount,
		&legacy.MinQuantity, &legacy.PreferredCity, &legacy.RequiredAttributes, &legacy.Version); err != nil {
		t.Fatal(err)
	}
	var storedBasis string
	if err := db.Pool.QueryRow(ctx, `SELECT price_basis FROM interests WHERE id=$1`, legacy.ID).Scan(&storedBasis); err != nil {
		t.Fatal(err)
	}
	if storedBasis != "pack" || !strings.Contains(string(legacy.RequiredAttributes), "_price_basis") ||
		!strings.Contains(string(legacy.RequiredAttributes), `"pack"`) {
		t.Fatalf("activated basis column=%q attributes=%s", storedBasis, legacy.RequiredAttributes)
	}
	packTen := size(10)
	overPack := &domain.Offer{ProductID: &needle.ID, Quantity: 10, PriceAmount: price(500),
		PriceCurrency: domain.CurrencyToman, PriceBasis: "pack", PackSize: packTen, SellerCity: "تهران",
		ListingStatus: domain.ListingStatusActive}
	if got := policy.EvaluateInterest(legacy, overPack); got.Decision != policy.DecisionExcluded {
		t.Fatalf("legacy-column reader accepted 500 toman pack under 100 toman pack cap: %+v", got)
	}

	listed, err := postgres.NewInterestRepo(db).ListByUserID(ctx, buyerID)
	if err != nil || len(listed) != 1 || listed[0].PriceBasis != "pack" {
		t.Fatalf("interest projection lost price basis: %+v err=%v", listed, err)
	}
	assigned, err := postgres.NewInterestRepo(db).FindAssignedInterestsByProductID(ctx, needle.ID, uuid.Nil)
	if err != nil || len(assigned) != 0 {
		t.Fatalf("unexpected assigned interests for unrelated source: %+v err=%v", assigned, err)
	}

	source := buyerSource(t, db, buyerID, -100191904, "p1f pack cap source")
	exactPack := listing(t, db, needle, source.ID, "pack_exact", 301, price(100), domain.CurrencyToman, "pack", size(10), 10, domain.ListingStatusActive)
	underPack := listing(t, db, needle, source.ID, "pack_under", 302, price(90), domain.CurrencyToman, "pack", size(10), 10, domain.ListingStatusActive)
	overCapPack := listing(t, db, needle, source.ID, "pack_over", 303, price(500), domain.CurrencyToman, "pack", size(10), 10, domain.ListingStatusActive)
	exactUnit := listing(t, db, needle, source.ID, "unit_exact", 304, price(10), domain.CurrencyToman, "unit", size(10), 10, domain.ListingStatusActive)
	overCapUnit := listing(t, db, needle, source.ID, "unit_over", 305, price(11), domain.CurrencyToman, "unit", size(10), 10, domain.ListingStatusActive)
	totalExact := listing(t, db, needle, source.ID, "total_exact", 306, price(200), domain.CurrencyToman, "total", size(10), 20, domain.ListingStatusActive)
	totalOver := listing(t, db, needle, source.ID, "total_over", 307, price(201), domain.CurrencyToman, "total", size(10), 20, domain.ListingStatusActive)
	unknownPackSize := listing(t, db, needle, source.ID, "pack_unknown_size", 308, price(70), domain.CurrencyToman, "pack", nil, 10, domain.ListingStatusActive)

	assigned, err = postgres.NewInterestRepo(db).FindAssignedInterestsByProductID(ctx, needle.ID, source.ID)
	if err != nil || len(assigned) != 1 || assigned[0].PriceBasis != "pack" {
		t.Fatalf("assigned interest projection lost pack basis: %+v err=%v", assigned, err)
	}

	run, err := postgres.NewShortlistRepo(db).Build(ctx, buyerID, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Abstained {
		t.Fatalf("shortlist abstained unexpectedly: %s", run.Reason)
	}
	seen := map[uuid.UUID]domain.ShortlistItem{}
	for _, item := range run.Items {
		seen[item.OfferID] = item
	}
	if _, ok := seen[exactPack.ID]; !ok {
		t.Fatalf("exact pack cap offer missing from shortlist: %+v", run.Items)
	}
	if _, ok := seen[underPack.ID]; !ok {
		t.Fatalf("under pack cap offer missing from shortlist: %+v", run.Items)
	}
	for _, offer := range []*domain.Offer{overCapPack, overCapUnit, totalOver} {
		if _, ok := seen[offer.ID]; ok {
			t.Fatalf("over-cap offer %s entered shortlist despite pack cap: %+v", offer.ID, seen[offer.ID])
		}
	}
	unknownItem, ok := seen[unknownPackSize.ID]
	if !ok || !unknownItem.ClarificationRequired {
		t.Fatalf("unknown pack size did not remain clarification work: %+v", unknownItem)
	}
	unitAlternativeSeen := false
	for _, alt := range run.Alternatives {
		if alt.Key == "IRR_TOMAN|unit|0" && alt.SampleSize == 1 {
			unitAlternativeSeen = true
		}
	}
	if !unitAlternativeSeen {
		t.Fatalf("converted unit offer did not appear as a comparable alternative cohort: %+v", run.Alternatives)
	}
	if _, ok := seen[totalExact.ID]; ok {
		// Exact total is eligible and can be selected only if its cohort wins.
		t.Logf("eligible total offer selected: %s", totalExact.ID)
	}

	matchRepo := postgres.NewMatchResultRepo(db)
	interestID := legacy.ID
	for _, offer := range []*domain.Offer{exactPack, overCapPack, exactUnit, overCapUnit, totalExact, totalOver} {
		res := &domain.OfferMatchResult{OfferID: offer.ID, InterestID: &interestID, UserID: buyerID,
			ProductID: needle.ID, MatchScore: 0.9}
		if err := matchRepo.Create(ctx, res); err != nil {
			t.Fatalf("create match result for %s: %v", offer.SourceItemKey, err)
		}
	}
	visible, err := matchRepo.ListByUserID(ctx, buyerID, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	visibleIDs := map[uuid.UUID]bool{}
	for _, row := range visible {
		visibleIDs[row.OfferID] = true
	}
	if !visibleIDs[exactPack.ID] || !visibleIDs[exactUnit.ID] || !visibleIDs[totalExact.ID] {
		t.Fatalf("live match read dropped eligible converted offers: %+v", visibleIDs)
	}
	if visibleIDs[overCapPack.ID] || visibleIDs[overCapUnit.ID] || visibleIDs[totalOver.ID] {
		t.Fatalf("live match read exposed over-cap offers: %+v", visibleIDs)
	}

	grantContact(t, db, source.ID, buyerID)
	convRepo := postgres.NewConversationRepo(db)
	if _, err := convRepo.EnsureAvailabilityConversation(ctx, buyerID, req.ID, overCapPack.ID); err == nil {
		t.Fatal("availability draft was created for an over-cap pack offer")
	}
	if _, err := convRepo.EnsureAvailabilityConversation(ctx, buyerID, req.ID, exactPack.ID); err != nil {
		t.Fatalf("availability draft rejected eligible pack offer: %v", err)
	}
}

func TestP1FF01ClaimReviewVersionRequiresCurrentAuthority(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_claim_repo")
	p := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, buyerID, -100202101, "p1f claim source")
	o := listing(t, db, p, source.ID, "claim_offer", 211, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	conv := buyerConversation(t, db, buyerID, o, 211, domain.ConvStateAwaitingApproval)
	repo := postgres.NewEvidenceRepo(db)
	mk := func(field, value, msg string) *domain.SellerClaim {
		claim := &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID, OfferID: o.ID, SellerID: 211,
			SourceMessageID: o.SourceMessageID, Field: field, ValueText: value, EvidenceMessageID: msg}
		if err := repo.CreateClaim(ctx, claim); err != nil {
			t.Fatal(err)
		}
		return claim
	}
	read := func(id uuid.UUID) (status string, conflict bool, version int64) {
		if err := db.Pool.QueryRow(ctx, `SELECT status,conflict,version FROM seller_claims WHERE id=$1`, id).
			Scan(&status, &conflict, &version); err != nil {
			t.Fatal(err)
		}
		return
	}

	claim := mk("condition", "new", "p1f-f01-invalid")
	for _, version := range []int64{0, -1, -99} {
		if _, err := repo.ReviewClaimVersion(ctx, buyerID, claim.ID, version, true, "invalid"); !errors.Is(err, postgres.ErrClaimReviewVersionInvalid) {
			t.Fatalf("version %d error=%v, want ErrClaimReviewVersionInvalid", version, err)
		}
	}
	if status, conflict, version := read(claim.ID); status != "pending" || conflict || version != 1 {
		t.Fatalf("invalid review mutated claim: status=%q conflict=%v version=%d", status, conflict, version)
	}
	if _, err := repo.ReviewClaimVersion(ctx, buyerID, claim.ID, 2, true, "stale"); err == nil {
		t.Fatal("stale positive review version was accepted")
	} else {
		var conflict *postgres.ClaimReviewVersionConflictError
		if !errors.As(err, &conflict) || conflict.Expected != 2 || conflict.Current != 1 {
			t.Fatalf("stale review error=%v, want typed conflict expected=2 current=1", err)
		}
	}
	if status, conflict, version := read(claim.ID); status != "pending" || conflict || version != 1 {
		t.Fatalf("stale review mutated claim: status=%q conflict=%v version=%d", status, conflict, version)
	}

	// A contradictory claim bumps the prior claim's version, so an old-version
	// approval is rejected and only a fresh review can resolve the conflict.
	first := mk("availability", "available", "p1f-f01-conflict-a")
	second := mk("availability", "unavailable", "p1f-f01-conflict-b")
	if status, conflict, version := read(first.ID); status != "pending" || !conflict || version != 2 {
		t.Fatalf("conflicting claim was not demoted/bumped: status=%q conflict=%v version=%d", status, conflict, version)
	}
	if _, err := repo.ReviewClaimVersion(ctx, buyerID, first.ID, 1, true, "old version"); err == nil {
		t.Fatal("old version approved a claim after contradictory evidence bumped it")
	}
	if _, err := repo.ReviewClaimVersion(ctx, buyerID, first.ID, currentClaimVersion(t, db, first.ID), true, "fresh review"); err != nil {
		t.Fatalf("fresh version review failed: %v", err)
	}
	if value, ok, err := repo.VerifiedValue(ctx, buyerID, conv.ID, "availability"); err != nil || !ok || value != "available" {
		t.Fatalf("verified value=%q ok=%v err=%v", value, ok, err)
	}
	if _, err := repo.ReviewClaimVersion(ctx, buyerID, second.ID, currentClaimVersion(t, db, second.ID), true, "late stale"); err == nil {
		t.Fatal("superseded conflicting claim remained reviewable")
	}

	// A current version still requires the buyer to hold current authority.
	authorityClaim := mk("condition", "used", "p1f-f01-authority")
	current := currentClaimVersion(t, db, authorityClaim.ID)
	beforeStatus, beforeConflict, beforeVersion := read(authorityClaim.ID)
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET active=false WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReviewClaimVersion(ctx, buyerID, authorityClaim.ID, current, true, "inactive buyer"); !errors.Is(err, postgres.ErrBuyerNotActive) {
		t.Fatalf("inactive buyer review error=%v, want ErrBuyerNotActive", err)
	}
	if status, conflict, version := read(authorityClaim.ID); status != beforeStatus || conflict != beforeConflict || version != beforeVersion {
		t.Fatalf("unauthorized review mutated claim: status=%q conflict=%v version=%d, before=%q/%v/%d", status, conflict, version, beforeStatus, beforeConflict, beforeVersion)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET active=true WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReviewClaimVersion(ctx, buyerID, authorityClaim.ID, current, true, "current authority"); err != nil {
		t.Fatalf("current-authority review failed: %v", err)
	}

	// Concurrent contradiction and review serialize on the conversation and
	// never leave an approved, unconflicted claim for the contested field.
	contested := mk("location", "تهران", "p1f-f01-race-a")
	var wg sync.WaitGroup
	wg.Add(2)
	var reviewErr, createErr error
	go func() {
		defer wg.Done()
		_, reviewErr = repo.ReviewClaimVersion(ctx, buyerID, contested.ID, 1, true, "race review")
	}()
	go func() {
		defer wg.Done()
		createErr = repo.CreateClaim(ctx, &domain.SellerClaim{ConversationID: conv.ID, OwnerID: buyerID,
			OfferID: o.ID, SellerID: 211, SourceMessageID: o.SourceMessageID, Field: "location",
			ValueText: "شیراز", EvidenceMessageID: "p1f-f01-race-b"})
	}()
	wg.Wait()
	if createErr != nil {
		t.Fatalf("concurrent contradictory claim failed: %v", createErr)
	}
	if reviewErr != nil {
		var conflict *postgres.ClaimReviewVersionConflictError
		if !errors.As(reviewErr, &conflict) {
			t.Fatalf("concurrent review returned unexpected error: %v", reviewErr)
		}
	}
	var verifiedCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM seller_claims WHERE owner_id=$1 AND conversation_id=$2
		AND field='location' AND status='approved' AND NOT conflict`, buyerID, conv.ID).Scan(&verifiedCount); err != nil {
		t.Fatal(err)
	}
	if verifiedCount != 0 {
		t.Fatalf("concurrent review/contradiction left %d approved unconflicted claim(s)", verifiedCount)
	}
	value, ok, err := repo.VerifiedValue(ctx, buyerID, conv.ID, "location")
	if err != nil || ok {
		t.Fatalf("contested field verified=%q ok=%v err=%v", value, ok, err)
	}
}

func TestP1FF01ClaimReviewHTTPStatuses(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1fadmin1", "P1fAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1fadmin1", "P1fAdminPass123!")
	owner := createP1CUser(t, admin, "buyer", "p1f_claim_http", "P1fBuyerPass123!")
	buyer := newP1CBrowser(t, base)
	buyer.login(t, "p1f_claim_http", "P1fBuyerPass123!")
	p := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, owner, -100202102, "p1f claim http source")
	o := listing(t, db, p, source.ID, "claim_http_offer", 212, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	conv := buyerConversation(t, db, owner, o, 212, domain.ConvStateAwaitingApproval)
	repo := postgres.NewEvidenceRepo(db)
	claim := &domain.SellerClaim{ConversationID: conv.ID, OwnerID: owner, OfferID: o.ID, SellerID: 212,
		SourceMessageID: o.SourceMessageID, Field: "availability", ValueText: "available",
		EvidenceMessageID: "p1f-f01-http"}
	if err := repo.CreateClaim(ctx, claim); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/claims/" + claim.ID.String() + "/review"
	for _, body := range []map[string]any{
		{"approve": true, "note": "omitted"},
		{"approve": true, "note": "zero", "version": 0},
		{"approve": true, "note": "negative", "version": -3},
	} {
		if code, out := buyer.do(t, http.MethodPost, path, body); code != http.StatusBadRequest {
			t.Fatalf("invalid review body=%v status=%d response=%s", body, code, out)
		}
	}
	if code, out := buyer.do(t, http.MethodPost, path, map[string]any{
		"approve": true, "note": "stale", "version": 2,
	}); code != http.StatusConflict {
		t.Fatalf("stale review status=%d response=%s, want 409", code, out)
	}
	var status string
	var version int64
	if err := db.Pool.QueryRow(ctx, `SELECT status,version FROM seller_claims WHERE id=$1`, claim.ID).Scan(&status, &version); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || version != 1 {
		t.Fatalf("rejected HTTP reviews mutated claim status=%q version=%d", status, version)
	}
	code, out := buyer.do(t, http.MethodPost, path, map[string]any{
		"approve": true, "note": "current", "version": 1,
	})
	if code != http.StatusOK {
		t.Fatalf("current review status=%d response=%s", code, out)
	}
	var reviewed domain.SellerClaim
	decodeP1CData(t, out, &reviewed)
	if reviewed.ID != claim.ID || reviewed.Status != domain.ClaimStatusApproved || reviewed.Version != 2 {
		t.Fatalf("reviewed claim=%+v", reviewed)
	}
}

func seedRequirementBoundWork(t *testing.T, db *postgres.DB, owner uuid.UUID, offer *domain.Offer,
	seller int64, requirementID uuid.UUID, requirementVersion int) (uuid.UUID, uuid.UUID, uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	conv := buyerConversation(t, db, owner, offer, seller, domain.ConvStateActive)
	if _, err := db.Pool.Exec(ctx, `UPDATE conversations SET approval_requirement_id=$2,
		approval_requirement_version=$3 WHERE id=$1`, conv.ID, requirementID, requirementVersion); err != nil {
		t.Fatal(err)
	}
	approvalID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO action_approvals(id,owner_id,action_type,conversation_id,
		action_digest,status,expires_at,requirement_id,requirement_version,binding_version)
		VALUES($1,$2,'contact',$3,$4,'approved',NOW()+INTERVAL '1 hour',$5,$6,1)`,
		approvalID, owner, conv.ID, "digest-"+approvalID.String(), requirementID, requirementVersion); err != nil {
		t.Fatal(err)
	}
	outboundID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status)
		VALUES($1,$2,$3,'synthetic p1f queued prompt','queued')`, outboundID, conv.ID, seller); err != nil {
		t.Fatal(err)
	}
	return conv.ID, approvalID, outboundID
}

func TestP1FF03ProductCorrectionRetiresOldDerivativesAndQueuedWork(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_product_retire")
	phone := product(t, db, "آیفون ۱۵ پرو")
	rice := product(t, db, "برنج طارم ایرانی")
	products := []domain.Product{*phone, *rice}
	source := buyerSource(t, db, buyerID, -100203101, "p1f product source")
	offer1 := listing(t, db, phone, source.ID, "p1f_product_off1", 401, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	offer2 := listing(t, db, phone, source.ID, "p1f_product_off2", 402, price(110), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	req, _ := confirmedRequirement(t, db, buyerID, "خرید ۱ عدد آیفون ۱۵ پرو تهران", products)
	var interestID uuid.UUID
	var interestVersion int64
	if err := db.Pool.QueryRow(ctx, `SELECT id,version FROM interests WHERE user_id=$1 AND product_id=$2`,
		buyerID, phone.ID).Scan(&interestID, &interestVersion); err != nil {
		t.Fatal(err)
	}
	matchRepo := postgres.NewMatchResultRepo(db)
	for _, o := range []*domain.Offer{offer1, offer2} {
		if err := matchRepo.Create(ctx, &domain.OfferMatchResult{OfferID: o.ID, InterestID: &interestID,
			UserID: buyerID, ProductID: phone.ID, MatchScore: 0.9}); err != nil {
			t.Fatal(err)
		}
	}
	convID, approvalID, outboundID := seedRequirementBoundWork(t, db, buyerID, offer1, 401, req.ID, 1)

	repo := postgres.NewOwnerRequestRepo(db)
	preview := buyerworkflow.ParseRequest("خرید ۲ کیلو برنج طارم ایرانی تهران", products, time.Now())
	edited, err := repo.AddVersion(ctx, buyerID, req.ID, preview)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Confirm(ctx, buyerID, req.ID, edited.CurrentVersion, edited.Current.Digest); err != nil {
		t.Fatal(err)
	}
	var oldEnabled, newEnabled bool
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE id=$1`, interestID).Scan(&oldEnabled); err != nil {
		t.Fatal(err)
	}
	if oldEnabled {
		t.Fatal("superseded old-product interest remained buying-enabled")
	}
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE user_id=$1 AND product_id=$2`,
		buyerID, rice.ID).Scan(&newEnabled); err != nil || !newEnabled {
		t.Fatalf("new product interest enabled=%v err=%v", newEnabled, err)
	}
	var matches int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offer_match_results WHERE user_id=$1 AND product_id=$2`,
		buyerID, phone.ID).Scan(&matches); err != nil || matches != 0 {
		t.Fatalf("old product match rows=%d err=%v", matches, err)
	}
	var approvalStatus, outboundStatus, convState string
	var invalidated *time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, approvalID).Scan(&approvalStatus); err != nil || approvalStatus != "revoked" {
		t.Fatalf("old approval status=%q err=%v", approvalStatus, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, outboundID).Scan(&outboundStatus); err != nil || outboundStatus != "cancelled" {
		t.Fatalf("old queued outbound status=%q err=%v", outboundStatus, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT state,invalidated_at FROM conversations WHERE id=$1`, convID).Scan(&convState, &invalidated); err != nil || convState != "CLOSED" || invalidated == nil {
		t.Fatalf("old conversation state=%q invalidated=%v err=%v", convState, invalidated, err)
	}
	// Replaying confirmation of the newly confirmed version is idempotent and
	// does not reactivate or mutate old product authority.
	if _, err := repo.Confirm(ctx, buyerID, req.ID, edited.CurrentVersion, edited.Current.Digest); err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE id=$1`, interestID).Scan(&oldEnabled); err != nil || oldEnabled {
		t.Fatalf("idempotent replay reactivated old product interest enabled=%v err=%v", oldEnabled, err)
	}
}

func TestP1FF03IndependentRequirementWorkIsPreservedAcrossCorrection(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_product_iso")
	phone := product(t, db, "آیفون ۱۵ پرو")
	rice := product(t, db, "برنج طارم ایرانی")
	products := []domain.Product{*phone, *rice}
	source := buyerSource(t, db, buyerID, -100203102, "p1f product iso source")
	offer1 := listing(t, db, phone, source.ID, "p1f_iso_off1", 411, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	offer2 := listing(t, db, phone, source.ID, "p1f_iso_off2", 412, price(150), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	req1, _ := confirmedRequirement(t, db, buyerID, "خرید ۱ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", products)
	req2, _ := confirmedRequirement(t, db, buyerID, "خرید ۲ عدد آیفون ۱۵ پرو تا ۵۰۰ تومان تهران", products)
	conv1, approval1, outbound1 := seedRequirementBoundWork(t, db, buyerID, offer1, 411, req1.ID, 1)
	conv2, approval2, outbound2 := seedRequirementBoundWork(t, db, buyerID, offer2, 412, req2.ID, 1)

	repo := postgres.NewOwnerRequestRepo(db)
	preview := buyerworkflow.ParseRequest("خرید ۲ کیلو برنج طارم ایرانی تهران", products, time.Now())
	edited, err := repo.AddVersion(ctx, buyerID, req1.ID, preview)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Confirm(ctx, buyerID, req1.ID, edited.CurrentVersion, edited.Current.Digest); err != nil {
		t.Fatal(err)
	}
	var phoneEnabled bool
	var maxPrice int64
	var minQuantity int
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled,max_price_amount,min_quantity FROM interests
		WHERE user_id=$1 AND product_id=$2`, buyerID, phone.ID).Scan(&phoneEnabled, &maxPrice, &minQuantity); err != nil {
		t.Fatal(err)
	}
	if !phoneEnabled || maxPrice != 500 || minQuantity != 2 {
		t.Fatalf("independent requirement terms not preserved: enabled=%v max=%d min=%d", phoneEnabled, maxPrice, minQuantity)
	}
	var status string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, approval1).Scan(&status); err != nil || status != "revoked" {
		t.Fatalf("superseded requirement approval status=%q err=%v", status, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, outbound1).Scan(&status); err != nil || status != "cancelled" {
		t.Fatalf("superseded requirement outbound status=%q err=%v", status, err)
	}
	var state string
	if err := db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, conv1).Scan(&state); err != nil || state != "CLOSED" {
		t.Fatalf("superseded requirement conversation state=%q err=%v", state, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, approval2).Scan(&status); err != nil || status != "approved" {
		t.Fatalf("independent requirement approval status=%q err=%v", status, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, outbound2).Scan(&status); err != nil || status != "queued" {
		t.Fatalf("independent requirement outbound status=%q err=%v", status, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, conv2).Scan(&state); err != nil || state != "ACTIVE" {
		t.Fatalf("independent requirement conversation state=%q err=%v", state, err)
	}
	run, err := postgres.NewShortlistRepo(db).Build(ctx, buyerID, req2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Abstained || len(run.Items) != 2 {
		t.Fatalf("independent requirement shortlist abstained=%v items=%d reason=%s", run.Abstained, len(run.Items), run.Reason)
	}
}

func TestP1FF03PreservedRequirementRestoresAuthorityAndTerms(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_product_restore")
	phone := product(t, db, "آیفون ۱۵ پرو")
	rice := product(t, db, "برنج طارم ایرانی")
	products := []domain.Product{*phone, *rice}
	source := buyerSource(t, db, buyerID, -100203103, "p1f product restore source")
	listing(t, db, phone, source.ID, "p1f_restore_off1", 421, price(100), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	listing(t, db, phone, source.ID, "p1f_restore_off2", 422, price(150), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	// Confirm the independent requirement first, then the requirement that will
	// later be corrected. The correction must restore the surviving authority.
	req2, _ := confirmedRequirement(t, db, buyerID, "خرید ۲ عدد آیفون ۱۵ پرو تا ۵۰۰ تومان تهران", products)
	req1, _ := confirmedRequirement(t, db, buyerID, "خرید ۱ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", products)
	repo := postgres.NewOwnerRequestRepo(db)
	preview := buyerworkflow.ParseRequest("خرید ۲ کیلو برنج طارم ایرانی تهران", products, time.Now())
	edited, err := repo.AddVersion(ctx, buyerID, req1.ID, preview)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Confirm(ctx, buyerID, req1.ID, edited.CurrentVersion, edited.Current.Digest); err != nil {
		t.Fatal(err)
	}
	var interestID uuid.UUID
	var interestVersion int64
	var enabled bool
	var maxPrice int64
	var minQuantity int
	if err := db.Pool.QueryRow(ctx, `SELECT id,version,buy_enabled,max_price_amount,min_quantity FROM interests
		WHERE user_id=$1 AND product_id=$2`, buyerID, phone.ID).Scan(&interestID, &interestVersion, &enabled, &maxPrice, &minQuantity); err != nil {
		t.Fatal(err)
	}
	if !enabled || maxPrice != 500 || minQuantity != 2 {
		t.Fatalf("surviving requirement terms not restored: enabled=%v max=%d min=%d", enabled, maxPrice, minQuantity)
	}
	var activatedID uuid.UUID
	var activatedVersion int64
	if err := db.Pool.QueryRow(ctx, `SELECT v.activated_interest_id,v.activated_interest_version
		FROM owner_requirements r JOIN owner_requirement_versions v
		  ON v.requirement_id=r.id AND v.version=r.confirmed_version
		WHERE r.id=$1 AND r.owner_id=$2`, req2.ID, buyerID).Scan(&activatedID, &activatedVersion); err != nil {
		t.Fatal(err)
	}
	if activatedID != interestID || activatedVersion != interestVersion {
		t.Fatalf("surviving requirement binding=%s/%d, want %s/%d", activatedID, activatedVersion, interestID, interestVersion)
	}
	run, err := postgres.NewShortlistRepo(db).Build(ctx, buyerID, req2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Abstained || len(run.Items) != 2 {
		t.Fatalf("restored requirement shortlist abstained=%v items=%d reason=%s", run.Abstained, len(run.Items), run.Reason)
	}
}

func TestP1FF03ConcurrentConfirmationAndReplayAreIdempotent(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	activeBuyer(t, db, buyerID, "p1f_product_concurrent")
	phone := product(t, db, "آیفون ۱۵ پرو")
	rice := product(t, db, "برنج طارم ایرانی")
	products := []domain.Product{*phone, *rice}
	preview := buyerworkflow.ParseRequest("خرید ۱ عدد آیفون ۱۵ پرو تهران", products, time.Now())
	repo := postgres.NewOwnerRequestRepo(db)
	req, err := repo.CreateVersion(ctx, buyerID, preview)
	if err != nil {
		t.Fatal(err)
	}
	confirmConcurrent := func(version int, digest string) []error {
		errs := make([]error, 6)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, errs[i] = repo.Confirm(ctx, buyerID, req.ID, version, digest)
			}(i)
		}
		wg.Wait()
		return errs
	}
	for i, err := range confirmConcurrent(req.CurrentVersion, req.Current.Digest) {
		if err != nil {
			t.Fatalf("concurrent initial confirm %d failed: %v", i, err)
		}
	}
	var confirmedVersions, auditCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM owner_requirement_versions
		WHERE requirement_id=$1 AND status='confirmed'`, req.ID).Scan(&confirmedVersions); err != nil || confirmedVersions != 1 {
		t.Fatalf("confirmed versions=%d err=%v", confirmedVersions, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs
		WHERE action='requirement.confirmed' AND entity_id=$1`, req.ID.String()).Scan(&auditCount); err != nil || auditCount != 1 {
		t.Fatalf("audit rows=%d err=%v", auditCount, err)
	}
	if _, err := repo.Confirm(ctx, buyerID, req.ID, req.CurrentVersion, req.Current.Digest); err != nil {
		t.Fatalf("sequential idempotent replay failed: %v", err)
	}
	editPreview := buyerworkflow.ParseRequest("خرید ۲ کیلو برنج طارم ایرانی تهران", products, time.Now())
	edited, err := repo.AddVersion(ctx, buyerID, req.ID, editPreview)
	if err != nil {
		t.Fatal(err)
	}
	for i, err := range confirmConcurrent(edited.CurrentVersion, edited.Current.Digest) {
		if err != nil {
			t.Fatalf("concurrent correction confirm %d failed: %v", i, err)
		}
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs
		WHERE action='requirement.confirmed' AND entity_id=$1`, req.ID.String()).Scan(&auditCount); err != nil || auditCount != 2 {
		t.Fatalf("audit rows after correction=%d err=%v", auditCount, err)
	}
	if _, err := repo.Confirm(ctx, buyerID, req.ID, 1, req.Current.Digest); err == nil {
		t.Fatal("replay of superseded requirement version was accepted")
	} else {
		var versionErr *postgres.RequirementVersionConflictError
		if !errors.As(err, &versionErr) {
			t.Fatalf("stale version replay error=%v, want RequirementVersionConflictError", err)
		}
	}
	if _, err := repo.Confirm(ctx, buyerID, req.ID, edited.CurrentVersion, "wrong-digest"); err == nil {
		t.Fatal("replay with wrong digest was accepted")
	} else {
		var digestErr *postgres.RequirementDigestConflictError
		if !errors.As(err, &digestErr) {
			t.Fatalf("wrong digest replay error=%v, want RequirementDigestConflictError", err)
		}
	}
	var phoneEnabled, riceEnabled bool
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE user_id=$1 AND product_id=$2`,
		buyerID, phone.ID).Scan(&phoneEnabled); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT buy_enabled FROM interests WHERE user_id=$1 AND product_id=$2`,
		buyerID, rice.ID).Scan(&riceEnabled); err != nil {
		t.Fatal(err)
	}
	if phoneEnabled || !riceEnabled {
		t.Fatalf("final authority phone=%v rice=%v", phoneEnabled, riceEnabled)
	}
}

func TestP1FF02RecoveryRetirementRejectsExactRawReplayAndAllowsNewerRevision(t *testing.T) {
	f := newRevisionFixture(t, -1009000000998)
	ctx := context.Background()
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	o := f.item("recovery-replay", 100, at)
	draft := f.draft(o, "recovery-original-draft")
	rev := &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: at, RawRevisionKey: "recovery-original-raw",
		Items: []*domain.Offer{o}, Matches: []*domain.OfferMatchResult{f.match(o, 1)},
		Drafts: []*domain.Conversation{draft},
	}
	if res, err := f.offers.ApplyListingRevision(ctx, rev); err != nil || !res.Applied {
		t.Fatalf("apply initial revision: %+v %v", res, err)
	}
	f.approveAndQueue(t, draft.ID, o)
	if _, err := f.db.Pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, f.source.ID); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewTelegramSourceRepo(f.db)
	if err := repo.MarkPeerGap(ctx, f.source.TelegramPeerID); err != nil {
		t.Fatal(err)
	}
	crawls := repo.Crawls()
	job, err := crawls.Claim(ctx)
	if err != nil || job == nil {
		t.Fatalf("claim recovery crawl: job=%+v err=%v", job, err)
	}
	job.ParentComplete, job.LinkedComplete = true, true
	if ok, err := crawls.CommitPage(ctx, job, 0, domain.CrawlProgress{}, true); err != nil || !ok {
		t.Fatalf("complete recovery crawl: ok=%v err=%v", ok, err)
	}
	var status string
	var liveMatches, activeDrafts, queuedOutbound, retirements int
	if err := f.db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, o.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1 AND invalidated_at IS NULL`, o.ID).Scan(&liveMatches); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversations WHERE offer_id=$1 AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED') AND invalidated_at IS NULL`, o.ID).Scan(&activeDrafts); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='queued'`, draft.ID).Scan(&queuedOutbound); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_message_retirements WHERE source_message_id='revision-message'`).Scan(&retirements); err != nil {
		t.Fatal(err)
	}
	if status != "expired" || liveMatches != 0 || activeDrafts != 0 || queuedOutbound != 0 || retirements != 1 {
		t.Fatalf("recovery retirement incomplete: status=%s liveMatches=%d activeDrafts=%d queued=%d tombstones=%d",
			status, liveMatches, activeDrafts, queuedOutbound, retirements)
	}
	// A new repository instance represents a restarted worker replaying the
	// identical raw revision. It must stay retired and must not restore any
	// listing, match, shortlist row or replacement draft.
	replayOffer := f.item("recovery-replay", 100, at)
	replay := &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: at, RawRevisionKey: "recovery-original-raw",
		Items: []*domain.Offer{replayOffer}, Matches: []*domain.OfferMatchResult{f.match(replayOffer, 1)},
		Drafts: []*domain.Conversation{f.draft(replayOffer, "recovery-replay-draft")},
	}
	res, err := postgres.NewOfferRepo(f.db).ApplyListingRevision(ctx, replay)
	if err != nil {
		t.Fatal(err)
	}
	if res.Applied || res.Replay || !res.Stale || !res.Retired {
		t.Fatalf("exact stale replay result=%+v, want stale retired rejection", res)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, o.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offers WHERE source_message_id='revision-message'`).Scan(&queuedOutbound); err != nil {
		t.Fatal(err)
	}
	offers := queuedOutbound
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1 AND invalidated_at IS NULL`, o.ID).Scan(&liveMatches); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversations WHERE offer_id=$1 AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED') AND invalidated_at IS NULL`, o.ID).Scan(&activeDrafts); err != nil {
		t.Fatal(err)
	}
	shortlist, err := f.matches.ListByUserID(ctx, buyerID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if status != "expired" || offers != 1 || liveMatches != 0 || activeDrafts != 0 || len(shortlist) != 0 || res.Retired == false {
		t.Fatalf("stale replay resurrected state: status=%s offers=%d liveMatches=%d activeDrafts=%d shortlist=%d res=%+v",
			status, offers, liveMatches, activeDrafts, len(shortlist), res)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_message_retirements WHERE source_message_id='revision-message'`).Scan(&retirements); err != nil || retirements != 1 {
		t.Fatalf("stale replay altered tombstone: count=%d err=%v", retirements, err)
	}
	// A genuinely newer revision supersedes the retirement and re-establishes
	// the listing, its fresh match and a new draft.
	newerAt := at.Add(time.Minute)
	newer := f.item("recovery-replay", 101, newerAt)
	newerRev := &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: newerAt, RawRevisionKey: "recovery-newer-raw",
		Items: []*domain.Offer{newer}, Matches: []*domain.OfferMatchResult{f.match(newer, 2)},
		Drafts: []*domain.Conversation{f.draft(newer, "recovery-newer-draft")},
	}
	res, err = postgres.NewOfferRepo(f.db).ApplyListingRevision(ctx, newerRev)
	if err != nil || !res.Applied || res.Stale || res.Retired {
		t.Fatalf("newer revision after retirement: result=%+v err=%v", res, err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, o.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1 AND invalidated_at IS NULL`, o.ID).Scan(&liveMatches); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversations WHERE offer_id=$1 AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED') AND invalidated_at IS NULL`, o.ID).Scan(&activeDrafts); err != nil {
		t.Fatal(err)
	}
	shortlist, err = f.matches.ListByUserID(ctx, buyerID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_message_retirements WHERE source_message_id='revision-message'`).Scan(&retirements); err != nil {
		t.Fatal(err)
	}
	if status != "active" || liveMatches != 1 || activeDrafts != 1 || len(shortlist) != 1 || retirements != 0 {
		t.Fatalf("newer revision not restored: status=%s liveMatches=%d activeDrafts=%d shortlist=%d tombstones=%d",
			status, liveMatches, activeDrafts, len(shortlist), retirements)
	}
}

func TestP1FF02LaterDurableObservationReopensRetiredMessage(t *testing.T) {
	peer := int64(-1009000000997)
	messageID := fmt.Sprintf("%d_901", peer)
	f := newRevisionFixture(t, peer)
	ctx := context.Background()
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	o := f.item("recovery-observe", 100, at)
	o.SourceMessageID = messageID
	rev := &postgres.ListingRevision{
		SourceMessageID: messageID, RevisionAt: at, RawRevisionKey: "observe-original-raw",
		Items: []*domain.Offer{o}, Matches: []*domain.OfferMatchResult{f.match(o, 1)},
		Drafts: []*domain.Conversation{f.draft(o, "observe-original-draft")},
	}
	if res, err := f.offers.ApplyListingRevision(ctx, rev); err != nil || !res.Applied {
		t.Fatalf("apply initial revision: %+v %v", res, err)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, f.source.ID); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewTelegramSourceRepo(f.db)
	crawls := repo.Crawls()
	if err := repo.MarkPeerGap(ctx, peer); err != nil {
		t.Fatal(err)
	}
	first, err := crawls.Claim(ctx)
	if err != nil || first == nil {
		t.Fatalf("claim first recovery: job=%+v err=%v", first, err)
	}
	first.ParentComplete, first.LinkedComplete = true, true
	if ok, err := crawls.CommitPage(ctx, first, 0, domain.CrawlProgress{}, true); err != nil || !ok {
		t.Fatalf("complete first recovery: ok=%v err=%v", ok, err)
	}
	var tombstones int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_message_retirements WHERE source_message_id=$1`, messageID).Scan(&tombstones); err != nil || tombstones != 1 {
		t.Fatalf("retirement tombstone count=%d err=%v", tombstones, err)
	}
	if err := repo.MarkPeerGap(ctx, peer); err != nil {
		t.Fatal(err)
	}
	second, err := crawls.Claim(ctx)
	if err != nil || second == nil || second.ID == first.ID {
		t.Fatalf("claim later recovery: job=%+v err=%v", second, err)
	}
	second.ParentComplete, second.LinkedComplete = true, true
	second.ObservedMessageIDs = []string{messageID}
	if ok, err := crawls.CommitPage(ctx, second, 0, domain.CrawlProgress{Scanned: 1}, true); err != nil || !ok {
		t.Fatalf("complete later observation crawl: ok=%v err=%v", ok, err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_message_retirements WHERE source_message_id=$1`, messageID).Scan(&tombstones); err != nil || tombstones != 0 {
		t.Fatalf("later observation did not clear tombstone: count=%d err=%v", tombstones, err)
	}
	replayOffer := f.item("recovery-observe", 100, at)
	replayOffer.SourceMessageID = messageID
	replay := &postgres.ListingRevision{
		SourceMessageID: messageID, RevisionAt: at, RawRevisionKey: "observe-original-raw",
		Items: []*domain.Offer{replayOffer}, Matches: []*domain.OfferMatchResult{f.match(replayOffer, 1)},
		Drafts: []*domain.Conversation{f.draft(replayOffer, "observe-reopened-draft")},
	}
	res, err := postgres.NewOfferRepo(f.db).ApplyListingRevision(ctx, replay)
	if err != nil || res.Retired || res.Stale {
		t.Fatalf("exact replay after later observation: result=%+v err=%v", res, err)
	}
	var status string
	var liveMatches, activeDrafts int
	if err := f.db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, o.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1 AND invalidated_at IS NULL`, o.ID).Scan(&liveMatches); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversations WHERE offer_id=$1 AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED') AND invalidated_at IS NULL`, o.ID).Scan(&activeDrafts); err != nil {
		t.Fatal(err)
	}
	shortlist, err := f.matches.ListByUserID(ctx, buyerID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if status != "active" || liveMatches != 1 || activeDrafts != 1 || len(shortlist) != 1 {
		t.Fatalf("later observation did not re-establish active state: status=%s liveMatches=%d drafts=%d shortlist=%d",
			status, liveMatches, activeDrafts, len(shortlist))
	}
}
