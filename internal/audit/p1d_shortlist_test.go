//go:build audit

package audit_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func p1dBuildShortlist(t *testing.T, b *p1cHTTPBrowser, requirementID uuid.UUID) *domain.ShortlistRun {
	t.Helper()
	code, body := b.do(t, http.MethodPost, "/api/v1/requirements/"+requirementID.String()+"/shortlist", nil)
	if code != http.StatusOK {
		t.Fatalf("shortlist status=%d body=%s", code, body)
	}
	var run domain.ShortlistRun
	decodeP1CData(t, body, &run)
	return &run
}

// B19: production HTTP and persistence compare only compatible live offers,
// explain deterministic ties and incomplete offers, isolate buyers and private
// evidence, and revoke recommendations when source access disappears.
func TestP1DShortlistCohortsRationaleIsolationAndRevocation(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1dadmin2", "P1dAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1dadmin2", "P1dAdminPass123!")
	ownerA := createP1CUser(t, admin, "buyer", "p1d_short_a", "P1dBuyerPass123!")
	ownerB := createP1CUser(t, admin, "buyer", "p1d_short_b", "P1dBuyerPass123!")
	buyerA := newP1CBrowser(t, base)
	buyerA.login(t, "p1d_short_a", "P1dBuyerPass123!")
	buyerB := newP1CBrowser(t, base)
	buyerB.login(t, "p1d_short_b", "P1dBuyerPass123!")
	productRepo := postgres.NewProductRepo(db)
	phone := &domain.Product{ID: uuid.New(), Name: "آیفون ۱۵ پرو", NormalizedName: "آیفون ۱۵ پرو", Model: "15 Pro"}
	tablet := &domain.Product{ID: uuid.New(), Name: "تبلت سامسونگ", NormalizedName: "تبلت سامسونگ"}
	for _, p := range []*domain.Product{phone, tablet} {
		if err := productRepo.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	source := buyerSource(t, db, ownerA, -1007001, "p1d comparison source")
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, source.ID, ownerB); err != nil {
		t.Fatal(err)
	}
	offers := []*domain.Offer{
		listing(t, db, phone, source.ID, "p1d-a1", 411, price(80), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-a2", 412, price(90), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-a3", 413, price(80), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-a4", 423, price(95), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-rial1", 414, price(850), domain.CurrencyRial, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-rial2", 415, price(860), domain.CurrencyRial, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-pack", 416, price(150), domain.CurrencyToman, "pack", size(2), 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-unknown-price", 417, nil, domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-unknown-basis", 418, price(70), domain.CurrencyToman, "", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-used", 419, price(70), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-mashhad", 420, price(70), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-expired", 421, price(70), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusExpired),
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET condition='used_good' WHERE id=$1`, offers[9].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET seller_city='مشهد' WHERE id=$1`, offers[10].ID); err != nil {
		t.Fatal(err)
	}
	reqA, _ := confirmedRequirement(t, db, ownerA, "خرید ۲ عدد آیفون ۱۵ پرو نو تا ۱۰۰ تومان تهران", []domain.Product{*phone})
	run := p1dBuildShortlist(t, buyerA, reqA.ID)
	if run.Abstained || run.RequirementVersion != 1 || run.CohortKey != "IRR_TOMAN|unit|0" ||
		run.SampleSize != 4 || len(run.Items) != 6 {
		t.Fatalf("baseline shortlist=%+v", run)
	}
	if run.Items[0].Tied != true || run.Items[0].Rank != 1 || run.Items[0].Rationale == "" ||
		run.Items[0].UnitPriceToman == nil || *run.Items[0].UnitPriceToman != 80 {
		t.Fatalf("tied lowest rationale/rank=%+v", run.Items[0])
	}
	byID := map[uuid.UUID]domain.ShortlistItem{}
	for _, item := range run.Items {
		byID[item.OfferID] = item
	}
	for _, excluded := range []uuid.UUID{offers[9].ID, offers[10].ID, offers[11].ID} {
		if _, ok := byID[excluded]; ok {
			t.Fatalf("excluded offer leaked into shortlist: %s", excluded)
		}
	}
	if byID[offers[7].ID].ClarificationRequired != true || byID[offers[7].ID].Rationale == "" {
		t.Fatalf("unknown price offer not clarified: %+v", byID[offers[7].ID])
	}
	if byID[offers[8].ID].ClarificationRequired != true {
		t.Fatalf("unknown basis offer not clarified: %+v", byID[offers[8].ID])
	}
	alternatives := map[string]domain.ShortlistCohort{}
	for _, alt := range run.Alternatives {
		alternatives[alt.Key] = alt
	}
	if alternatives["IRR_TOMAN|pack|2"].SampleSize != 1 || alternatives["IRR_TOMAN|pack|2"].MedianToman == nil ||
		*alternatives["IRR_TOMAN|pack|2"].MedianToman != 75 {
		t.Fatalf("pack cohort normalization=%+v", alternatives["IRR_TOMAN|pack|2"])
	}
	if alternatives["IRR_RIAL|unit|0"].SampleSize != 2 || alternatives["IRR_RIAL|unit|0"].MedianToman == nil ||
		*alternatives["IRR_RIAL|unit|0"].MedianToman != 85 {
		t.Fatalf("rial cohort was not kept separate: %+v", alternatives["IRR_RIAL|unit|0"])
	}
	if run.Uncertainty == "" {
		t.Fatal("tied/incomplete uncertainty was not explained")
	}

	// Inbox notification is owner-scoped.
	code, body := buyerA.do(t, http.MethodGet, "/api/v1/inbox", nil)
	if code != http.StatusOK {
		t.Fatalf("inbox A status=%d body=%s", code, body)
	}
	var inboxA []map[string]any
	decodeP1CData(t, body, &inboxA)
	if len(inboxA) != 1 || inboxA[0]["kind"] != "shortlist_ready" {
		t.Fatalf("owner A inbox=%+v", inboxA)
	}
	code, body = buyerB.do(t, http.MethodGet, "/api/v1/inbox", nil)
	if code != http.StatusOK {
		t.Fatalf("inbox B status=%d body=%s", code, body)
	}
	var inboxB []map[string]any
	decodeP1CData(t, body, &inboxB)
	if len(inboxB) != 0 {
		t.Fatalf("owner B saw owner A inbox=%+v", inboxB)
	}

	// Private verified evidence for A excludes the unavailable offer only from A.
	convA := buyerConversation(t, db, ownerA, offers[0], 411, domain.ConvStateAwaitingApproval)
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/claims", map[string]any{
		"offer_id": offers[0].ID, "seller_id": 411, "field": "availability", "value_text": "unavailable",
		"provenance": "seller_message", "evidence_message_id": "p1d-avail-a", "source_message_id": offers[0].SourceMessageID,
	})
	if code != http.StatusCreated {
		t.Fatalf("create claim status=%d body=%s", code, body)
	}
	var claim domain.SellerClaim
	decodeP1CData(t, body, &claim)
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/claims/"+claim.ID.String()+"/review",
		map[string]any{"approve": true, "note": "confirmed privately", "version": claim.Version})
	if code != http.StatusOK {
		t.Fatalf("review claim status=%d body=%s", code, body)
	}
	code, body = buyerB.do(t, http.MethodPost, "/api/v1/claims/"+claim.ID.String()+"/review",
		map[string]any{"approve": true, "note": "cross buyer", "version": claim.Version + 1})
	if code == http.StatusOK {
		t.Fatalf("buyer B reviewed buyer A private claim: %s", body)
	}
	code, body = buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+convA.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B list claims status=%d body=%s", code, body)
	}
	var bClaims []domain.SellerClaim
	decodeP1CData(t, body, &bClaims)
	if len(bClaims) != 0 {
		t.Fatalf("buyer B saw buyer A private claims: %+v", bClaims)
	}
	runA := p1dBuildShortlist(t, buyerA, reqA.ID)
	if runA.Abstained || len(runA.Items) != 5 {
		t.Fatalf("owner A unavailable claim did not remove offer: %+v", runA)
	}
	for _, item := range runA.Items {
		if item.OfferID == offers[0].ID {
			t.Fatal("approved unavailable offer stayed actionable for owner A")
		}
	}
	reqB, _ := confirmedRequirement(t, db, ownerB, "خرید ۲ عدد آیفون ۱۵ پرو نو تا 100 تومان تهران", []domain.Product{*phone})
	runB := p1dBuildShortlist(t, buyerB, reqB.ID)
	if runB.Abstained || len(runB.Items) != 6 {
		t.Fatalf("buyer B shortlist was affected by A private claim: %+v", runB)
	}
	foundA1 := false
	for _, item := range runB.Items {
		if item.OfferID == offers[0].ID {
			foundA1 = true
		}
	}
	if !foundA1 {
		t.Fatalf("buyer B lost offer due to A private evidence: %+v", runB)
	}

	// Repricing is read live and invalidates the previous recommendation action.
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET price_amount=60 WHERE id=$1`, offers[1].ID); err != nil {
		t.Fatal(err)
	}
	repriced := p1dBuildShortlist(t, buyerA, reqA.ID)
	if repriced.Items[0].OfferID != offers[1].ID || repriced.Items[0].UnitPriceToman == nil ||
		*repriced.Items[0].UnitPriceToman != 60 {
		t.Fatalf("repriced recommendation=%+v", repriced.Items[0])
	}

	// Insufficient comparison evidence abstains honestly.
	single := listing(t, db, tablet, source.ID, "p1d-single", 422, price(500), domain.CurrencyToman, "unit", nil, 5, domain.ListingStatusActive)
	_ = single
	reqTablet, _ := confirmedRequirement(t, db, ownerA, "خرید ۱ عدد تبلت سامسونگ تهران", []domain.Product{*tablet})
	abstained := p1dBuildShortlist(t, buyerA, reqTablet.ID)
	if !abstained.Abstained || abstained.Reason == "" || len(abstained.Items) != 0 {
		t.Fatalf("single-offer shortlist did not abstain: %+v", abstained)
	}

	// Revoking buyer access to the source blocks live recommendations.
	if _, err := db.Pool.Exec(ctx, `DELETE FROM source_assignments WHERE source_id=$1 AND buyer_id=$2`, source.ID, ownerB); err != nil {
		t.Fatal(err)
	}
	revoked := p1dBuildShortlist(t, buyerB, reqB.ID)
	if !revoked.Abstained || len(revoked.Items) != 0 {
		t.Fatalf("revoked buyer still received recommendations: %+v", revoked)
	}
	// A source revision gap fences all live recommendations from that source.
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET reconciliation_required_at=NOW() WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	gapped := p1dBuildShortlist(t, buyerA, reqA.ID)
	if !gapped.Abstained || len(gapped.Items) != 0 {
		t.Fatalf("reconciliation-gapped source still recommended offers: %+v", gapped)
	}
}

// B19: a requirement confirmation racing a shortlist publication wins the fence;
// the obsolete run is not persisted and cannot certify old terms.
func TestP1DConcurrentRequirementConfirmationFencesShortlistPublication(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	owner := buyerID
	activeBuyer(t, db, owner, "p1d_fence_owner")
	p := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, owner, -1007101, "p1d fence source")
	listing(t, db, p, source.ID, "p1d-fence-a", 431, price(80), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	listing(t, db, p, source.ID, "p1d-fence-b", 432, price(90), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	req, _ := confirmedRequirement(t, db, owner, "خرید ۲ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", []domain.Product{*p})
	repo := postgres.NewOwnerRequestRepo(db)
	// Create the next immutable draft version through the production repository.
	previewText := "خرید ۳ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران"
	preview := p1dPreviewForTest(t, db, owner, req.ID, previewText, p)
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT 1 FROM owner_requirements WHERE id=$1 AND owner_id=$2 FOR UPDATE`, req.ID, owner); err != nil {
		t.Fatal(err)
	}
	confirmDone := make(chan error, 1)
	go func() {
		_, err := repo.Confirm(ctx, owner, req.ID, preview.CurrentVersion, preview.Current.Digest)
		confirmDone <- err
	}()
	time.Sleep(150 * time.Millisecond)
	buildDone := make(chan error, 1)
	go func() {
		_, err := postgres.NewShortlistRepo(db).Build(ctx, owner, req.ID)
		buildDone <- err
	}()
	time.Sleep(150 * time.Millisecond)
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err = <-confirmDone; err != nil {
		t.Fatalf("concurrent confirmation failed: %v", err)
	}
	if err = <-buildDone; err == nil {
		t.Fatal("shortlist published across a concurrent requirement confirmation")
	}
	var staleRuns int
	if err = db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM shortlist_runs WHERE requirement_id=$1 AND requirement_version=1`, req.ID).Scan(&staleRuns); err != nil || staleRuns != 0 {
		t.Fatalf("stale requirement run persisted=%d err=%v", staleRuns, err)
	}
}

func p1dPreviewForTest(t *testing.T, db *postgres.DB, owner, requirementID uuid.UUID, text string, p *domain.Product) *domain.OwnerRequirement {
	t.Helper()
	parsed := buyerworkflow.ParseRequest(text, []domain.Product{*p}, time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	if !parsed.Ready() {
		t.Fatalf("preview fixture not ready: %+v", parsed.Clarifications)
	}
	updated, err := postgres.NewOwnerRequestRepo(db).AddVersion(context.Background(), owner, requirementID, parsed)
	if err != nil {
		t.Fatal(err)
	}
	return updated
}
