//go:build audit

package audit_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// B24 access contract:
//   - buyer reads of seller-scoped data require an active buyer account, a live
//     source, an explicit assignment and matching conversation/offer provenance;
//   - buyer-owned requirement history remains readable when a source grant is
//     removed or paused, but it abstains from live seller data;
//   - administrator archive reads are the audited privileged path (covered by
//     TestPrivilegedReadAudit in internal/api);
//   - legacy rows without provenance never widen a buyer's view.
type accessFixture struct {
	db       *postgres.DB
	a, b     uuid.UUID
	source   *domain.TelegramSource
	product  *domain.Product
	offerA   *domain.Offer
	offerB   *domain.Offer
	convA    *domain.Conversation
	convB    *domain.Conversation
	reqA     *domain.OwnerRequirement
	reqB     *domain.OwnerRequirement
	claimA   *domain.SellerClaim
	quoteA   *domain.SellerQuote
	approval *domain.ActionApproval
}

func newAccessFixture(t *testing.T) *accessFixture {
	t.Helper()
	ctx := context.Background()
	db := database(t, true)
	f := &accessFixture{db: db, a: buyerID, b: uuid.New()}
	activeBuyer(t, db, f.a, "b24_buyer_a")
	activeBuyer(t, db, f.b, "b24_buyer_b")
	f.product = product(t, db, "آیفون ۱۵ پرو")
	f.source = buyerSource(t, db, f.a, -1002400, "b24 shared source")
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, f.source.ID, f.b); err != nil {
		t.Fatal(err)
	}
	f.offerA = listing(t, db, f.product, f.source.ID, "b24a", 401, price(90_000_000),
		domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	f.offerB = listing(t, db, f.product, f.source.ID, "b24b", 402, price(95_000_000),
		domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	const request = "خرید ۲ عدد آیفون ۱۵ پرو تا ۹۸۰۰۰۰۰۰ تومان تهران تا ۳ روز"
	f.reqA, _ = confirmedRequirement(t, db, f.a, request, []domain.Product{*f.product})
	f.reqB, _ = confirmedRequirement(t, db, f.b, request, []domain.Product{*f.product})
	f.convA = buyerConversation(t, db, f.a, f.offerA, 401, domain.ConvStateAwaitingApproval)
	f.convB = buyerConversation(t, db, f.b, f.offerA, 401, domain.ConvStateAwaitingApproval)

	f.claimA = &domain.SellerClaim{ConversationID: f.convA.ID, OwnerID: f.a, OfferID: f.offerA.ID,
		SellerID: 401, SourceMessageID: f.offerA.SourceMessageID, EvidenceMessageID: "b24-evidence-a",
		Field: "availability", ValueText: "available"}
	if err := postgres.NewEvidenceRepo(db).CreateClaim(ctx, f.claimA); err != nil {
		t.Fatal(err)
	}
	quote, err := postgres.NewQuoteRepo(db).RecordSellerQuote(ctx, &domain.SellerQuote{
		ConversationID: f.convA.ID, OwnerID: f.a, SellerID: 401,
		PriceAmount: 90_000_000, PriceCurrency: domain.CurrencyToman, PriceBasis: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	f.quoteA = quote
	f.approval = &domain.ActionApproval{OwnerID: f.a, ActionType: "contact",
		ActionDigest: "b24-contact-digest", Terms: []byte(`{"synthetic":true}`),
		ExpiresAt: time.Now().Add(time.Hour)}
	if err = postgres.NewActionApprovalRepo(db).CreateRequest(ctx, f.approval); err != nil {
		t.Fatal(err)
	}

	for _, buyer := range []struct {
		id  uuid.UUID
		req *domain.OwnerRequirement
	}{{f.a, f.reqA}, {f.b, f.reqB}} {
		var interestID uuid.UUID
		if err = db.Pool.QueryRow(ctx, `SELECT activated_interest_id FROM owner_requirement_versions
			WHERE requirement_id=$1 AND version=$2`, buyer.req.ID, buyer.req.CurrentVersion).Scan(&interestID); err != nil {
			t.Fatal(err)
		}
		for _, offer := range []*domain.Offer{f.offerA, f.offerB} {
			if buyer.id == f.b && offer.ID == f.offerB.ID {
				continue
			}
			if err = postgres.NewMatchResultRepo(db).Create(ctx, &domain.OfferMatchResult{
				OfferID: offer.ID, InterestID: &interestID, UserID: buyer.id, ProductID: f.product.ID,
				MatchScore: 0.9, MatchExplanation: "fixture", Decision: "eligible"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	return f
}

func (f *accessFixture) setAssignment(t *testing.T, present bool) {
	t.Helper()
	var err error
	if present {
		_, err = f.db.Pool.Exec(context.Background(),
			`INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2) ON CONFLICT DO NOTHING`,
			f.source.ID, f.a)
	} else {
		_, err = f.db.Pool.Exec(context.Background(),
			`DELETE FROM source_assignments WHERE source_id=$1 AND buyer_id=$2`, f.source.ID, f.a)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func (f *accessFixture) setSourceStatus(t *testing.T, status domain.IngestionStatus) {
	t.Helper()
	if _, err := f.db.Pool.Exec(context.Background(),
		`UPDATE telegram_sources SET ingestion_status=$2 WHERE id=$1`, f.source.ID, status); err != nil {
		t.Fatal(err)
	}
}

func (f *accessFixture) setUser(t *testing.T, id uuid.UUID, active bool, role string) {
	t.Helper()
	if _, err := f.db.Pool.Exec(context.Background(),
		`UPDATE users SET active=$2,role=$3 WHERE id=$1`, id, active, role); err != nil {
		t.Fatal(err)
	}
}

func TestBuyerAccessContractLiveAndArchive(t *testing.T) {
	ctx := context.Background()
	f := newAccessFixture(t)
	ownerRepo := postgres.NewOwnerRequestRepo(f.db)
	claimRepo := postgres.NewEvidenceRepo(f.db)
	quoteRepo := postgres.NewQuoteRepo(f.db)
	approvalRepo := postgres.NewActionApprovalRepo(f.db)
	matchRepo := postgres.NewMatchResultRepo(f.db)
	offerRepo := postgres.NewOfferRepo(f.db)
	shortlistRepo := postgres.NewShortlistRepo(f.db)

	t.Run("two buyers are isolated", func(t *testing.T) {
		if _, err := ownerRepo.Get(ctx, f.a, f.reqA.ID); err != nil {
			t.Fatalf("owner read: %v", err)
		}
		if _, err := ownerRepo.Get(ctx, f.b, f.reqA.ID); !errors.Is(err, postgres.ErrRequirementNotFound) {
			t.Fatalf("cross-buyer requirement read = %v", err)
		}
		if _, err := shortlistRepo.Build(ctx, f.b, f.reqA.ID); err == nil {
			t.Fatal("cross-buyer shortlist was built")
		}
		if claims, err := claimRepo.ListClaims(ctx, f.b, f.convA.ID); err != nil || len(claims) != 0 {
			t.Fatalf("cross-buyer claims=%d err=%v", len(claims), err)
		}
		if _, err := claimRepo.ReviewClaimVersion(ctx, f.b, f.claimA.ID, currentClaimVersion(t, f.db, f.claimA.ID), true, "wrong owner"); err == nil {
			t.Fatal("cross-buyer claim review was accepted")
		}
		if value, ok, err := claimRepo.VerifiedValue(ctx, f.b, f.convA.ID, "availability"); err != nil || ok || value != "" {
			t.Fatalf("cross-buyer verified value=%q ok=%v err=%v", value, ok, err)
		}
		if quotes, err := quoteRepo.ListQuotes(ctx, f.b, f.convA.ID); err != nil || len(quotes) != 0 {
			t.Fatalf("cross-buyer quotes=%d err=%v", len(quotes), err)
		}
		if _, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: f.convA.ID,
			OwnerID: f.b, SellerID: 401, PriceAmount: 80_000_000, PriceCurrency: domain.CurrencyToman,
			PriceBasis: "unit"}); err == nil {
			t.Fatal("cross-buyer quote write was accepted")
		}
		if _, err := approvalRepo.Consume(ctx, f.b, f.approval.ID, f.approval.ActionDigest); !errors.Is(err, postgres.ErrApprovalNotFound) {
			t.Fatalf("cross-buyer approval = %v", err)
		}
		matchesA, err := matchRepo.ListByUserID(ctx, f.a, 10, 0)
		if err != nil || len(matchesA) != 2 {
			t.Fatalf("buyer A matches=%d err=%v", len(matchesA), err)
		}
		matchesB, err := matchRepo.ListByUserID(ctx, f.b, 10, 0)
		if err != nil || len(matchesB) != 1 || matchesB[0].UserID != f.b {
			t.Fatalf("buyer B matches=%+v err=%v", matchesB, err)
		}
		// A shared source with two explicit grants is intentionally visible to
		// both buyers; isolation applies to private conversations and claims.
		if offer, err := offerRepo.GetByIDForUser(ctx, f.offerA.ID, f.b); err != nil || offer == nil {
			t.Fatalf("shared grant offer=%+v err=%v", offer, err)
		}
	})

	t.Run("removed assignment closes live seller data", func(t *testing.T) {
		f.setAssignment(t, false)
		defer f.setAssignment(t, true)
		if offer, err := offerRepo.GetByIDForUser(ctx, f.offerA.ID, f.a); err != nil || offer != nil {
			t.Fatalf("offer after assignment removal=%+v err=%v", offer, err)
		}
		offers, _, err := offerRepo.List(ctx, postgres.OfferFilter{AssignedUserID: &f.a})
		if err != nil || len(offers) != 0 {
			t.Fatalf("assigned offer list=%d err=%v", len(offers), err)
		}
		if claims, err := claimRepo.ListClaims(ctx, f.a, f.convA.ID); err != nil || len(claims) != 0 {
			t.Fatalf("claims after removal=%d err=%v", len(claims), err)
		}
		if quotes, err := quoteRepo.ListQuotes(ctx, f.a, f.convA.ID); err != nil || len(quotes) != 0 {
			t.Fatalf("quotes after removal=%d err=%v", len(quotes), err)
		}
		if _, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: f.convA.ID,
			OwnerID: f.a, SellerID: 401, PriceAmount: 89_000_000, PriceCurrency: domain.CurrencyToman,
			PriceBasis: "unit"}); err == nil {
			t.Fatal("quote write survived assignment removal")
		}
		if err := claimRepo.CreateClaim(ctx, &domain.SellerClaim{ConversationID: f.convA.ID, OwnerID: f.a,
			OfferID: f.offerA.ID, SellerID: 401, SourceMessageID: f.offerA.SourceMessageID,
			EvidenceMessageID: "b24-after-removal", Field: "availability", ValueText: "unavailable"}); err == nil {
			t.Fatal("claim write survived assignment removal")
		}
		if matches, err := matchRepo.ListByUserID(ctx, f.a, 10, 0); err != nil || len(matches) != 0 {
			t.Fatalf("matches after removal=%d err=%v", len(matches), err)
		}
		// The requirement is buyer-owned input, but the shortlist abstains
		// instead of serving a historical snapshot.
		if _, err := ownerRepo.Get(ctx, f.a, f.reqA.ID); err != nil {
			t.Fatalf("requirement archive read: %v", err)
		}
		run, err := shortlistRepo.Build(ctx, f.a, f.reqA.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !run.Abstained || len(run.Items) != 0 {
			t.Fatalf("shortlist after removal abstained=%v items=%d", run.Abstained, len(run.Items))
		}
	})

	t.Run("paused source closes live seller data", func(t *testing.T) {
		f.setSourceStatus(t, domain.IngestionStatusPaused)
		defer f.setSourceStatus(t, domain.IngestionStatusActive)
		if offer, err := offerRepo.GetByIDForUser(ctx, f.offerA.ID, f.a); err != nil || offer != nil {
			t.Fatalf("offer after pause=%+v err=%v", offer, err)
		}
		if claims, err := claimRepo.ListClaims(ctx, f.a, f.convA.ID); err != nil || len(claims) != 0 {
			t.Fatalf("claims after pause=%d err=%v", len(claims), err)
		}
		if quotes, err := quoteRepo.ListQuotes(ctx, f.a, f.convA.ID); err != nil || len(quotes) != 0 {
			t.Fatalf("quotes after pause=%d err=%v", len(quotes), err)
		}
		if _, err := claimRepo.ReviewClaimVersion(ctx, f.a, f.claimA.ID, currentClaimVersion(t, f.db, f.claimA.ID), true, "paused source"); err == nil {
			t.Fatal("claim review survived source pause")
		}
		if _, err := ownerRepo.Get(ctx, f.a, f.reqA.ID); err != nil {
			t.Fatalf("requirement read after pause: %v", err)
		}
		run, err := shortlistRepo.Build(ctx, f.a, f.reqA.ID)
		if err != nil || !run.Abstained || len(run.Items) != 0 {
			t.Fatalf("shortlist after pause run=%+v err=%v", run, err)
		}
	})

	t.Run("disabled account and role change revoke buyer authority", func(t *testing.T) {
		f.setUser(t, f.a, false, "buyer")
		defer f.setUser(t, f.a, true, "buyer")
		if _, err := ownerRepo.Get(ctx, f.a, f.reqA.ID); !errors.Is(err, postgres.ErrRequirementNotFound) {
			t.Fatalf("disabled requirement read = %v", err)
		}
		if list, err := ownerRepo.List(ctx, f.a); err != nil || len(list) != 0 {
			t.Fatalf("disabled requirement list=%d err=%v", len(list), err)
		}
		if inbox, err := ownerRepo.Inbox(ctx, f.a, 20); err != nil || len(inbox) != 0 {
			t.Fatalf("disabled inbox=%d err=%v", len(inbox), err)
		}
		if offer, err := offerRepo.GetByIDForUser(ctx, f.offerA.ID, f.a); err != nil || offer != nil {
			t.Fatalf("disabled offer=%+v err=%v", offer, err)
		}
		if matches, err := matchRepo.ListByUserID(ctx, f.a, 10, 0); err != nil || len(matches) != 0 {
			t.Fatalf("disabled matches=%d err=%v", len(matches), err)
		}
		if claims, err := claimRepo.ListClaims(ctx, f.a, f.convA.ID); err != nil || len(claims) != 0 {
			t.Fatalf("disabled claims=%d err=%v", len(claims), err)
		}
		if _, err := claimRepo.ReviewClaimVersion(ctx, f.a, f.claimA.ID, currentClaimVersion(t, f.db, f.claimA.ID), true, "disabled"); !errors.Is(err, postgres.ErrBuyerNotActive) {
			t.Fatalf("disabled claim review = %v", err)
		}
		if _, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: f.convA.ID,
			OwnerID: f.a, SellerID: 401, PriceAmount: 88_000_000, PriceCurrency: domain.CurrencyToman,
			PriceBasis: "unit"}); !errors.Is(err, postgres.ErrBuyerNotActive) {
			t.Fatalf("disabled quote write = %v", err)
		}
		if _, err := approvalRepo.Approve(ctx, f.a, f.approval.ID, f.approval.ActionDigest); !errors.Is(err, postgres.ErrApprovalNotFound) {
			t.Fatalf("disabled approval = %v", err)
		}
		if matches, err := matchRepo.ListByUserID(ctx, f.b, 10, 0); err != nil || len(matches) != 1 {
			t.Fatalf("other buyer matches=%d err=%v", len(matches), err)
		}
		f.setUser(t, f.a, true, "admin")
		if _, err := ownerRepo.Get(ctx, f.a, f.reqA.ID); !errors.Is(err, postgres.ErrRequirementNotFound) {
			t.Fatalf("non-buyer requirement read = %v", err)
		}
		if _, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: f.convA.ID,
			OwnerID: f.a, SellerID: 401, PriceAmount: 88_000_000, PriceCurrency: domain.CurrencyToman,
			PriceBasis: "unit"}); !errors.Is(err, postgres.ErrBuyerNotActive) {
			t.Fatalf("non-buyer quote write = %v", err)
		}
	})

	t.Run("legacy provenance never widens access", func(t *testing.T) {
		legacy := &domain.Offer{ProductID: &f.product.ID, SourceMessageID: "b24_legacy",
			SourceItemKey: "legacy", SourceRevisionAt: time.Now().UTC().Add(-24 * time.Hour),
			SellerID: 403, Brand: "Apple", Model: f.product.Name, Condition: domain.ConditionNew,
			Quantity: 10, PriceAmount: price(80_000_000), PriceCurrency: domain.CurrencyToman,
			PriceBasis: "unit", PriceConfidence: 0.9, ExtractionConfidence: 0.9,
			SellerCity: "تهران", ListingStatus: domain.ListingStatusActive}
		if err := offerRepo.Create(ctx, legacy); err != nil {
			t.Fatal(err)
		}
		if offer, err := offerRepo.GetByIDForUser(ctx, legacy.ID, f.b); err != nil || offer != nil {
			t.Fatalf("legacy offer read=%+v err=%v", offer, err)
		}
		conv := buyerConversation(t, f.db, f.b, legacy, 403, domain.ConvStateAwaitingApproval)
		if _, err := quoteRepo.RecordSellerQuote(ctx, &domain.SellerQuote{ConversationID: conv.ID,
			OwnerID: f.b, SellerID: 403, PriceAmount: 80_000_000, PriceCurrency: domain.CurrencyToman,
			PriceBasis: "unit"}); err == nil {
			t.Fatal("legacy conversation accepted a quote")
		}
		if err := claimRepo.CreateClaim(ctx, &domain.SellerClaim{ConversationID: conv.ID, OwnerID: f.b,
			OfferID: legacy.ID, SellerID: 403, SourceMessageID: legacy.SourceMessageID,
			EvidenceMessageID: "b24-legacy-claim", Field: "availability", ValueText: "available"}); err == nil {
			t.Fatal("legacy conversation accepted a claim")
		}
		var interestID uuid.UUID
		if err := f.db.Pool.QueryRow(ctx, `SELECT activated_interest_id FROM owner_requirement_versions
			WHERE requirement_id=$1 AND version=$2`, f.reqB.ID, f.reqB.CurrentVersion).Scan(&interestID); err != nil {
			t.Fatal(err)
		}
		if err := matchRepo.Create(ctx, &domain.OfferMatchResult{OfferID: legacy.ID, InterestID: &interestID,
			UserID: f.b, ProductID: f.product.ID, MatchScore: 0.9, MatchExplanation: "legacy",
			Decision: "eligible"}); err != nil {
			t.Fatal(err)
		}
		if matches, err := matchRepo.ListByUserID(ctx, f.b, 10, 0); err != nil || len(matches) != 1 {
			t.Fatalf("legacy match leaked: %d err=%v", len(matches), err)
		}
	})
}
