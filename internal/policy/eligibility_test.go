package policy

import (
	"testing"

	"github.com/perso/perso-mind/internal/domain"
)

func TestBuyerCanActRequiresActiveBuyerRole(t *testing.T) {
	for _, tc := range []struct {
		active bool
		role   domain.UserRole
		want   bool
	}{
		{true, domain.RoleBuyer, true},
		{false, domain.RoleBuyer, false},
		{true, domain.RoleAdmin, false},
		{true, domain.RoleSuperAdmin, false},
	} {
		if got := BuyerCanAct(tc.active, tc.role); got != tc.want {
			t.Fatalf("BuyerCanAct(%v,%q)=%v, want %v", tc.active, tc.role, got, tc.want)
		}
	}
}

func TestInterestMatchesOfferNormalizesRialAndCity(t *testing.T) {
	max := int64(1000)
	quantity := 2
	interest := domain.Interest{BuyEnabled: true, MaxPriceAmount: &max, MinQuantity: &quantity, PreferredCity: " تهران "}
	trials := []domain.Offer{
		{PriceAmount: ptr(int64(10000)), PriceCurrency: domain.CurrencyRial, PriceBasis: "unit", Quantity: 2, SellerCity: "تهران"},
		{PriceAmount: ptr(int64(10010)), PriceCurrency: domain.CurrencyRial, PriceBasis: "unit", Quantity: 2, SellerCity: "تهران"},
	}
	if !InterestMatchesOffer(interest, &trials[0]) {
		t.Fatal("expected equivalent rial price and normalized city to match")
	}
	if InterestMatchesOffer(interest, &trials[1]) {
		t.Fatal("price above the normalized maximum must not match")
	}
}

func ptr[T any](value T) *T { return &value }

func TestInterestRequiresAttributesAndExactRialLimit(t *testing.T) {
	interest := domain.Interest{
		BuyEnabled:         true,
		MaxPriceAmount:     ptr(int64(100)),
		RequiredAttributes: []byte(`{"manufacturer":"A"}`),
	}
	offer := domain.Offer{Manufacturer: "A", PriceAmount: ptr(int64(1000)), PriceCurrency: domain.CurrencyRial, PriceBasis: "unit"}
	if !InterestMatchesOffer(interest, &offer) {
		t.Fatal("expected exact price and manufacturer to match")
	}
	offer.PriceAmount = ptr(int64(1001))
	if InterestMatchesOffer(interest, &offer) {
		t.Fatal("one rial above the limit must exclude the offer")
	}
	offer.PriceAmount = ptr(int64(1000))
	offer.Manufacturer = "B"
	if InterestMatchesOffer(interest, &offer) {
		t.Fatal("different manufacturer must exclude the offer")
	}
	interest.RequiredAttributes = []byte(`{"unsupported":"B"}`)
	if InterestMatchesOffer(interest, &offer) {
		t.Fatal("unknown requirement must be held out of matching")
	}
}

func TestEvaluateInterestDistinguishesUnknownFromExcluded(t *testing.T) {
	cap := int64(1000)
	interest := domain.Interest{BuyEnabled: true, MaxPriceAmount: &cap, PreferredCity: "تهران"}
	for _, tc := range []struct {
		name  string
		offer domain.Offer
		want  MatchDecision
	}{
		{"unknown price", domain.Offer{PriceCurrency: domain.CurrencyToman, SellerCity: "تهران"}, DecisionUnknown},
		{"unknown basis", domain.Offer{PriceAmount: ptr(cap), PriceCurrency: domain.CurrencyToman, PriceBasis: "estimate", SellerCity: "تهران"}, DecisionUnknown},
		{"unknown city", domain.Offer{PriceAmount: ptr(cap), PriceCurrency: domain.CurrencyToman, PriceBasis: "unit"}, DecisionUnknown},
		{"over cap", domain.Offer{PriceAmount: ptr(cap + 1), PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", SellerCity: "تهران"}, DecisionExcluded},
		{"under cap", domain.Offer{PriceAmount: ptr(cap), PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", SellerCity: "تهران"}, DecisionEligible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := EvaluateInterest(interest, &tc.offer).Decision; got != tc.want {
				t.Fatalf("decision = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEvaluateInterestPackBasisComparesTotalAgainstUnitCap(t *testing.T) {
	cap := int64(1000)
	pack := 12
	interest := domain.Interest{BuyEnabled: true, MaxPriceAmount: &cap}
	offer := domain.Offer{PriceAmount: ptr(int64(12_000)), PriceCurrency: domain.CurrencyToman, PriceBasis: "pack", PackSize: &pack}
	if !EvaluateInterest(interest, &offer).Eligible() {
		t.Fatal("a 12-pack exactly at the per-unit cap must be eligible")
	}
	offer.PriceAmount = ptr(int64(12_001))
	if EvaluateInterest(interest, &offer).Decision != DecisionExcluded {
		t.Fatal("one Toman over the pack total must be excluded")
	}
	offer.PackSize = nil
	if EvaluateInterest(interest, &offer).Decision != DecisionUnknown {
		t.Fatal("pack price without a pack size must be unknown")
	}
}

func TestEvaluateInterestLargeRialValuesDoNotOverflow(t *testing.T) {
	// The cap is denominated in Toman; compare against its exact rial
	// equivalent without overflowing int64 during the conversion.
	capToman := int64(900_000_000_000_000_000)
	interest := domain.Interest{BuyEnabled: true, MaxPriceAmount: &capToman}
	offer := domain.Offer{PriceAmount: ptr(capToman * 10), PriceCurrency: domain.CurrencyRial, PriceBasis: "unit"}
	if !EvaluateInterest(interest, &offer).Eligible() {
		t.Fatal("large exact rial comparison must be eligible")
	}
	offer.PriceAmount = ptr(capToman*10 + 10)
	if EvaluateInterest(interest, &offer).Decision != DecisionExcluded {
		t.Fatal("large rial comparison must remain exact")
	}
}

func TestEvaluateInterestExclusionWinsOverUnknown(t *testing.T) {
	cap := int64(1000)
	interest := domain.Interest{
		BuyEnabled:         true,
		MaxPriceAmount:     &cap,
		PreferredCity:      "تهران",
		RequiredAttributes: []byte(`{"manufacturer":"A"}`),
	}
	for _, tc := range []struct {
		name  string
		offer domain.Offer
		want  MatchDecision
	}{
		{
			name:  "price unknown but manufacturer mismatches",
			offer: domain.Offer{Manufacturer: "B", PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", SellerCity: "تهران"},
			want:  DecisionExcluded,
		},
		{
			name:  "price unknown but city mismatches",
			offer: domain.Offer{Manufacturer: "A", PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", SellerCity: "مشهد"},
			want:  DecisionExcluded,
		},
		{
			name:  "only unresolved data",
			offer: domain.Offer{Manufacturer: "A", PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", SellerCity: "تهران"},
			want:  DecisionUnknown,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := EvaluateInterest(interest, &tc.offer)
			if got.Decision != tc.want {
				t.Fatalf("decision = %q (%s), want %q", got.Decision, got.Reason, tc.want)
			}
		})
	}
}

func TestEvaluateInterestBlankBasisOrCurrencyIsUnknown(t *testing.T) {
	cap := int64(1000)
	interest := domain.Interest{BuyEnabled: true, MaxPriceAmount: &cap}
	for _, tc := range []struct {
		name  string
		offer domain.Offer
	}{
		{"blank basis", domain.Offer{PriceAmount: ptr(int64(100)), PriceCurrency: domain.CurrencyToman}},
		{"blank currency", domain.Offer{PriceAmount: ptr(int64(100)), PriceBasis: "unit"}},
		{"unknown currency", domain.Offer{PriceAmount: ptr(int64(100)), PriceCurrency: "USD", PriceBasis: "unit"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := EvaluateInterest(interest, &tc.offer)
			if got.Decision != DecisionUnknown {
				t.Fatalf("decision = %q (%s), want unknown", got.Decision, got.Reason)
			}
			if got.IsPriceUnknown() {
				t.Fatalf("%s must be reviewed, not routed to price clarification", tc.name)
			}
		})
	}
	// Only a genuinely missing amount is the supervised price clarification.
	missing := domain.Offer{PriceCurrency: domain.CurrencyToman, PriceBasis: "unit"}
	got := EvaluateInterest(interest, &missing)
	if !got.IsPriceUnknown() {
		t.Fatalf("missing amount decision = %q (%s), want price clarification", got.Decision, got.Reason)
	}
}

func TestEvaluateInterestTotalBasisUsesWholeOfferQuantity(t *testing.T) {
	cap := int64(1000)
	interest := domain.Interest{BuyEnabled: true, MaxPriceAmount: &cap}
	offer := domain.Offer{PriceAmount: ptr(int64(10_000)), PriceCurrency: domain.CurrencyToman, PriceBasis: "total", Quantity: 10}
	if !EvaluateInterest(interest, &offer).Eligible() {
		t.Fatal("a total of 10_000 Toman for 10 units is exactly at the unit cap")
	}
	offer.PriceAmount = ptr(int64(10_001))
	if EvaluateInterest(interest, &offer).Decision != DecisionExcluded {
		t.Fatal("one Toman over the total-basis cap must be excluded")
	}
	offer.PriceAmount = ptr(int64(10_000))
	offer.Quantity = 0
	if EvaluateInterest(interest, &offer).Decision != DecisionUnknown {
		t.Fatal("total price without quantity must be unknown")
	}
}

func TestAuthorizesPurposeSeparatesIntakeFromPriceClarification(t *testing.T) {
	cap := int64(1000)
	interest := domain.Interest{BuyEnabled: true, MaxPriceAmount: &cap}

	eligible := domain.Offer{PriceAmount: ptr(int64(1000)), PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", ListingStatus: domain.ListingStatusActive}
	missingPrice := domain.Offer{PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", ListingStatus: domain.ListingStatusActive}
	unknownBasis := domain.Offer{PriceAmount: ptr(int64(100)), PriceCurrency: domain.CurrencyToman, ListingStatus: domain.ListingStatusActive}
	unknownCurrency := domain.Offer{PriceAmount: ptr(int64(100)), PriceBasis: "unit", ListingStatus: domain.ListingStatusActive}
	excluded := domain.Offer{PriceAmount: ptr(int64(1001)), PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", ListingStatus: domain.ListingStatusActive}

	cases := []struct {
		name      string
		purpose   string
		offer     domain.Offer
		authorize bool
	}{
		{"intake eligible", domain.PurposeListingIntake, eligible, true},
		{"intake missing price", domain.PurposeListingIntake, missingPrice, false},
		{"intake unknown basis", domain.PurposeListingIntake, unknownBasis, false},
		{"clarification missing price", domain.PurposePriceClarification, missingPrice, true},
		{"clarification unknown basis", domain.PurposePriceClarification, unknownBasis, false},
		{"clarification unknown currency", domain.PurposePriceClarification, unknownCurrency, false},
		{"clarification eligible", domain.PurposePriceClarification, eligible, false},
		{"clarification excluded", domain.PurposePriceClarification, excluded, false},
		{"unknown purpose", "outreach", eligible, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assessment := EvaluateInterest(interest, &tc.offer)
			if got := AuthorizesPurpose(tc.purpose, assessment); got != tc.authorize {
				t.Fatalf("AuthorizesPurpose(%q, %q/%s) = %v, want %v", tc.purpose, assessment.Decision, assessment.Reason, got, tc.authorize)
			}
			// A definitive exclusion never authorizes any purpose.
			if assessment.Decision == DecisionExcluded && AuthorizesPurpose(tc.purpose, assessment) {
				t.Fatalf("excluded decision authorized purpose %q", tc.purpose)
			}
		})
	}
}

func TestValidateRequiredAttributesRejectsUnsupportedKeys(t *testing.T) {
	for _, raw := range []string{`{"brand":"A"}`, `{"condition":"new"}`} {
		if err := ValidateRequiredAttributes([]byte(raw)); err != nil {
			t.Fatalf("valid attributes %s rejected: %v", raw, err)
		}
	}
	for _, raw := range []string{`{"unsupported":"A"}`, `{"brand":1}`, `{"brand":""}`, `[]`, `{"brand":"x","unknown":"y"}`} {
		if err := ValidateRequiredAttributes([]byte(raw)); err == nil {
			t.Fatalf("invalid attributes %s accepted", raw)
		}
	}
}
