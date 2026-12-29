package policy

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/perso/perso-mind/internal/domain"
)

func intPtr(v int) *int       { return &v }
func int64Ptr(v int64) *int64 { return &v }

func TestP1FPriceBasisExactComparisons(t *testing.T) {
	base := func(amount int64, currency domain.Currency, basis string, pack *int, qty int) *domain.Offer {
		return &domain.Offer{PriceAmount: int64Ptr(amount), PriceCurrency: currency, PriceBasis: basis,
			PackSize: pack, Quantity: qty, SellerCity: "تهران", ListingStatus: domain.ListingStatusActive}
	}
	interest := func(cap int64, basis string) domain.Interest {
		return domain.Interest{BuyEnabled: true, MaxPriceAmount: int64Ptr(cap), PriceBasis: basis}
	}
	cases := []struct {
		name       string
		interest   domain.Interest
		offer      *domain.Offer
		want       MatchDecision
		wantReason string
	}{
		{"unit cap unit offer equal", interest(100, "unit"), base(100, domain.CurrencyToman, "unit", nil, 1), DecisionEligible, ""},
		{"unit cap rial/toman boundary equal", interest(100, "unit"), base(1000, domain.CurrencyRial, "unit", nil, 1), DecisionEligible, ""},
		{"unit cap rial/toman boundary over", interest(100, "unit"), base(1001, domain.CurrencyRial, "unit", nil, 1), DecisionExcluded, "price exceeds the unit cap"},
		{"unit cap pack offer exact conversion", interest(100, "unit"), base(100, domain.CurrencyToman, "pack", intPtr(10), 10), DecisionEligible, ""},
		{"unit cap pack offer over conversion", interest(11, "unit"), base(111, domain.CurrencyToman, "pack", intPtr(10), 10), DecisionExcluded, "price exceeds the unit cap"},
		{"unit cap total offer exact", interest(100, "unit"), base(250, domain.CurrencyToman, "total", nil, 3), DecisionEligible, ""},
		{"unit cap total offer over", interest(100, "unit"), base(301, domain.CurrencyToman, "total", nil, 3), DecisionExcluded, "price exceeds the unit cap"},
		{"unit cap pack offer unknown pack size", interest(100, "unit"), base(100, domain.CurrencyToman, "pack", nil, 10), DecisionUnknown, "pack size is unknown"},
		{"pack cap pack offer equal", interest(100, "pack"), base(100, domain.CurrencyToman, "pack", intPtr(10), 10), DecisionEligible, ""},
		{"pack cap pack offer over", interest(100, "pack"), base(500, domain.CurrencyToman, "pack", intPtr(10), 10), DecisionExcluded, "price exceeds the pack cap"},
		{"pack cap unit offer exact converted pack", interest(100, "pack"), base(10, domain.CurrencyToman, "unit", intPtr(10), 10), DecisionEligible, ""},
		{"pack cap unit offer over converted pack", interest(100, "pack"), base(11, domain.CurrencyToman, "unit", intPtr(10), 10), DecisionExcluded, "price exceeds the pack cap"},
		{"pack cap unit offer rial boundary", interest(100, "pack"), base(100, domain.CurrencyRial, "unit", intPtr(10), 10), DecisionEligible, ""},
		{"pack cap unit offer rial over", interest(100, "pack"), base(101, domain.CurrencyRial, "unit", intPtr(10), 10), DecisionExcluded, "price exceeds the pack cap"},
		{"pack cap total offer exact converted pack", interest(100, "pack"), base(200, domain.CurrencyToman, "total", intPtr(10), 20), DecisionEligible, ""},
		{"pack cap total offer over converted pack", interest(100, "pack"), base(201, domain.CurrencyToman, "total", intPtr(10), 20), DecisionExcluded, "price exceeds the pack cap"},
		{"pack cap unit offer unknown pack size", interest(100, "pack"), base(10, domain.CurrencyToman, "unit", nil, 10), DecisionUnknown, "pack size is unknown"},
		{"pack cap pack offer unknown pack size", interest(100, "pack"), base(10, domain.CurrencyToman, "pack", nil, 10), DecisionUnknown, "pack size is unknown"},
		{"pack cap total offer unknown pack size", interest(100, "pack"), base(200, domain.CurrencyToman, "total", nil, 20), DecisionUnknown, "pack size is unknown"},
		{"pack cap total offer unknown quantity", interest(100, "pack"), base(200, domain.CurrencyToman, "total", intPtr(10), 0), DecisionUnknown, "offer quantity is unknown"},
		{"mixed pack vs box caps", interest(100, "pack"), base(100, domain.CurrencyToman, "box", intPtr(10), 10), DecisionUnknown, "price bases are not comparable"},
		{"mixed box vs carton caps", interest(100, "box"), base(100, domain.CurrencyToman, "carton", intPtr(10), 10), DecisionUnknown, "price bases are not comparable"},
		{"buyer total cap is not comparable", interest(100, "total"), base(100, domain.CurrencyToman, "unit", nil, 1), DecisionUnknown, "buyer total price cap is not comparable"},
		{"unknown offer basis", interest(100, "unit"), base(100, domain.CurrencyToman, "", nil, 1), DecisionUnknown, "price basis is unknown"},
		{"unknown currency", interest(100, "unit"), base(100, domain.Currency("USD"), "unit", nil, 1), DecisionUnknown, "price currency is unknown"},
		{"overflow-safe pack conversion rejects", interest(math.MaxInt64, "pack"), base(math.MaxInt64, domain.CurrencyToman, "unit", intPtr(2), 1), DecisionExcluded, "price exceeds the pack cap"},
		{"overflow-safe pack conversion accepts exact", interest(math.MaxInt64, "pack"), base(math.MaxInt64, domain.CurrencyToman, "unit", intPtr(1), 1), DecisionEligible, ""},
		{"overflow-safe unit cap total conversion", interest(math.MaxInt64, "unit"), base(math.MaxInt64, domain.CurrencyToman, "total", nil, 2), DecisionEligible, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := EvaluateInterest(tc.interest, tc.offer)
			if got.Decision != tc.want {
				t.Fatalf("decision=%q reason=%q, want decision=%q", got.Decision, got.Reason, tc.want)
			}
			if tc.wantReason != "" && got.Reason != tc.wantReason {
				t.Fatalf("reason=%q, want %q", got.Reason, tc.wantReason)
			}
		})
	}
}

func TestP1FPriceBasisLegacyMetadataResolutionFailsClosed(t *testing.T) {
	offerPack := &domain.Offer{PriceAmount: int64Ptr(500), PriceCurrency: domain.CurrencyToman,
		PriceBasis: "pack", PackSize: intPtr(10), Quantity: 10, SellerCity: "تهران", ListingStatus: domain.ListingStatusActive}
	offerUnit := &domain.Offer{PriceAmount: int64Ptr(10), PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit", PackSize: intPtr(10), Quantity: 10, SellerCity: "تهران", ListingStatus: domain.ListingStatusActive}

	markerOnly := domain.Interest{BuyEnabled: true, MaxPriceAmount: int64Ptr(100),
		RequiredAttributes: json.RawMessage(`{"_price_basis":"pack"}`)}
	if got := EvaluateInterest(markerOnly, offerPack); got.Decision != DecisionExcluded {
		t.Fatalf("marker-only pack cap accepted 500 toman pack: %+v", got)
	}
	if got := EvaluateInterest(markerOnly, offerUnit); got.Decision != DecisionEligible {
		t.Fatalf("marker-only pack cap rejected 10 toman unit with pack size 10: %+v", got)
	}

	conflict := markerOnly
	conflict.PriceBasis = "unit"
	if got := EvaluateInterest(conflict, offerUnit); got.Decision != DecisionUnknown {
		t.Fatalf("conflicting column/marker basis must fail closed: %+v", got)
	}

	malformed := domain.Interest{BuyEnabled: true, MaxPriceAmount: int64Ptr(100), PriceBasis: "pack",
		RequiredAttributes: json.RawMessage(`{"_price_basis":123}`)}
	if got := EvaluateInterest(malformed, offerUnit); got.Decision != DecisionUnknown {
		t.Fatalf("malformed basis marker must fail closed: %+v", got)
	}

	legacyDefault := domain.Interest{BuyEnabled: true, MaxPriceAmount: int64Ptr(100)}
	if got := EvaluateInterest(legacyDefault, offerUnit); got.Decision != DecisionEligible {
		t.Fatalf("blank legacy basis must remain per-unit: %+v", got)
	}
}

func TestP1FPriceBasisCounterValidationMatchesMatchingPolicy(t *testing.T) {
	packInterest := domain.Interest{BuyEnabled: true, MaxPriceAmount: int64Ptr(100), PriceBasis: "pack"}
	cases := []struct {
		name      string
		interest  domain.Interest
		amount    int64
		currency  domain.Currency
		basis     string
		pack      *int
		qty       *int
		wantError bool
	}{
		{"pack exact at cap", packInterest, 100, domain.CurrencyToman, "pack", intPtr(10), intPtr(10), false},
		{"pack over cap", packInterest, 500, domain.CurrencyToman, "pack", intPtr(10), intPtr(10), true},
		{"unit counter exactly one pack", packInterest, 10, domain.CurrencyToman, "unit", intPtr(10), intPtr(10), false},
		{"unit counter over one pack", packInterest, 11, domain.CurrencyToman, "unit", intPtr(10), intPtr(10), true},
		{"unknown pack size", packInterest, 10, domain.CurrencyToman, "unit", nil, intPtr(10), true},
		{"mixed basis", packInterest, 100, domain.CurrencyToman, "box", intPtr(10), intPtr(10), true},
		{"unit interest pack quote scanned", domain.Interest{BuyEnabled: true, MaxPriceAmount: int64Ptr(100), PriceBasis: "unit"}, 100, domain.CurrencyToman, "pack", intPtr(10), intPtr(10), false},
		{"unit interest pack quote over", domain.Interest{BuyEnabled: true, MaxPriceAmount: int64Ptr(1), PriceBasis: "unit"}, 100, domain.CurrencyToman, "pack", intPtr(10), intPtr(10), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateCounterPrice(tc.interest, tc.amount, tc.currency, tc.basis, tc.pack, tc.qty)
			if tc.wantError && err == nil {
				t.Fatal("expected counter validation error")
			}
			if !tc.wantError && err != nil {
				t.Fatalf("unexpected counter validation error: %v", err)
			}
		})
	}
}
