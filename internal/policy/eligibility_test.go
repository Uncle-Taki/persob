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
		{PriceAmount: ptr(int64(10000)), PriceCurrency: domain.CurrencyRial, Quantity: 2, SellerCity: "تهران"},
		{PriceAmount: ptr(int64(10010)), PriceCurrency: domain.CurrencyRial, Quantity: 2, SellerCity: "تهران"},
	}
	if !InterestMatchesOffer(interest, &trials[0]) {
		t.Fatal("expected equivalent rial price and normalized city to match")
	}
	if InterestMatchesOffer(interest, &trials[1]) {
		t.Fatal("price above the normalized maximum must not match")
	}
}

func ptr[T any](value T) *T { return &value }
