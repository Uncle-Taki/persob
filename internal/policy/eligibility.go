// Package policy contains deterministic, storage-independent eligibility rules
// shared by ingestion and supervised conversation code.
package policy

import (
	"strings"

	"github.com/perso/perso-mind/internal/domain"
)

// BuyerCanAct is the canonical application-level buyer gate. Database-backed
// callers must still enforce source grants and active rows transactionally.
func BuyerCanAct(active bool, role domain.UserRole) bool {
	return active && role == domain.RoleBuyer
}

// InterestMatchesOffer applies the same normalized price, quantity and city
// constraints wherever a buyer match or supervised draft is created.
func InterestMatchesOffer(interest domain.Interest, offer *domain.Offer) bool {
	if offer == nil || !interest.BuyEnabled {
		return false
	}
	if interest.MaxPriceAmount != nil {
		if offer.PriceAmount == nil {
			return false
		}
		price := *offer.PriceAmount
		if offer.PriceCurrency == domain.CurrencyRial {
			price /= 10
		}
		if price > *interest.MaxPriceAmount {
			return false
		}
	}
	if interest.MinQuantity != nil && offer.Quantity < *interest.MinQuantity {
		return false
	}
	if interest.PreferredCity != "" && !strings.EqualFold(strings.TrimSpace(interest.PreferredCity), strings.TrimSpace(offer.SellerCity)) {
		return false
	}
	return true
}
