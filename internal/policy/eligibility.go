// Package policy contains deterministic, storage-independent eligibility rules
// shared by ingestion and supervised conversation code.
package policy

import (
	"encoding/json"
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
		cap := *interest.MaxPriceAmount
		if price < 0 || cap < 0 {
			return false
		}
		switch offer.PriceCurrency {
		case domain.CurrencyRial:
			if price/10 > cap || (price/10 == cap && price%10 != 0) {
				return false
			}
		case domain.CurrencyToman:
			if price > cap {
				return false
			}
		default:
			return false
		}
	}
	if interest.MinQuantity != nil && offer.Quantity < *interest.MinQuantity {
		return false
	}
	if interest.PreferredCity != "" && !strings.EqualFold(strings.TrimSpace(interest.PreferredCity), strings.TrimSpace(offer.SellerCity)) {
		return false
	}
	if len(interest.RequiredAttributes) != 0 {
		var required map[string]string
		if json.Unmarshal(interest.RequiredAttributes, &required) != nil || required == nil {
			return false
		}
		actual := map[string]string{
			"brand":        offer.Brand,
			"manufacturer": offer.Manufacturer,
			"model":        offer.Model,
			"condition":    string(offer.Condition),
		}
		for key, want := range required {
			got := strings.TrimSpace(actual[key])
			if got == "" || !strings.EqualFold(got, strings.TrimSpace(want)) {
				return false
			}
		}
	}
	return true
}
