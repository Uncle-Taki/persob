// Package policy contains deterministic, storage-independent eligibility rules
// shared by ingestion, supervised conversation and dispatch code.
package policy

import (
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/perso/perso-mind/internal/domain"
)

// MatchDecision separates a definitive exclusion from a requirement that the
// listing does not yet answer. Unknown decisions are review work, never effects.
type MatchDecision string

const (
	DecisionEligible MatchDecision = "eligible"
	DecisionExcluded MatchDecision = "excluded"
	DecisionUnknown  MatchDecision = "unknown"
)

// Assessment explains a match decision. Reason is stable, non-sensitive text
// suitable for the owner inbox and audit records.
type Assessment struct {
	Decision MatchDecision
	Reason   string
}

func (a Assessment) Eligible() bool { return a.Decision == DecisionEligible }

// BuyerCanAct is the canonical application-level buyer gate. Database-backed
// callers must still enforce source grants and active rows transactionally.
func BuyerCanAct(active bool, role domain.UserRole) bool {
	return active && role == domain.RoleBuyer
}

var allowedRequiredAttributes = map[string]func(*domain.Offer) (string, bool){
	"brand":        func(o *domain.Offer) (string, bool) { return o.Brand, true },
	"manufacturer": func(o *domain.Offer) (string, bool) { return o.Manufacturer, true },
	"model":        func(o *domain.Offer) (string, bool) { return o.Model, true },
	"condition":    func(o *domain.Offer) (string, bool) { return string(o.Condition), true },
}

// ValidateRequiredAttributes rejects unsupported keys and non-string values at
// the write boundary. Legacy invalid JSON is treated as unknown at read time.
func ValidateRequiredAttributes(raw json.RawMessage) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var values map[string]any
	if err := json.Unmarshal(raw, &values); err != nil {
		return fmt.Errorf("required_attributes must be an object")
	}
	if len(values) > 16 {
		return fmt.Errorf("required_attributes has too many entries")
	}
	for key, value := range values {
		if _, ok := allowedRequiredAttributes[key]; !ok {
			return fmt.Errorf("unsupported required attribute %q", key)
		}
		text, ok := value.(string)
		if !ok || strings.TrimSpace(text) == "" || len([]rune(text)) > 120 {
			return fmt.Errorf("required attribute %q must be a non-empty string", key)
		}
	}
	return nil
}

// PriceBasisMetadataKey preserves the confirmed cap basis inside
// required_attributes so legacy interest readers that do not yet project the
// dedicated price_basis column still cannot reinterpret a pack cap as a unit
// cap. External required-attribute validation still rejects this internal key.
const PriceBasisMetadataKey = "_price_basis"

func normalizePriceBasis(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

// ValidatePriceBasis rejects unsupported cap bases at the write boundary.
// "total" is recognized by quote terms, but a buyer total cap stays
// non-comparable in EvaluateInterest until its quantity basis is explicit.
func ValidatePriceBasis(raw string) error {
	switch normalizePriceBasis(raw) {
	case "", "unit", "pack", "box", "carton", "total":
		return nil
	default:
		return fmt.Errorf("unsupported price basis")
	}
}

// ValidateInterestTerms validates both the legacy interest constraints and the
// explicit monetary cap basis.
func ValidateInterestTerms(maxPrice *int64, minQuantity *int, required json.RawMessage, basis string) error {
	if err := ValidatePriceBasis(basis); err != nil {
		return err
	}
	return ValidateInterest(maxPrice, minQuantity, required)
}

// WithPriceBasisMetadata returns required_attributes with the internal basis
// marker synchronized. It is used by trusted activation/update paths only.
func WithPriceBasisMetadata(raw json.RawMessage, basis string) (json.RawMessage, error) {
	attrs := map[string]json.RawMessage{}
	if len(raw) > 0 && strings.TrimSpace(string(raw)) != "null" {
		if err := json.Unmarshal(raw, &attrs); err != nil || attrs == nil {
			return nil, fmt.Errorf("required_attributes must be an object")
		}
	}
	normalized := normalizePriceBasis(basis)
	if normalized == "" {
		delete(attrs, PriceBasisMetadataKey)
	} else {
		encoded, _ := json.Marshal(normalized)
		attrs[PriceBasisMetadataKey] = encoded
	}
	return json.Marshal(attrs)
}

// ValidateInterest rejects constraints that cannot be compared exactly.
func ValidateInterest(maxPrice *int64, minQuantity *int, required json.RawMessage) error {
	if maxPrice != nil && *maxPrice < 0 {
		return fmt.Errorf("max_price_amount must not be negative")
	}
	if minQuantity != nil && *minQuantity < 1 {
		return fmt.Errorf("min_quantity must be positive")
	}
	return ValidateRequiredAttributes(required)
}

// resolveInterestPriceBasis prefers the explicit column, falls back to the
// activated internal marker for legacy-column readers, and preserves the
// historical blank/default per-unit interpretation for direct/legacy rows.
// Conflicting or malformed metadata fails closed.
func resolveInterestPriceBasis(interest domain.Interest) (string, bool) {
	column := normalizePriceBasis(interest.PriceBasis)
	marker := ""
	markerPresent := false
	if len(interest.RequiredAttributes) > 0 && strings.TrimSpace(string(interest.RequiredAttributes)) != "null" {
		var values map[string]json.RawMessage
		if err := json.Unmarshal(interest.RequiredAttributes, &values); err != nil {
			return "", false
		}
		if raw, ok := values[PriceBasisMetadataKey]; ok {
			markerPresent = true
			var value string
			if err := json.Unmarshal(raw, &value); err != nil || normalizePriceBasis(value) == "" {
				return "", false
			}
			marker = normalizePriceBasis(value)
		}
	}
	if column != "" {
		if markerPresent && marker != column {
			return "", false
		}
		return column, true
	}
	if markerPresent {
		return marker, true
	}
	return "unit", true
}

// EvaluateInterest applies the buyer's current requirement to one offer.
// Prices are compared exactly; division is never used to normalise rial.
// A definitive exclusion always wins over unresolved data, so an unrelated
// mismatch cannot be hidden behind a missing price and routed to review.
func EvaluateInterest(interest domain.Interest, offer *domain.Offer) Assessment {
	if !interest.BuyEnabled {
		return Assessment{DecisionExcluded, "buying interest is disabled"}
	}
	if offer == nil {
		return Assessment{DecisionExcluded, "offer is missing"}
	}
	if offer.ListingStatus != "" && offer.ListingStatus != domain.ListingStatusActive {
		return Assessment{DecisionExcluded, "listing is not active"}
	}
	unknown := ""
	markUnknown := func(reason string) {
		if unknown == "" {
			unknown = reason
		}
	}

	if interest.MaxPriceAmount != nil {
		basis, basisOK := resolveInterestPriceBasis(interest)
		assessment := comparePrice(*interest.MaxPriceAmount, basis, basisOK, offer)
		if assessment.Decision == DecisionExcluded {
			return assessment
		}
		if assessment.Decision == DecisionUnknown {
			markUnknown(assessment.Reason)
		}
	}
	if interest.MinQuantity != nil {
		switch {
		case offer.Quantity <= 0:
			markUnknown("offer quantity is unknown")
		case offer.Quantity < *interest.MinQuantity:
			return Assessment{DecisionExcluded, "quantity is below the buyer minimum"}
		}
	}
	if city := strings.TrimSpace(interest.PreferredCity); city != "" {
		got := strings.TrimSpace(offer.SellerCity)
		switch {
		case got == "":
			markUnknown("seller city is unknown")
		case !strings.EqualFold(city, got):
			return Assessment{DecisionExcluded, "seller city does not match"}
		}
	}
	if len(interest.RequiredAttributes) != 0 {
		var required map[string]string
		if err := json.Unmarshal(interest.RequiredAttributes, &required); err != nil || required == nil {
			markUnknown("required attributes are malformed")
		} else {
			keys := make([]string, 0, len(required))
			for key := range required {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				if key == PriceBasisMetadataKey {
					continue
				}
				read, ok := allowedRequiredAttributes[key]
				if !ok {
					markUnknown("required attribute is unsupported")
					continue
				}
				got, _ := read(offer)
				got = strings.TrimSpace(got)
				if got == "" || got == string(domain.ConditionUnknown) {
					markUnknown("required attribute is unknown")
					continue
				}
				if !strings.EqualFold(got, strings.TrimSpace(required[key])) {
					return Assessment{DecisionExcluded, "required attribute does not match"}
				}
			}
		}
	}
	if unknown != "" {
		return Assessment{DecisionUnknown, unknown}
	}
	return Assessment{DecisionEligible, "all current requirements match"}
}

// IsPriceUnknown reports the one supervised clarification this policy allows: a
// capped requirement whose listing price has not been established.
func (a Assessment) IsPriceUnknown() bool {
	return a.Decision == DecisionUnknown && a.Reason == "offer price is unknown"
}

// IsAvailabilityUnknown is the one non-price clarification that asks whether
// the listing is still available in the stated quantity. Price-unit ambiguity
// (pack size or basis) stays in review: an availability question must not be
// used to obtain commercial terms.
func (a Assessment) IsAvailabilityUnknown() bool {
	return a.Decision == DecisionUnknown && a.Reason == "offer quantity is unknown"
}

// AuthorizesPurpose is the single decision contract for drafts, approvals,
// dispatch and guarded replies. A listing intake requires a fully eligible
// offer. A price clarification is authorized only by the one unresolved amount
// it exists to ask about; every other unknown stays in review and every
// definitive exclusion wins.
func AuthorizesPurpose(purpose string, assessment Assessment) bool {
	switch purpose {
	case domain.PurposeListingIntake:
		return assessment.Eligible()
	case domain.PurposePriceClarification:
		return assessment.IsPriceUnknown()
	case domain.PurposeAvailabilityCheck:
		return assessment.Eligible() || assessment.IsAvailabilityUnknown()
	default:
		return false
	}
}

// comparePrice keeps the buyer cap expressed in Toman, preserves its explicit
// basis (unit or package), and compares both sides in rial with arbitrary
// precision. Known pack sizes are converted by multiplication only; unknown or
// mixed bases fail closed as review work rather than being reinterpreted.
func comparePrice(capToman int64, capBasis string, basisKnown bool, offer *domain.Offer) Assessment {
	if capToman < 0 {
		return Assessment{DecisionExcluded, "buyer price cap is negative"}
	}
	if !basisKnown {
		return Assessment{DecisionUnknown, "buyer price basis metadata is inconsistent"}
	}
	switch capBasis {
	case "unit", "pack", "box", "carton":
	case "total":
		return Assessment{DecisionUnknown, "buyer total price cap is not comparable"}
	default:
		return Assessment{DecisionUnknown, "buyer price basis is unknown"}
	}
	if offer.PriceAmount == nil {
		return Assessment{DecisionUnknown, "offer price is unknown"}
	}
	price := *offer.PriceAmount
	if price < 0 {
		return Assessment{DecisionExcluded, "offer price is negative"}
	}
	offerBasis := normalizePriceBasis(offer.PriceBasis)
	switch offerBasis {
	case "unit":
	case "pack", "box", "carton":
		if offer.PackSize == nil || *offer.PackSize <= 0 {
			return Assessment{DecisionUnknown, "pack size is unknown"}
		}
	case "total":
		if offer.Quantity <= 0 {
			return Assessment{DecisionUnknown, "offer quantity is unknown"}
		}
	default:
		return Assessment{DecisionUnknown, "price basis is unknown"}
	}
	var priceRial big.Int
	switch offer.PriceCurrency {
	case domain.CurrencyRial:
		priceRial.SetInt64(price)
	case domain.CurrencyToman:
		priceRial.SetInt64(price)
		priceRial.Mul(&priceRial, big.NewInt(10))
	default:
		return Assessment{DecisionUnknown, "price currency is unknown"}
	}
	var capRial big.Int
	capRial.SetInt64(capToman)
	capRial.Mul(&capRial, big.NewInt(10))

	var left, right big.Int
	switch capBasis {
	case "unit":
		left.Set(&priceRial)
		right.Set(&capRial)
		switch offerBasis {
		case "unit":
		case "pack", "box", "carton":
			right.Mul(&right, big.NewInt(int64(*offer.PackSize)))
		case "total":
			right.Mul(&right, big.NewInt(int64(offer.Quantity)))
		}
	case "pack", "box", "carton":
		switch offerBasis {
		case "unit":
			if offer.PackSize == nil || *offer.PackSize <= 0 {
				return Assessment{DecisionUnknown, "pack size is unknown"}
			}
			left.Set(&priceRial)
			left.Mul(&left, big.NewInt(int64(*offer.PackSize)))
			right.Set(&capRial)
		case "total":
			if offer.PackSize == nil || *offer.PackSize <= 0 {
				return Assessment{DecisionUnknown, "pack size is unknown"}
			}
			left.Set(&priceRial)
			left.Mul(&left, big.NewInt(int64(*offer.PackSize)))
			right.Set(&capRial)
			right.Mul(&right, big.NewInt(int64(offer.Quantity)))
		case "pack", "box", "carton":
			if offerBasis != capBasis {
				return Assessment{DecisionUnknown, "price bases are not comparable"}
			}
			left.Set(&priceRial)
			right.Set(&capRial)
		}
	}
	comparisonReason := "unit"
	if capBasis != "unit" {
		comparisonReason = "pack"
	}
	if left.Cmp(&right) > 0 {
		return Assessment{DecisionExcluded, "price exceeds the " + comparisonReason + " cap"}
	}
	return Assessment{DecisionEligible, "price is within the " + comparisonReason + " cap"}
}

// ValidateCounterPrice applies the same exact cap-basis comparison used by
// matching and shortlist eligibility to a proposed buyer counter quote.
func ValidateCounterPrice(interest domain.Interest, amount int64, currency domain.Currency, basis string,
	packSize, quantity *int) error {
	if interest.MaxPriceAmount == nil {
		return nil
	}
	qty := 0
	if quantity != nil {
		qty = *quantity
	}
	offer := &domain.Offer{PriceAmount: &amount, PriceCurrency: currency, PriceBasis: basis,
		PackSize: packSize, Quantity: qty}
	capBasis, basisOK := resolveInterestPriceBasis(interest)
	assessment := comparePrice(*interest.MaxPriceAmount, capBasis, basisOK, offer)
	switch assessment.Decision {
	case DecisionEligible:
		return nil
	case DecisionExcluded:
		return fmt.Errorf("counter exceeds the owner price cap")
	default:
		return fmt.Errorf("counter price terms are not comparable: %s", assessment.Reason)
	}
}

// InterestMatchesOffer preserves the boolean call sites. Unknown is not a
// match; callers that can review uncertainty should use EvaluateInterest.
func InterestMatchesOffer(interest domain.Interest, offer *domain.Offer) bool {
	return EvaluateInterest(interest, offer).Eligible()
}
