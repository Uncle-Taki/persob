package domain

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

type ItemCondition string

const (
	ConditionNew      ItemCondition = "new"
	ConditionLikeNew  ItemCondition = "like_new"
	ConditionUsedGood ItemCondition = "used_good"
	ConditionUsedFair ItemCondition = "used_fair"
	ConditionUsedPoor ItemCondition = "used_poor"
	ConditionUnknown  ItemCondition = "unknown"
)

type ListingStatus string

const (
	ListingStatusActive     ListingStatus = "active"
	ListingStatusSold       ListingStatus = "sold"
	ListingStatusExpired    ListingStatus = "expired"
	ListingStatusUnverified ListingStatus = "unverified"
)

type Currency string

const (
	CurrencyToman Currency = "IRR_TOMAN"
	CurrencyRial  Currency = "IRR_RIAL"
	// CurrencyUnknown means the listing did not state a currency. It is an
	// explicit ambiguity for policy review, never a silent Toman default.
	CurrencyUnknown Currency = "unknown"
)

type Offer struct {
	WorkspaceID  uuid.UUID  `json:"workspace_id"`
	SourceID     *uuid.UUID `json:"source_id,omitempty"`
	VariantMatch *bool      `json:"variant_match,omitempty"`

	WarrantyKnown bool `json:"warranty_known"`

	SourceItemKey     string     `json:"source_item_key"`
	SourceRevisionAt  time.Time  `json:"source_revision_at"`
	SourcePublishedAt *time.Time `json:"source_published_at,omitempty"`
	ContentHash       string     `json:"-"`
	OwnerID           *uuid.UUID `json:"owner_id,omitempty"`
	BrandedKnown      bool       `json:"branded_known"`
	ListingExpiresAt  *time.Time `json:"listing_expires_at,omitempty"`
	WarrantyUntil     *time.Time `json:"warranty_until,omitempty"`
	Applied           bool       `json:"-"`

	ID                   uuid.UUID     `json:"id"`
	ProductID            *uuid.UUID    `json:"product_id,omitempty"`
	SourceMessageID      string        `json:"source_message_id"`
	SellerID             int64         `json:"seller_id"`
	Brand                string        `json:"brand,omitempty"`
	Manufacturer         string        `json:"manufacturer,omitempty"`
	Model                string        `json:"model,omitempty"`
	Condition            ItemCondition `json:"condition"`
	Quantity             int           `json:"quantity"`
	PriceAmount          *int64        `json:"price_amount,omitempty"`
	PriceCurrency        Currency      `json:"price_currency"`
	PriceRaw             string        `json:"price_raw,omitempty"`
	PriceConfidence      float64       `json:"price_confidence"`
	Branded              bool          `json:"branded"`
	ExpirationDate       *time.Time    `json:"expiration_date,omitempty"`
	SellerCity           string        `json:"seller_city,omitempty"`
	SellerArea           string        `json:"seller_area,omitempty"`
	SellerLocationText   string        `json:"seller_location_text,omitempty"`
	ListingStatus        ListingStatus `json:"listing_status"`
	ExtractionConfidence float64       `json:"extraction_confidence"`
	PriceBasis           string        `json:"price_basis"`
	PackSize             *int          `json:"pack_size,omitempty"`
	ReviewRequiredAt     *time.Time    `json:"review_required_at,omitempty"`
	ReviewReason         string        `json:"review_reason,omitempty"`
	CreatedAt            time.Time     `json:"created_at"`
	UpdatedAt            time.Time     `json:"updated_at"`

	// Relational population
	Product *Product            `json:"product,omitempty"`
	Source  *OfferSourceSummary `json:"source,omitempty"`
}

// DraftOriginKey identifies one offer revision without relying on a transient
// pre-upsert offer UUID. Exact raw replay of the same canonical source message
// item and revision therefore keeps the same origin and cannot recreate a
// cancelled draft, while a genuinely newer listing revision gets a new origin.
func DraftOriginKey(owner uuid.UUID, o *Offer) string {
	identity := o.ID.String()
	if o.SourceMessageID != "" && o.SourceItemKey != "" {
		identity = o.SourceMessageID + ":" + o.SourceItemKey
	}
	return owner.String() + ":" + identity + ":" + fmt.Sprint(o.SourceRevisionAt.UnixNano())
}

type OfferSourceSummary struct {
	ID             uuid.UUID          `json:"id"`
	Title          string             `json:"title"`
	Username       string             `json:"username,omitempty"`
	TelegramPeerID int64              `json:"telegram_peer_id"`
	SourceType     TelegramSourceType `json:"source_type"`
	AccessType     AccessType         `json:"access_type"`
}

type PriceObservation struct {
	ID            uuid.UUID `json:"id"`
	ProductID     uuid.UUID `json:"product_id"`
	OfferID       uuid.UUID `json:"offer_id"`
	PriceAmount   int64     `json:"price_amount"`
	PriceCurrency Currency  `json:"price_currency"`
	ObservedAt    time.Time `json:"observed_at"`
	CreatedAt     time.Time `json:"created_at"`
}

type OfferMatchResult struct {
	ID                  uuid.UUID              `json:"id"`
	OfferID             uuid.UUID              `json:"offer_id"`
	InterestID          *uuid.UUID             `json:"interest_id,omitempty"`
	UserID              uuid.UUID              `json:"user_id"`
	ProductID           uuid.UUID              `json:"product_id"`
	MatchScore          float64                `json:"match_score"`
	MatchExplanation    string                 `json:"match_explanation,omitempty"`
	Decision            string                 `json:"decision,omitempty"`
	DecisionReason      string                 `json:"decision_reason,omitempty"`
	MatchedAttributes   map[string]interface{} `json:"matched_attributes"`
	UnmatchedAttributes map[string]interface{} `json:"unmatched_attributes"`
	CreatedAt           time.Time              `json:"created_at"`
	// OfferRevisionAt, OfferContentHash and InterestVersion bind this decision
	// to the exact bytes and requirement it was evaluated against. A live read
	// requires all three to still match; legacy rows without them are evidence
	// only.
	OfferRevisionAt   *time.Time `json:"offer_revision_at,omitempty"`
	OfferContentHash  string     `json:"offer_content_hash,omitempty"`
	InterestVersion   *int64     `json:"interest_version,omitempty"`
	InvalidatedAt     *time.Time `json:"invalidated_at,omitempty"`
	InvalidatedReason string     `json:"invalidated_reason,omitempty"`
}
