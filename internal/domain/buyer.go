package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const (
	RequirementStatusDraft     = "draft"
	RequirementStatusConfirmed = "confirmed"
	RequirementStatusAbandoned = "abandoned"

	ApprovalStatusPending  = "pending"
	ApprovalStatusApproved = "approved"
	ApprovalStatusUsed     = "used"
	ApprovalStatusRevoked  = "revoked"
	ApprovalStatusExpired  = "expired"

	ClaimStatusPending    = "pending"
	ClaimStatusApproved   = "approved"
	ClaimStatusRejected   = "rejected"
	ClaimStatusSuperseded = "superseded"

	QuoteStatusPending    = "pending"
	QuoteStatusCountered  = "countered"
	QuoteStatusAccepted   = "accepted"
	QuoteStatusDeclined   = "declined"
	QuoteStatusSuperseded = "superseded"

	OutcomeBought    = "bought"
	OutcomeDeclined  = "declined"
	OutcomeAbandoned = "abandoned"
)

// ProductCandidate is one deterministic catalog match shown in a preview. A
// request with more than one candidate cannot be confirmed until the owner
// chooses exactly one product.
type ProductCandidate struct {
	ProductID  uuid.UUID `json:"product_id"`
	Name       string    `json:"name"`
	Confidence float64   `json:"confidence"`
	Reason     string    `json:"reason"`
}

// Clarification is a non-sensitive prompt for a missing or ambiguous field.
type Clarification struct {
	Field    string `json:"field"`
	Message  string `json:"message"`
	Blocking bool   `json:"blocking"`
}

type OwnerRequirement struct {
	ID               uuid.UUID                `json:"id"`
	OwnerID          uuid.UUID                `json:"-"`
	Status           string                   `json:"status"`
	CurrentVersion   int                      `json:"current_version"`
	ConfirmedVersion *int                     `json:"confirmed_version,omitempty"`
	Current          *OwnerRequirementVersion `json:"current,omitempty"`
	CreatedAt        time.Time                `json:"created_at"`
	UpdatedAt        time.Time                `json:"updated_at"`
}

type OwnerRequirementVersion struct {
	RequirementID            uuid.UUID          `json:"requirement_id"`
	Version                  int                `json:"version"`
	RawText                  string             `json:"raw_text"`
	ProductID                *uuid.UUID         `json:"product_id,omitempty"`
	ProductCandidates        []ProductCandidate `json:"product_candidates"`
	Quantity                 *int               `json:"quantity,omitempty"`
	Unit                     string             `json:"unit,omitempty"`
	Location                 string             `json:"location,omitempty"`
	Deadline                 *time.Time         `json:"deadline,omitempty"`
	MaxPriceAmount           *int64             `json:"max_price_amount,omitempty"`
	MaxPriceCurrency         Currency           `json:"max_price_currency,omitempty"`
	PriceBasis               string             `json:"price_basis,omitempty"`
	RequiredAttributes       json.RawMessage    `json:"required_attributes,omitempty"`
	Clarifications           []Clarification    `json:"clarifications"`
	Digest                   string             `json:"digest"`
	Status                   string             `json:"status"`
	ActivatedInterestID      *uuid.UUID         `json:"activated_interest_id,omitempty"`
	ActivatedInterestVersion *int64             `json:"activated_interest_version,omitempty"`
	CreatedAt                time.Time          `json:"created_at"`
	ConfirmedAt              *time.Time         `json:"confirmed_at,omitempty"`
}

// Ready reports whether the version carries enough confirmed structure to
// activate a requirement. Optional location/deadline/budget remain visible as
// clarifications instead of blocking confirmation.
func (v *OwnerRequirementVersion) Ready() bool {
	if v == nil || v.ProductID == nil || v.Quantity == nil || *v.Quantity <= 0 || v.Unit == "" {
		return false
	}
	for _, clarification := range v.Clarifications {
		if clarification.Blocking {
			return false
		}
	}
	return true
}

type ShortlistEvidence struct {
	OfferID         uuid.UUID `json:"offer_id"`
	SourceMessageID string    `json:"source_message_id"`
	SourceItemKey   string    `json:"source_item_key"`
	RevisionAt      time.Time `json:"revision_at"`
	ContentHash     string    `json:"content_hash"`
	SellerID        int64     `json:"seller_id"`
	SellerCity      string    `json:"seller_city,omitempty"`
}

type ShortlistItem struct {
	OfferID               uuid.UUID         `json:"offer_id"`
	ProductID             uuid.UUID         `json:"product_id"`
	SellerID              int64             `json:"seller_id"`
	PriceAmount           *int64            `json:"price_amount,omitempty"`
	Currency              Currency          `json:"currency,omitempty"`
	PriceBasis            string            `json:"price_basis,omitempty"`
	PackSize              *int              `json:"pack_size,omitempty"`
	Quantity              int               `json:"quantity"`
	UnitPriceToman        *int64            `json:"unit_price_toman,omitempty"`
	Rank                  int               `json:"rank"`
	Tied                  bool              `json:"tied"`
	Rationale             string            `json:"rationale"`
	Unknowns              []string          `json:"unknowns,omitempty"`
	ClarificationRequired bool              `json:"clarification_required,omitempty"`
	Evidence              ShortlistEvidence `json:"evidence"`
}

type ShortlistCohort struct {
	Key         string `json:"key"`
	SampleSize  int    `json:"sample_size"`
	PricedSize  int    `json:"priced_size"`
	MedianToman *int64 `json:"median_toman,omitempty"`
	Reason      string `json:"reason"`
}

type ShortlistRun struct {
	ID                 uuid.UUID `json:"id"`
	OwnerID            uuid.UUID `json:"-"`
	RequirementID      uuid.UUID `json:"requirement_id"`
	RequirementVersion int       `json:"requirement_version"`
	CohortKey          string    `json:"cohort_key"`
	// SnapshotInterestVersion fences publication: the run may only persist while
	// the interest still matches the terms that produced its items.
	SnapshotInterestVersion int64             `json:"-"`
	SampleSize              int               `json:"sample_size"`
	Abstained               bool              `json:"abstained"`
	Reason                  string            `json:"reason"`
	Uncertainty             string            `json:"uncertainty"`
	Items                   []ShortlistItem   `json:"items"`
	Alternatives            []ShortlistCohort `json:"alternatives"`
	CreatedAt               time.Time         `json:"created_at"`
}

type SellerClaim struct {
	ID                uuid.UUID  `json:"id"`
	ConversationID    uuid.UUID  `json:"conversation_id"`
	OwnerID           uuid.UUID  `json:"-"`
	OfferID           uuid.UUID  `json:"offer_id"`
	SellerID          int64      `json:"seller_id"`
	TelegramAccountID int64      `json:"telegram_account_id"`
	SourceMessageID   string     `json:"source_message_id"`
	Field             string     `json:"field"`
	ValueText         string     `json:"value_text"`
	ValueAmount       *int64     `json:"value_amount,omitempty"`
	Currency          Currency   `json:"currency,omitempty"`
	Provenance        string     `json:"provenance"`
	EvidenceMessageID string     `json:"evidence_message_id,omitempty"`
	Status            string     `json:"status"`
	Conflict          bool       `json:"conflict"`
	ExpiresAt         *time.Time `json:"expires_at,omitempty"`
	ReviewedBy        *uuid.UUID `json:"reviewed_by,omitempty"`
	ReviewedAt        *time.Time `json:"reviewed_at,omitempty"`
	ReviewNote        string     `json:"review_note,omitempty"`
	ListingRevision   *time.Time `json:"listing_revision,omitempty"`
	Version           int64      `json:"version"`
	Stale             bool       `json:"stale"`
	Expired           bool       `json:"expired"`
	CreatedAt         time.Time  `json:"created_at"`
}

type ActionApproval struct {
	ID                 uuid.UUID       `json:"id"`
	OwnerID            uuid.UUID       `json:"-"`
	WorkspaceID        uuid.UUID       `json:"workspace_id,omitempty"`
	ActionType         string          `json:"action_type"`
	ActionPurpose      string          `json:"purpose,omitempty"`
	ConversationID     *uuid.UUID      `json:"conversation_id,omitempty"`
	TelegramAccountID  int64           `json:"telegram_account_id,omitempty"`
	PeerID             int64           `json:"peer_id,omitempty"`
	RequirementID      *uuid.UUID      `json:"requirement_id,omitempty"`
	RequirementVersion *int            `json:"requirement_version,omitempty"`
	OfferID            *uuid.UUID      `json:"offer_id,omitempty"`
	ListingRevision    *time.Time      `json:"listing_revision,omitempty"`
	QuoteID            *uuid.UUID      `json:"quote_id,omitempty"`
	QuoteVersion       int             `json:"quote_version,omitempty"`
	ActionIdentity     uuid.UUID       `json:"action_identity,omitempty"`
	BindingVersion     int             `json:"binding_version"`
	ConsumedEntityType string          `json:"consumed_entity_type,omitempty"`
	ConsumedEntityID   *uuid.UUID      `json:"consumed_entity_id,omitempty"`
	ActionDigest       string          `json:"action_digest"`
	Terms              json.RawMessage `json:"terms"`
	Status             string          `json:"status"`
	ExpiresAt          time.Time       `json:"expires_at"`
	ApprovedBy         *uuid.UUID      `json:"approved_by,omitempty"`
	ApprovedAt         *time.Time      `json:"approved_at,omitempty"`
	UsedAt             *time.Time      `json:"used_at,omitempty"`
	RevokedAt          *time.Time      `json:"revoked_at,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
}

type SellerQuote struct {
	ID              uuid.UUID  `json:"id"`
	ConversationID  uuid.UUID  `json:"conversation_id"`
	OwnerID         uuid.UUID  `json:"-"`
	SellerID        int64      `json:"seller_id"`
	ProductID       *uuid.UUID `json:"product_id,omitempty"`
	ListingRevision *time.Time `json:"listing_revision,omitempty"`
	Version         int        `json:"version"`
	Round           int        `json:"round"`
	MaxRounds       int        `json:"max_rounds"`
	Direction       string     `json:"direction"`
	PriceAmount     int64      `json:"price_amount"`
	PriceCurrency   Currency   `json:"price_currency"`
	PriceBasis      string     `json:"price_basis"`
	Unit            string     `json:"unit,omitempty"`
	PackSize        *int       `json:"pack_size,omitempty"`
	Quantity        *int       `json:"quantity,omitempty"`
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`
	Status          string     `json:"status"`
	Nonbinding      bool       `json:"nonbinding"`
	Exhausted       bool       `json:"exhausted,omitempty"`
	CreatedBy       *uuid.UUID `json:"created_by,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
}

type ConversationOutcome struct {
	ConversationID uuid.UUID  `json:"conversation_id"`
	OwnerID        uuid.UUID  `json:"-"`
	OfferID        *uuid.UUID `json:"offer_id,omitempty"`
	ProductID      *uuid.UUID `json:"product_id,omitempty"`
	SellerID       int64      `json:"seller_id"`
	Outcome        string     `json:"outcome"`
	Notes          string     `json:"notes,omitempty"`
	ReportedBy     uuid.UUID  `json:"reported_by"`
	CreatedAt      time.Time  `json:"created_at"`
}
