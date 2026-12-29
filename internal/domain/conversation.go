package domain

import (
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type ConversationState string

const (
	ConvStateNew              ConversationState = "NEW"
	ConvStateAwaitingConsent  ConversationState = "AWAITING_CONSENT"
	ConvStateAwaitingApproval ConversationState = "AWAITING_APPROVAL"
	ConvStateActive           ConversationState = "ACTIVE"
	ConvStateWaitingForReply  ConversationState = "WAITING_FOR_REPLY"
	ConvStateCompleted        ConversationState = "COMPLETED"
	ConvStateDeclined         ConversationState = "DECLINED"
	ConvStateOptedOut         ConversationState = "OPTED_OUT"
	ConvStatePaused           ConversationState = "PAUSED"
	// ConvStateClosed is historical work whose listing revision was superseded.
	ConvStateClosed ConversationState = "CLOSED"
	// ConvStateCancelled is an operator cancellation. It is deliberately
	// distinct from a seller decline and from successful completion.
	ConvStateCancelled ConversationState = "CANCELLED"
)

const (
	PurposeListingIntake      = "listing_intake"
	PurposePriceClarification = "price_clarification"
	PurposeAvailabilityCheck  = "availability_check"
)

func ValidPurpose(purpose string) bool {
	return purpose == PurposeListingIntake || purpose == PurposePriceClarification ||
		purpose == PurposeAvailabilityCheck
}

type MissingField string

const (
	FieldPrice        MissingField = "price"
	FieldCondition    MissingField = "condition"
	FieldWarranty     MissingField = "warranty_until"
	FieldBranded      MissingField = "branded"
	FieldManufacturer MissingField = "manufacturer"
	FieldExpiration   MissingField = "expiration_date"
	FieldCity         MissingField = "seller_city"
	FieldTehranArea   MissingField = "seller_tehran_area"
	FieldAvailability MissingField = "availability"
)

type Conversation struct {
	OriginKey string `json:"-"`

	OwnerID  *uuid.UUID `json:"owner_id,omitempty"`
	Version  int64      `json:"version"`
	DraftKey string     `json:"draft_key,omitempty"`

	ID         uuid.UUID         `json:"id"`
	OfferID    *uuid.UUID        `json:"offer_id,omitempty"`
	SellerID   int64             `json:"seller_id"`
	ProductID  *uuid.UUID        `json:"product_id,omitempty"`
	InterestID *uuid.UUID        `json:"interest_id,omitempty"`
	State      ConversationState `json:"state"`
	// Outcome is the owner-reported outcome when one exists; the list surface
	// uses it to keep abandoned outcomes distinct from operator cancellation.
	Outcome          string     `json:"outcome,omitempty"`
	ConsentGranted   bool       `json:"consent_granted"`
	ApprovedByUserID *uuid.UUID `json:"approved_by_user_id,omitempty"`
	ApprovedAt       *time.Time `json:"approved_at,omitempty"`
	// Approval binding makes one approval describe an exact listing revision,
	// buyer requirement version and policy. Dispatch and intake revalidate
	// these fields before any private effect.
	ApprovalOfferRevisionAt *time.Time `json:"approval_offer_revision_at,omitempty"`
	ApprovalSourceMessageID string     `json:"approval_source_message_id,omitempty"`
	ApprovalSourceItemKey   string     `json:"approval_source_item_key,omitempty"`
	ApprovalInterestVersion *int64     `json:"approval_interest_version,omitempty"`
	ApprovalExpiresAt       *time.Time `json:"approval_expires_at,omitempty"`
	ApprovalPurpose         string     `json:"approval_purpose,omitempty"`
	ApprovalPolicyVersion   string     `json:"approval_policy_version,omitempty"`
	// ApprovalTelegramAccountID and ApprovalPeerID name the one authenticated
	// sender that may execute this approval. Follow-up prompts inherit them.
	ApprovalTelegramAccountID  int64      `json:"approval_telegram_account_id,omitempty"`
	ApprovalPeerID             int64      `json:"approval_peer_id,omitempty"`
	ApprovalRequirementID      *uuid.UUID `json:"approval_requirement_id,omitempty"`
	ApprovalRequirementVersion *int       `json:"approval_requirement_version,omitempty"`
	ApprovalActionID           *uuid.UUID `json:"approval_action_id,omitempty"`
	ApprovalActionDigest       string     `json:"approval_action_digest,omitempty"`
	// Approval pricing terms are a snapshot, not a live read. Dispatch fails
	// closed when the listing row no longer matches what the approver saw.
	ApprovalPriceAmount   *int64 `json:"approval_price_amount,omitempty"`
	ApprovalPriceCurrency string `json:"approval_price_currency,omitempty"`
	ApprovalPriceBasis    string `json:"approval_price_basis,omitempty"`
	ApprovalPackSize      *int   `json:"approval_pack_size,omitempty"`
	ApprovalQuantity      int    `json:"approval_quantity,omitempty"`
	// ApprovalLegacy marks an approval granted before exact binding existed.
	// It is preserved for audit but can never authorize a send or reply write.
	ApprovalLegacy      bool           `json:"approval_legacy,omitempty"`
	Purpose             string         `json:"purpose,omitempty"`
	QuestionsAskedCount int            `json:"questions_asked_count"`
	MaxQuestions        int            `json:"max_questions"`
	MissingFields       []MissingField `json:"missing_fields"`
	CollectedData       map[string]any `json:"collected_data"`
	Notes               string         `json:"notes,omitempty"`
	// Invalidated rows are historical work whose listing terms changed. They are
	// retained for audit but never count as current approval work.
	InvalidatedAt     *time.Time `json:"invalidated_at,omitempty"`
	InvalidatedReason string     `json:"invalidated_reason,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`

	// Relational
	Offer   *Offer   `json:"offer,omitempty"`
	Product *Product `json:"product,omitempty"`
}

type ConversationMessageSender string

const (
	SenderAssistant ConversationMessageSender = "assistant"
	SenderSeller    ConversationMessageSender = "seller"
)

type ConversationMessage struct {
	TelegramMessageID int64  `bson:"telegram_message_id,omitempty" json:"telegram_message_id,omitempty"`
	Status            string `bson:"status,omitempty" json:"status,omitempty"`

	ID             primitive.ObjectID        `bson:"_id,omitempty" json:"id"`
	ConversationID string                    `bson:"conversation_id" json:"conversation_id"`
	Sender         ConversationMessageSender `bson:"sender" json:"sender"`
	Text           string                    `bson:"text" json:"text"`
	SentAt         time.Time                 `bson:"sent_at" json:"sent_at"`
	Delivered      bool                      `bson:"delivered" json:"delivered"`
	ExpiresAt      *time.Time                `bson:"expires_at,omitempty" json:"expires_at,omitempty"`
}

type OutreachDraft struct {
	ConversationID uuid.UUID    `json:"conversation_id"`
	SellerID       int64        `json:"seller_id"`
	ProposedPrompt string       `json:"proposed_prompt"`
	TargetField    MissingField `json:"target_field"`
	CreatedBy      string       `json:"created_by"`
	CreatedAt      time.Time    `json:"created_at"`
}
