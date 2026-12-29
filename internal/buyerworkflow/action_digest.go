package buyerworkflow

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ActionBinding is the exact server-derived authority snapshot for one
// sensitive action. The canonical JSON digest binds every field the owner saw.
type ActionBinding struct {
	ActionType         string
	Purpose            string
	WorkspaceID        uuid.UUID
	OwnerID            uuid.UUID
	ConversationID     *uuid.UUID
	TelegramAccountID  int64
	PeerID             int64
	RequirementID      *uuid.UUID
	RequirementVersion *int
	OfferID            *uuid.UUID
	ListingRevision    *time.Time
	QuoteID            *uuid.UUID
	QuoteVersion       int
	ActionIdentity     uuid.UUID
	ExpiresAt          time.Time
	Terms              json.RawMessage
	Content            string
}

type canonicalAction struct {
	ActionType         string          `json:"action_type"`
	Purpose            string          `json:"purpose"`
	WorkspaceID        string          `json:"workspace_id"`
	OwnerID            string          `json:"owner_id"`
	ConversationID     string          `json:"conversation_id"`
	TelegramAccountID  int64           `json:"telegram_account_id"`
	PeerID             int64           `json:"peer_id"`
	RequirementID      string          `json:"requirement_id"`
	RequirementVersion int             `json:"requirement_version"`
	OfferID            string          `json:"offer_id"`
	ListingRevision    string          `json:"listing_revision"`
	QuoteID            string          `json:"quote_id"`
	QuoteVersion       int             `json:"quote_version"`
	ActionIdentity     string          `json:"action_identity"`
	ExpiresAt          string          `json:"expires_at"`
	Terms              json.RawMessage `json:"terms"`
	Content            string          `json:"content"`
}

func uuidText(id *uuid.UUID) string {
	if id == nil {
		return ""
	}
	return id.String()
}

func intText(v *int) int {
	if v == nil {
		return 0
	}
	return *v
}

func timeText(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// CanonicalTerms normalizes a JSON object without changing its typed values.
func CanonicalTerms(raw []byte) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return []byte("{}"), nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, fmt.Errorf("invalid action terms: %w", err)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("canonical action terms: %w", err)
	}
	return canonical, nil
}

// ActionDigest returns the unambiguous digest of one exact action binding.
func ActionDigest(b ActionBinding) (string, error) {
	terms, err := CanonicalTerms(b.Terms)
	if err != nil {
		return "", err
	}
	payload := canonicalAction{
		ActionType: b.ActionType, Purpose: b.Purpose,
		WorkspaceID: b.WorkspaceID.String(), OwnerID: b.OwnerID.String(),
		ConversationID:    uuidText(b.ConversationID),
		TelegramAccountID: b.TelegramAccountID, PeerID: b.PeerID,
		RequirementID: uuidText(b.RequirementID), RequirementVersion: intText(b.RequirementVersion),
		OfferID: uuidText(b.OfferID), ListingRevision: timeText(b.ListingRevision),
		QuoteID: uuidText(b.QuoteID), QuoteVersion: b.QuoteVersion,
		ActionIdentity: b.ActionIdentity.String(), ExpiresAt: b.ExpiresAt.UTC().Format(time.RFC3339Nano),
		Terms: terms, Content: b.Content,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("encode action binding: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return fmt.Sprintf("%x", sum[:]), nil
}

// ContentDigest binds one exact outbound prompt body.
func ContentDigest(content string) string {
	sum := sha256.Sum256([]byte(content))
	return fmt.Sprintf("%x", sum[:])
}

// PromptDigest binds one stable outbound action identity to the approved
// contact authority and its exact content digest.
func PromptDigest(authorityDigest string, outboundID uuid.UUID, contentDigest string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		"persop-prompt-v1", authorityDigest, outboundID.String(), contentDigest,
	}, "\x1f")))
	return fmt.Sprintf("%x", sum[:])
}

// ContactTerms is the reviewable term object for a contact purpose.
func ContactTerms(purpose, message, policyVersion string) json.RawMessage {
	raw, _ := json.Marshal(struct {
		Purpose       string `json:"purpose"`
		Message       string `json:"message"`
		PolicyVersion string `json:"policy_version"`
	}{purpose, message, policyVersion})
	return raw
}

// CounterMessage renders the deterministic seller-facing nonbinding counter
// message from the exact approved terms.
func CounterMessage(amount int64, currency, basis string, packSize, quantity *int, round int) string {
	unit := "تومان"
	if currency == "IRR_RIAL" {
		unit = "ریال"
	}
	basisText := "برای هر واحد"
	switch basis {
	case "pack":
		if packSize != nil {
			basisText = fmt.Sprintf("برای هر بسته %d عددی", *packSize)
		} else {
			basisText = "برای هر بسته"
		}
	case "box":
		basisText = "برای هر جعبه"
	case "carton":
		basisText = "برای هر کارتن"
	case "total":
		basisText = "برای کل"
	}
	qtyText := ""
	if quantity != nil {
		qtyText = fmt.Sprintf(" برای %d عدد", *quantity)
	}
	return fmt.Sprintf("سلام، پیشنهاد غیرالزام‌آور خرید در دور %d: %d %s %s%s. آیا با این قیمت امکان توافق وجود دارد؟",
		round, amount, unit, basisText, qtyText)
}

// CounterTerms is the exact nonbinding counter terms bound to a quote version.
func CounterTerms(quoteID uuid.UUID, quoteVersion int, amount int64, currency, basis string, packSize, quantity *int, round int) json.RawMessage {
	raw, _ := json.Marshal(struct {
		QuoteID      string `json:"quote_id"`
		QuoteVersion int    `json:"quote_version"`
		PriceAmount  int64  `json:"price_amount"`
		Currency     string `json:"currency"`
		Basis        string `json:"basis"`
		PackSize     *int   `json:"pack_size"`
		Quantity     *int   `json:"quantity"`
		Round        int    `json:"round"`
	}{quoteID.String(), quoteVersion, amount, currency, basis, packSize, quantity, round})
	return raw
}
