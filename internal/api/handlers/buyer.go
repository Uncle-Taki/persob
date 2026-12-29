package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/api/httputil"
	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// BuyerHandler exposes authenticated owner requests, deterministic shortlists,
// scoped evidence, one-use approvals and bounded quotes. Every repository call
// is owner-scoped; the workspace administrator path exists only for the
// synthetic seller quote and emergency halt controls.
type BuyerHandler struct {
	requestRepo   *postgres.OwnerRequestRepo
	productRepo   *postgres.ProductRepo
	shortlistRepo *postgres.ShortlistRepo
	evidenceRepo  *postgres.EvidenceRepo
	approvalRepo  *postgres.ActionApprovalRepo
	quoteRepo     *postgres.QuoteRepo
	convRepo      *postgres.ConversationRepo
	convManager   *conversation.Manager
}

// SetConversationService wires the production conversation authority used by
// owner-requested availability verification and exact contact authorization.
func (h *BuyerHandler) SetConversationService(repo *postgres.ConversationRepo, manager *conversation.Manager) {
	h.convRepo = repo
	h.convManager = manager
}

func NewBuyerHandler(requestRepo *postgres.OwnerRequestRepo, productRepo *postgres.ProductRepo,
	shortlistRepo *postgres.ShortlistRepo, evidenceRepo *postgres.EvidenceRepo,
	approvalRepo *postgres.ActionApprovalRepo, quoteRepo *postgres.QuoteRepo) *BuyerHandler {
	return &BuyerHandler{requestRepo: requestRepo, productRepo: productRepo, shortlistRepo: shortlistRepo,
		evidenceRepo: evidenceRepo, approvalRepo: approvalRepo, quoteRepo: quoteRepo}
}

func (h *BuyerHandler) Preview(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	if userID == uuid.Nil {
		httputil.RespondError(w, http.StatusUnauthorized, "Authentication required")
		return
	}
	var req struct {
		Text          string     `json:"text"`
		RequirementID *uuid.UUID `json:"requirement_id,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Text == "" {
		httputil.RespondError(w, http.StatusBadRequest, "Persian request text is required")
		return
	}
	products, err := h.productRepo.GetAllWithAliases(r.Context())
	if err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Unable to load catalog")
		return
	}
	preview := buyerworkflow.ParseRequest(req.Text, products, time.Now())
	var requirement *domain.OwnerRequirement
	if req.RequirementID != nil {
		requirement, err = h.requestRepo.AddVersion(r.Context(), userID, *req.RequirementID, preview)
	} else {
		requirement, err = h.requestRepo.CreateVersion(r.Context(), userID, preview)
	}
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	// The response preview is the persisted immutable version so the owner page
	// confirms exactly the identity and digest the server will validate.
	httputil.RespondJSON(w, http.StatusOK, map[string]any{"requirement": requirement, "preview": requirement.Current})
}

func (h *BuyerHandler) List(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	list, err := h.requestRepo.List(r.Context(), userID)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, list)
}

func (h *BuyerHandler) Get(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid requirement ID")
		return
	}
	requirement, err := h.requestRepo.Get(r.Context(), userID, id)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, requirement)
}

func (h *BuyerHandler) Confirm(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid requirement ID")
		return
	}
	var req struct {
		Version int    `json:"version"`
		Digest  string `json:"digest"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Version <= 0 || req.Digest == "" {
		httputil.RespondError(w, http.StatusBadRequest, "A confirmed version and digest are required")
		return
	}
	requirement, err := h.requestRepo.Confirm(r.Context(), userID, id, req.Version, req.Digest)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, requirement)
}

func (h *BuyerHandler) Abandon(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid requirement ID")
		return
	}
	if err := h.requestRepo.Abandon(r.Context(), userID, id); err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, map[string]string{"status": "abandoned"})
}

func (h *BuyerHandler) Shortlist(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid requirement ID")
		return
	}
	run, err := h.shortlistRepo.Build(r.Context(), userID, id)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, run)
}

// RequestAvailability creates or returns the single live availability draft
// for an eligible offer under a confirmed requirement. It never sends a message.
func (h *BuyerHandler) RequestAvailability(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	if h.convRepo == nil {
		httputil.RespondError(w, http.StatusServiceUnavailable, "Conversation service unavailable")
		return
	}
	requirementID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid requirement ID")
		return
	}
	offerID, err := uuid.Parse(chi.URLParam(r, "offer_id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid offer ID")
		return
	}
	conv, err := h.convRepo.EnsureAvailabilityConversation(r.Context(), userID, requirementID, offerID)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusCreated, map[string]any{
		"conversation": conv,
		"question":     "سلام! برای بررسی موجود بودن این کالا اجازه می‌دهید یک سؤال کوتاه درباره موجودی و مقدار فعلی بپرسم؟",
	})
}

func (h *BuyerHandler) Inbox(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	list, err := h.requestRepo.Inbox(r.Context(), userID, limit)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, list)
}

// MarkInboxRead marks one notification read for the authenticated active buyer.
// It never accepts an owner identity or timestamp from the client.
func (h *BuyerHandler) MarkInboxRead(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid inbox notification ID")
		return
	}
	item, err := h.requestRepo.MarkInboxRead(r.Context(), userID, id)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, item)
}

func (h *BuyerHandler) CreateClaim(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	conversationID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	var req struct {
		OfferID           uuid.UUID       `json:"offer_id"`
		SellerID          int64           `json:"seller_id"`
		Field             string          `json:"field"`
		ValueText         string          `json:"value_text"`
		ValueAmount       *int64          `json:"value_amount"`
		Currency          domain.Currency `json:"currency"`
		Provenance        string          `json:"provenance"`
		EvidenceMessageID string          `json:"evidence_message_id"`
		SourceMessageID   string          `json:"source_message_id"`
		ExpiresAt         *time.Time      `json:"expires_at"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid claim")
		return
	}
	claim := &domain.SellerClaim{ConversationID: conversationID, OwnerID: userID, OfferID: req.OfferID,
		SellerID: req.SellerID, Field: req.Field, ValueText: req.ValueText, ValueAmount: req.ValueAmount,
		Currency: req.Currency, Provenance: req.Provenance, EvidenceMessageID: req.EvidenceMessageID,
		SourceMessageID: req.SourceMessageID, ExpiresAt: req.ExpiresAt}
	if err := h.evidenceRepo.CreateClaim(r.Context(), claim); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, err.Error())
		return
	}
	httputil.RespondJSON(w, http.StatusCreated, claim)
}

func (h *BuyerHandler) ListClaims(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	conversationID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	list, err := h.evidenceRepo.ListClaims(r.Context(), userID, conversationID)
	if err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Unable to list evidence")
		return
	}
	httputil.RespondJSON(w, http.StatusOK, list)
}

func (h *BuyerHandler) ReviewClaim(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid claim ID")
		return
	}
	var req struct {
		Approve bool   `json:"approve"`
		Note    string `json:"note"`
		Version int64  `json:"version"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid review")
		return
	}
	if req.Version <= 0 {
		httputil.RespondError(w, http.StatusBadRequest, postgres.ErrClaimReviewVersionInvalid.Error())
		return
	}
	claim, err := h.evidenceRepo.ReviewClaimVersion(r.Context(), userID, id, req.Version, req.Approve, req.Note)
	if err != nil {
		var versionConflict *postgres.ClaimReviewVersionConflictError
		if errors.As(err, &versionConflict) {
			httputil.RespondError(w, http.StatusConflict, err.Error())
			return
		}
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, claim)
}

func (h *BuyerHandler) ListApprovals(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	if userID == uuid.Nil {
		httputil.RespondError(w, http.StatusUnauthorized, "Authentication required")
		return
	}
	list, err := h.approvalRepo.ListApprovals(r.Context(), userID)
	if err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Unable to list approvals")
		return
	}
	httputil.RespondJSON(w, http.StatusOK, list)
}

func (h *BuyerHandler) CreateApproval(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	var req struct {
		ActionType     string          `json:"action_type"`
		Purpose        string          `json:"purpose"`
		ConversationID *uuid.UUID      `json:"conversation_id"`
		QuoteID        *uuid.UUID      `json:"quote_id"`
		PriceAmount    int64           `json:"price_amount"`
		PriceCurrency  domain.Currency `json:"price_currency"`
		PriceBasis     string          `json:"price_basis"`
		PackSize       *int            `json:"pack_size"`
		Quantity       *int            `json:"quantity"`
		Content        string          `json:"content"`
		Message        string          `json:"message"`
		Text           string          `json:"text"`
		Outcome        string          `json:"outcome"`
		Notes          string          `json:"notes"`
		ActionDigest   string          `json:"action_digest"`
		Terms          json.RawMessage `json:"terms"`
		ExpiresAt      time.Time       `json:"expires_at"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid approval request")
		return
	}
	if req.ConversationID == nil || *req.ConversationID == uuid.Nil {
		httputil.RespondError(w, http.StatusBadRequest, "An exact conversation is required")
		return
	}
	switch req.ActionType {
	case "counter":
		if req.QuoteID == nil || *req.QuoteID == uuid.Nil {
			httputil.RespondError(w, http.StatusBadRequest, "A quote is required for a counter approval")
			return
		}
		approval, err := h.approvalRepo.CreateBoundCounterRequest(r.Context(), postgres.BoundCounterInput{
			OwnerID: userID, ConversationID: *req.ConversationID, QuoteID: *req.QuoteID,
			Amount: req.PriceAmount, Currency: req.PriceCurrency, Basis: req.PriceBasis,
			PackSize: req.PackSize, Quantity: req.Quantity, ExpiresAt: req.ExpiresAt,
			ClientDigest: req.ActionDigest,
		})
		if err != nil {
			writeBuyerError(w, err)
			return
		}
		httputil.RespondJSON(w, http.StatusCreated, approval)
	case "availability", "disclosure", "outcome", "purchase_commitment", "commitment":
		content := req.Content
		if content == "" {
			content = req.Message
		}
		if content == "" {
			content = req.Text
		}
		approval, err := h.approvalRepo.CreateBoundActionRequest(r.Context(), postgres.BoundActionInput{
			OwnerID: userID, ActionType: req.ActionType, Purpose: req.Purpose,
			ConversationID: *req.ConversationID, Content: content, Outcome: req.Outcome,
			Notes: req.Notes, ExpiresAt: req.ExpiresAt, ClientDigest: req.ActionDigest,
		})
		if err != nil {
			writeBuyerError(w, err)
			return
		}
		httputil.RespondJSON(w, http.StatusCreated, approval)
	case "contact":
		httputil.RespondError(w, http.StatusConflict, "Contact approval is created by approving the exact conversation greeting")
	default:
		httputil.RespondError(w, http.StatusBadRequest, "Unsupported action type")
	}
}

func (h *BuyerHandler) ApproveApproval(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid approval ID")
		return
	}
	var req struct {
		Digest string `json:"digest"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid approval")
		return
	}
	approval, err := h.approvalRepo.Approve(r.Context(), userID, id, req.Digest)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, approval)
}

func (h *BuyerHandler) ConsumeApproval(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid approval ID")
		return
	}
	var req struct {
		Digest string `json:"digest"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid approval")
		return
	}
	approval, err := h.approvalRepo.Consume(r.Context(), userID, id, req.Digest)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, approval)
}

func (h *BuyerHandler) RevokeApproval(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid approval ID")
		return
	}
	if err := h.approvalRepo.Revoke(r.Context(), userID, id); err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, map[string]string{"status": "revoked"})
}

func (h *BuyerHandler) Halt(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled bool   `json:"enabled"`
		Reason  string `json:"reason"`
	}
	if r.Method == http.MethodGet {
		if httputil.GetUserIDFromContext(r.Context()) == uuid.Nil {
			httputil.RespondError(w, http.StatusUnauthorized, "Authentication required")
			return
		}
		enabled, reason, err := h.approvalRepo.HaltStatus(r.Context())
		if err != nil {
			httputil.RespondError(w, http.StatusInternalServerError, "Unable to read halt state")
			return
		}
		httputil.RespondJSON(w, http.StatusOK, map[string]any{"enabled": enabled, "reason": reason})
		return
	}
	if !isWorkspaceAdmin(r) {
		httputil.RespondError(w, http.StatusForbidden, "Administrator control required")
		return
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid halt request")
		return
	}
	if err := h.approvalRepo.SetHalt(r.Context(), httputil.GetUserIDFromContext(r.Context()), req.Enabled, req.Reason); err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Unable to set halt")
		return
	}
	httputil.RespondJSON(w, http.StatusOK, map[string]any{"enabled": req.Enabled})
}

func (h *BuyerHandler) ListQuotes(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	list, err := h.quoteRepo.ListQuotes(r.Context(), userID, id)
	if err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Unable to list quotes")
		return
	}
	httputil.RespondJSON(w, http.StatusOK, list)
}

// RecordQuote is the synthetic seller-side ingress. It is administrator-only
// because a buyer must never author the seller's price.
func (h *BuyerHandler) RecordQuote(w http.ResponseWriter, r *http.Request) {
	if !isWorkspaceAdmin(r) {
		httputil.RespondError(w, http.StatusForbidden, "Administrator quote ingress required")
		return
	}
	conversationID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	var req struct {
		OwnerID       uuid.UUID       `json:"owner_id"`
		SellerID      int64           `json:"seller_id"`
		PriceAmount   int64           `json:"price_amount"`
		PriceCurrency domain.Currency `json:"price_currency"`
		PriceBasis    string          `json:"price_basis"`
		PackSize      *int            `json:"pack_size"`
		Quantity      *int            `json:"quantity"`
		ExpiresAt     *time.Time      `json:"expires_at"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid quote")
		return
	}
	quote, err := h.quoteRepo.RecordSellerQuote(r.Context(), &domain.SellerQuote{ConversationID: conversationID,
		OwnerID: req.OwnerID, SellerID: req.SellerID, PriceAmount: req.PriceAmount,
		PriceCurrency: req.PriceCurrency, PriceBasis: req.PriceBasis, PackSize: req.PackSize,
		Quantity: req.Quantity, ExpiresAt: req.ExpiresAt})
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, err.Error())
		return
	}
	httputil.RespondJSON(w, http.StatusCreated, quote)
}

// DeclineQuote is the synthetic seller-side decline ingress. It closes the
// current negotiation without recording a purchase or sending any message.
func (h *BuyerHandler) DeclineQuote(w http.ResponseWriter, r *http.Request) {
	if !isWorkspaceAdmin(r) {
		httputil.RespondError(w, http.StatusForbidden, "Administrator quote ingress required")
		return
	}
	conversationID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	var req struct {
		OwnerID  uuid.UUID `json:"owner_id"`
		SellerID int64     `json:"seller_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid decline")
		return
	}
	quote, err := h.quoteRepo.DeclineSellerQuote(r.Context(), req.OwnerID, conversationID, req.SellerID)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, quote)
}

func (h *BuyerHandler) Counter(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	var req struct {
		ApprovalID    uuid.UUID       `json:"approval_id"`
		QuoteID       uuid.UUID       `json:"quote_id"`
		PriceAmount   int64           `json:"price_amount"`
		PriceCurrency domain.Currency `json:"price_currency"`
		PriceBasis    string          `json:"price_basis"`
		PackSize      *int            `json:"pack_size"`
		Quantity      *int            `json:"quantity"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid counter")
		return
	}
	quote, err := h.quoteRepo.ProposeCounter(r.Context(), userID, id, req.ApprovalID, req.QuoteID,
		req.PriceAmount, req.PriceCurrency, req.PriceBasis, req.PackSize, req.Quantity)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusCreated, quote)
}

func (h *BuyerHandler) FinalizeOutcome(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	var req struct {
		ApprovalID uuid.UUID `json:"approval_id"`
		Outcome    string    `json:"outcome"`
		Notes      string    `json:"notes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid outcome")
		return
	}
	if req.ApprovalID == uuid.Nil {
		httputil.RespondError(w, http.StatusConflict, "An exact outcome approval is required")
		return
	}
	outcome, err := h.quoteRepo.FinalizeOutcomeWithApproval(r.Context(), userID, id, req.ApprovalID, req.Outcome, req.Notes)
	if err != nil {
		writeBuyerError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, outcome)
}

func (h *BuyerHandler) Outcome(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid conversation ID")
		return
	}
	outcome, err := h.quoteRepo.Outcome(r.Context(), userID, id)
	if err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Unable to read outcome")
		return
	}
	httputil.RespondJSON(w, http.StatusOK, outcome)
}

func writeBuyerError(w http.ResponseWriter, err error) {
	var incomplete *postgres.IncompleteRequirementError
	var versionConflict *postgres.RequirementVersionConflictError
	var digestConflict *postgres.RequirementDigestConflictError
	var stateConflict *postgres.RequirementStateConflictError
	switch {
	case errors.Is(err, postgres.ErrRequirementNotFound), errors.Is(err, postgres.ErrApprovalNotFound),
		errors.Is(err, postgres.ErrInboxNotFound):
		httputil.RespondError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, postgres.ErrBuyerNotActive):
		httputil.RespondError(w, http.StatusForbidden, err.Error())
	case errors.As(err, &incomplete):
		httputil.RespondErrorData(w, http.StatusConflict, "requirement needs clarification",
			map[string]any{"clarifications": incomplete.Clarifications})
	case errors.As(err, &versionConflict), errors.As(err, &digestConflict), errors.As(err, &stateConflict):
		httputil.RespondError(w, http.StatusConflict, err.Error())
	case errors.Is(err, postgres.ErrApprovalUsed), errors.Is(err, postgres.ErrApprovalExpired),
		errors.Is(err, postgres.ErrApprovalDigest), errors.Is(err, postgres.ErrApprovalHalted),
		errors.Is(err, postgres.ErrApprovalNotReady), errors.Is(err, postgres.ErrApprovalBound),
		errors.Is(err, postgres.ErrApprovalNotBound), errors.Is(err, postgres.ErrApprovalRequirement):
		httputil.RespondError(w, http.StatusConflict, err.Error())
	default:
		httputil.RespondError(w, http.StatusBadRequest, err.Error())
	}
}
