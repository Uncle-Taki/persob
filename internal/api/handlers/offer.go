package handlers

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/analytics"
	"github.com/perso/perso-mind/internal/api/httputil"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/identity"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type offerReader interface {
	List(context.Context, postgres.OfferFilter) ([]domain.Offer, int64, error)
	GetByID(context.Context, uuid.UUID) (*domain.Offer, error)
	GetByIDForUser(context.Context, uuid.UUID, uuid.UUID) (*domain.Offer, error)
}

type OfferMessageReader interface {
	GetByChatAndMessageID(context.Context, int64, int64) (*domain.TelegramMessage, error)
}

type OfferHandler struct {
	offerRepo       offerReader
	messagesRepo    OfferMessageReader
	matchResultRepo *postgres.MatchResultRepo
	analyticsEngine *analytics.Engine
}

func NewOfferHandler(
	offerRepo offerReader,
	matchResultRepo *postgres.MatchResultRepo,
	analyticsEngine *analytics.Engine,
	messages ...OfferMessageReader,
) *OfferHandler {
	var reader OfferMessageReader
	if len(messages) > 0 {
		reader = messages[0]
	}
	return &OfferHandler{
		offerRepo:       offerRepo,
		messagesRepo:    reader,
		matchResultRepo: matchResultRepo,
		analyticsEngine: analyticsEngine,
	}
}

func (h *OfferHandler) List(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	search := q.Get("search")
	if search == "" {
		search = q.Get("q")
	}

	filter := postgres.OfferFilter{
		Brand:         q.Get("brand"),
		Model:         q.Get("model"),
		Condition:     q.Get("condition"),
		ListingStatus: q.Get("listing_status"),
		Category:      q.Get("category"),
		Search:        search,
		SortBy:        domain.SortBy(q.Get("sort_by")),
		Limit:         limit,
		Offset:        offset,
	}

	if pIDStr := q.Get("product_id"); pIDStr != "" {
		if pID, err := uuid.Parse(pIDStr); err == nil {
			filter.ProductID = &pID
		} else {
			httputil.RespondError(w, 400, "Invalid product_id")
			return
		}
	}
	if sIDStr := q.Get("seller_id"); sIDStr != "" {
		if sID, err := strconv.ParseInt(sIDStr, 10, 64); err == nil {
			filter.SellerID = &sID
		}
	}
	if minPStr := q.Get("min_price"); minPStr != "" {
		if minP, err := strconv.ParseInt(minPStr, 10, 64); err == nil {
			filter.MinPrice = &minP
		}
	}
	if maxPStr := q.Get("max_price"); maxPStr != "" {
		if maxP, err := strconv.ParseInt(maxPStr, 10, 64); err == nil {
			filter.MaxPrice = &maxP
		}
	}

	if offset < 0 {
		httputil.RespondError(w, 400, "offset must be nonnegative")
		return
	}
	if filter.ListingStatus == "" {
		filter.ListingStatus = "active"
	}
	userID := httputil.GetUserIDFromContext(r.Context())
	if isWorkspaceAdmin(r) {
		filter.WorkspaceID = &domain.WorkspaceID
	} else if userID != uuid.Nil {
		filter.AssignedUserID = &userID
	}
	withScores := q.Get("with_scores") == "true" || filter.SortBy == domain.SortByBestOffer || filter.SortBy == ""
	filter.Unbounded = withScores
	offers, total, err := h.offerRepo.List(r.Context(), filter)
	if err != nil {
		httputil.RespondError(w, 500, "Unable to list offers")
		return
	}
	if withScores {
		// Compute each product's baseline from its entire eligible population before paging.
		baselines := map[uuid.UUID]int64{}
		for _, o := range offers {
			if o.ProductID != nil {
				if _, ok := baselines[*o.ProductID]; !ok {
					var stats *domain.PriceStatistics
					var err error
					if isWorkspaceAdmin(r) {
						stats, err = h.analyticsEngine.CalculateProductStatistics(r.Context(), *o.ProductID)
					} else {
						stats, err = h.analyticsEngine.CalculateProductStatisticsForUser(r.Context(), *o.ProductID, userID)
					}
					if err != nil {
						httputil.RespondError(w, 500, "Unable to calculate offer scores")
						return
					}
					baselines[*o.ProductID] = stats.MedianPrice
				}
			}
		}
		scored := make([]domain.ScoredOffer, 0, len(offers))
		for _, o := range offers {
			median := int64(0)
			if o.ProductID != nil {
				median = baselines[*o.ProductID]
			}
			scored = append(scored, domain.ScoredOffer{Offer: o, ScoreBreakdown: analytics.ScoreOffer(o, median)})
		}
		analytics.SortScoredOffers(scored, filter.SortBy)
		start := min(offset, len(scored))
		end := min(start+limit, len(scored))
		httputil.RespondWithMeta(w, 200, scored[start:end], httputil.PaginationMeta{Total: total, Limit: limit, Offset: offset})
		return
	}
	httputil.RespondWithMeta(w, 200, offers, httputil.PaginationMeta{Total: total, Limit: limit, Offset: offset})
}

func (h *OfferHandler) GetByID(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid offer ID")
		return
	}

	var offer *domain.Offer
	if isWorkspaceAdmin(r) {
		offer, err = h.offerRepo.GetByID(r.Context(), id)
	} else {
		offer, err = h.offerRepo.GetByIDForUser(r.Context(), id, httputil.GetUserIDFromContext(r.Context()))
	}
	if err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Failed to get offer")
		return
	}
	userID := httputil.GetUserIDFromContext(r.Context())
	if offer == nil || (isWorkspaceAdmin(r) && offer.WorkspaceID != domain.WorkspaceID) {
		httputil.RespondError(w, http.StatusNotFound, "Offer not found")
		return
	}

	// Include score breakdown
	var medianPrice int64 = 0
	if offer.ProductID != nil {
		var stats *domain.PriceStatistics
		if isWorkspaceAdmin(r) {
			stats, _ = h.analyticsEngine.CalculateProductStatistics(r.Context(), *offer.ProductID)
		} else {
			stats, _ = h.analyticsEngine.CalculateProductStatisticsForUser(r.Context(), *offer.ProductID, userID)
		}
		if stats != nil {
			medianPrice = stats.MedianPrice
		}
	}
	score := analytics.ScoreOffer(*offer, medianPrice)

	httputil.RespondJSON(w, http.StatusOK, map[string]any{
		"offer":           offer,
		"score_breakdown": score,
	})
}

func (h *OfferHandler) ListMatches(w http.ResponseWriter, r *http.Request) {
	userID := httputil.GetUserIDFromContext(r.Context())
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	if limit <= 0 {
		limit = 50
	}

	if h.matchResultRepo == nil {
		httputil.RespondJSON(w, http.StatusOK, []domain.OfferMatchResult{})
		return
	}

	matches, err := h.matchResultRepo.ListByUserID(r.Context(), userID, limit, offset)
	if err != nil {
		httputil.RespondError(w, http.StatusInternalServerError, "Failed to list matches")
		return
	}

	httputil.RespondJSON(w, http.StatusOK, matches)
}

func isWorkspaceAdmin(r *http.Request) bool {
	u := identity.Current(r.Context())
	return u != nil && u.Active && (u.Role == domain.RoleAdmin || u.Role == domain.RoleSuperAdmin)
}

// Message exposes source text only after the same live grant used for offer details.
// The raw document, sender metadata and normalized text never leave this endpoint.
func (h *OfferHandler) Message(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, 400, "Invalid offer ID")
		return
	}
	userID := httputil.GetUserIDFromContext(r.Context())
	if !isWorkspaceAdmin(r) && userID == uuid.Nil {
		httputil.RespondError(w, 401, "Sign in required")
		return
	}
	var offer *domain.Offer
	if isWorkspaceAdmin(r) {
		offer, err = h.offerRepo.GetByID(r.Context(), id)
	} else {
		offer, err = h.offerRepo.GetByIDForUser(r.Context(), id, userID)
	}
	if err != nil {
		httputil.RespondError(w, 500, "Unable to load source message")
		return
	}
	if offer == nil || offer.WorkspaceID != domain.WorkspaceID {
		httputil.RespondError(w, 404, "Offer not found")
		return
	}
	parts := strings.Split(offer.SourceMessageID, "_")
	if len(parts) != 2 {
		httputil.RespondError(w, 404, "Source message not found")
		return
	}
	chatID, chatErr := strconv.ParseInt(parts[0], 10, 64)
	messageID, msgErr := strconv.ParseInt(parts[1], 10, 64)
	if chatErr != nil || msgErr != nil || chatID == 0 || messageID <= 0 {
		httputil.RespondError(w, 404, "Source message not found")
		return
	}
	if h.messagesRepo == nil {
		httputil.RespondError(w, 503, "Source messages unavailable")
		return
	}
	msg, err := h.messagesRepo.GetByChatAndMessageID(r.Context(), chatID, messageID)
	if err != nil {
		httputil.RespondError(w, 503, "Source messages unavailable")
		return
	}
	if msg == nil {
		httputil.RespondError(w, 404, "Source message not found")
		return
	}
	if msg.Deleted {
		httputil.RespondError(w, 410, "Source message deleted")
		return
	}
	original := msg.OriginalMessageText
	if original == msg.MessageText {
		original = ""
	}
	httputil.RespondJSON(w, 200, struct {
		Text         string     `json:"text"`
		OriginalText string     `json:"original_text,omitempty"`
		EditedAt     *time.Time `json:"edited_at,omitempty"`
	}{msg.MessageText, original, msg.EditedDate})
}
