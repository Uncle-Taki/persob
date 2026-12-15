package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/api/httputil"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func crawlSourceID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	if !isWorkspaceAdmin(r) {
		httputil.RespondError(w, http.StatusForbidden, "Administrator access required")
		return uuid.Nil, false
	}
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid source ID")
		return uuid.Nil, false
	}
	return id, true
}

func respondCrawlError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrCrawlDate):
		httputil.RespondError(w, http.StatusBadRequest, domain.ErrCrawlDate.Error())
	case errors.Is(err, postgres.ErrCrawlConflict):
		httputil.RespondError(w, http.StatusConflict, "The crawl cannot perform this action. Check the source status and any unfinished crawl.")
	case errors.Is(err, postgres.ErrCrawlNotFound):
		httputil.RespondError(w, http.StatusNotFound, "Source or crawl not found")
	default:
		httputil.RespondError(w, http.StatusInternalServerError, "Unable to save or retrieve the history crawl")
	}
}

func (h *TelegramSourceHandler) CreateCrawl(w http.ResponseWriter, r *http.Request) {
	id, ok := crawlSourceID(w, r)
	if !ok {
		return
	}
	var body struct {
		StartDate string `json:"start_date"`
	}
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(&body); err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "A start_date in YYYY-MM-DD format is required")
		return
	}
	if err := d.Decode(new(any)); !errors.Is(err, io.EOF) {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid request body")
		return
	}
	j, err := h.sourceRepo.Crawls().Create(r.Context(), id, httputil.GetUserIDFromContext(r.Context()), body.StartDate, time.Now())
	if err != nil {
		respondCrawlError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusAccepted, j)
}

func (h *TelegramSourceHandler) LatestCrawl(w http.ResponseWriter, r *http.Request) {
	id, ok := crawlSourceID(w, r)
	if !ok {
		return
	}
	j, err := h.sourceRepo.Crawls().Latest(r.Context(), id)
	if err != nil {
		respondCrawlError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, map[string]any{"job": j})
}

func (h *TelegramSourceHandler) ControlCrawl(w http.ResponseWriter, r *http.Request) {
	id, ok := crawlSourceID(w, r)
	if !ok {
		return
	}
	jobID, err := uuid.Parse(chi.URLParam(r, "jobId"))
	if err != nil {
		httputil.RespondError(w, http.StatusBadRequest, "Invalid crawl ID")
		return
	}
	j, err := h.sourceRepo.Crawls().Control(r.Context(), id, jobID, chi.URLParam(r, "action"))
	if err != nil {
		respondCrawlError(w, err)
		return
	}
	httputil.RespondJSON(w, http.StatusOK, j)
}
