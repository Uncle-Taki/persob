package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/perso/perso-mind/internal/api"
	"github.com/perso/perso-mind/internal/api/handlers"
	"github.com/perso/perso-mind/internal/telegram"
)

func TestBuyerRoutesAreRegisteredAndDocumented(t *testing.T) {
	resolver := telegram.NewResolver(nil, true)
	router := api.NewRouter(&api.Handlers{
		AllowDemoAuth:         true,
		HealthHandler:         handlers.NewHealthHandler(nil, nil, nil),
		InterestHandler:       handlers.NewInterestHandler(nil, nil),
		WatchSourceHandler:    handlers.NewWatchSourceHandler(nil),
		TelegramSourceHandler: handlers.NewTelegramSourceHandler(nil, resolver),
		ProductHandler:        handlers.NewProductHandler(nil, nil),
		OfferHandler:          handlers.NewOfferHandler(nil, nil, nil),
		ConversationHandler:   handlers.NewConversationHandler(nil, nil, nil),
		BuyerHandler:          handlers.NewBuyerHandler(nil, nil, nil, nil, nil, nil),
		AnalyticsHandler:      handlers.NewAnalyticsHandler(nil, nil, nil, nil, nil),
	})
	contractRequest := httptest.NewRequest(http.MethodGet, "/openapi.yaml", nil)
	contractResponse := httptest.NewRecorder()
	router.ServeHTTP(contractResponse, contractRequest)
	if contractResponse.Code != http.StatusOK {
		t.Fatalf("OpenAPI contract request status=%d", contractResponse.Code)
	}
	contract := contractResponse.Body.String()
	cases := []struct{ method, path string }{
		{http.MethodGet, "/api/v1/requirements"},
		{http.MethodPost, "/api/v1/requirements/preview"},
		{http.MethodGet, "/api/v1/requirements/00000000-0000-4000-8000-000000000001"},
		{http.MethodPost, "/api/v1/requirements/00000000-0000-4000-8000-000000000001/confirm"},
		{http.MethodPost, "/api/v1/requirements/00000000-0000-4000-8000-000000000001/shortlist"},
		{http.MethodPost, "/api/v1/requirements/00000000-0000-4000-8000-000000000001/abandon"},
		{http.MethodGet, "/api/v1/inbox"},
		{http.MethodGet, "/api/v1/controls/halt"},
		{http.MethodPost, "/api/v1/controls/halt"},
		{http.MethodGet, "/api/v1/conversations/00000000-0000-4000-8000-000000000001/claims"},
		{http.MethodPost, "/api/v1/conversations/00000000-0000-4000-8000-000000000001/claims"},
		{http.MethodPost, "/api/v1/claims/00000000-0000-4000-8000-000000000001/review"},
		{http.MethodGet, "/api/v1/conversations/00000000-0000-4000-8000-000000000001/quotes"},
		{http.MethodPost, "/api/v1/conversations/00000000-0000-4000-8000-000000000001/quotes"},
		{http.MethodPost, "/api/v1/conversations/00000000-0000-4000-8000-000000000001/counter"},
		{http.MethodGet, "/api/v1/conversations/00000000-0000-4000-8000-000000000001/outcome"},
		{http.MethodPost, "/api/v1/conversations/00000000-0000-4000-8000-000000000001/outcome"},
		{http.MethodPost, "/api/v1/action-approvals"},
		{http.MethodPost, "/api/v1/action-approvals/00000000-0000-4000-8000-000000000001/approve"},
		{http.MethodPost, "/api/v1/action-approvals/00000000-0000-4000-8000-000000000001/consume"},
		{http.MethodPost, "/api/v1/action-approvals/00000000-0000-4000-8000-000000000001/revoke"},
	}
	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			contractPath := tc.path
			contractPath = strings.ReplaceAll(contractPath, "00000000-0000-4000-8000-000000000001", "{id}")
			if !strings.Contains(contract, "  "+contractPath+":") {
				t.Errorf("route %s missing from OpenAPI contract", contractPath)
			}
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{"enabled":false}`))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			if w.Code == http.StatusNotFound || w.Code == http.StatusMethodNotAllowed {
				t.Errorf("route is not registered: status=%d body=%s", w.Code, w.Body.String())
			}
		})
	}
}
