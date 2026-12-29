package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

// Unsupported or untyped buyer constraints must fail at the API boundary with a
// client error. The repository repeats the check so direct callers cannot
// bypass it, but a 500 from the handler would hide the contract violation.
func TestInterestHandlerRejectsUntypedConstraints(t *testing.T) {
	cases := []struct {
		name   string
		method string
		body   string
		update bool
	}{
		{"create unsupported key", http.MethodPost, `{"product_id":"` + uuid.NewString() + `","required_attributes":{"storage":"256GB"}}`, false},
		{"create non-string attribute", http.MethodPost, `{"product_id":"` + uuid.NewString() + `","required_attributes":{"brand":1}}`, false},
		{"create empty attribute", http.MethodPost, `{"product_id":"` + uuid.NewString() + `","required_attributes":{"brand":""}}`, false},
		{"create array attributes", http.MethodPost, `{"product_id":"` + uuid.NewString() + `","required_attributes":[]}`, false},
		{"create negative cap", http.MethodPost, `{"product_id":"` + uuid.NewString() + `","max_price_amount":-1}`, false},
		{"create zero quantity", http.MethodPost, `{"product_id":"` + uuid.NewString() + `","min_quantity":0}`, false},
		{"update unsupported key", http.MethodPatch, `{"required_attributes":{"unsupported":"x"}}`, true},
		{"update non-string attribute", http.MethodPatch, `{"required_attributes":{"condition":true}}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler := &InterestHandler{}
			req := httptest.NewRequest(tc.method, "/api/v1/interests", strings.NewReader(tc.body))
			if tc.update {
				rctx := chi.NewRouteContext()
				rctx.URLParams.Add("id", uuid.NewString())
				req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
			}
			rec := httptest.NewRecorder()
			if tc.update {
				handler.Update(rec, req)
			} else {
				handler.Create(rec, req)
			}
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
		})
	}
}
