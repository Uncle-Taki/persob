package handlers_test

import (
	"github.com/perso/perso-mind/internal/api/handlers"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProductDeleteRequiresAuthenticatedAdmin(t *testing.T) {
	h := handlers.NewProductHandler(nil, nil)
	w := httptest.NewRecorder()
	h.Delete(w, httptest.NewRequest(http.MethodDelete, "/products/00000000-0000-0000-0000-000000000001", nil))
	if w.Code != http.StatusForbidden {
		t.Fatalf("status=%d, want 403", w.Code)
	}
}
