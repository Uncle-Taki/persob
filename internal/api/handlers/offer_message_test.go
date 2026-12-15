package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/api/httputil"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type messageOfferStub struct {
	offer *domain.Offer
	user  uuid.UUID
}

func (s *messageOfferStub) List(context.Context, postgres.OfferFilter) ([]domain.Offer, int64, error) {
	return nil, 0, nil
}
func (s *messageOfferStub) GetByID(context.Context, uuid.UUID) (*domain.Offer, error) {
	panic("buyer bypassed source grant")
}
func (s *messageOfferStub) GetByIDForUser(_ context.Context, _ uuid.UUID, user uuid.UUID) (*domain.Offer, error) {
	s.user = user
	return s.offer, nil
}

type rawMessageStub struct {
	message           *domain.TelegramMessage
	calls             int
	chatID, messageID int64
	err               error
}

func (s *rawMessageStub) GetByChatAndMessageID(_ context.Context, chatID, messageID int64) (*domain.TelegramMessage, error) {
	s.calls++
	s.chatID = chatID
	s.messageID = messageID
	return s.message, s.err
}

func TestOfferMessageRespectsCurrentGrantAndMinimizesResponse(t *testing.T) {
	user := uuid.New()
	for _, tc := range []struct {
		name                      string
		allowed, deleted, failure bool
		status                    int
		reads                     int
	}{
		{name: "revoked or missing grant", status: 404},
		{name: "visible", allowed: true, status: 200, reads: 1},
		{name: "deleted raw message", allowed: true, deleted: true, status: 410, reads: 1},
		{name: "storage failure", allowed: true, failure: true, status: 503, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offers := &messageOfferStub{}
			if tc.allowed {
				offers.offer = &domain.Offer{WorkspaceID: domain.WorkspaceID, SourceMessageID: "-100123_42"}
			}
			raw := &rawMessageStub{message: &domain.TelegramMessage{MessageText: "فروش ویاس\nقیمت ۲۵۰۰۰", OriginalMessageText: "متن اولیه", SenderUsername: "private-sender", NormalizedText: "private-normalized", Deleted: tc.deleted}}
			if tc.failure {
				raw.err = errors.New("private storage credentials")
			}
			h := NewOfferHandler(offers, nil, nil, raw)
			router := chi.NewRouter()
			router.Get("/offers/{id}/message", h.Message)
			req := httptest.NewRequest(http.MethodGet, "/offers/"+uuid.NewString()+"/message", nil)
			req = req.WithContext(context.WithValue(req.Context(), httputil.UserContextKey, user))
			out := httptest.NewRecorder()
			router.ServeHTTP(out, req)
			if out.Code != tc.status || raw.calls != tc.reads {
				t.Fatalf("status=%d calls=%d body=%s", out.Code, raw.calls, out.Body.String())
			}
			if offers.user != user {
				t.Fatal("current buyer grant was not checked")
			}
			body := out.Body.String()
			for _, private := range []string{"private-sender", "private-normalized", "private storage credentials"} {
				if strings.Contains(body, private) {
					t.Fatalf("leaked %s", private)
				}
			}
			if tc.status == 200 {
				if raw.chatID != -100123 || raw.messageID != 42 {
					t.Fatal("wrong message identity")
				}
				if !strings.Contains(body, "متن اولیه") || !strings.Contains(body, "فروش ویاس") {
					t.Fatalf("raw evidence missing: %s", body)
				}
			} else if strings.Contains(body, "متن اولیه") {
				t.Fatal("raw text leaked on denied read")
			}
		})
	}
}

func TestOfferMessageRejectsAnonymousBeforeStorage(t *testing.T) {
	h := NewOfferHandler(nil, nil, nil)
	r := chi.NewRouter()
	r.Get("/offers/{id}/message", h.Message)
	out := httptest.NewRecorder()
	r.ServeHTTP(out, httptest.NewRequest("GET", "/offers/"+uuid.NewString()+"/message", nil))
	if out.Code != 401 {
		t.Fatalf("status=%d", out.Code)
	}
}
