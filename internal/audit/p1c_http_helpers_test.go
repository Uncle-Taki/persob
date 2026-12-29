//go:build audit

package audit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/analytics"
	"github.com/perso/perso-mind/internal/api"
	"github.com/perso/perso-mind/internal/api/handlers"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/identity"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
)

// newP1CProductionServer builds the real router, identity middleware,
// repositories and conversation manager against one isolated audit schema.
func newP1CProductionServer(t *testing.T, db *postgres.DB) (string, *identity.Service) {
	t.Helper()
	svc := identity.New(db.Pool, false)
	convRepo := postgres.NewConversationRepo(db)
	manager := conversation.NewManager(&config.Config{
		OutreachEnabled: true, TelegramAccountID: 7001, ConversationMaxQuestions: 3,
	}, convRepo, nil, postgres.NewAuditRepo(db), nil, nil)
	manager.SetSellerRepo(postgres.NewSellerProfileRepo(db))
	offerRepo := postgres.NewOfferRepo(db)
	productRepo := postgres.NewProductRepo(db)
	analyticsRepo := postgres.NewAnalyticsRepo(db)
	engine := analytics.NewEngine(offerRepo, productRepo, analyticsRepo)
	resolver := telegram.NewResolver(nil, true)
	router := api.NewRouter(&api.Handlers{
		Identity:              svc,
		OutreachEnabled:       true,
		HealthHandler:         handlers.NewHealthHandler(db, nil, nil),
		InterestHandler:       handlers.NewInterestHandler(postgres.NewInterestRepo(db), productRepo),
		WatchSourceHandler:    handlers.NewWatchSourceHandler(postgres.NewWatchSourceRepo(db)),
		TelegramSourceHandler: handlers.NewTelegramSourceHandler(postgres.NewTelegramSourceRepo(db), resolver),
		ProductHandler:        handlers.NewProductHandler(productRepo, engine),
		OfferHandler:          handlers.NewOfferHandler(offerRepo, postgres.NewMatchResultRepo(db), engine),
		ConversationHandler:   handlers.NewConversationHandler(convRepo, nil, manager),
		AnalyticsHandler:      handlers.NewAnalyticsHandler(analyticsRepo, offerRepo, productRepo, nil, engine),
		BuyerHandler: func() *handlers.BuyerHandler {
			h := handlers.NewBuyerHandler(postgres.NewOwnerRequestRepo(db), productRepo,
				postgres.NewShortlistRepo(db), postgres.NewEvidenceRepo(db),
				postgres.NewActionApprovalRepo(db), postgres.NewQuoteRepo(db))
			h.SetConversationService(convRepo, manager)
			return h
		}(),
	})
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return server.URL, svc
}

type p1cHTTPBrowser struct {
	client *http.Client
	base   string
	csrf   string
	userID uuid.UUID
}

func newP1CBrowser(t *testing.T, base string) *p1cHTTPBrowser {
	t.Helper()
	jar, _ := cookiejar.New(nil)
	return &p1cHTTPBrowser{client: &http.Client{Jar: jar}, base: base}
}

func (b *p1cHTTPBrowser) do(t *testing.T, method, path string, body any) (int, []byte) {
	t.Helper()
	var raw []byte
	if body != nil {
		switch v := body.(type) {
		case string:
			raw = []byte(v)
		default:
			raw, _ = json.Marshal(body)
		}
	}
	req, err := http.NewRequest(method, b.base+path, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if b.csrf != "" {
		req.Header.Set("X-CSRF-Token", b.csrf)
	}
	resp, err := b.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out bytes.Buffer
	_, _ = out.ReadFrom(resp.Body)
	if method == http.MethodPost && path == "/api/v1/auth/login" && resp.StatusCode == http.StatusOK {
		var login struct {
			Data struct {
				CSRF string `json:"csrf_token"`
				User struct {
					ID uuid.UUID `json:"id"`
				} `json:"user"`
			} `json:"data"`
		}
		if err = json.Unmarshal(out.Bytes(), &login); err != nil {
			t.Fatal(err)
		}
		b.csrf = login.Data.CSRF
		b.userID = login.Data.User.ID
	}
	return resp.StatusCode, out.Bytes()
}

func (b *p1cHTTPBrowser) login(t *testing.T, username, password string) {
	t.Helper()
	code, body := b.do(t, http.MethodPost, "/api/v1/auth/login",
		map[string]string{"username": username, "password": password})
	if code != http.StatusOK {
		t.Fatalf("login %s status=%d body=%s", username, code, body)
	}
}

func (b *p1cHTTPBrowser) logout(t *testing.T) {
	t.Helper()
	code, body := b.do(t, http.MethodPost, "/api/v1/auth/logout", nil)
	if code != http.StatusOK {
		t.Fatalf("logout status=%d body=%s", code, body)
	}
	b.csrf = ""
	b.userID = uuid.Nil
}

func createP1CUser(t *testing.T, admin *p1cHTTPBrowser, role, username, password string) uuid.UUID {
	t.Helper()
	code, body := admin.do(t, http.MethodPost, "/api/v1/users", map[string]any{
		"username": username, "password": password, "role": role, "full_name": username,
	})
	if code != http.StatusCreated {
		t.Fatalf("create %s status=%d body=%s", role, code, body)
	}
	var payload struct {
		Data struct {
			ID uuid.UUID `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	return payload.Data.ID
}

func decodeP1CData(t *testing.T, body []byte, out any) {
	t.Helper()
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decode envelope %s: %v", body, err)
	}
	if out != nil {
		if err := json.Unmarshal(envelope.Data, out); err != nil {
			t.Fatalf("decode data %s: %v", envelope.Data, err)
		}
	}
}

func p1cTime(year int, month time.Month, day, hour int) time.Time {
	return time.Date(year, month, day, hour, 0, 0, 0, time.UTC)
}

func p1cFutureExpiry() string {
	return time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
}

type p1cWorld struct {
	db      *postgres.DB
	ownerA  uuid.UUID
	ownerB  uuid.UUID
	product *domain.Product
	source  *domain.TelegramSource
	offerA  *domain.Offer
	offerB  *domain.Offer
	reqA    *domain.OwnerRequirement
	reqB    *domain.OwnerRequirement
	convA   *domain.Conversation
	convB   *domain.Conversation
	sellerA int64
	sellerB int64
}

// seedP1CWorld creates two active buyers, one authorized shared source, one
// product, one listing per seller, confirmed requirements, interests and
// supervised conversations for each buyer.
func seedP1CWorld(t *testing.T, db *postgres.DB, ownerA, ownerB uuid.UUID) *p1cWorld {
	t.Helper()
	ctx := context.Background()
	activeBuyer(t, db, ownerA, "p1c_owner_a_"+strconv.Itoa(int(time.Now().UnixNano()%100000)))
	activeBuyer(t, db, ownerB, "p1c_owner_b_"+strconv.Itoa(int(time.Now().UnixNano()%100000)))
	p := product(t, db, "آیفون ۱۵ پرو")
	w := &p1cWorld{db: db, ownerA: ownerA, ownerB: ownerB, product: p, sellerA: 5301, sellerB: 5302}
	w.source = buyerSource(t, db, ownerA, -1005301, "P1-C shared source")
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, w.source.ID, ownerB); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewSourcePermissionRepo(db).Grant(ctx, w.source.ID, "contact", 30,
		"synthetic P1-C contact consent", ownerA, time.Now().Add(30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	w.offerA = listing(t, db, p, w.source.ID, "p1c-a-"+uuid.NewString(), w.sellerA, price(90_000_000),
		domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	w.offerB = listing(t, db, p, w.source.ID, "p1c-b-"+uuid.NewString(), w.sellerB, price(95_000_000),
		domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	request := "خرید ۲ عدد آیفون ۱۵ پرو تا ۹۸۰۰۰۰۰۰ تومان تهران تا ۳ روز"
	w.reqA, _ = confirmedRequirement(t, db, ownerA, request, []domain.Product{*p})
	w.reqB, _ = confirmedRequirement(t, db, ownerB, request, []domain.Product{*p})
	w.convA = buyerConversation(t, db, ownerA, w.offerA, w.sellerA, domain.ConvStateAwaitingApproval)
	w.convB = buyerConversation(t, db, ownerB, w.offerB, w.sellerB, domain.ConvStateAwaitingApproval)
	// Bind the verified account and active confirmed interest exactly as a
	// production contact approval does, so later supervised actions can be
	// requested against these conversations.
	for _, pair := range []struct {
		conv *domain.Conversation
		req  *domain.OwnerRequirement
	}{{w.convA, w.reqA}, {w.convB, w.reqB}} {
		if _, err := db.Pool.Exec(ctx, `UPDATE conversations c SET interest_id=(
			SELECT rv.activated_interest_id FROM owner_requirement_versions rv
			WHERE rv.requirement_id=$2 AND rv.status='confirmed'
			ORDER BY rv.confirmed_at DESC LIMIT 1
		), approval_telegram_account_id=7001 WHERE c.id=$1`, pair.conv.ID, pair.req.ID); err != nil {
			t.Fatal(err)
		}
		if err := db.Pool.QueryRow(ctx, `SELECT interest_id FROM conversations WHERE id=$1`, pair.conv.ID).Scan(&pair.conv.InterestID); err != nil {
			t.Fatal(err)
		}
	}
	return w
}
