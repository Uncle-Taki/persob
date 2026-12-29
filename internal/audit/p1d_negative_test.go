//go:build audit

package audit_test

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
)

// P1-D negative negotiation scenario: revoking an owner approval, emergency
// halt, uncertain delivery and source authorization revocation must not start a
// subsequent unauthorized external effect.
func TestP1DNegotiationNegativeRevocationHaltUncertainDelivery(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1dnegadmin", "P1dAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1dnegadmin", "P1dAdminPass123!")
	owner := createP1CUser(t, admin, "buyer", "p1d_neg_only", "P1dBuyerPass123!")
	buyer := newP1CBrowser(t, base)
	buyer.login(t, "p1d_neg_only", "P1dBuyerPass123!")

	// Setup fixtures: authorized source, contact permission, catalog offer and
	// confirmed requirement. Workflow transitions below use production routes.
	code, body := admin.do(t, http.MethodPost, "/api/v1/sources", map[string]any{
		"address": "-1009501", "expected_type": "",
	})
	if code != http.StatusCreated {
		t.Fatalf("create source status=%d body=%s", code, body)
	}
	var source domain.TelegramSource
	decodeP1CData(t, body, &source)
	assignments := p1cAssignments(t, admin, source.ID)
	code, body = admin.do(t, http.MethodPut, "/api/v1/sources/"+source.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{owner}, "version": assignments.Version})
	if code != http.StatusOK {
		t.Fatalf("assign source status=%d body=%s", code, body)
	}
	if err := postgres.NewSourcePermissionRepo(db).Grant(ctx, source.ID, "contact", 30,
		"synthetic negative negotiation consent", owner, time.Now().Add(30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	phone := product(t, db, "آیفون ۱۵ پرو")
	offers := []*domain.Offer{
		listing(t, db, phone, source.ID, "neg-a", 7311, price(90_000_000), domain.CurrencyToman, "unit", nil, 2, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "neg-b", 7312, price(91_000_000), domain.CurrencyToman, "unit", nil, 2, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "neg-c", 7313, price(92_000_000), domain.CurrencyToman, "unit", nil, 2, domain.ListingStatusActive),
	}
	req, _ := confirmedRequirement(t, db, owner, "خرید ۲ عدد آیفون ۱۵ پرو تا ۱۰۰۰۰۰۰۰۰ تومان تهران",
		[]domain.Product{*phone})

	ledger := filepath.Join(t.TempDir(), "p1d-negative-ledger.jsonl")
	normalCollector := func() *telegram.Collector {
		return newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	}
	openConversation := func(offerID uuid.UUID, seller int64) domain.Conversation {
		t.Helper()
		code, body := buyer.do(t, http.MethodPost, "/api/v1/requirements/"+req.ID.String()+
			"/offers/"+offerID.String()+"/availability", nil)
		if code != http.StatusCreated {
			t.Fatalf("availability draft status=%d body=%s", code, body)
		}
		var payload struct {
			Conversation domain.Conversation `json:"conversation"`
			Question     string              `json:"question"`
		}
		decodeP1CData(t, body, &payload)
		if payload.Conversation.SellerID != seller || payload.Conversation.OwnerID == nil ||
			*payload.Conversation.OwnerID != owner {
			t.Fatalf("availability scope=%+v", payload.Conversation)
		}
		code, body = buyer.do(t, http.MethodPost, "/api/v1/conversations/"+payload.Conversation.ID.String()+"/approve",
			map[string]string{"message": payload.Question})
		if code != http.StatusOK {
			t.Fatalf("approve contact status=%d body=%s", code, body)
		}
		return payload.Conversation
	}
	recordQuote := func(convID uuid.UUID, seller int64, amount int64) domain.SellerQuote {
		t.Helper()
		return p1dRecordSellerQuote(t, admin, convID, map[string]any{
			"owner_id": owner, "seller_id": seller, "price_amount": amount,
			"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
		})
	}
	createCounterApproval := func(convID, quoteID uuid.UUID, amount int64) domain.ActionApproval {
		t.Helper()
		return p1dCreateActionApproval(t, buyer, map[string]any{
			"action_type": "counter", "conversation_id": convID, "quote_id": quoteID,
			"price_amount": amount, "price_currency": "IRR_TOMAN", "price_basis": "unit",
			"quantity": 2, "expires_at": p1cFutureExpiry(),
		})
	}
	proposeCounter := func(convID uuid.UUID, approval domain.ActionApproval, quote domain.SellerQuote,
		amount int64) (int, []byte) {
		t.Helper()
		return buyer.do(t, http.MethodPost, "/api/v1/conversations/"+convID.String()+"/counter", map[string]any{
			"approval_id": approval.ID, "quote_id": quote.ID, "price_amount": amount,
			"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
		})
	}
	queuedOutbound := func(convID uuid.UUID) uuid.UUID {
		t.Helper()
		var id uuid.UUID
		if err := db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
			WHERE conversation_id=$1 AND status IN ('queued','failed','sending') ORDER BY created_at DESC LIMIT 1`,
			convID).Scan(&id); err != nil {
			t.Fatalf("active outbound for %s: %v", convID, err)
		}
		return id
	}
	dispatchNoPanic := func(c *telegram.Collector) {
		t.Helper()
		if err := c.DispatchOnceAudit(ctx); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
	}

	// 1. Revoked owner approval cannot authorize a counter or an outbound.
	convRevoked := openConversation(offers[0].ID, 7311)
	quoteRevoked := recordQuote(convRevoked.ID, 7311, 95_000_000)
	revokedApproval := createCounterApproval(convRevoked.ID, quoteRevoked.ID, 88_000_000)
	revokedApproval = p1dApproveAction(t, buyer, revokedApproval)
	code, body = buyer.do(t, http.MethodPost, "/api/v1/action-approvals/"+revokedApproval.ID.String()+"/revoke", nil)
	if code != http.StatusOK {
		t.Fatalf("revoke counter approval status=%d body=%s", code, body)
	}
	if code, _ := buyer.do(t, http.MethodPost, "/api/v1/action-approvals/"+revokedApproval.ID.String()+"/approve",
		map[string]string{"digest": revokedApproval.ActionDigest}); code == http.StatusOK {
		t.Fatal("revoked approval was approved again")
	}
	if code, body := proposeCounter(convRevoked.ID, revokedApproval, quoteRevoked, 88_000_000); code == http.StatusCreated {
		t.Fatalf("revoked approval authorized counter: %s", body)
	}
	var buyerQuotes, activeOutbound int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM seller_quotes
		WHERE conversation_id=$1 AND direction='buyer'`, convRevoked.ID).Scan(&buyerQuotes); err != nil || buyerQuotes != 0 {
		t.Fatalf("revoked counter created quotes=%d err=%v", buyerQuotes, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages
		WHERE conversation_id=$1 AND status IN ('queued','failed','sending')`, convRevoked.ID).Scan(&activeOutbound); err != nil || activeOutbound != 0 {
		t.Fatalf("revoked counter queued outbound=%d err=%v", activeOutbound, err)
	}
	dispatchNoPanic(normalCollector())
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("revoked approval reached transport: %+v", entries)
	}

	// 2. Emergency halt cancels a queued counter and permanently revokes its
	// approval; clearing the halt cannot revive or resend it.
	haltQuote := recordQuote(convRevoked.ID, 7311, 95_000_000)
	haltApproval := createCounterApproval(convRevoked.ID, haltQuote.ID, 87_000_000)
	haltApproval = p1dApproveAction(t, buyer, haltApproval)
	code, body = proposeCounter(convRevoked.ID, haltApproval, haltQuote, 87_000_000)
	if code != http.StatusCreated {
		t.Fatalf("queued counter before halt status=%d body=%s", code, body)
	}
	haltOutbound := queuedOutbound(convRevoked.ID)
	code, body = admin.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{
		"enabled": true, "reason": "P1-D negative negotiation halt",
	})
	if code != http.StatusOK {
		t.Fatalf("enable halt status=%d body=%s", code, body)
	}
	var outStatus, cancelReason string
	var revokedAt *time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`,
		haltOutbound).Scan(&outStatus, &cancelReason); err != nil || outStatus != "cancelled" || cancelReason != "emergency_halt" {
		t.Fatalf("halted outbound status=%q reason=%q err=%v", outStatus, cancelReason, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT revoked_at FROM action_approvals WHERE id=$1`,
		haltApproval.ID).Scan(&revokedAt); err != nil || revokedAt == nil {
		t.Fatalf("halted approval redundant revoked_at=%v err=%v", revokedAt, err)
	}
	dispatchNoPanic(normalCollector())
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("halted counter reached transport: %+v", entries)
	}
	code, body = admin.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{
		"enabled": false, "reason": "negative scenario halt cleared",
	})
	if code != http.StatusOK {
		t.Fatalf("clear halt status=%d body=%s", code, body)
	}
	if code, _ := proposeCounter(convRevoked.ID, haltApproval, haltQuote, 87_000_000); code == http.StatusCreated {
		t.Fatal("halted approval authorized counter after halt cleared")
	}
	if code, _ := buyer.do(t, http.MethodPost, "/api/v1/action-approvals/"+haltApproval.ID.String()+"/approve",
		map[string]string{"digest": haltApproval.ActionDigest}); code == http.StatusOK {
		t.Fatal("halted approval approved after halt cleared")
	}
	if code, _ := buyer.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "counter", "conversation_id": convRevoked.ID, "quote_id": haltQuote.ID,
		"price_amount": 86_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatal("stale countered quote authorized a fresh counter approval")
	}
	dispatchNoPanic(normalCollector())
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("post-halt dispatch reached transport: %+v", entries)
	}

	// 3. An accepted transport request whose response is lost becomes visible
	// uncertainty and no later dispatch repeats the external effect.
	convUncertain := openConversation(offers[1].ID, 7312)
	uncertainQuote := recordQuote(convUncertain.ID, 7312, 94_000_000)
	uncertainApproval := createCounterApproval(convUncertain.ID, uncertainQuote.ID, 86_000_000)
	uncertainApproval = p1dApproveAction(t, buyer, uncertainApproval)
	code, body = proposeCounter(convUncertain.ID, uncertainApproval, uncertainQuote, 86_000_000)
	if code != http.StatusCreated {
		t.Fatalf("queued counter before uncertain delivery status=%d body=%s", code, body)
	}
	uncertainOutbound := queuedOutbound(convUncertain.ID)
	uncertainCollector := newP1CAuditedCollector(t, db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultAcceptedLostResponse,
	})
	dispatchNoPanic(uncertainCollector)
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_lost") != 1 || countLedgerState(entries, "response_returned") != 0 {
		t.Fatalf("uncertain delivery ledger: %+v", entries)
	}
	var uncertainReason, convState string
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,'') FROM outbound_messages WHERE id=$1`,
		uncertainOutbound).Scan(&outStatus, &uncertainReason); err != nil || outStatus != "uncertain" || uncertainReason == "" {
		t.Fatalf("uncertain outbound status=%q reason=%q err=%v", outStatus, uncertainReason, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, convUncertain.ID).Scan(&convState); err != nil || convState != string(domain.ConvStatePaused) {
		t.Fatalf("uncertain conversation state=%q err=%v", convState, err)
	}
	for i := 0; i < 2; i++ {
		dispatchNoPanic(normalCollector())
	}
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("uncertain delivery was repeated: %+v", entries)
	}

	// 4. Source authorization revocation cancels queued negotiation work and
	// invalidates its conversations without producing a new effect.
	convDisabled := openConversation(offers[2].ID, 7313)
	disabledQuote := recordQuote(convDisabled.ID, 7313, 93_000_000)
	disabledApproval := createCounterApproval(convDisabled.ID, disabledQuote.ID, 85_000_000)
	disabledApproval = p1dApproveAction(t, buyer, disabledApproval)
	code, body = proposeCounter(convDisabled.ID, disabledApproval, disabledQuote, 85_000_000)
	if code != http.StatusCreated {
		t.Fatalf("queued counter before source revocation status=%d body=%s", code, body)
	}
	disabledOutbound := queuedOutbound(convDisabled.ID)
	code, body = admin.do(t, http.MethodPut, "/api/v1/sources/"+source.ID.String()+"/status", map[string]any{
		"ingestion_status": "unauthorized", "is_active": false,
	})
	if code != http.StatusOK {
		t.Fatalf("revoke source authorization status=%d body=%s", code, body)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`,
		disabledOutbound).Scan(&outStatus, &cancelReason); err != nil || outStatus != "cancelled" || cancelReason != "source_disabled" {
		t.Fatalf("revoked source outbound status=%q reason=%q err=%v", outStatus, cancelReason, err)
	}
	var invalidatedAt *time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT invalidated_at FROM conversations WHERE id=$1`,
		convDisabled.ID).Scan(&invalidatedAt); err != nil || invalidatedAt == nil {
		t.Fatalf("revoked source conversation invalidated_at=%v err=%v", invalidatedAt, err)
	}
	var invalidatedDraftKey string
	if err := db.Pool.QueryRow(ctx, `SELECT COALESCE(draft_key,'') FROM conversations WHERE id=$1`,
		convDisabled.ID).Scan(&invalidatedDraftKey); err != nil || invalidatedDraftKey != "" {
		t.Fatalf("revoked source retained live draft_key=%q err=%v", invalidatedDraftKey, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT revoked_at FROM action_approvals WHERE id=$1`,
		disabledApproval.ID).Scan(&revokedAt); err != nil || revokedAt == nil {
		t.Fatalf("revoked source approval revoked_at=%v err=%v", revokedAt, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages
		WHERE conversation_id=$1 AND status IN ('queued','failed','sending')`, convDisabled.ID).Scan(&activeOutbound); err != nil || activeOutbound != 0 {
		t.Fatalf("revoked source active outbound=%d err=%v", activeOutbound, err)
	}
	dispatchNoPanic(normalCollector())
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("revoked source dispatch produced a new effect: %+v", entries)
	}
	for _, entry := range entries {
		if entry.ActionID == disabledOutbound.String() {
			t.Fatalf("disabled source outbound reached transport: %+v", entry)
		}
	}
	if code, _ := buyer.do(t, http.MethodPost, "/api/v1/requirements/"+req.ID.String()+
		"/offers/"+offers[2].ID.String()+"/availability", nil); code == http.StatusCreated {
		t.Fatal("availability request succeeded after source authorization revocation")
	}
	if code, _ := admin.do(t, http.MethodPost, "/api/v1/conversations/"+convDisabled.ID.String()+"/quotes", map[string]any{
		"owner_id": owner, "seller_id": 7313, "price_amount": 93_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	}); code == http.StatusCreated {
		t.Fatal("seller quote accepted after source authorization revocation")
	}
}
