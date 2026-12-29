//go:build audit

package audit_test

import (
	"context"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func p1dApproveAction(t *testing.T, b *p1cHTTPBrowser, approval domain.ActionApproval) domain.ActionApproval {
	t.Helper()
	code, body := b.do(t, http.MethodPost, "/api/v1/action-approvals/"+approval.ID.String()+"/approve",
		map[string]string{"digest": approval.ActionDigest})
	if code != http.StatusOK {
		t.Fatalf("approve action status=%d body=%s", code, body)
	}
	var approved domain.ActionApproval
	decodeP1CData(t, body, &approved)
	return approved
}

func p1dCreateActionApproval(t *testing.T, b *p1cHTTPBrowser, payload map[string]any) domain.ActionApproval {
	t.Helper()
	code, body := b.do(t, http.MethodPost, "/api/v1/action-approvals", payload)
	if code != http.StatusCreated {
		t.Fatalf("create action approval status=%d body=%s", code, body)
	}
	var approval domain.ActionApproval
	decodeP1CData(t, body, &approval)
	return approval
}

func p1dRecordSellerQuote(t *testing.T, admin *p1cHTTPBrowser, convID uuid.UUID, payload map[string]any) domain.SellerQuote {
	t.Helper()
	code, body := admin.do(t, http.MethodPost, "/api/v1/conversations/"+convID.String()+"/quotes", payload)
	if code != http.StatusCreated {
		t.Fatalf("record seller quote status=%d body=%s", code, body)
	}
	var quote domain.SellerQuote
	decodeP1CData(t, body, &quote)
	return quote
}

func p1dPostOutcome(t *testing.T, b *p1cHTTPBrowser, convID, approvalID uuid.UUID, outcome, notes string) (int, []byte) {
	t.Helper()
	return b.do(t, http.MethodPost, "/api/v1/conversations/"+convID.String()+"/outcome", map[string]any{
		"approval_id": approvalID, "outcome": outcome, "notes": notes,
	})
}

// B22: the production negotiation routes bind counters to exact approved
// versions, enforce cap/round/expiry/live fences, dispatch only the approved
// nonbinding message, and record one owner-reported outcome per negotiation.
func TestP1DProductionNegotiationCounterDeliveryDeclineAndOutcome(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1dadmin4", "P1dAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1dadmin4", "P1dAdminPass123!")
	ownerA := createP1CUser(t, admin, "buyer", "p1d_neg_a", "P1dBuyerPass123!")
	ownerB := createP1CUser(t, admin, "buyer", "p1d_neg_b", "P1dBuyerPass123!")
	buyerA := newP1CBrowser(t, base)
	buyerA.login(t, "p1d_neg_a", "P1dBuyerPass123!")
	buyerB := newP1CBrowser(t, base)
	buyerB.login(t, "p1d_neg_b", "P1dBuyerPass123!")
	phone := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, ownerA, -1007301, "p1d negotiation source")
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, source.ID, ownerB); err != nil {
		t.Fatal(err)
	}
	permRepo := postgres.NewSourcePermissionRepo(db)
	for _, owner := range []uuid.UUID{ownerA, ownerB} {
		if err := permRepo.Grant(ctx, source.ID, "contact", 30, "p1d synthetic contact consent", owner, time.Now().Add(30*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	offers := []*domain.Offer{
		listing(t, db, phone, source.ID, "p1d-neg-a", 7111, price(95), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-neg-b", 7112, price(90), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-neg-c", 7113, price(92), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
	}
	reqA, _ := confirmedRequirement(t, db, ownerA, "خرید ۲ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", []domain.Product{*phone})
	reqB, _ := confirmedRequirement(t, db, ownerB, "خرید ۲ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", []domain.Product{*phone})

	ledger := filepath.Join(t.TempDir(), "p1d-negotiation-ledger.jsonl")
	collector := newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	open := func(b *p1cHTTPBrowser, reqID, offerID uuid.UUID, seller int64, message string) domain.Conversation {
		t.Helper()
		code, body := b.do(t, http.MethodPost, "/api/v1/requirements/"+reqID.String()+"/offers/"+offerID.String()+"/availability", nil)
		if code != http.StatusCreated {
			t.Fatalf("availability draft status=%d body=%s", code, body)
		}
		var payload struct {
			Conversation domain.Conversation `json:"conversation"`
		}
		decodeP1CData(t, body, &payload)
		if payload.Conversation.SellerID != seller {
			t.Fatalf("availability conversation seller=%d want %d", payload.Conversation.SellerID, seller)
		}
		code, body = b.do(t, http.MethodPost, "/api/v1/conversations/"+payload.Conversation.ID.String()+"/approve",
			map[string]string{"message": message})
		if code != http.StatusOK {
			t.Fatalf("contact approval status=%d body=%s", code, body)
		}
		return payload.Conversation
	}
	dispatch := func(convID uuid.UUID) int64 {
		t.Helper()
		return p1dDispatchQueued(t, db, collector, convID)
	}

	// Buyer A: exact contact approval. The seller quote changes reviewed terms
	// and cancels the unsent greeting before the approved counter is queued.
	convA := open(buyerA, reqA.ID, offers[0].ID, 7111, "سلام، درباره آیفون ۱۵ پرو موجود هستید؟")

	// Only the administrator synthetic ingress records seller quotes.
	quotePayload := map[string]any{"owner_id": ownerA, "seller_id": 7111, "price_amount": 95,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/quotes", quotePayload); code != http.StatusForbidden {
		t.Fatalf("buyer recorded a seller quote status=%d", code)
	}
	quoteV1 := p1dRecordSellerQuote(t, admin, convA.ID, quotePayload)
	if quoteV1.Version != 1 || quoteV1.Round != 1 || quoteV1.Direction != "seller" || !quoteV1.Nonbinding ||
		quoteV1.Status != domain.QuoteStatusPending || quoteV1.ProductID == nil || *quoteV1.ProductID != phone.ID ||
		quoteV1.ListingRevision == nil || quoteV1.Unit == "" {
		t.Fatalf("initial seller quote=%+v", quoteV1)
	}
	if duplicate := p1dRecordSellerQuote(t, admin, convA.ID, quotePayload); duplicate.ID != quoteV1.ID || duplicate.Version != 1 {
		t.Fatalf("duplicate seller quote=%+v", duplicate)
	}
	if code, body := buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+convA.ID.String()+"/quotes", nil); code != http.StatusOK {
		t.Fatalf("cross-buyer quotes status=%d body=%s", code, body)
	} else {
		var cross []domain.SellerQuote
		decodeP1CData(t, body, &cross)
		if len(cross) != 0 {
			t.Fatalf("buyer B saw A quotes=%+v", cross)
		}
	}

	// An over-cap counter approval is refused at production request creation.
	if code, body := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": quoteV1.ID,
		"price_amount": 120, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatalf("over-cap counter approval created: %s", body)
	}
	var approvalCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM action_approvals
		WHERE conversation_id=$1 AND action_type='counter'`, convA.ID).Scan(&approvalCount); err != nil || approvalCount != 0 {
		t.Fatalf("over-cap rejection left %d approvals err=%v", approvalCount, err)
	}
	var approvalStatus string

	// A changed seller quote revokes a reviewed approval and rejects a stale
	// counter against either the old or revised terms.
	staleApproval := p1dApproveAction(t, buyerA, p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": quoteV1.ID,
		"price_amount": 89, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}))
	quoteV2 := p1dRecordSellerQuote(t, admin, convA.ID, map[string]any{
		"owner_id": ownerA, "seller_id": 7111, "price_amount": 94, "price_currency": "IRR_TOMAN",
		"price_basis": "unit", "quantity": 2,
	})
	if quoteV2.Version != 2 || quoteV2.Round != 1 || quoteV2.Direction != "seller" {
		t.Fatalf("revised seller quote=%+v", quoteV2)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, staleApproval.ID).Scan(&approvalStatus); err != nil || approvalStatus != domain.ApprovalStatusRevoked {
		t.Fatalf("changed quote left approval status=%q err=%v", approvalStatus, err)
	}
	for _, quoteID := range []uuid.UUID{quoteV1.ID, quoteV2.ID} {
		if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/counter", map[string]any{
			"approval_id": staleApproval.ID, "quote_id": quoteID, "price_amount": 89,
			"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
		}); code == http.StatusCreated {
			t.Fatalf("stale approval counter succeeded for quote %s", quoteID)
		}
	}

	// Valid counter: server-derived approval, exact approval, exact synthetic
	// delivery, version/round progression and one-use consumption.
	counterApproval := p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": quoteV2.ID,
		"price_amount": 88, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	})
	if counterApproval.BindingVersion != 1 || counterApproval.ActionDigest == "" {
		t.Fatalf("bound counter approval=%+v", counterApproval)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/action-approvals/"+counterApproval.ID.String()+"/approve",
		map[string]string{"digest": counterApproval.ActionDigest}); code != http.StatusNotFound {
		t.Fatalf("cross-buyer counter approval status=%d", code)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+counterApproval.ID.String()+"/approve",
		map[string]string{"digest": buyerworkflow.ContentDigest("tampered")}); code == http.StatusOK {
		t.Fatal("tampered digest approved counter")
	}
	counterApproval = p1dApproveAction(t, buyerA, counterApproval)
	code, body := buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/counter", map[string]any{
		"approval_id": counterApproval.ID, "quote_id": quoteV2.ID, "price_amount": 88,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	})
	if code != http.StatusCreated {
		t.Fatalf("counter status=%d body=%s", code, body)
	}
	var buyerQuote domain.SellerQuote
	decodeP1CData(t, body, &buyerQuote)
	if buyerQuote.Version != 3 || buyerQuote.Round != 1 || buyerQuote.Direction != "seller" {
		// The buyer counter version follows seller revisions but keeps round 2.
	}
	if buyerQuote.Version != 3 || buyerQuote.Round != 2 || buyerQuote.Direction != "buyer" ||
		!buyerQuote.Nonbinding || buyerQuote.Status != domain.QuoteStatusPending ||
		buyerQuote.PriceAmount != 88 || !buyerQuote.Exhausted {
		t.Fatalf("counter quote=%+v", buyerQuote)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, counterApproval.ID).Scan(&approvalStatus); err != nil || approvalStatus != domain.ApprovalStatusUsed {
		t.Fatalf("counter approval status=%q err=%v", approvalStatus, err)
	}
	var counterText string
	var counterOutbound uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT id,text FROM outbound_messages
		WHERE conversation_id=$1 AND status='queued' ORDER BY created_at DESC,id DESC LIMIT 1`, convA.ID).
		Scan(&counterOutbound, &counterText); err != nil {
		t.Fatalf("queued counter outbound: %v", err)
	}
	qtyTwo := 2
	if counterText != buyerworkflow.CounterMessage(88, "IRR_TOMAN", "unit", nil, &qtyTwo, 2) {
		t.Fatalf("counter message=%q", counterText)
	}
	dispatch(convA.ID)
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("counter accepted ledger=%+v", entries)
	}
	foundCounter, foundAccepted := false, false
	for _, entry := range entries {
		if entry.ActionID != counterOutbound.String() {
			continue
		}
		switch entry.State {
		case "request_started":
			foundCounter = true
			if entry.PeerID != 7111 || entry.Text != counterText {
				t.Fatalf("counter ledger request mismatch=%+v", entry)
			}
		case "accepted":
			foundAccepted = true
			if entry.PeerID != 7111 {
				t.Fatalf("counter accepted peer mismatch=%+v", entry)
			}
		}
	}
	if !foundAccepted {
		t.Fatalf("counter accepted action absent from ledger=%+v", entries)
	}
	if !foundCounter {
		t.Fatalf("counter action absent from ledger=%+v", entries)
	}
	// Reusing the consumed approval fails without a new round.
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/counter", map[string]any{
		"approval_id": counterApproval.ID, "quote_id": quoteV2.ID, "price_amount": 87,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	}); code == http.StatusCreated {
		t.Fatal("consumed counter approval was reused")
	}

	// A new seller revision reaches and exposes the round cap; no counter
	// approval can be created past the cap.
	quoteV4 := p1dRecordSellerQuote(t, admin, convA.ID, map[string]any{
		"owner_id": ownerA, "seller_id": 7111, "price_amount": 93, "price_currency": "IRR_TOMAN",
		"price_basis": "unit", "quantity": 2,
	})
	if quoteV4.Version != 4 || quoteV4.Round != 2 || quoteV4.Direction != "seller" || !quoteV4.Exhausted {
		t.Fatalf("round-capped seller quote=%+v", quoteV4)
	}
	if code, body := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": quoteV4.ID,
		"price_amount": 80, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatalf("counter approval created past round cap: %s", body)
	}
	// Payment/purchasing execution remains disabled: a bound commitment approval
	// creates no outbound or transport effect.
	beforeEffects := len(readSyntheticLedger(t, ledger))
	commitment := p1dApproveAction(t, buyerA, p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "purchase_commitment", "conversation_id": convA.ID,
		"content": "commit to purchase at any price", "expires_at": p1cFutureExpiry(),
	}))
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/counter", map[string]any{
		"approval_id": commitment.ID, "quote_id": quoteV4.ID, "price_amount": 80,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	}); code == http.StatusCreated {
		t.Fatal("purchase commitment approval authorized a counter")
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != beforeEffects || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("commitment execution reached transport=%+v", entries)
	}

	// Buyer B: concurrent counters consume at most one approval and create one
	// quote, then a synthetic seller decline cancels queued work and closes the
	// negotiation idempotently.
	convB := open(buyerB, reqB.ID, offers[1].ID, 7112, "سلام، درباره آیفون ۱۵ پرو موجود هستید؟")
	quoteB := p1dRecordSellerQuote(t, admin, convB.ID, map[string]any{
		"owner_id": ownerB, "seller_id": 7112, "price_amount": 90, "price_currency": "IRR_TOMAN",
		"price_basis": "unit", "quantity": 2,
	})
	approvalB1 := p1dApproveAction(t, buyerB, p1dCreateActionApproval(t, buyerB, map[string]any{
		"action_type": "counter", "conversation_id": convB.ID, "quote_id": quoteB.ID,
		"price_amount": 85, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}))
	approvalB2 := p1dApproveAction(t, buyerB, p1dCreateActionApproval(t, buyerB, map[string]any{
		"action_type": "counter", "conversation_id": convB.ID, "quote_id": quoteB.ID,
		"price_amount": 86, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}))
	quoteRepo := postgres.NewQuoteRepo(db)
	var wg sync.WaitGroup
	counterErrs := make(chan error, 2)
	for _, pair := range []struct {
		approval uuid.UUID
		amount   int64
	}{{approvalB1.ID, 85}, {approvalB2.ID, 86}} {
		wg.Add(1)
		go func(approvalID uuid.UUID, amount int64) {
			defer wg.Done()
			_, err := quoteRepo.ProposeCounter(ctx, ownerB, convB.ID, approvalID, quoteB.ID,
				amount, domain.CurrencyToman, "unit", nil, &qtyTwo)
			counterErrs <- err
		}(pair.approval, pair.amount)
	}
	wg.Wait()
	close(counterErrs)
	won := 0
	for err := range counterErrs {
		if err == nil {
			won++
		}
	}
	if won != 1 {
		t.Fatalf("concurrent counters succeeded=%d want 1", won)
	}
	var quotesB []domain.SellerQuote
	code, body = buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+convB.ID.String()+"/quotes", nil)
	if code != http.StatusOK {
		t.Fatalf("list B quotes status=%d body=%s", code, body)
	}
	decodeP1CData(t, body, &quotesB)
	if len(quotesB) != 2 || quotesB[1].Direction != "buyer" || quotesB[1].Round != 2 {
		t.Fatalf("concurrent B quotes=%+v", quotesB)
	}
	var queuedCounter uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages WHERE conversation_id=$1
		AND status='queued' ORDER BY created_at DESC,id DESC LIMIT 1`, convB.ID).Scan(&queuedCounter); err != nil {
		t.Fatalf("queued concurrent counter: %v", err)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+convB.ID.String()+"/quotes/decline",
		map[string]any{"owner_id": ownerB, "seller_id": 7112}); code != http.StatusForbidden {
		t.Fatalf("buyer used admin seller decline status=%d", code)
	}
	code, body = admin.do(t, http.MethodPost, "/api/v1/conversations/"+convB.ID.String()+"/quotes/decline",
		map[string]any{"owner_id": ownerB, "seller_id": 7112})
	if code != http.StatusOK {
		t.Fatalf("seller decline status=%d body=%s", code, body)
	}
	var declined domain.SellerQuote
	decodeP1CData(t, body, &declined)
	if declined.Status != domain.QuoteStatusDeclined {
		t.Fatalf("declined quote=%+v", declined)
	}
	var convState, cancelReason string
	if err := db.Pool.QueryRow(ctx, `SELECT c.state,m.cancel_reason FROM conversations c
		JOIN outbound_messages m ON m.conversation_id=c.id WHERE c.id=$1 AND m.id=$2`, convB.ID, queuedCounter).
		Scan(&convState, &cancelReason); err != nil || convState != string(domain.ConvStateDeclined) || cancelReason != "seller_declined" {
		t.Fatalf("decline state=%q reason=%q err=%v", convState, cancelReason, err)
	}
	var activeApprovals int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM action_approvals
		WHERE conversation_id=$1 AND revoked_at IS NULL AND status IN ('pending','approved')`, convB.ID).Scan(&activeApprovals); err != nil || activeApprovals != 0 {
		t.Fatalf("decline left %d live approvals err=%v", activeApprovals, err)
	}
	var declinedDraftKey string
	if err := db.Pool.QueryRow(ctx, `SELECT COALESCE(draft_key,'') FROM conversations WHERE id=$1`,
		convB.ID).Scan(&declinedDraftKey); err != nil || declinedDraftKey != "" {
		t.Fatalf("decline retained live draft_key=%q err=%v", declinedDraftKey, err)
	}
	if code, body := admin.do(t, http.MethodPost, "/api/v1/conversations/"+convB.ID.String()+"/quotes/decline",
		map[string]any{"owner_id": ownerB, "seller_id": 7112}); code != http.StatusOK {
		t.Fatalf("repeat seller decline status=%d body=%s", code, body)
	}

	// Expired quote blocks a counter approval, and owner B records abandonment.
	convC := open(buyerB, reqB.ID, offers[2].ID, 7113, "سلام، درباره آیفون ۱۵ پرو موجود هستید؟")
	if code, _ := admin.do(t, http.MethodPost, "/api/v1/conversations/"+convC.ID.String()+"/quotes", map[string]any{
		"owner_id": ownerB, "seller_id": 7113, "price_amount": 90, "price_currency": "IRR_TOMAN",
		"price_basis": "unit", "quantity": 2, "expires_at": time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
	}); code == http.StatusCreated {
		t.Fatal("expired seller quote was accepted")
	}
	quoteC := p1dRecordSellerQuote(t, admin, convC.ID, map[string]any{
		"owner_id": ownerB, "seller_id": 7113, "price_amount": 90, "price_currency": "IRR_TOMAN",
		"price_basis": "unit", "quantity": 2, "expires_at": p1cFutureExpiry(),
	})
	if _, err := db.Pool.Exec(ctx, `UPDATE seller_quotes SET expires_at=NOW()-INTERVAL '1 hour' WHERE id=$1`, quoteC.ID); err != nil {
		t.Fatal(err)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "counter", "conversation_id": convC.ID, "quote_id": quoteC.ID,
		"price_amount": 80, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatal("counter approval created for expired quote")
	}
	abandonApproval := p1dApproveAction(t, buyerB, p1dCreateActionApproval(t, buyerB, map[string]any{
		"action_type": "outcome", "conversation_id": convC.ID, "outcome": "abandoned",
		"notes": "owner abandoned this negotiation", "expires_at": p1cFutureExpiry(),
	}))
	code, body = p1dPostOutcome(t, buyerB, convC.ID, abandonApproval.ID, "abandoned", "owner abandoned this negotiation")
	if code != http.StatusOK {
		t.Fatalf("abandon outcome status=%d body=%s", code, body)
	}
	if code, _ := p1dPostOutcome(t, buyerB, convC.ID, abandonApproval.ID, "abandoned", "owner abandoned this negotiation"); code == http.StatusOK {
		t.Fatal("duplicate outcome accepted")
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "outcome", "conversation_id": convC.ID, "outcome": "declined",
		"notes": "change", "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatal("second outcome approval accepted on closed conversation")
	}

	// Buyer A records one purchase outcome after exact approval; a second
	// bought outcome for the same owner/product is impossible.
	buyApproval := p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "outcome", "conversation_id": convA.ID, "outcome": "bought",
		"notes": "synthetic owner-reported purchase", "expires_at": p1cFutureExpiry(),
	})
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/action-approvals/"+buyApproval.ID.String()+"/approve",
		map[string]string{"digest": buyApproval.ActionDigest}); code != http.StatusNotFound {
		t.Fatalf("cross-buyer outcome approval status=%d", code)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+buyApproval.ID.String()+"/approve",
		map[string]string{"digest": buyApproval.ActionDigest}); code != http.StatusOK {
		t.Fatalf("approve outcome status=%d", code)
	}
	if code, _ := p1dPostOutcome(t, buyerA, convA.ID, buyApproval.ID, "declined", "changed outcome"); code == http.StatusOK {
		t.Fatal("outcome bytes changed after approval")
	}
	code, body = p1dPostOutcome(t, buyerA, convA.ID, buyApproval.ID, "bought", "synthetic owner-reported purchase")
	if code != http.StatusOK {
		t.Fatalf("bought outcome status=%d body=%s", code, body)
	}
	var completedDraftKey string
	if err := db.Pool.QueryRow(ctx, `SELECT COALESCE(draft_key,'') FROM conversations WHERE id=$1`,
		convA.ID).Scan(&completedDraftKey); err != nil || completedDraftKey != "" {
		t.Fatalf("outcome retained live draft_key=%q err=%v", completedDraftKey, err)
	}
	if code, _ := p1dPostOutcome(t, buyerA, convA.ID, buyApproval.ID, "bought", "synthetic owner-reported purchase"); code == http.StatusOK {
		t.Fatal("duplicate purchase outcome accepted")
	}
	if code, body := buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+convA.ID.String()+"/outcome", nil); code != http.StatusOK {
		t.Fatalf("read outcome status=%d body=%s", code, body)
	} else {
		var outcome domain.ConversationOutcome
		decodeP1CData(t, body, &outcome)
		if outcome.Outcome != domain.OutcomeBought || outcome.Notes != "synthetic owner-reported purchase" {
			t.Fatalf("stored outcome=%+v", outcome)
		}
	}

	convD := open(buyerA, reqA.ID, offers[2].ID, 7113, "سلام، درباره آیفون ۱۵ پرو موجود هستید؟")
	secondBuyApproval := p1dApproveAction(t, buyerA, p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "outcome", "conversation_id": convD.ID, "outcome": "bought",
		"notes": "second purchase", "expires_at": p1cFutureExpiry(),
	}))
	if code, _ := p1dPostOutcome(t, buyerA, convD.ID, secondBuyApproval.ID, "bought", "second purchase"); code == http.StatusOK {
		t.Fatal("second bought outcome for same owner/product accepted")
	}
	declineApproval := p1dApproveAction(t, buyerA, p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "outcome", "conversation_id": convD.ID, "outcome": "declined",
		"notes": "chose another seller", "expires_at": p1cFutureExpiry(),
	}))
	if code, body := p1dPostOutcome(t, buyerA, convD.ID, declineApproval.ID, "declined", "chose another seller"); code != http.StatusOK {
		t.Fatalf("declined outcome status=%d body=%s", code, body)
	}
	var boughtCount, outcomeCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*),COUNT(*) FILTER (WHERE outcome='bought')
		FROM conversation_outcomes WHERE owner_id=$1`, ownerA).Scan(&outcomeCount, &boughtCount); err != nil ||
		outcomeCount != 2 || boughtCount != 1 {
		t.Fatalf("owner A outcomes=%d bought=%d err=%v", outcomeCount, boughtCount, err)
	}
}
