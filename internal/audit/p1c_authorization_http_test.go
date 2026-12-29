//go:build audit

package audit_test

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
)

type p1cActors struct {
	base   string
	admin  *p1cHTTPBrowser
	buyerA *p1cHTTPBrowser
	buyerB *p1cHTTPBrowser
	world  *p1cWorld
}

func setupP1CActors(t *testing.T) *p1cActors {
	t.Helper()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(context.Background(), uuid.New(), "p1cadmin", "P1cAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1cadmin", "P1cAdminPass123!")
	idA := createP1CUser(t, admin, "buyer", "p1cbuyera", "P1cBuyerPass123!")
	idB := createP1CUser(t, admin, "buyer", "p1cbuyerb", "P1cBuyerPass123!")
	world := seedP1CWorld(t, db, idA, idB)
	ba := newP1CBrowser(t, base)
	ba.login(t, "p1cbuyera", "P1cBuyerPass123!")
	bb := newP1CBrowser(t, base)
	bb.login(t, "p1cbuyerb", "P1cBuyerPass123!")
	return &p1cActors{base: base, admin: admin, buyerA: ba, buyerB: bb, world: world}
}

func p1cJSONMap(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var out map[string]any
	decodeP1CData(t, raw, &out)
	return out
}

func p1cApproval(t *testing.T, raw []byte) domain.ActionApproval {
	t.Helper()
	var a domain.ActionApproval
	decodeP1CData(t, raw, &a)
	return a
}

// B21: contact approval is owner-bound, exact-greeting, one-use and durable;
// another buyer and a change to the queued prompt bytes cannot produce a
// transport effect.
func TestP1CContactApprovalBindsExactOwnerAndBytesOverHTTP(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	greeting := "سلام، درباره آیفون ۱۵ پرو موجود هست؟"

	// Buyer B cannot approve buyer A's conversation or read it.
	code, body := a.buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve",
		map[string]string{"message": greeting})
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer approve status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer conversation read status=%d body=%s", code, body)
	}
	// Administrators retain their documented contact supervision path, but the
	// approval remains bound to the owning buyer and creates no negotiation,
	// disclosure or commitment authority.
	code, body = a.admin.do(t, http.MethodPost, "/api/v1/conversations/"+w.convB.ID.String()+"/approve",
		map[string]string{"message": greeting})
	if code != http.StatusOK {
		t.Fatalf("admin supervised contact approval status=%d body=%s", code, body)
	}
	var adminApprovalOwner, adminApprovedBy uuid.UUID
	var adminApprovalType, adminPurpose string
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT owner_id,approved_by,action_type,action_purpose
		FROM action_approvals WHERE conversation_id=$1`, w.convB.ID).
		Scan(&adminApprovalOwner, &adminApprovedBy, &adminApprovalType, &adminPurpose); err != nil {
		t.Fatal(err)
	}
	if adminApprovalOwner != w.ownerB || adminApprovedBy != a.admin.userID ||
		adminApprovalType != "contact" || adminPurpose == "" {
		t.Fatalf("admin contact approval binding owner=%s approvedBy=%s type=%s purpose=%s",
			adminApprovalOwner, adminApprovedBy, adminApprovalType, adminPurpose)
	}
	var convCount int
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM action_approvals
		WHERE owner_id=$1 AND action_type<>'contact'`, w.ownerB).Scan(&convCount); err != nil {
		t.Fatal(err)
	}
	if convCount != 0 {
		t.Fatalf("admin contact approval created implied approvals: %d", convCount)
	}

	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve",
		map[string]string{"message": greeting})
	if code != http.StatusOK {
		t.Fatalf("owner approve status=%d body=%s", code, body)
	}
	var approvalID uuid.UUID
	var ownerID, workspaceID uuid.UUID
	var digest, purpose, status, consumedType string
	var accountID, peerID int64
	var reqID *uuid.UUID
	var reqVersion *int
	var offerID *uuid.UUID
	var actionIdentity uuid.UUID
	var bindingVersion int
	var termsRaw []byte
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT id,owner_id,workspace_id,action_digest,action_purpose,
		status,consumed_entity_type,telegram_account_id,peer_id,requirement_id,requirement_version,offer_id,
		action_identity,binding_version,terms FROM action_approvals
		WHERE action_type='contact' AND conversation_id=$1 ORDER BY created_at DESC LIMIT 1`, w.convA.ID).
		Scan(&approvalID, &ownerID, &workspaceID, &digest, &purpose, &status, &consumedType, &accountID,
			&peerID, &reqID, &reqVersion, &offerID, &actionIdentity, &bindingVersion, &termsRaw); err != nil {
		t.Fatal(err)
	}
	if ownerID != w.ownerA || status != "used" || consumedType != "conversation" ||
		bindingVersion != 1 || accountID != 7001 || peerID != w.sellerA || actionIdentity != approvalID {
		t.Fatalf("unexpected contact approval binding owner=%s status=%s consumed=%s binding=%d account=%d peer=%d identity=%s",
			ownerID, status, consumedType, bindingVersion, accountID, peerID, actionIdentity)
	}
	if workspaceID != domain.WorkspaceID || offerID == nil || *offerID != w.offerA.ID || reqID == nil || reqVersion == nil || digest == "" {
		t.Fatalf("contact approval missing exact revision bindings workspace=%s offer=%v req=%v/%v digest=%q",
			workspaceID, offerID, reqID, reqVersion, digest)
	}
	var outboundID uuid.UUID
	var promptDigest, contentDigest string
	var approvalPK *uuid.UUID
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT id,approval_id,action_digest,content_digest,text
		FROM outbound_messages WHERE conversation_id=$1 AND status='queued'`, w.convA.ID).
		Scan(&outboundID, &approvalPK, &promptDigest, &contentDigest, new(string)); err != nil {
		t.Fatal(err)
	}
	if approvalPK == nil || *approvalPK != approvalID ||
		contentDigest != buyerworkflow.ContentDigest(greeting) ||
		promptDigest != buyerworkflow.PromptDigest(digest, outboundID, contentDigest) {
		t.Fatalf("outbound prompt binding mismatch approval=%v content=%s prompt=%s", approvalPK, contentDigest, promptDigest)
	}
	// Approving again must not recreate a second approval or outbound effect.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve",
		map[string]string{"message": greeting})
	if code != http.StatusBadRequest {
		t.Fatalf("repeat approve should fail, status=%d body=%s", code, body)
	}
	var outboundCount int
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM outbound_messages WHERE conversation_id=$1`, w.convA.ID).Scan(&outboundCount); err != nil {
		t.Fatal(err)
	}
	if outboundCount != 1 {
		t.Fatalf("repeat approval created %d outbound rows", outboundCount)
	}

	// A contact approval cannot be consumed generically or substituted for a
	// counteroffer, disclosure, outcome or purchasing commitment.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+approvalID.String()+"/consume",
		map[string]string{"digest": digest})
	if code != http.StatusConflict {
		t.Fatalf("generic consume moved contact approval status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/outcome", map[string]any{
		"approval_id": approvalID, "outcome": "declined", "notes": "contact should not record outcome",
	})
	if code < 400 {
		t.Fatalf("contact approval authorized an outcome status=%d body=%s", code, body)
	}
	var impliedEffects int
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT
		(SELECT count(*) FROM seller_quotes) + (SELECT count(*) FROM conversation_outcomes)`).Scan(&impliedEffects); err != nil {
		t.Fatal(err)
	}
	if impliedEffects != 0 {
		t.Fatalf("contact approval created implied negotiation/outcome effects: %d", impliedEffects)
	}
	// Altering the queued bytes after approval cannot pass the exact binding or
	// reach the durable synthetic transport ledger. The supervised convB prompt
	// is parked as cancelled fixture state so only convA is dispatchable.
	if _, err := w.db.Pool.Exec(context.Background(), `UPDATE outbound_messages SET status='cancelled',
		cancel_reason='fixture_supervised_parked',claimed_at=NULL WHERE conversation_id=$1 AND status='queued'`, w.convB.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := w.db.Pool.Exec(context.Background(), `UPDATE outbound_messages SET text=$2 WHERE id=$1`,
		outboundID, greeting+" (changed)"); err != nil {
		t.Fatal(err)
	}
	ledger := t.TempDir() + "/contact-altered-ledger.jsonl"
	collector := newP1CAuditedCollector(t, w.db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(context.Background()); err != nil {
		t.Fatal(err)
	}
	entries := readSyntheticLedger(t, ledger)
	if len(entries) != 0 {
		t.Fatalf("altered contact bytes produced synthetic ledger entries: %+v", entries)
	}
	var statusAfter, cancelReason string
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, outboundID).
		Scan(&statusAfter, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if statusAfter == "sent" || cancelReason != "claim_invalidated" {
		t.Fatalf("altered contact bytes status=%s reason=%s", statusAfter, cancelReason)
	}
	var extraApprovals int
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM action_approvals WHERE action_type='contact'`).Scan(&extraApprovals); err != nil {
		t.Fatal(err)
	}
	if extraApprovals != 2 {
		t.Fatalf("expected 2 contact approvals total (A and supervised B), got %d", extraApprovals)
	}
}

// B21: each sensitive action type has its own exact binding and cannot be
// substituted for another action, consumed generically, or escalated by an
// administrator or another buyer.
func TestP1CGranularApprovalsRejectWrongActorsAndAlteredBytes(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	expiry := p1cFutureExpiry()

	// Unknown client digest assertion is rejected without creating a row.
	code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "availability", "conversation_id": w.convA.ID,
		"content": "آیا موجود است؟", "expires_at": expiry, "action_digest": strings.Repeat("0", 64),
	})
	if code != http.StatusConflict {
		t.Fatalf("wrong client digest status=%d body=%s", code, body)
	}
	// Contact cannot be manufactured through the generic approval route.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "contact", "conversation_id": w.convA.ID, "content": "سلام", "expires_at": expiry,
	})
	if code != http.StatusConflict {
		t.Fatalf("generic contact approval status=%d body=%s", code, body)
	}

	create := func(actionType string, extra map[string]any) domain.ActionApproval {
		payload := map[string]any{"action_type": actionType, "conversation_id": w.convA.ID, "expires_at": expiry}
		for k, v := range extra {
			payload[k] = v
		}
		code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", payload)
		if code != http.StatusCreated {
			t.Fatalf("create %s status=%d body=%s", actionType, code, body)
		}
		return p1cApproval(t, body)
	}
	approve := func(b *p1cHTTPBrowser, id uuid.UUID, digest string) (int, []byte) {
		return b.do(t, http.MethodPost, "/api/v1/action-approvals/"+id.String()+"/approve", map[string]string{"digest": digest})
	}

	availability := create("availability", map[string]any{"content": "آیا آیفون ۱۵ پرو موجود است؟"})
	disclosure := create("disclosure", map[string]any{"content": "محرمانه: بودجه خرید ۹۸ میلیون تومان است"})
	commitment := create("purchase_commitment", map[string]any{"content": "خرید قطعی یک عدد آیفون ۱۵ پرو"})
	for _, tc := range []struct {
		name     string
		ap       domain.ActionApproval
		wantType string
		wantPurp string
	}{
		{"availability", availability, "availability", "availability_check"},
		{"disclosure", disclosure, "disclosure", "protected_disclosure"},
		{"purchase_commitment", commitment, "purchase_commitment", "purchasing_commitment"},
	} {
		if tc.ap.ActionType != tc.wantType || tc.ap.ActionPurpose != tc.wantPurp ||
			tc.ap.BindingVersion != 1 || tc.ap.WorkspaceID != domain.WorkspaceID ||
			tc.ap.TelegramAccountID != 7001 || tc.ap.PeerID != w.sellerA ||
			tc.ap.ActionIdentity == uuid.Nil || tc.ap.ActionDigest == "" ||
			tc.ap.OfferID == nil || *tc.ap.OfferID != w.offerA.ID ||
			tc.ap.ListingRevision == nil || tc.ap.RequirementID == nil || tc.ap.RequirementVersion == nil {
			t.Fatalf("%s binding incomplete: %+v", tc.name, tc.ap)
		}
		var dbOwner uuid.UUID
		if err := w.db.Pool.QueryRow(context.Background(), `SELECT owner_id FROM action_approvals WHERE id=$1`, tc.ap.ID).Scan(&dbOwner); err != nil {
			t.Fatal(err)
		}
		if dbOwner != w.ownerA {
			t.Fatalf("%s owner binding = %s, want %s", tc.name, dbOwner, w.ownerA)
		}
		if tc.ap.ActionDigest == availability.ActionDigest && tc.name != "availability" {
			t.Fatalf("%s reused availability digest", tc.name)
		}
	}
	if disclosure.ActionDigest == availability.ActionDigest || commitment.ActionDigest == disclosure.ActionDigest {
		t.Fatal("different action types/content produced identical digests")
	}

	// Wrong buyer cannot approve, revoke, consume or read another buyer's
	// approval list/entry.
	code, body = approve(a.buyerB, availability.ID, availability.ActionDigest)
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer approval status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/action-approvals", nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B list approvals status=%d body=%s", code, body)
	}
	var listB []domain.ActionApproval
	decodeP1CData(t, body, &listB)
	if len(listB) != 0 {
		t.Fatalf("buyer B saw another owner's approvals: %+v", listB)
	}
	// Administrator cannot approve a buyer-bound approval either.
	code, body = approve(a.admin, availability.ID, availability.ActionDigest)
	if code != http.StatusNotFound {
		t.Fatalf("admin approval escalation status=%d body=%s", code, body)
	}

	// Altered bytes for the same action digest are rejected and leave pending.
	alteredDigest, err := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
		ActionType: availability.ActionType, Purpose: availability.ActionPurpose,
		WorkspaceID: availability.WorkspaceID, OwnerID: w.ownerA,
		ConversationID: availability.ConversationID, TelegramAccountID: availability.TelegramAccountID,
		PeerID: availability.PeerID, RequirementID: availability.RequirementID,
		RequirementVersion: availability.RequirementVersion, OfferID: availability.OfferID,
		ListingRevision: availability.ListingRevision, ActionIdentity: availability.ActionIdentity,
		ExpiresAt: availability.ExpiresAt, Terms: availability.Terms, Content: "آیا موجود است؟ (تغییر یافته)",
	})
	if err != nil {
		t.Fatal(err)
	}
	code, body = approve(a.buyerA, availability.ID, alteredDigest)
	if code != http.StatusConflict {
		t.Fatalf("altered content approve status=%d body=%s", code, body)
	}
	// Wrong digest on the unbound request is rejected before any state change.
	code, body = approve(a.buyerA, availability.ID, strings.Repeat("f", 64))
	if code != http.StatusConflict {
		t.Fatalf("wrong digest approve status=%d body=%s", code, body)
	}
	// The schema supports a single fixed installation workspace; a digest
	// asserted for another workspace never matches, and a row whose workspace
	// binding is missing fails closed instead of being promoted.
	wrongWorkspace := create("availability", map[string]any{"content": "پرسش فضای کاری"})
	wrongWorkspaceDigest, err := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
		ActionType: wrongWorkspace.ActionType, Purpose: wrongWorkspace.ActionPurpose,
		WorkspaceID: uuid.New(), OwnerID: w.ownerA, ConversationID: wrongWorkspace.ConversationID,
		TelegramAccountID: wrongWorkspace.TelegramAccountID, PeerID: wrongWorkspace.PeerID,
		RequirementID: wrongWorkspace.RequirementID, RequirementVersion: wrongWorkspace.RequirementVersion,
		OfferID: wrongWorkspace.OfferID, ListingRevision: wrongWorkspace.ListingRevision,
		ActionIdentity: wrongWorkspace.ActionIdentity, ExpiresAt: wrongWorkspace.ExpiresAt,
		Terms: wrongWorkspace.Terms, Content: "پرسش فضای کاری",
	})
	if err != nil {
		t.Fatal(err)
	}
	if wrongWorkspaceDigest == wrongWorkspace.ActionDigest {
		t.Fatal("action digest did not bind workspace")
	}
	code, body = approve(a.buyerA, wrongWorkspace.ID, wrongWorkspaceDigest)
	if code != http.StatusConflict {
		t.Fatalf("wrong workspace digest approve status=%d body=%s", code, body)
	}
	if _, err := w.db.Pool.Exec(context.Background(), `UPDATE action_approvals SET workspace_id=NULL WHERE id=$1`, wrongWorkspace.ID); err != nil {
		t.Fatal(err)
	}
	code, body = approve(a.buyerA, wrongWorkspace.ID, wrongWorkspace.ActionDigest)
	if code != http.StatusConflict {
		t.Fatalf("missing workspace approve status=%d body=%s", code, body)
	}
	var wrongWorkspaceStatus string
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT status FROM action_approvals WHERE id=$1`, wrongWorkspace.ID).Scan(&wrongWorkspaceStatus); err != nil {
		t.Fatal(err)
	}
	if wrongWorkspaceStatus != "pending" {
		t.Fatalf("wrong workspace approval changed status to %s", wrongWorkspaceStatus)
	}
	wrongRecipient := create("disclosure", map[string]any{"content": "افشای گیرنده اشتباه"})
	if _, err := w.db.Pool.Exec(context.Background(), `UPDATE action_approvals SET peer_id=999999 WHERE id=$1`, wrongRecipient.ID); err != nil {
		t.Fatal(err)
	}
	code, body = approve(a.buyerA, wrongRecipient.ID, wrongRecipient.ActionDigest)
	if code != http.StatusConflict {
		t.Fatalf("changed recipient approve status=%d body=%s", code, body)
	}
	// The tampered rows must not be confused with the owner's valid list count.
	if _, err := w.db.Pool.Exec(context.Background(), `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE id IN ($1,$2)`, wrongWorkspace.ID, wrongRecipient.ID); err != nil {
		t.Fatal(err)
	}

	// Exact owner approval succeeds and is idempotent while not used.
	code, body = approve(a.buyerA, availability.ID, availability.ActionDigest)
	if code != http.StatusOK {
		t.Fatalf("exact approve status=%d body=%s", code, body)
	}
	code, body = approve(a.buyerA, availability.ID, availability.ActionDigest)
	if code != http.StatusOK {
		t.Fatalf("idempotent approve status=%d body=%s", code, body)
	}

	// Generic consume is rejected for every server-bound approval, preventing a
	// caller from consuming an availability/disclosure/commitment approval
	// without its exact action executor.
	for _, ap := range []domain.ActionApproval{availability, disclosure, commitment} {
		if ap.ID != availability.ID {
			code, body = approve(a.buyerA, ap.ID, ap.ActionDigest)
			if code != http.StatusOK {
				t.Fatalf("approve %s status=%d body=%s", ap.ActionType, code, body)
			}
		}
		code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+ap.ID.String()+"/consume",
			map[string]string{"digest": ap.ActionDigest})
		if code != http.StatusConflict {
			t.Fatalf("generic consume %s status=%d body=%s", ap.ActionType, code, body)
		}
	}
	// The availability approval must remain approved and cannot be substituted
	// for a counteroffer, contact approval or outcome record.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/counter", map[string]any{
		"approval_id": availability.ID, "quote_id": uuid.New(), "price_amount": 95_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit",
	})
	if code < 400 {
		t.Fatalf("availability approval authorized a counter: status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/outcome", map[string]any{
		"approval_id": disclosure.ID, "outcome": "declined", "notes": "not bought",
	})
	if code < 400 {
		t.Fatalf("disclosure approval authorized an outcome: status=%d body=%s", code, body)
	}
	var outboundRows, quoteRows, outcomeRows int
	if err := w.db.Pool.QueryRow(context.Background(), `SELECT
		(SELECT count(*) FROM outbound_messages),
		(SELECT count(*) FROM seller_quotes),
		(SELECT count(*) FROM conversation_outcomes)`).Scan(&outboundRows, &quoteRows, &outcomeRows); err != nil {
		t.Fatal(err)
	}
	if outboundRows != 0 || quoteRows != 0 || outcomeRows != 0 {
		t.Fatalf("granular approvals created effects outbound=%d quote=%d outcome=%d", outboundRows, quoteRows, outcomeRows)
	}
	// There is no payment or automatic purchasing execution route; delivering a
	// commitment approval cannot create a payment or order side effect.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/purchase", map[string]any{
		"approval_id": commitment.ID, "amount": 95_000_000,
	})
	if code != http.StatusNotFound && code != http.StatusMethodNotAllowed {
		t.Fatalf("unexpected purchasing execution route status=%d body=%s", code, body)
	}
	// Approval list exposes used/approved/expired/revoked status faithfully;
	// no bound approval may be left used in a way that permits replay.
	var listA []domain.ActionApproval
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/action-approvals", nil)
	if code != http.StatusOK {
		t.Fatalf("list approvals status=%d body=%s", code, body)
	}
	decodeP1CData(t, body, &listA)
	if len(listA) != 5 {
		t.Fatalf("expected 5 owner approval rows (including tampered revoked rows), got %d", len(listA))
	}
	approved, revoked := 0, 0
	for _, ap := range listA {
		switch ap.Status {
		case domain.ApprovalStatusApproved:
			approved++
		case domain.ApprovalStatusRevoked:
			revoked++
		default:
			t.Fatalf("approval %s unexpected status=%s", ap.ActionType, ap.Status)
		}
	}
	if approved != 3 || revoked != 2 {
		t.Fatalf("expected 3 approved and 2 revoked approvals, got approved=%d revoked=%d", approved, revoked)
	}
}

// B21: counter approvals bind exact quote terms/revision and are consumed
// atomically with exactly one nonbinding buyer quote, even under concurrent
// replay.
func TestP1CCounterApprovalExactBindingAndOneUse(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	ctx := context.Background()

	recordQuote := func(convID uuid.UUID, amount int64) domain.SellerQuote {
		code, body := a.admin.do(t, http.MethodPost, "/api/v1/conversations/"+convID.String()+"/quotes", map[string]any{
			"owner_id": w.ownerA, "seller_id": w.sellerA, "price_amount": amount,
			"price_currency": "IRR_TOMAN", "price_basis": "unit",
		})
		if code != http.StatusCreated {
			t.Fatalf("record seller quote status=%d body=%s", code, body)
		}
		var q domain.SellerQuote
		decodeP1CData(t, body, &q)
		// Recording a seller quote resets reviewed contact terms. Re-establish
		// the conversation account binding through the real owner contact route.
		code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convID.String()+"/approve", map[string]string{
			"message": "سلام، برای پیگیری قیمت: " + uuid.NewString(),
		})
		if code != http.StatusOK {
			t.Fatalf("bind contact after quote status=%d body=%s", code, body)
		}
		return q
	}
	createCounter := func(convID, quoteID uuid.UUID, amount int64) domain.ActionApproval {
		code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
			"action_type": "counter", "conversation_id": convID, "quote_id": quoteID,
			"price_amount": amount, "price_currency": "IRR_TOMAN", "price_basis": "unit",
			"expires_at": p1cFutureExpiry(),
		})
		if code != http.StatusCreated {
			t.Fatalf("create counter approval status=%d body=%s", code, body)
		}
		return p1cApproval(t, body)
	}
	approveCounter := func(ap domain.ActionApproval) {
		code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+ap.ID.String()+"/approve",
			map[string]string{"digest": ap.ActionDigest})
		if code != http.StatusOK {
			t.Fatalf("approve counter status=%d body=%s", code, body)
		}
	}
	doCounter := func(convID, approvalID, quoteID uuid.UUID, amount int64) (int, []byte) {
		return a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convID.String()+"/counter", map[string]any{
			"approval_id": approvalID, "quote_id": quoteID, "price_amount": amount,
			"price_currency": "IRR_TOMAN", "price_basis": "unit",
		})
	}
	newConversation := func() *domain.Conversation {
		off := listing(t, w.db, w.product, w.source.ID, "p1c-extra-"+uuid.NewString(), w.sellerA,
			price(90_000_000), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
		return buyerConversation(t, w.db, w.ownerA, off, w.sellerA, domain.ConvStateAwaitingApproval)
	}

	// A buyer must not author the seller quote.
	code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/quotes", map[string]any{
		"owner_id": w.ownerA, "seller_id": w.sellerA, "price_amount": 90_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit",
	})
	if code != http.StatusForbidden {
		t.Fatalf("buyer record quote status=%d body=%s", code, body)
	}
	quote := recordQuote(w.convA.ID, 90_000_000)
	// Wrong client digest assertion is rejected without creating a row.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "counter", "conversation_id": w.convA.ID, "quote_id": quote.ID,
		"price_amount": 95_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"expires_at": p1cFutureExpiry(), "action_digest": strings.Repeat("a", 64),
	})
	if code != http.StatusConflict {
		t.Fatalf("counter wrong client digest status=%d body=%s", code, body)
	}
	approval := createCounter(w.convA.ID, quote.ID, 95_000_000)
	if approval.ActionType != "counter" || approval.ActionPurpose != "nonbinding_counteroffer" ||
		approval.QuoteID == nil || *approval.QuoteID != quote.ID || approval.QuoteVersion != quote.Version ||
		approval.BindingVersion != 1 || approval.ActionDigest == "" ||
		approval.WorkspaceID != domain.WorkspaceID || approval.TelegramAccountID != 7001 || approval.PeerID != w.sellerA ||
		approval.ActionIdentity == uuid.Nil || approval.OfferID == nil || approval.RequirementID == nil {
		t.Fatalf("counter approval binding incomplete: %+v", approval)
	}
	// Wrong actor cannot approve or revoke.
	code, body = a.buyerB.do(t, http.MethodPost, "/api/v1/action-approvals/"+approval.ID.String()+"/approve",
		map[string]string{"digest": approval.ActionDigest})
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer counter approve status=%d body=%s", code, body)
	}
	// Approval is required: direct counter without approval is rejected.
	code, body = doCounter(w.convA.ID, uuid.Nil, quote.ID, 95_000_000)
	if code < 400 {
		t.Fatalf("counter without approval status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+approval.ID.String()+"/approve",
		map[string]string{"digest": strings.Repeat("b", 64)})
	if code != http.StatusConflict {
		t.Fatalf("counter altered approve status=%d body=%s", code, body)
	}
	approveCounter(approval)

	// Changed terms at execution time are rejected and don't consume approval.
	code, body = doCounter(w.convA.ID, approval.ID, quote.ID, 95_000_001)
	if code != http.StatusConflict {
		t.Fatalf("altered counter terms status=%d body=%s", code, body)
	}
	var afterAlterStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, approval.ID).Scan(&afterAlterStatus); err != nil {
		t.Fatal(err)
	}
	if afterAlterStatus != "approved" {
		t.Fatalf("altered counter consumed approval status=%s", afterAlterStatus)
	}
	// A changed listing revision also invalidates the approved binding.
	oldRevision := w.offerA.SourceRevisionAt
	if _, err := w.db.Pool.Exec(ctx, `UPDATE offers SET source_revision_at=source_revision_at+INTERVAL '1 second' WHERE id=$1`, w.offerA.ID); err != nil {
		t.Fatal(err)
	}
	code, body = doCounter(w.convA.ID, approval.ID, quote.ID, 95_000_000)
	if code != http.StatusConflict {
		t.Fatalf("stale listing counter status=%d body=%s", code, body)
	}
	if _, err := w.db.Pool.Exec(ctx, `UPDATE offers SET source_revision_at=$2 WHERE id=$1`, w.offerA.ID, oldRevision); err != nil {
		t.Fatal(err)
	}
	// Approval is still unused after rejected attempts, so exact execution succeeds
	// once and creates exactly one nonbinding buyer quote.
	code, body = doCounter(w.convA.ID, approval.ID, quote.ID, 95_000_000)
	if code != http.StatusCreated {
		t.Fatalf("exact counter status=%d body=%s", code, body)
	}
	var buyerQuote domain.SellerQuote
	decodeP1CData(t, body, &buyerQuote)
	if buyerQuote.Direction != "buyer" || !buyerQuote.Nonbinding ||
		buyerQuote.PriceAmount != 95_000_000 || buyerQuote.Version <= quote.Version {
		t.Fatalf("unexpected buyer counter quote: %+v", buyerQuote)
	}
	var usedStatus, consumedType string
	var consumedID *uuid.UUID
	if err := w.db.Pool.QueryRow(ctx, `SELECT status,consumed_entity_type,consumed_entity_id FROM action_approvals WHERE id=$1`, approval.ID).
		Scan(&usedStatus, &consumedType, &consumedID); err != nil {
		t.Fatal(err)
	}
	if usedStatus != "used" || consumedType != "seller_quote" || consumedID == nil || *consumedID != buyerQuote.ID {
		t.Fatalf("counter consumption not atomic status=%s type=%s id=%v", usedStatus, consumedType, consumedID)
	}
	// Replay after consumption cannot create another effect or re-approve.
	code, body = doCounter(w.convA.ID, approval.ID, quote.ID, 95_000_000)
	if code < 400 {
		t.Fatalf("replayed counter status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+approval.ID.String()+"/approve",
		map[string]string{"digest": approval.ActionDigest})
	if code < 400 {
		t.Fatalf("re-approved used counter status=%d body=%s", code, body)
	}

	// A changed seller quote revision revokes the pending/approved counter
	// approval and rejects the stale counter without creating a buyer quote.
	convQ := newConversation()
	q1 := recordQuote(convQ.ID, 90_000_000)
	stale := createCounter(convQ.ID, q1.ID, 94_000_000)
	approveCounter(stale)
	q2 := recordQuote(convQ.ID, 88_000_000)
	if q2.Version <= q1.Version {
		t.Fatalf("expected revised seller quote version, q1=%+v q2=%+v", q1, q2)
	}
	code, body = doCounter(convQ.ID, stale.ID, q1.ID, 94_000_000)
	if code < 400 {
		t.Fatalf("changed quote revision counter status=%d body=%s", code, body)
	}
	var staleStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, stale.ID).Scan(&staleStatus); err != nil {
		t.Fatal(err)
	}
	if staleStatus != "revoked" {
		t.Fatalf("changed quote left approval status=%s", staleStatus)
	}
	var convQBuyerQuotes int
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM seller_quotes WHERE conversation_id=$1 AND direction='buyer'`, convQ.ID).Scan(&convQBuyerQuotes); err != nil {
		t.Fatal(err)
	}
	if convQBuyerQuotes != 0 {
		t.Fatalf("stale quote counter created %d buyer quotes", convQBuyerQuotes)
	}

	// Concurrent exact replay on a fresh quote/approval produces exactly one
	// buyer quote and one 201 response.
	convC := newConversation()
	qC := recordQuote(convC.ID, 90_000_000)
	concurrent := createCounter(convC.ID, qC.ID, 94_000_000)
	approveCounter(concurrent)
	var wg sync.WaitGroup
	statuses := make([]int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			code, _ := doCounter(convC.ID, concurrent.ID, qC.ID, 94_000_000)
			statuses[idx] = code
		}(i)
	}
	wg.Wait()
	created := 0
	for _, s := range statuses {
		if s == http.StatusCreated {
			created++
		} else if s < 400 {
			t.Fatalf("unexpected concurrent status %d (statuses=%v)", s, statuses)
		}
	}
	if created != 1 {
		t.Fatalf("concurrent counter created %d quotes statuses=%v", created, statuses)
	}
	var buyerQuotes int
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM seller_quotes WHERE conversation_id=$1 AND direction='buyer'`, convC.ID).Scan(&buyerQuotes); err != nil {
		t.Fatal(err)
	}
	if buyerQuotes != 1 {
		t.Fatalf("expected 1 buyer quote after concurrent replay, got %d", buyerQuotes)
	}

	// Restart before and after consumption: a freshly constructed server and
	// identity middleware still enforce exact pending approval and used replay.
	convR := newConversation()
	qR := recordQuote(convR.ID, 90_000_000)
	apR := createCounter(convR.ID, qR.ID, 94_000_000)
	restartBase, _ := newP1CProductionServer(t, w.db)
	restarted := newP1CBrowser(t, restartBase)
	restarted.login(t, "p1cbuyera", "P1cBuyerPass123!")
	code, body = restarted.do(t, http.MethodPost, "/api/v1/action-approvals/"+apR.ID.String()+"/approve",
		map[string]string{"digest": apR.ActionDigest})
	if code != http.StatusOK {
		t.Fatalf("approve after restart status=%d body=%s", code, body)
	}
	code, body = restarted.do(t, http.MethodPost, "/api/v1/conversations/"+convR.ID.String()+"/counter", map[string]any{
		"approval_id": apR.ID, "quote_id": qR.ID, "price_amount": 94_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit",
	})
	if code != http.StatusCreated {
		t.Fatalf("counter after restart status=%d body=%s", code, body)
	}
	againBase, _ := newP1CProductionServer(t, w.db)
	again := newP1CBrowser(t, againBase)
	again.login(t, "p1cbuyera", "P1cBuyerPass123!")
	code, body = again.do(t, http.MethodPost, "/api/v1/conversations/"+convR.ID.String()+"/counter", map[string]any{
		"approval_id": apR.ID, "quote_id": qR.ID, "price_amount": 94_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit",
	})
	if code < 400 {
		t.Fatalf("counter replay after second restart status=%d body=%s", code, body)
	}
	var convRBuyerQuotes int
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM seller_quotes WHERE conversation_id=$1 AND direction='buyer'`, convR.ID).Scan(&convRBuyerQuotes); err != nil {
		t.Fatal(err)
	}
	if convRBuyerQuotes != 1 {
		t.Fatalf("restart replay created %d buyer quotes", convRBuyerQuotes)
	}
}

// B21: outcome recording is bound to the exact outcome/notes, owner and live
// revisions; expiry, revocation, changed requirement revision and emergency
// halt reject without creating an outcome or external effect.
func TestP1COutcomeApprovalExactBindingExpiryRevocationHalt(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	ctx := context.Background()
	createOutcomeApproval := func(conv *domain.Conversation, outcome, notes string) domain.ActionApproval {
		code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
			"action_type": "outcome", "conversation_id": conv.ID, "outcome": outcome,
			"notes": notes, "expires_at": p1cFutureExpiry(),
		})
		if code != http.StatusCreated {
			t.Fatalf("create outcome approval status=%d body=%s", code, body)
		}
		return p1cApproval(t, body)
	}
	approve := func(b *p1cHTTPBrowser, ap domain.ActionApproval) {
		code, body := b.do(t, http.MethodPost, "/api/v1/action-approvals/"+ap.ID.String()+"/approve",
			map[string]string{"digest": ap.ActionDigest})
		if code != http.StatusOK {
			t.Fatalf("approve outcome status=%d body=%s", code, body)
		}
	}
	outcomeRow := func() int {
		var n int
		if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM conversation_outcomes`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	attemptOutcome := func(ap domain.ActionApproval, outcome, notes string) (int, []byte) {
		return a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/outcome", map[string]any{
			"approval_id": ap.ID, "outcome": outcome, "notes": notes,
		})
	}

	// Without approval, outcome finalization is rejected.
	code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/outcome", map[string]any{
		"outcome": "bought", "notes": "no approval",
	})
	if code != http.StatusConflict {
		t.Fatalf("outcome without approval status=%d body=%s", code, body)
	}

	// Wrong actor cannot approve, and altered notes cannot be approved.
	ap := createOutcomeApproval(w.convA, "declined", "قیمت مناسب نبود")
	code, body = a.buyerB.do(t, http.MethodPost, "/api/v1/action-approvals/"+ap.ID.String()+"/approve",
		map[string]string{"digest": ap.ActionDigest})
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer outcome approve status=%d body=%s", code, body)
	}
	alteredDigest, err := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
		ActionType: ap.ActionType, Purpose: ap.ActionPurpose, WorkspaceID: ap.WorkspaceID, OwnerID: w.ownerA,
		ConversationID: ap.ConversationID, TelegramAccountID: ap.TelegramAccountID, PeerID: ap.PeerID,
		RequirementID: ap.RequirementID, RequirementVersion: ap.RequirementVersion, OfferID: ap.OfferID,
		ListingRevision: ap.ListingRevision, ActionIdentity: ap.ActionIdentity, ExpiresAt: ap.ExpiresAt,
		Terms: ap.Terms, Content: "declined\x00different notes",
	})
	if err != nil {
		t.Fatal(err)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+ap.ID.String()+"/approve",
		map[string]string{"digest": alteredDigest})
	if code != http.StatusConflict {
		t.Fatalf("altered outcome approve status=%d body=%s", code, body)
	}
	approve(a.buyerA, ap)
	// Altered execution outcome/notes rejected without consuming or writing.
	code, body = attemptOutcome(ap, "declined", "different notes")
	if code != http.StatusConflict {
		t.Fatalf("altered outcome execution status=%d body=%s", code, body)
	}
	code, body = attemptOutcome(ap, "bought", "قیمت مناسب نبود")
	if code != http.StatusConflict {
		t.Fatalf("altered outcome kind status=%d body=%s", code, body)
	}
	if outcomeRow() != 0 {
		t.Fatal("altered outcome created a row")
	}

	// Revoked approval is rejected and cannot be revived by re-approval.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+ap.ID.String()+"/revoke", nil)
	if code != http.StatusOK {
		t.Fatalf("revoke outcome status=%d body=%s", code, body)
	}
	code, body = attemptOutcome(ap, "declined", "قیمت مناسب نبود")
	if code < 400 {
		t.Fatalf("revoked outcome accepted status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+ap.ID.String()+"/approve",
		map[string]string{"digest": ap.ActionDigest})
	if code < 400 {
		t.Fatalf("revoked outcome re-approved status=%d body=%s", code, body)
	}
	if outcomeRow() != 0 {
		t.Fatal("revoked outcome created a row")
	}

	// Expired approval is rejected, and ListApprovals reports expired truthfully.
	expired := createOutcomeApproval(w.convA, "declined", "منقضی")
	approve(a.buyerA, expired)
	if _, err := w.db.Pool.Exec(ctx, `UPDATE action_approvals SET expires_at=NOW()-INTERVAL '1 minute' WHERE id=$1`, expired.ID); err != nil {
		t.Fatal(err)
	}
	code, body = attemptOutcome(expired, "declined", "منقضی")
	if code != http.StatusConflict {
		t.Fatalf("expired outcome status=%d body=%s", code, body)
	}
	var listed []domain.ActionApproval
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/action-approvals", nil)
	if code != http.StatusOK {
		t.Fatalf("list approvals status=%d body=%s", code, body)
	}
	decodeP1CData(t, body, &listed)
	seenExpired := false
	for _, item := range listed {
		if item.ID == expired.ID && item.Status == domain.ApprovalStatusExpired {
			seenExpired = true
		}
	}
	if !seenExpired {
		t.Fatalf("ListApprovals did not expose expired approval: %+v", listed)
	}

	// Requirement revision confirmation invalidates the old bound approval and
	// rejects execution against the stale revision.
	stale := createOutcomeApproval(w.convA, "declined", "نسخه قدیمی")
	approve(a.buyerA, stale)
	// Keep the conversation usable for the revised revision by moving seller
	// quote state aside; confirm a new requirement version through real routes.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/requirements/preview", map[string]any{
		"requirement_id": w.reqA.ID,
		"text":           "خرید ۳ عدد آیفون ۱۵ پرو تا ۹۷۰۰۰۰۰۰ تومان تهران تا ۳ روز",
	})
	if code != http.StatusOK {
		t.Fatalf("preview revised requirement status=%d body=%s", code, body)
	}
	var preview struct {
		Requirement domain.OwnerRequirement `json:"requirement"`
	}
	decodeP1CData(t, body, &preview)
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+w.reqA.ID.String()+"/confirm", map[string]any{
		"version": preview.Requirement.CurrentVersion, "digest": preview.Requirement.Current.Digest,
	})
	if code != http.StatusOK {
		t.Fatalf("confirm revised requirement status=%d body=%s", code, body)
	}
	code, body = attemptOutcome(stale, "declined", "نسخه قدیمی")
	if code < 400 {
		t.Fatalf("stale requirement outcome accepted status=%d body=%s", code, body)
	}
	if outcomeRow() != 0 {
		t.Fatal("stale requirement outcome created a row")
	}
	// Requirement confirmation clears the previous contact binding; re-establish
	// it through the production route before probing halt gates.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve", map[string]string{
		"message": "سلام، پرسش پس از ویرایش درخواست: " + uuid.NewString(),
	})
	if code != http.StatusOK {
		t.Fatalf("rebind contact after requirement revision status=%d body=%s", code, body)
	}

	// Emergency halt applies to final dispatch and approval consumption; a
	// restart preserves halt, and reactivation never revives stale approvals.
	fresh := createOutcomeApproval(w.convA, "declined", "پس از توقف")
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{
		"enabled": true, "reason": "P1-C emergency drill",
	})
	if code != http.StatusForbidden {
		t.Fatalf("buyer halt attempt status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{
		"enabled": true, "reason": "P1-C emergency drill",
	})
	if code != http.StatusOK {
		t.Fatalf("admin enable halt status=%d body=%s", code, body)
	}
	// GET halt is visible to any authenticated user and persisted.
	for _, b := range []*p1cHTTPBrowser{a.buyerA, a.buyerB, a.admin} {
		code, body = b.do(t, http.MethodGet, "/api/v1/controls/halt", nil)
		if code != http.StatusOK {
			t.Fatalf("halt status=%d body=%s", code, body)
		}
		var halt struct {
			Enabled bool `json:"enabled"`
		}
		decodeP1CData(t, body, &halt)
		if !halt.Enabled {
			t.Fatalf("halt not visible to authenticated actor: %s", body)
		}
	}
	var freshStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, fresh.ID).Scan(&freshStatus); err != nil {
		t.Fatal(err)
	}
	if freshStatus != "revoked" {
		t.Fatalf("halt did not revoke outstanding approval: status=%s", freshStatus)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+fresh.ID.String()+"/approve",
		map[string]string{"digest": fresh.ActionDigest})
	if code != http.StatusConflict {
		t.Fatalf("halted approve status=%d body=%s", code, body)
	}
	code, body = attemptOutcome(fresh, "declined", "پس از توقف")
	if code < 400 {
		t.Fatalf("halted outcome accepted status=%d body=%s", code, body)
	}
	// Contact approval also cannot start while halted, and dispatch has no effect.
	code, body = a.buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+w.convB.ID.String()+"/approve",
		map[string]string{"message": "سلام"})
	if code < 400 {
		t.Fatalf("halted contact approve accepted status=%d body=%s", code, body)
	}
	ledger := t.TempDir() + "/halt-ledger.jsonl"
	collector := newP1CAuditedCollector(t, w.db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("halted dispatch produced effects: %+v", entries)
	}
	// A restarted application and new dispatcher instance still observe the
	// persisted halt; disabling through the restarted authorized control path
	// clears the global stop but does not revive the revoked stale approval.
	restartBase, _ := newP1CProductionServer(t, w.db)
	restarted := newP1CBrowser(t, restartBase)
	restarted.login(t, "p1cadmin", "P1cAdminPass123!")
	code, body = restarted.do(t, http.MethodGet, "/api/v1/controls/halt", nil)
	if code != http.StatusOK {
		t.Fatalf("restarted halt GET status=%d body=%s", code, body)
	}
	var restartedHalt struct {
		Enabled bool `json:"enabled"`
	}
	decodeP1CData(t, body, &restartedHalt)
	if !restartedHalt.Enabled {
		t.Fatalf("halt did not persist across restart: %s", body)
	}
	code, body = restarted.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{
		"enabled": false, "reason": "drill complete",
	})
	if code != http.StatusOK {
		t.Fatalf("restarted admin disable halt status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+fresh.ID.String()+"/approve",
		map[string]string{"digest": fresh.ActionDigest})
	if code < 400 {
		t.Fatalf("stale approval revived after halt disable status=%d body=%s", code, body)
	}
	code, body = attemptOutcome(fresh, "declined", "پس از توقف")
	if code < 400 {
		t.Fatalf("stale approval executed after halt disable status=%d body=%s", code, body)
	}
	if outcomeRow() != 0 {
		t.Fatal("halt/revocation sequence created an outcome")
	}
	// Fresh explicit owner-bound approval after reactivation works exactly once.
	after := createOutcomeApproval(w.convA, "declined", "بازفعال‌سازی")
	approve(a.buyerA, after)
	code, body = attemptOutcome(after, "declined", "بازفعال‌سازی")
	if code != http.StatusOK {
		t.Fatalf("fresh outcome after halt disable status=%d body=%s", code, body)
	}
	if outcomeRow() != 1 {
		t.Fatal("fresh outcome was not recorded exactly once")
	}
	code, body = attemptOutcome(after, "declined", "بازفعال‌سازی")
	if code < 400 {
		t.Fatalf("replayed outcome status=%d body=%s", code, body)
	}
	// Approval consumption is durable and the outcome row binds the exact terms.
	var outcome, notes string
	if err := w.db.Pool.QueryRow(ctx, `SELECT outcome,notes FROM conversation_outcomes WHERE conversation_id=$1`, w.convA.ID).Scan(&outcome, &notes); err != nil {
		t.Fatal(err)
	}
	if outcome != "declined" || notes != "بازفعال‌سازی" {
		t.Fatalf("unexpected outcome row outcome=%s notes=%s", outcome, notes)
	}
	var auditCount int
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM audit_logs WHERE action IN ('action_approval.used','conversation.outcome','system.halt_enabled','system.halt_disabled')`).Scan(&auditCount); err != nil {
		t.Fatal(err)
	}
	if auditCount < 4 {
		t.Fatalf("expected approval/outcome/halt audit trail, got %d", auditCount)
	}
}

// B15: operator disposition applies only to an unresolved delivery. A cancelled
// prompt cannot be rewritten as sent or not_sent through the production route.
func TestP1CDeliveryDispositionRejectsCancelledPromptHTTP(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve",
		map[string]string{"message": "سلام، درباره آیفون ۱۵ پرو موجود هست؟"})
	if code != http.StatusOK {
		t.Fatalf("owner approve status=%d body=%s", code, body)
	}
	var outboundID uuid.UUID
	if err := w.db.Pool.QueryRow(context.Background(),
		`SELECT id FROM outbound_messages WHERE conversation_id=$1 AND status='queued'`, w.convA.ID).Scan(&outboundID); err != nil {
		t.Fatal(err)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/close", nil)
	if code != http.StatusOK {
		t.Fatalf("close conversation status=%d body=%s", code, body)
	}
	var status, cancelReason string
	if err := w.db.Pool.QueryRow(context.Background(),
		`SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, outboundID).Scan(&status, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if status != "cancelled" || cancelReason != "operator_cancelled" {
		t.Fatalf("cancelled prompt state status=%q reason=%q", status, cancelReason)
	}
	for _, disposition := range []string{"sent", "not_sent"} {
		code, body = a.admin.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/delivery",
			map[string]any{"outbound_id": outboundID, "disposition": disposition, "evidence": "cancelled fixture"})
		if code != http.StatusBadRequest {
			t.Fatalf("%s disposition after cancellation status=%d body=%s", disposition, code, body)
		}
	}
	if err := w.db.Pool.QueryRow(context.Background(),
		`SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, outboundID).Scan(&status, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if status != "cancelled" || cancelReason != "operator_cancelled" {
		t.Fatalf("disposition overwrote cancelled prompt status=%q reason=%q", status, cancelReason)
	}
	var audits int
	if err := w.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM audit_logs WHERE action='outbound.delivery_disposition'`).Scan(&audits); err != nil {
		t.Fatal(err)
	}
	if audits != 0 {
		t.Fatalf("rejected cancellation disposition wrote %d audit row(s)", audits)
	}
}
