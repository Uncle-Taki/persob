//go:build audit

package audit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func (b *p1cHTTPBrowser) asyncStatus(method, path string, body any) <-chan int {
	done := make(chan int, 1)
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	csrf := b.csrf
	go func() {
		req, err := http.NewRequest(method, b.base+path, bytes.NewReader(raw))
		if err != nil {
			done <- 0
			return
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if csrf != "" {
			req.Header.Set("X-CSRF-Token", csrf)
		}
		resp, err := b.client.Do(req)
		if err != nil {
			done <- 0
			return
		}
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	return done
}

func waitP1CAdvisoryWaiter(t *testing.T, db *postgres.DB, key string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiters int
		err := db.Pool.QueryRow(context.Background(), `
			WITH boundary AS (SELECT hashtextextended($1, 0) AS key)
			SELECT count(*) FROM pg_locks, boundary
			WHERE locktype='advisory' AND NOT granted AND objsubid=1
			  AND classid::bigint=((boundary.key >> 32) & 4294967295)
			  AND objid::bigint=(boundary.key & 4294967295)`, key).Scan(&waiters)
		if err != nil {
			t.Fatal(err)
		}
		if waiters > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("request did not reach advisory barrier %q", key)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertP1CRequestPending(t *testing.T, label string, done <-chan int) {
	t.Helper()
	select {
	case status := <-done:
		t.Fatalf("%s completed before the barrier was released: status=%d", label, status)
	default:
	}
}

func bindP1CConversation(t *testing.T, db *postgres.DB, convID, requirementID uuid.UUID) {
	t.Helper()
	_, err := db.Pool.Exec(context.Background(), `UPDATE conversations c SET interest_id=(
		SELECT rv.activated_interest_id FROM owner_requirement_versions rv
		WHERE rv.requirement_id=$2 AND rv.status='confirmed'
		ORDER BY rv.confirmed_at DESC LIMIT 1
	), approval_telegram_account_id=7001 WHERE c.id=$1`, convID, requirementID)
	if err != nil {
		t.Fatal(err)
	}
}

func p1cOfferIDSet(t *testing.T, raw []byte) map[uuid.UUID]bool {
	t.Helper()
	var rows []struct {
		ID    uuid.UUID `json:"id"`
		Offer *struct {
			ID uuid.UUID `json:"id"`
		} `json:"offer"`
	}
	decodeP1CData(t, raw, &rows)
	out := map[uuid.UUID]bool{}
	for _, row := range rows {
		id := row.ID
		if row.Offer != nil {
			id = row.Offer.ID
		}
		out[id] = true
	}
	return out
}

func p1cConversationIDSet(t *testing.T, raw []byte) map[uuid.UUID]bool {
	t.Helper()
	var rows []struct {
		ID uuid.UUID `json:"id"`
	}
	decodeP1CData(t, raw, &rows)
	out := map[uuid.UUID]bool{}
	for _, row := range rows {
		out[row.ID] = true
	}
	return out
}

func p1cRequirementIDSet(t *testing.T, raw []byte) map[uuid.UUID]bool {
	t.Helper()
	var rows []struct {
		ID uuid.UUID `json:"id"`
	}
	decodeP1CData(t, raw, &rows)
	out := map[uuid.UUID]bool{}
	for _, row := range rows {
		out[row.ID] = true
	}
	return out
}

func p1cPrivilegedReadCount(t *testing.T, db *postgres.DB, actor uuid.UUID, path string) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM audit_logs
		WHERE action='privileged.read' AND actor_id=$1 AND payload->>'path'=$2`,
		actor.String(), path).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func p1cTotalPrivilegedReads(t *testing.T, db *postgres.DB) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM audit_logs WHERE action='privileged.read'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

type p1cAssignmentState struct {
	SourceID uuid.UUID   `json:"source_id"`
	BuyerIDs []uuid.UUID `json:"buyer_ids"`
	Version  int64       `json:"version"`
}

func p1cAssignments(t *testing.T, admin *p1cHTTPBrowser, sourceID uuid.UUID) p1cAssignmentState {
	t.Helper()
	code, body := admin.do(t, http.MethodGet, "/api/v1/sources/"+sourceID.String()+"/assignments", nil)
	if code != http.StatusOK {
		t.Fatalf("get assignments status=%d body=%s", code, body)
	}
	var state p1cAssignmentState
	decodeP1CData(t, body, &state)
	return state
}

func p1cHasID(ids []uuid.UUID, want uuid.UUID) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

// B24: every production read/mutation route applies the same live user,
// role, source, assignment and provenance predicates. A buyer cannot cross
// into another buyer's evidence, requirements, approvals or conversations;
// own requirements remain readable as archived input, while workspace
// administrators receive audited archive access. Removing a grant, pausing a
// source or revoking a source closes live authority and cancels/revokes any
// queued work or approvals, and re-granting never revives stale authority.
func TestP1CBuyerIsolationArchiveAndSourceRevocationHTTP(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	ctx := context.Background()

	// Baseline: owner A reads own conversation; owner B cannot.
	code, body := a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("owner conversation read status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer conversation read status=%d body=%s", code, body)
	}
	for _, action := range []string{"approve", "pause", "resume", "close"} {
		code, body = a.buyerB.do(t, http.MethodPost,
			"/api/v1/conversations/"+w.convA.ID.String()+"/"+action, map[string]string{"message": "cross-buyer"})
		if code != http.StatusNotFound {
			t.Fatalf("cross-buyer %s status=%d body=%s", action, code, body)
		}
	}

	// Second active source assigned only to buyer A; another buyer must not
	// discover it through list, detail or offer routes.
	const sellerTwo = int64(5303)
	sourceTwo := buyerSource(t, w.db, w.ownerA, -1005302, "P1-C buyer A only source")
	if err := postgres.NewSourcePermissionRepo(w.db).Grant(ctx, sourceTwo.ID, "contact", 30,
		"synthetic P1-C contact consent", w.ownerA, time.Now().Add(30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	offerTwo := listing(t, w.db, w.product, sourceTwo.ID, "p1c-a2-"+uuid.NewString(), sellerTwo,
		price(89_000_000), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	convTwo := buyerConversation(t, w.db, w.ownerA, offerTwo, sellerTwo, domain.ConvStateAwaitingApproval)
	bindP1CConversation(t, w.db, convTwo.ID, w.reqA.ID)

	// A legacy offer without a source binding has no sufficient provenance for
	// any buyer, even its former owner, while the administrator archive keeps
	// workspace visibility.
	legacy := listing(t, w.db, w.product, w.source.ID, "p1c-legacy-"+uuid.NewString(), 5399,
		price(97_000_000), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	if _, err := w.db.Pool.Exec(ctx, `UPDATE offers SET source_id=NULL WHERE id=$1`, legacy.ID); err != nil {
		t.Fatal(err)
	}
	legacyConv := buyerConversation(t, w.db, w.ownerA, legacy, 5399, domain.ConvStateAwaitingApproval)

	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/offers/"+legacy.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("legacy offer buyer read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+legacyConv.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("legacy conversation buyer read status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/offers/"+legacy.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("legacy offer other buyer read status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/offers/"+offerTwo.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("unassigned source offer read status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/sources/"+sourceTwo.ID.String(), nil)
	if code != http.StatusForbidden {
		t.Fatalf("unassigned source detail status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/offers/"+offerTwo.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("assigned source offer read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/sources/"+sourceTwo.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("assigned source detail status=%d body=%s", code, body)
	}

	// Conversation lists are owner-scoped and ignore caller-supplied owner
	// filters; hidden legacy conversations never appear.
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations?limit=100&owner_id="+w.ownerB.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("buyer A conversations status=%d body=%s", code, body)
	}
	convIDsA := p1cConversationIDSet(t, body)
	if !convIDsA[w.convA.ID] || !convIDsA[convTwo.ID] || convIDsA[w.convB.ID] || convIDsA[legacyConv.ID] {
		t.Fatalf("buyer A conversation list leaked or omitted rows: %v", convIDsA)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/conversations?limit=100&owner_id="+w.ownerA.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B conversations status=%d body=%s", code, body)
	}
	convIDsB := p1cConversationIDSet(t, body)
	if !convIDsB[w.convB.ID] || convIDsB[w.convA.ID] || convIDsB[convTwo.ID] || convIDsB[legacyConv.ID] {
		t.Fatalf("buyer B conversation list leaked or omitted rows: %v", convIDsB)
	}

	// Private seller evidence: A creates a claim on A's conversation. B cannot
	// list it, create in A's conversation, or review it. A cannot touch B's.
	claimPayload := map[string]any{
		"offer_id": w.offerA.ID, "seller_id": w.sellerA, "field": "availability",
		"value_text": "موجود", "provenance": "seller_message",
		"source_message_id":   w.offerA.SourceMessageID,
		"evidence_message_id": "p1c-ev-" + uuid.NewString(),
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/claims", claimPayload)
	if code != http.StatusCreated {
		t.Fatalf("owner create claim status=%d body=%s", code, body)
	}
	var claim domain.SellerClaim
	decodeP1CData(t, body, &claim)
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("cross-buyer claims list status=%d body=%s", code, body)
	}
	var claimsB []domain.SellerClaim
	decodeP1CData(t, body, &claimsB)
	if len(claimsB) != 0 {
		t.Fatalf("buyer B read buyer A private claims: %+v", claimsB)
	}
	code, body = a.buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/claims", claimPayload)
	if code != http.StatusBadRequest {
		t.Fatalf("cross-buyer claim create status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convB.ID.String()+"/claims", map[string]any{
		"offer_id": w.offerB.ID, "seller_id": w.sellerB, "field": "availability",
		"value_text": "موجود", "provenance": "seller_message",
		"source_message_id": w.offerB.SourceMessageID, "evidence_message_id": "p1c-cross-" + uuid.NewString(),
	})
	if code != http.StatusBadRequest {
		t.Fatalf("buyer A created claim in buyer B conversation status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodPost, "/api/v1/claims/"+claim.ID.String()+"/review",
		map[string]any{"approve": true, "note": "cross review"})
	if code != http.StatusBadRequest {
		t.Fatalf("cross-buyer claim review status=%d body=%s", code, body)
	}
	var claimStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM seller_claims WHERE id=$1`, claim.ID).Scan(&claimStatus); err != nil {
		t.Fatal(err)
	}
	if claimStatus != domain.ClaimStatusPending {
		t.Fatalf("cross-buyer review mutated claim status=%q", claimStatus)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("owner claims list status=%d body=%s", code, body)
	}
	var claimsA []domain.SellerClaim
	decodeP1CData(t, body, &claimsA)
	if len(claimsA) != 1 || claimsA[0].ID != claim.ID {
		t.Fatalf("owner claims list mismatch: %+v", claimsA)
	}

	// Another buyer cannot read, mutate or consume A's requirements.
	var reqVersion int
	var reqDigest string
	if err := w.db.Pool.QueryRow(ctx, `SELECT version,digest FROM owner_requirement_versions
		WHERE requirement_id=$1 AND status='confirmed' ORDER BY confirmed_at DESC LIMIT 1`, w.reqB.ID).
		Scan(&reqVersion, &reqDigest); err != nil {
		t.Fatal(err)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/requirements/"+w.reqB.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer requirement read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+w.reqB.ID.String()+"/abandon", nil)
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer requirement abandon status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+w.reqB.ID.String()+"/confirm",
		map[string]any{"version": reqVersion, "digest": reqDigest})
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer requirement confirm status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/requirements/preview",
		map[string]any{"text": "خرید ۱ عدد آیفون ۱۵ پرو تا ۹۸۰۰۰۰۰۰ تومان تهران تا ۳ روز", "requirement_id": w.reqB.ID})
	if code != http.StatusNotFound {
		t.Fatalf("cross-buyer requirement preview mutation status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+w.reqB.ID.String()+"/shortlist", nil)
	if code < 400 {
		t.Fatalf("cross-buyer requirement shortlist status=%d body=%s", code, body)
	}
	var reqBStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM owner_requirements WHERE id=$1`, w.reqB.ID).Scan(&reqBStatus); err != nil {
		t.Fatal(err)
	}
	if reqBStatus != domain.RequirementStatusConfirmed {
		t.Fatalf("cross-buyer mutation changed requirement status=%q", reqBStatus)
	}
	var reqShortlists int
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM shortlist_runs WHERE requirement_id=$1`, w.reqB.ID).Scan(&reqShortlists); err != nil {
		t.Fatal(err)
	}
	if reqShortlists != 0 {
		t.Fatalf("cross-buyer shortlist persisted %d run(s)", reqShortlists)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/requirements?owner_id="+w.ownerA.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B requirements status=%d body=%s", code, body)
	}
	reqIDsB := p1cRequirementIDSet(t, body)
	if !reqIDsB[w.reqB.ID] || reqIDsB[w.reqA.ID] {
		t.Fatalf("buyer B requirement list leaked or omitted rows: %v", reqIDsB)
	}

	// Another buyer cannot read, approve, consume or revoke A's bound actions.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "availability", "conversation_id": w.convA.ID,
		"content": "آیا آیفون ۱۵ پرو موجود است؟", "expires_at": p1cFutureExpiry(),
	})
	if code != http.StatusCreated {
		t.Fatalf("create owner approval status=%d body=%s", code, body)
	}
	pendingA := p1cApproval(t, body)
	code, body = a.buyerB.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "availability", "conversation_id": w.convB.ID,
		"content": "آیا آیفون ۱۵ پرو موجود است؟", "expires_at": p1cFutureExpiry(),
	})
	if code != http.StatusCreated {
		t.Fatalf("create buyer B approval status=%d body=%s", code, body)
	}
	approvalB := p1cApproval(t, body)
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/action-approvals", nil)
	if code != http.StatusOK {
		t.Fatalf("buyer A approvals status=%d body=%s", code, body)
	}
	var approvalsA []domain.ActionApproval
	decodeP1CData(t, body, &approvalsA)
	if len(approvalsA) != 1 || approvalsA[0].ID != pendingA.ID {
		t.Fatalf("buyer A approvals list mismatch: %+v", approvalsA)
	}
	for _, path := range []string{
		"/api/v1/action-approvals/" + approvalB.ID.String() + "/approve",
		"/api/v1/action-approvals/" + approvalB.ID.String() + "/consume",
		"/api/v1/action-approvals/" + approvalB.ID.String() + "/revoke",
	} {
		code, body = a.buyerA.do(t, http.MethodPost, path, map[string]string{"digest": approvalB.ActionDigest})
		if code != http.StatusNotFound {
			t.Fatalf("cross-buyer approval mutation %s status=%d body=%s", path, code, body)
		}
	}
	var approvalBOwner uuid.UUID
	var approvalBStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT owner_id,status FROM action_approvals WHERE id=$1`, approvalB.ID).
		Scan(&approvalBOwner, &approvalBStatus); err != nil {
		t.Fatal(err)
	}
	if approvalBOwner != w.ownerB || approvalBStatus != domain.ApprovalStatusPending {
		t.Fatalf("cross-buyer approval mutation changed owner=%s status=%s", approvalBOwner, approvalBStatus)
	}

	// Buyer reads are live-grant enforced and are not written to the
	// privileged-read audit. Administrator archive reads are audited first.
	privBefore := p1cTotalPrivilegedReads(t, w.db)
	for _, path := range []string{"/api/v1/offers", "/api/v1/conversations", "/api/v1/sources", "/api/v1/requirements"} {
		code, body = a.buyerA.do(t, http.MethodGet, path, nil)
		if code != http.StatusOK {
			t.Fatalf("buyer A read %s status=%d body=%s", path, code, body)
		}
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/offers", nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B offers status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/users", nil)
	if code != http.StatusForbidden {
		t.Fatalf("buyer A users list status=%d body=%s", code, body)
	}
	if got := p1cTotalPrivilegedReads(t, w.db); got != privBefore {
		t.Fatalf("buyer reads created %d privileged.read rows", got-privBefore)
	}

	// Legacy archive reads require the administrator surface and audit record.
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/offers/"+legacy.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("admin legacy offer archive read status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/conversations/"+legacyConv.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("admin legacy conversation archive read status=%d body=%s", code, body)
	}
	if p1cPrivilegedReadCount(t, w.db, a.admin.userID, "/api/v1/offers/"+legacy.ID.String()) != 1 ||
		p1cPrivilegedReadCount(t, w.db, a.admin.userID, "/api/v1/conversations/"+legacyConv.ID.String()) != 1 {
		t.Fatal("administrator archive reads were not recorded as privileged.read audit rows")
	}

	// Queue a contact send and a pending approval on A's shared-source
	// conversation, then remove A's assignment through the real admin route.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve",
		map[string]string{"message": "سلام، درباره آیفون ۱۵ پرو موجود هست؟"})
	if code != http.StatusOK {
		t.Fatalf("owner contact approval before assignment removal status=%d body=%s", code, body)
	}
	var queuedOutbound uuid.UUID
	if err := w.db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 AND status='queued'`, w.convA.ID).Scan(&queuedOutbound); err != nil {
		t.Fatal(err)
	}

	assignments := p1cAssignments(t, a.admin, w.source.ID)
	if len(assignments.BuyerIDs) != 2 || !p1cHasID(assignments.BuyerIDs, w.ownerA) ||
		!p1cHasID(assignments.BuyerIDs, w.ownerB) {
		t.Fatalf("baseline assignments=%+v", assignments)
	}
	code, body = a.admin.do(t, http.MethodPut, "/api/v1/sources/"+w.source.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{w.ownerB}, "version": assignments.Version + 1})
	if code != http.StatusConflict {
		t.Fatalf("stale assignment version status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodPut, "/api/v1/sources/"+w.source.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{w.ownerB}, "version": assignments.Version})
	if code != http.StatusOK {
		t.Fatalf("remove buyer A assignment status=%d body=%s", code, body)
	}
	var afterRemoval p1cAssignmentState
	decodeP1CData(t, body, &afterRemoval)
	if len(afterRemoval.BuyerIDs) != 1 || afterRemoval.BuyerIDs[0] != w.ownerB ||
		afterRemoval.Version != assignments.Version+1 {
		t.Fatalf("assignments after removal=%+v", afterRemoval)
	}
	var approvalAfterRemoval, contactAfterRemoval, invalidatedReason, outboundStatus, cancelReason string
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, pendingA.ID).Scan(&approvalAfterRemoval); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals
		WHERE conversation_id=$1 AND action_type='contact' ORDER BY created_at DESC LIMIT 1`, w.convA.ID).
		Scan(&contactAfterRemoval); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT COALESCE(invalidated_reason,'') FROM conversations WHERE id=$1`, w.convA.ID).
		Scan(&invalidatedReason); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, queuedOutbound).
		Scan(&outboundStatus, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if approvalAfterRemoval != domain.ApprovalStatusRevoked || contactAfterRemoval != domain.ApprovalStatusRevoked ||
		invalidatedReason != "source_assignment_replaced" || outboundStatus != "cancelled" ||
		cancelReason != "source_assignment_changed" {
		t.Fatalf("assignment removal side effects approval=%s contact=%s invalidated=%s outbound=%s/%s",
			approvalAfterRemoval, contactAfterRemoval, invalidatedReason, outboundStatus, cancelReason)
	}

	// Live buyer reads close immediately; own requirement input remains
	// readable, and its shortlist abstains rather than leaking stale offers.
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/offers/"+w.offerA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("removed-assignment offer read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/sources/"+w.source.ID.String(), nil)
	if code != http.StatusForbidden {
		t.Fatalf("removed-assignment source read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("removed-assignment conversation read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("removed-assignment claims list status=%d body=%s", code, body)
	}
	var claimsAfterRemoval []domain.SellerClaim
	decodeP1CData(t, body, &claimsAfterRemoval)
	if len(claimsAfterRemoval) != 0 {
		t.Fatalf("removed-assignment claims still visible: %+v", claimsAfterRemoval)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/offers", nil)
	if code != http.StatusOK {
		t.Fatalf("removed-assignment offers list status=%d body=%s", code, body)
	}
	offerIDsAfterRemoval := p1cOfferIDSet(t, body)
	if offerIDsAfterRemoval[w.offerA.ID] || offerIDsAfterRemoval[w.offerB.ID] || !offerIDsAfterRemoval[offerTwo.ID] {
		t.Fatalf("offers after assignment removal mismatch: %v", offerIDsAfterRemoval)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/requirements/"+w.reqA.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("own requirement archive read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+w.reqA.ID.String()+"/shortlist", nil)
	if code != http.StatusOK {
		t.Fatalf("own requirement shortlist status=%d body=%s", code, body)
	}
	var shortlist domain.ShortlistRun
	decodeP1CData(t, body, &shortlist)
	if !shortlist.Abstained || len(shortlist.Items) != 0 {
		t.Fatalf("removed-assignment shortlist did not abstain: %+v", shortlist)
	}
	// The old approval cannot be approved or consumed after removal.
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+pendingA.ID.String()+"/approve",
		map[string]string{"digest": pendingA.ActionDigest})
	if code != http.StatusConflict {
		t.Fatalf("stale approval approve after removal status=%d body=%s", code, body)
	}
	// Unauthorized archive access: B cannot read A's conversation, requirement
	// or approval records through list query manipulation or direct IDs.
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("buyer B archive read of A conversation status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/requirements/"+w.reqA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("buyer B archive read of A requirement status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/action-approvals", nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B approvals status=%d body=%s", code, body)
	}
	var approvalsB []domain.ActionApproval
	decodeP1CData(t, body, &approvalsB)
	for _, ap := range approvalsB {
		if ap.ID == pendingA.ID {
			t.Fatal("buyer B approval list exposed buyer A approval")
		}
	}
	// Explicitly permitted audited archive access remains available to admin.
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/offers/"+w.offerA.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("admin archive offer read after removal status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("admin archive conversation read after removal status=%d body=%s", code, body)
	}

	// Re-granting A is live for rail reads again, but does not revive the
	// revoked approval or queued prompt from the earlier grant.
	code, body = a.admin.do(t, http.MethodPut, "/api/v1/sources/"+w.source.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{w.ownerA, w.ownerB}, "version": afterRemoval.Version})
	if code != http.StatusOK {
		t.Fatalf("regrant buyer A status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+pendingA.ID.String()+"/approve",
		map[string]string{"digest": pendingA.ActionDigest})
	if code != http.StatusConflict {
		t.Fatalf("stale approval revived after regrant status=%d body=%s", code, body)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, pendingA.ID).Scan(&approvalAfterRemoval); err != nil {
		t.Fatal(err)
	}
	if approvalAfterRemoval != domain.ApprovalStatusRevoked {
		t.Fatalf("approval status after regrant=%s", approvalAfterRemoval)
	}

	// Source pause through the real admin route closes live reads, revokes
	// approvals and cancels queued work on A's second source.
	bindP1CConversation(t, w.db, convTwo.ID, w.reqA.ID)
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "availability", "conversation_id": convTwo.ID,
		"content": "آیا برای منبع دوم موجود است؟", "expires_at": p1cFutureExpiry(),
	})
	if code != http.StatusCreated {
		t.Fatalf("create second-source approval status=%d body=%s", code, body)
	}
	secondApproval := p1cApproval(t, body)
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convTwo.ID.String()+"/approve",
		map[string]string{"message": "سلام، درباره آیفون ۱۵ پرو موجود هست؟"})
	if code != http.StatusOK {
		t.Fatalf("second-source contact approval status=%d body=%s", code, body)
	}
	var queuedTwo uuid.UUID
	if err := w.db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 AND status='queued'`, convTwo.ID).Scan(&queuedTwo); err != nil {
		t.Fatal(err)
	}
	code, body = a.admin.do(t, http.MethodPut, "/api/v1/sources/"+sourceTwo.ID.String()+"/status",
		map[string]any{"ingestion_status": "paused", "is_active": false})
	if code != http.StatusOK {
		t.Fatalf("pause second source status=%d body=%s", code, body)
	}
	var sourceTwoActive bool
	var sourceTwoIngestion, secondInvalidated, secondOutbound, secondCancel string
	var secondApprovalStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT is_active,ingestion_status FROM telegram_sources WHERE id=$1`, sourceTwo.ID).
		Scan(&sourceTwoActive, &sourceTwoIngestion); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, secondApproval.ID).
		Scan(&secondApprovalStatus); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT COALESCE(invalidated_reason,'') FROM conversations WHERE id=$1`, convTwo.ID).
		Scan(&secondInvalidated); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, queuedTwo).
		Scan(&secondOutbound, &secondCancel); err != nil {
		t.Fatal(err)
	}
	if sourceTwoActive || sourceTwoIngestion != string(domain.IngestionStatusPaused) ||
		secondApprovalStatus != domain.ApprovalStatusRevoked || secondInvalidated != "source_disabled" ||
		secondOutbound != "cancelled" || secondCancel != "source_disabled" {
		t.Fatalf("source pause side effects active=%v ingestion=%s approval=%s invalidated=%s outbound=%s/%s",
			sourceTwoActive, sourceTwoIngestion, secondApprovalStatus, secondInvalidated, secondOutbound, secondCancel)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/offers/"+offerTwo.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("paused-source offer read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/sources/"+sourceTwo.ID.String(), nil)
	if code != http.StatusForbidden {
		t.Fatalf("paused-source detail status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+convTwo.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("paused-source conversation read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+convTwo.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("paused-source claims list status=%d body=%s", code, body)
	}
	var secondClaims []domain.SellerClaim
	decodeP1CData(t, body, &secondClaims)
	if len(secondClaims) != 0 {
		t.Fatalf("paused-source claims visible: %+v", secondClaims)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+secondApproval.ID.String()+"/approve",
		map[string]string{"digest": secondApproval.ActionDigest})
	if code != http.StatusConflict {
		t.Fatalf("paused-source stale approval approve status=%d body=%s", code, body)
	}
	// Admin archive still sees the paused source/offer/conversation with audit.
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/offers/"+offerTwo.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("admin archive read of paused-source offer status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/conversations/"+convTwo.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("admin archive read of paused-source conversation status=%d body=%s", code, body)
	}
	if p1cPrivilegedReadCount(t, w.db, a.admin.userID, "/api/v1/offers/"+offerTwo.ID.String()) != 1 ||
		p1cPrivilegedReadCount(t, w.db, a.admin.userID, "/api/v1/conversations/"+convTwo.ID.String()) != 1 {
		t.Fatal("paused-source admin archive reads were not audited")
	}

	// Dispatch must not send anything after assignment removal/pause.
	ledger := t.TempDir() + "/access-ledger.jsonl"
	collector := newP1CAuditedCollector(t, w.db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("revoked assignments/sources produced synthetic effects: %+v", entries)
	}

	// Source revocation: mark unauthorized and remove from the workspace.
	code, body = a.admin.do(t, http.MethodPut, "/api/v1/sources/"+sourceTwo.ID.String()+"/status",
		map[string]any{"ingestion_status": "unauthorized", "is_active": false})
	if code != http.StatusOK {
		t.Fatalf("revoke source status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodDelete, "/api/v1/sources/"+sourceTwo.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("delete revoked source status=%d body=%s", code, body)
	}
	var deleted bool
	var remainingAssignments int
	if err := w.db.Pool.QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM telegram_sources WHERE id=$1`, sourceTwo.ID).Scan(&deleted); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM source_assignments WHERE source_id=$1`, sourceTwo.ID).Scan(&remainingAssignments); err != nil {
		t.Fatal(err)
	}
	if !deleted || remainingAssignments != 0 {
		t.Fatalf("source revocation deleted=%v assignments=%d", deleted, remainingAssignments)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/offers/"+offerTwo.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("revoked-source offer read status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/sources/"+sourceTwo.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("revoked-source admin detail status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/offers/"+offerTwo.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("revoked-source admin archive offer status=%d body=%s", code, body)
	}
}

// B24: an administrator source-assignment mutation takes the exclusive send
// boundary and updates approvals, conversations, outbound work and assignments
// in one transaction. Deterministic MVCC reads made while that transaction is
// paused before commit must see the complete prior authority; once it commits,
// subsequent reads see the closed authority. No partial/mixed state is visible.
func TestP1CAdminAssignmentMutationRacesBuyerReadsHTTP(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	ctx := context.Background()

	// A private claim, a pending approval and a queued prompt all belong to A's
	// shared-source conversation before the mutation.
	code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/claims", map[string]any{
		"offer_id": w.offerA.ID, "seller_id": w.sellerA, "field": "availability",
		"value_text": "موجود", "provenance": "seller_message",
		"source_message_id":   w.offerA.SourceMessageID,
		"evidence_message_id": "p1c-race-" + uuid.NewString(),
	})
	if code != http.StatusCreated {
		t.Fatalf("race fixture claim status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "availability", "conversation_id": w.convA.ID,
		"content": "آیا موجود است؟", "expires_at": p1cFutureExpiry(),
	})
	if code != http.StatusCreated {
		t.Fatalf("race fixture approval status=%d body=%s", code, body)
	}
	pending := p1cApproval(t, body)
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve",
		map[string]string{"message": "سلام، درباره آیفون ۱۵ پرو موجود هست؟"})
	if code != http.StatusOK {
		t.Fatalf("race fixture contact status=%d body=%s", code, body)
	}
	var queued uuid.UUID
	if err := w.db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 AND status='queued'`, w.convA.ID).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	assignments := p1cAssignments(t, a.admin, w.source.ID)

	// Test-only barrier trigger pauses the final source version bump inside the
	// real mutation transaction after it has already updated approvals,
	// conversations and outbound work, but before commit.
	const barrierKey = "persop:p1c-assignment-read-race"
	if _, err := w.db.Pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION p1c_pause_source_version_bump() RETURNS trigger AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(hashtextextended('`+barrierKey+`', 0));
			RETURN NEW;
		END $$ LANGUAGE plpgsql`); err != nil {
		t.Fatal(err)
	}
	if _, err := w.db.Pool.Exec(ctx, `
		CREATE TRIGGER p1c_pause_source_version_bump_trg
		BEFORE UPDATE OF assignment_version ON telegram_sources
		FOR EACH ROW EXECUTE FUNCTION p1c_pause_source_version_bump()`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = w.db.Pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS p1c_pause_source_version_bump_trg ON telegram_sources`)
		_, _ = w.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS p1c_pause_source_version_bump()`)
	})

	barrierTx, err := w.db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer barrierTx.Rollback(ctx)
	if _, err := barrierTx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, barrierKey); err != nil {
		t.Fatal(err)
	}
	putDone := a.admin.asyncStatus(http.MethodPut, "/api/v1/sources/"+w.source.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{w.ownerB}, "version": assignments.Version})
	waitP1CAdvisoryWaiter(t, w.db, barrierKey)
	assertP1CRequestPending(t, "assignment removal mutation", putDone)

	// While the mutation holds uncommitted revocations/cancellations, every
	// buyer read sees the committed pre-mutation authority consistently.
	for _, path := range []string{
		"/api/v1/offers/" + w.offerA.ID.String(),
		"/api/v1/sources/" + w.source.ID.String(),
		"/api/v1/conversations/" + w.convA.ID.String(),
		"/api/v1/conversations/" + w.convA.ID.String() + "/claims",
		"/api/v1/offers",
	} {
		code, body = a.buyerA.do(t, http.MethodGet, path, nil)
		if code != http.StatusOK {
			t.Fatalf("read %s during in-flight mutation status=%d body=%s", path, code, body)
		}
	}
	var assignmentCount int
	var outboundStatus, approvalStatus string
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM source_assignments WHERE source_id=$1 AND buyer_id=$2`,
		w.source.ID, w.ownerA).Scan(&assignmentCount); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, queued).Scan(&outboundStatus); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, pending.ID).Scan(&approvalStatus); err != nil {
		t.Fatal(err)
	}
	if assignmentCount != 1 || outboundStatus != "queued" || approvalStatus != domain.ApprovalStatusPending {
		t.Fatalf("read saw partial in-flight state assignment=%d outbound=%s approval=%s",
			assignmentCount, outboundStatus, approvalStatus)
	}

	if err := barrierTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case status := <-putDone:
		if status != http.StatusOK {
			t.Fatalf("assignment mutation status after barrier release=%d", status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("assignment mutation did not complete after barrier release")
	}

	// After commit, the same reads see the closed authority and durable effects.
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/offers/"+w.offerA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("post-mutation offer read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("post-mutation conversation read status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("post-mutation claims status=%d body=%s", code, body)
	}
	var claims []domain.SellerClaim
	decodeP1CData(t, body, &claims)
	if len(claims) != 0 {
		t.Fatalf("post-mutation claims still visible: %+v", claims)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, queued).Scan(&outboundStatus); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, pending.ID).Scan(&approvalStatus); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "cancelled" || approvalStatus != domain.ApprovalStatusRevoked {
		t.Fatalf("post-mutation effects outbound=%s approval=%s", outboundStatus, approvalStatus)
	}
}

// B24: authentication changes through the real identity routes revoke the old
// session and buyer/administrator authority. Deactivating a buyer also revokes
// bound approvals, invalidates conversations and cancels queued work. Role
// downgrade removes admin authority for both existing and new sessions. A
// buyer with no source/workspace membership cannot read workspace data.
func TestP1CIdentityChangesRevokeSessionsAndQueuedAuthorityHTTP(t *testing.T) {
	a := setupP1CActors(t)
	w := a.world
	ctx := context.Background()

	// Prepare queued prompt and pending approval owned by buyer A.
	code, body := a.buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "availability", "conversation_id": w.convA.ID,
		"content": "آیا موجود است؟", "expires_at": p1cFutureExpiry(),
	})
	if code != http.StatusCreated {
		t.Fatalf("deactivation fixture approval status=%d body=%s", code, body)
	}
	pending := p1cApproval(t, body)
	code, body = a.buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+w.convA.ID.String()+"/approve",
		map[string]string{"message": "سلام، درباره آیفون ۱۵ پرو موجود هست؟"})
	if code != http.StatusOK {
		t.Fatalf("deactivation fixture contact status=%d body=%s", code, body)
	}
	var queued uuid.UUID
	if err := w.db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 AND status='queued'`, w.convA.ID).Scan(&queued); err != nil {
		t.Fatal(err)
	}

	// Deactivated buyer: old session immediately unauthorized, queued work and
	// approvals revoked, conversation invalidated, disabled account cannot be
	// assigned or log in again.
	code, body = a.admin.do(t, http.MethodPatch, "/api/v1/users/"+w.ownerA.String(),
		map[string]any{"active": false})
	if code != http.StatusOK {
		t.Fatalf("deactivate buyer status=%d body=%s", code, body)
	}
	code, body = a.buyerA.do(t, http.MethodGet, "/api/v1/me", nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("deactivated buyer old session status=%d body=%s", code, body)
	}
	var active bool
	var approvalStatus, invalidated, outboundStatus, cancelReason string
	if err := w.db.Pool.QueryRow(ctx, `SELECT active FROM users WHERE id=$1`, w.ownerA).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, pending.ID).Scan(&approvalStatus); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT COALESCE(invalidated_reason,'') FROM conversations WHERE id=$1`, w.convA.ID).Scan(&invalidated); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, queued).
		Scan(&outboundStatus, &cancelReason); err != nil {
		t.Fatal(err)
	}
	var sessions int
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM user_sessions WHERE user_id=$1`, w.ownerA).Scan(&sessions); err != nil {
		t.Fatal(err)
	}
	if active || approvalStatus != domain.ApprovalStatusRevoked || invalidated != "buyer_authorization_changed" ||
		outboundStatus != "cancelled" || cancelReason != "buyer_authorization_changed" || sessions != 0 {
		t.Fatalf("buyer deactivation active=%v approval=%s invalidated=%s outbound=%s/%s sessions=%d",
			active, approvalStatus, invalidated, outboundStatus, cancelReason, sessions)
	}
	code, body = newP1CBrowser(t, a.base).do(t, http.MethodPost, "/api/v1/auth/login",
		map[string]string{"username": "p1cbuyera", "password": "P1cBuyerPass123!"})
	if code < 400 {
		t.Fatalf("deactivated buyer login status=%d body=%s", code, body)
	}
	assignments := p1cAssignments(t, a.admin, w.source.ID)
	code, body = a.admin.do(t, http.MethodPut, "/api/v1/sources/"+w.source.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{w.ownerA, w.ownerB}, "version": assignments.Version})
	if code != http.StatusBadRequest {
		t.Fatalf("assign deactivated buyer status=%d body=%s", code, body)
	}
	var stillAssigned int
	if err := w.db.Pool.QueryRow(ctx, `SELECT count(*) FROM source_assignments WHERE source_id=$1 AND buyer_id=$2`,
		w.source.ID, w.ownerA).Scan(&stillAssigned); err != nil {
		t.Fatal(err)
	}
	if stillAssigned != 1 {
		t.Fatalf("failed assignment update changed existing assignments: count=%d", stillAssigned)
	}
	// Another buyer cannot take over the deactivated buyer's private records.
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("deactivated buyer's conversation visible to buyer B status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/requirements/"+w.reqA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("deactivated buyer's requirement visible to buyer B status=%d body=%s", code, body)
	}
	code, body = a.buyerB.do(t, http.MethodGet, "/api/v1/action-approvals", nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B approval list status=%d body=%s", code, body)
	}
	var buyerBApprovals []domain.ActionApproval
	decodeP1CData(t, body, &buyerBApprovals)
	for _, ap := range buyerBApprovals {
		if ap.ID == pending.ID {
			t.Fatal("buyer B approval list exposed deactivated buyer's approval")
		}
	}
	// Administrator archive access is explicitly permitted and audited.
	code, body = a.admin.do(t, http.MethodGet, "/api/v1/conversations/"+w.convA.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("admin archive read after deactivation status=%d body=%s", code, body)
	}
	if p1cPrivilegedReadCount(t, w.db, a.admin.userID, "/api/v1/conversations/"+w.convA.ID.String()) != 1 {
		t.Fatal("admin archive read after deactivation was not audited")
	}
	// Dispatch must have nothing left to send.
	ledger := t.TempDir() + "/identity-ledger.jsonl"
	collector := newP1CAuditedCollector(t, w.db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("deactivated buyer produced synthetic effects: %+v", entries)
	}

	// Role downgrade: super_admin demotes a second administrator to buyer.
	// The old admin session is deleted and new login has no admin authority.
	adminTwoID := createP1CUser(t, a.admin, "admin", "p1cadmin2", "P1cAdmin2Pass123!")
	adminTwo := newP1CBrowser(t, a.base)
	adminTwo.login(t, "p1cadmin2", "P1cAdmin2Pass123!")
	code, body = adminTwo.do(t, http.MethodGet, "/api/v1/users", nil)
	if code != http.StatusOK {
		t.Fatalf("second admin list users status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodPatch, "/api/v1/users/"+adminTwoID.String(),
		map[string]any{"role": "buyer"})
	if code != http.StatusOK {
		t.Fatalf("role downgrade status=%d body=%s", code, body)
	}
	code, body = adminTwo.do(t, http.MethodGet, "/api/v1/users", nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("downgraded admin old session status=%d body=%s", code, body)
	}
	adminTwoNew := newP1CBrowser(t, a.base)
	adminTwoNew.login(t, "p1cadmin2", "P1cAdmin2Pass123!")
	code, body = adminTwoNew.do(t, http.MethodGet, "/api/v1/users", nil)
	if code != http.StatusForbidden {
		t.Fatalf("downgraded admin new session users status=%d body=%s", code, body)
	}
	var adminTwoRole string
	if err := w.db.Pool.QueryRow(ctx, `SELECT role FROM users WHERE id=$1`, adminTwoID).Scan(&adminTwoRole); err != nil {
		t.Fatal(err)
	}
	if adminTwoRole != string(domain.RoleBuyer) {
		t.Fatalf("downgraded role=%s", adminTwoRole)
	}

	// Removed workspace membership (this schema has one installation workspace
	// and source_assignments is the per-buyer membership relation): a buyer
	// with no source grant sees no sources, offers, requirements or other
	// buyers' records. Disabling that account also revokes its session.
	buyerCID := createP1CUser(t, a.admin, "buyer", "p1cbuyerc", "P1cBuyerCPass123!")
	buyerC := newP1CBrowser(t, a.base)
	buyerC.login(t, "p1cbuyerc", "P1cBuyerCPass123!")
	for _, path := range []string{"/api/v1/sources", "/api/v1/offers", "/api/v1/requirements", "/api/v1/conversations"} {
		code, body = buyerC.do(t, http.MethodGet, path, nil)
		if code != http.StatusOK {
			t.Fatalf("unassigned buyer read %s status=%d body=%s", path, code, body)
		}
		var rows []map[string]any
		decodeP1CData(t, body, &rows)
		if len(rows) != 0 {
			t.Fatalf("unassigned buyer saw %d row(s) at %s", len(rows), path)
		}
	}
	code, body = buyerC.do(t, http.MethodGet, "/api/v1/offers/"+w.offerA.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("unassigned buyer offer detail status=%d body=%s", code, body)
	}
	code, body = buyerC.do(t, http.MethodGet, "/api/v1/sources/"+w.source.ID.String(), nil)
	if code != http.StatusForbidden {
		t.Fatalf("unassigned buyer source detail status=%d body=%s", code, body)
	}
	code, body = buyerC.do(t, http.MethodGet, "/api/v1/conversations/"+w.convB.ID.String(), nil)
	if code != http.StatusNotFound {
		t.Fatalf("unassigned buyer conversation detail status=%d body=%s", code, body)
	}
	code, body = buyerC.do(t, http.MethodGet, "/api/v1/users", nil)
	if code != http.StatusForbidden {
		t.Fatalf("unassigned buyer users list status=%d body=%s", code, body)
	}
	code, body = a.admin.do(t, http.MethodPatch, "/api/v1/users/"+buyerCID.String(),
		map[string]any{"active": false})
	if code != http.StatusOK {
		t.Fatalf("disable buyer C status=%d body=%s", code, body)
	}
	code, body = buyerC.do(t, http.MethodGet, "/api/v1/me", nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("disabled buyer C old session status=%d body=%s", code, body)
	}
	code, body = newP1CBrowser(t, a.base).do(t, http.MethodPost, "/api/v1/auth/login",
		map[string]string{"username": "p1cbuyerc", "password": "P1cBuyerCPass123!"})
	if code < 400 {
		t.Fatalf("disabled buyer C login status=%d body=%s", code, body)
	}
}
