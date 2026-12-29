//go:build audit

package audit_test

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"

	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func p1dInboundReply(messageID, replyTo, seller int64, text string) *tg.Message {
	return &tg.Message{ID: int(messageID), PeerID: &tg.PeerUser{UserID: seller},
		FromID: &tg.PeerUser{UserID: seller}, Message: text,
		ReplyTo: &tg.MessageReplyHeader{ReplyToMsgID: int(replyTo), ReplyToPeerID: &tg.PeerUser{UserID: seller}}}
}

func p1dDispatchQueued(t *testing.T, db *postgres.DB, collector interface{ DispatchOnceAudit(context.Context) error }, convID uuid.UUID) int64 {
	t.Helper()
	ctx := context.Background()
	var outboundID uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 AND status='queued' ORDER BY created_at,id LIMIT 1`, convID).Scan(&outboundID); err != nil {
		t.Fatalf("queued outbound: %v", err)
	}
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	var status string
	var messageID int64
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(telegram_message_id,0)
		FROM outbound_messages WHERE id=$1`, outboundID).Scan(&status, &messageID); err != nil {
		t.Fatal(err)
	}
	if status != "sent" || messageID <= 0 {
		t.Fatalf("dispatched outbound status=%q message_id=%d", status, messageID)
	}
	return messageID
}

// B20: availability questions use the production approval route and synthetic
// transport, correlated seller replies become buyer-scoped claims, conflicts
// invalidate prior verification, and stale or expired evidence cannot be
// approved or relied on.
func TestP1DProductionAvailabilityEvidenceConflictReviewAndStaleness(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1dadmin3", "P1dAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1dadmin3", "P1dAdminPass123!")
	ownerA := createP1CUser(t, admin, "buyer", "p1d_ev_a", "P1dBuyerPass123!")
	ownerB := createP1CUser(t, admin, "buyer", "p1d_ev_b", "P1dBuyerPass123!")
	buyerA := newP1CBrowser(t, base)
	buyerA.login(t, "p1d_ev_a", "P1dBuyerPass123!")
	buyerB := newP1CBrowser(t, base)
	buyerB.login(t, "p1d_ev_b", "P1dBuyerPass123!")
	phone := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, ownerA, -1007201, "p1d evidence source")
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, source.ID, ownerB); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewSourcePermissionRepo(db).Grant(ctx, source.ID, "contact", 30,
		"p1d synthetic contact consent", ownerA, time.Now().Add(30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	offers := []*domain.Offer{
		listing(t, db, phone, source.ID, "p1d-ev-a", 6111, price(80), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-ev-b", 6112, price(85), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
		listing(t, db, phone, source.ID, "p1d-ev-c", 6113, price(90), domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive),
	}
	reqA, _ := confirmedRequirement(t, db, ownerA, "خرید ۱ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", []domain.Product{*phone})
	reqB, _ := confirmedRequirement(t, db, ownerB, "خرید ۱ عدد آیفون ۱۵ پرو تا ۱۰۰ تومان تهران", []domain.Product{*phone})

	// An owner requests availability under a confirmed eligible requirement.
	code, body := buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+reqA.ID.String()+"/offers/"+offers[0].ID.String()+"/availability", nil)
	if code != http.StatusCreated {
		t.Fatalf("request availability status=%d body=%s", code, body)
	}
	var availability struct {
		Conversation domain.Conversation `json:"conversation"`
		Question     string              `json:"question"`
	}
	decodeP1CData(t, body, &availability)
	conv := availability.Conversation
	if conv.Purpose != domain.PurposeAvailabilityCheck || conv.State != domain.ConvStateAwaitingApproval ||
		conv.OwnerID == nil || *conv.OwnerID != ownerA || availability.Question == "" {
		t.Fatalf("availability draft=%+v", availability)
	}
	var outboundCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1`, conv.ID).Scan(&outboundCount); err != nil || outboundCount != 0 {
		t.Fatalf("availability draft queued %d messages err=%v", outboundCount, err)
	}
	// Another buyer cannot read the draft, request from A's requirement, or approve it.
	if code, _ := buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+conv.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer availability read status=%d", code)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/requirements/"+reqA.ID.String()+"/offers/"+offers[0].ID.String()+"/availability", nil); code == http.StatusCreated {
		t.Fatal("cross-buyer availability request succeeded")
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+conv.ID.String()+"/approve",
		map[string]string{"message": "cross buyer question"}); code != http.StatusNotFound {
		t.Fatalf("cross-buyer availability approval status=%d", code)
	}

	// Exact owner approval queues only that question; dispatch remains synthetic.
	question := "سلام، آیا آیفون ۱۵ پرو موجود است و قیمت فعلی آن چقدر است؟"
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+conv.ID.String()+"/approve", map[string]string{"message": question})
	if code != http.StatusOK {
		t.Fatalf("approve availability question status=%d body=%s", code, body)
	}
	ledger := filepath.Join(t.TempDir(), "p1d-evidence-ledger.jsonl")
	collector := newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	firstPrompt := p1dDispatchQueued(t, db, collector, conv.ID)
	if entries := readSyntheticLedger(t, ledger); countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("availability question accepted ledger=%+v", entries)
	}
	// The exact prompt is correlated to the seller reply; "yes" advances consent
	// and queues the bounded availability follow-up under its own approval.
	convRepo := postgres.NewConversationRepo(db)
	sellerRepo := postgres.NewSellerProfileRepo(db)
	manager := conversation.NewManager(&config.Config{OutreachEnabled: true, TelegramAccountID: 7001, ConversationMaxQuestions: 3},
		convRepo, nil, postgres.NewAuditRepo(db), nil, nil)
	manager.SetSellerRepo(sellerRepo)
	router := conversation.NewInboundRouter(convRepo, manager, sellerRepo, postgres.NewInboundQuarantineRepo(db))
	if err := router.HandlePrivateMessage(ctx, 7001, p1dInboundReply(8101, firstPrompt, 6111, "بله")); err != nil {
		t.Fatal(err)
	}
	secondPrompt := p1dDispatchQueued(t, db, collector, conv.ID)
	if entries := readSyntheticLedger(t, ledger); countLedgerState(entries, "accepted") != 2 {
		t.Fatalf("follow-up question accepted ledger=%+v", entries)
	}
	if err := router.HandlePrivateMessage(ctx, 7001, p1dInboundReply(8102, secondPrompt, 6111,
		"بله، موجود است، قیمت ۹۵ میلیون تومان")); err != nil {
		t.Fatal(err)
	}
	// Duplicate and unknown replies are quarantined without changing claims.
	if err := router.HandlePrivateMessage(ctx, 7001, p1dInboundReply(8102, secondPrompt, 6111, "بله، موجود است")); err != nil {
		t.Fatal(err)
	}
	if err := router.HandlePrivateMessage(ctx, 7001, p1dInboundReply(8103, 99999, 6111, "بله")); err != nil {
		t.Fatal(err)
	}
	var quarantined int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM inbound_quarantine WHERE peer_id=6111 AND message_id IN (8102,8103)`).Scan(&quarantined); err != nil || quarantined != 2 {
		t.Fatalf("quarantine count=%d err=%v", quarantined, err)
	}

	code, body = buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+conv.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("list claims status=%d body=%s", code, body)
	}
	var claimsA []domain.SellerClaim
	decodeP1CData(t, body, &claimsA)
	var availClaim, priceClaim *domain.SellerClaim
	for i := range claimsA {
		switch claimsA[i].Field {
		case "availability":
			availClaim = &claimsA[i]
		case "price":
			priceClaim = &claimsA[i]
		}
	}
	if len(claimsA) != 2 || availClaim == nil || priceClaim == nil ||
		availClaim.ValueText != "available" || priceClaim.ValueAmount == nil ||
		*priceClaim.ValueAmount != 95_000_000 || priceClaim.Currency != domain.CurrencyToman ||
		availClaim.Provenance != "seller_message" || availClaim.ListingRevision == nil ||
		!availClaim.ListingRevision.Truncate(time.Microsecond).Equal(offers[0].SourceRevisionAt.Truncate(time.Microsecond)) || availClaim.Stale || availClaim.Expired {
		t.Fatalf("correlated reply claims=%+v", claimsA)
	}
	code, body = buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+conv.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("buyer B list claims status=%d body=%s", code, body)
	}
	var claimsB []domain.SellerClaim
	decodeP1CData(t, body, &claimsB)
	if len(claimsB) != 0 {
		t.Fatalf("buyer B saw A private claims=%+v", claimsB)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/claims/"+availClaim.ID.String()+"/review",
		map[string]any{"approve": true, "note": "cross buyer", "version": availClaim.Version}); code == http.StatusOK {
		t.Fatal("buyer B reviewed A private claim")
	}
	// A stale review version is rejected; the exact current version verifies.
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/claims/"+availClaim.ID.String()+"/review",
		map[string]any{"approve": true, "note": "stale", "version": availClaim.Version + 5}); code == http.StatusOK {
		t.Fatal("stale claim version was reviewed")
	}
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/claims/"+availClaim.ID.String()+"/review",
		map[string]any{"approve": true, "note": "seller confirmed", "version": availClaim.Version})
	if code != http.StatusOK {
		t.Fatalf("review availability claim status=%d body=%s", code, body)
	}
	var reviewed domain.SellerClaim
	decodeP1CData(t, body, &reviewed)
	if reviewed.Status != domain.ClaimStatusApproved || reviewed.Conflict {
		t.Fatalf("reviewed claim=%+v", reviewed)
	}
	var sharedPrice int64
	if err := db.Pool.QueryRow(ctx, `SELECT price_amount FROM offers WHERE id=$1`, offers[0].ID).Scan(&sharedPrice); err != nil || sharedPrice != 80 {
		t.Fatalf("private evidence rewrote shared offer price=%d err=%v", sharedPrice, err)
	}

	// Contradictory evidence invalidates prior verification and requires review.
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+conv.ID.String()+"/claims", map[string]any{
		"offer_id": offers[0].ID, "seller_id": 6111, "field": "availability", "value_text": "unavailable",
		"provenance": "seller_message", "evidence_message_id": "p1d-conflict-2", "source_message_id": offers[0].SourceMessageID,
	})
	if code != http.StatusCreated {
		t.Fatalf("create conflicting claim status=%d body=%s", code, body)
	}
	var conflictClaim domain.SellerClaim
	decodeP1CData(t, body, &conflictClaim)
	if !conflictClaim.Conflict {
		t.Fatalf("contradictory claim not marked conflict=%+v", conflictClaim)
	}
	// Refresh fresh claims; the earlier verification is pending/conflicting.
	code, body = buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+conv.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("list after conflict status=%d body=%s", code, body)
	}
	decodeP1CData(t, body, &claimsA)
	var freshUnavailable, freshAvailable *domain.SellerClaim
	for i := range claimsA {
		claim := &claimsA[i]
		if claim.Field == "availability" && claim.ValueText == "unavailable" && claim.EvidenceMessageID == "p1d-conflict-2" {
			freshUnavailable = claim
		}
		if claim.Field == "availability" && claim.ValueText == "available" {
			if claim.Status == domain.ClaimStatusApproved {
				t.Fatal("contradictory evidence left an availability claim verified")
			}
			freshAvailable = claim
		}
	}
	if freshUnavailable == nil || freshAvailable == nil || !freshUnavailable.Conflict || !freshAvailable.Conflict {
		t.Fatalf("conflict state not visible: %+v", claimsA)
	}
	if _, ok, err := postgres.NewEvidenceRepo(db).VerifiedValue(ctx, ownerA, conv.ID, "availability"); err != nil || ok {
		t.Fatalf("conflict still verified value ok=%v err=%v", ok, err)
	}
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/claims/"+freshUnavailable.ID.String()+"/review",
		map[string]any{"approve": true, "note": "seller says sold", "version": freshUnavailable.Version})
	if code != http.StatusOK {
		t.Fatalf("resolve conflict status=%d body=%s", code, body)
	}
	if value, ok, err := postgres.NewEvidenceRepo(db).VerifiedValue(ctx, ownerA, conv.ID, "availability"); err != nil || !ok || value != "unavailable" {
		t.Fatalf("resolved availability=%q ok=%v err=%v", value, ok, err)
	}
	// A's verification excludes the offer only from A; B's private scope and
	// shared offer are unchanged.
	runA := p1dBuildShortlist(t, buyerA, reqA.ID)
	runB := p1dBuildShortlist(t, buyerB, reqB.ID)
	if runA.Abstained || len(runA.Items) != 2 {
		t.Fatalf("A shortlist after unavailable claim=%+v", runA)
	}
	for _, item := range runA.Items {
		if item.OfferID == offers[0].ID {
			t.Fatal("unavailable offer stayed in A shortlist")
		}
	}
	if runB.Abstained || len(runB.Items) != 3 {
		t.Fatalf("B shortlist was affected by A private evidence=%+v", runB)
	}

	// Expired evidence can be stored but never approved.
	past := time.Now().UTC().Add(-time.Hour)
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+conv.ID.String()+"/claims", map[string]any{
		"offer_id": offers[0].ID, "seller_id": 6111, "field": "condition", "value_text": "new",
		"provenance": "seller_message", "evidence_message_id": "p1d-expired-claim",
		"source_message_id": offers[0].SourceMessageID, "expires_at": past,
	})
	if code != http.StatusCreated {
		t.Fatalf("create expired claim status=%d body=%s", code, body)
	}
	var expired domain.SellerClaim
	decodeP1CData(t, body, &expired)
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/claims/"+expired.ID.String()+"/review",
		map[string]any{"approve": true, "note": "expired", "version": expired.Version}); code == http.StatusOK {
		t.Fatal("expired claim was approved")
	}

	// Pending claim before a listing revision becomes stale and unreviewable.
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+conv.ID.String()+"/claims", map[string]any{
		"offer_id": offers[0].ID, "seller_id": 6111, "field": "quantity", "value_text": "4",
		"provenance": "seller_message", "evidence_message_id": "p1d-qty-before-rev", "source_message_id": offers[0].SourceMessageID,
	})
	if code != http.StatusCreated {
		t.Fatalf("create pending quantity claim status=%d body=%s", code, body)
	}
	var staleCandidate domain.SellerClaim
	decodeP1CData(t, body, &staleCandidate)
	if err := postgres.NewOfferRepo(db).Create(ctx, &domain.Offer{ProductID: &phone.ID, SourceID: &source.ID,
		SourceMessageID: offers[0].SourceMessageID, SourceItemKey: offers[0].SourceItemKey,
		SourceRevisionAt: time.Now().UTC().Add(time.Hour), SellerID: 6111, Brand: "Apple",
		Model: phone.Name, Condition: domain.ConditionNew, Quantity: 10, PriceAmount: price(78),
		PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", SellerCity: "تهران",
		ListingStatus: domain.ListingStatusActive}); err != nil {
		t.Fatal(err)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/claims/"+staleCandidate.ID.String()+"/review",
		map[string]any{"approve": true, "note": "stale listing", "version": staleCandidate.Version}); code == http.StatusOK {
		t.Fatal("stale listing evidence was approved")
	}
	// A later listing revision invalidates reliance on earlier claims; the
	// revised live offer returns to comparison for the same owner.
	code, body = buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+conv.ID.String()+"/claims", nil)
	if code != http.StatusOK {
		t.Fatalf("list stale claims status=%d body=%s", code, body)
	}
	decodeP1CData(t, body, &claimsA)
	foundStale := false
	for _, claim := range claimsA {
		if claim.Field == "availability" && claim.ValueText == "unavailable" {
			if !claim.Stale {
				t.Fatalf("old availability claim not stale after listing revision: %+v", claim)
			}
			foundStale = true
		}
	}
	if !foundStale {
		t.Fatal("old availability claim disappeared after revision")
	}
	afterRevision := p1dBuildShortlist(t, buyerA, reqA.ID)
	if afterRevision.Abstained || len(afterRevision.Items) != 3 {
		t.Fatalf("stale unavailable evidence still removed revised offer: %+v", afterRevision)
	}
	if err := postgres.NewSourcePermissionRepo(db).Revoke(ctx, source.ID, "contact"); err != nil {
		t.Fatal(err)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+reqA.ID.String()+"/offers/"+offers[1].ID.String()+"/availability", nil); code == http.StatusCreated {
		t.Fatal("availability question allowed after contact permission revocation")
	}
}
