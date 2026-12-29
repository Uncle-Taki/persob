//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/analytics"
	"github.com/perso/perso-mind/internal/api/handlers"
	"github.com/perso/perso-mind/internal/api/httputil"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/matching"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/worker"
)

type listingLifecycleFixture struct {
	db        *postgres.DB
	mongo     *mongodb.DB
	messages  *mongodb.MessagesRepo
	processor *worker.MessageProcessor
	product   *domain.Product
	source    *domain.TelegramSource
	offers    *postgres.OfferRepo
	matches   *postgres.MatchResultRepo
	msg       *domain.TelegramMessage
}

func newListingLifecycleFixture(t *testing.T, peer, messageID int64) *listingLifecycleFixture {
	t.Helper()
	ctx := context.Background()
	db := database(t, true)
	mongoDB := mongoFixture(t)
	activeBuyer(t, db, buyerID, "b12_lifecycle_buyer")
	p := product(t, db, "iPhone 15 Pro")
	if err := postgres.NewInterestRepo(db).Create(ctx, &domain.Interest{
		UserID: buyerID, ProductID: p.ID, BuyEnabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	source := buyerSource(t, db, buyerID, peer, "b12 lifecycle source")
	grantContact(t, db, source.ID, buyerID)
	if _, err := db.Pool.Exec(ctx, `INSERT INTO telegram_peer_cache(peer_id,access_hash,telegram_account_id)
		VALUES(7701,123456789,1) ON CONFLICT(peer_id) DO UPDATE SET access_hash=EXCLUDED.access_hash,telegram_account_id=EXCLUDED.telegram_account_id`); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{OperatorUserID: buyerID.String(), TelegramAccountID: 1, ConversationMaxQuestions: 3,
		ConversationFields: []domain.MissingField{domain.FieldWarranty}}
	mgr := conversation.NewManager(cfg, postgres.NewConversationRepo(db), nil, nil, nil, nil)
	proc := worker.NewMessageProcessor(cfg, mongodb.NewMessagesRepo(mongoDB), mongodb.NewExtractionRepo(mongoDB),
		nil, nil, matching.NewMatcher(postgres.NewProductRepo(db)), postgres.NewOfferRepo(db),
		postgres.NewProductRepo(db), postgres.NewInterestRepo(db), postgres.NewSellerProfileRepo(db),
		postgres.NewMatchResultRepo(db), mgr, nil, nil)
	proc.SetSourceRepo(postgres.NewTelegramSourceRepo(db))
	proc.SetSourcePermissionRepo(postgres.NewSourcePermissionRepo(db))
	revision := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	msg := &domain.TelegramMessage{
		TelegramChatID: peer, TelegramMessageID: messageID, TelegramPeerID: peer,
		SourceID: source.ID.String(), SourceType: string(domain.TelegramSourceTypeSupergroup),
		ChatType: "supergroup", ChatTitle: source.Title,
		SenderID: 7701, SenderType: "user", SenderDisplayName: "synthetic seller",
		MessageText: "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۸ میلیون تومان تهران",
		MessageDate: revision, ReceivedAt: revision,
	}
	return &listingLifecycleFixture{db: db, mongo: mongoDB, messages: mongodb.NewMessagesRepo(mongoDB),
		processor: proc, product: p, source: source, offers: postgres.NewOfferRepo(db),
		matches: postgres.NewMatchResultRepo(db), msg: msg}
}

func (f *listingLifecycleFixture) run(t *testing.T, msg *domain.TelegramMessage) {
	t.Helper()
	if _, err := f.messages.UpsertMessageWithOutcome(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if err := f.processor.ProcessStreamMessage(context.Background(), "b12-direct", &queue.StreamPayload{
		Message: msg, TelegramChatID: msg.TelegramChatID, TelegramMessageID: msg.TelegramMessageID,
	}); err != nil {
		t.Fatal(err)
	}
}

func (f *listingLifecycleFixture) apiMatches(t *testing.T) []domain.OfferMatchResult {
	t.Helper()
	h := handlers.NewOfferHandler(f.offers, f.matches,
		analytics.NewEngine(f.offers, postgres.NewProductRepo(f.db), postgres.NewAnalyticsRepo(f.db)))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/matches?limit=10", nil)
	req = req.WithContext(context.WithValue(req.Context(), httputil.UserContextKey, buyerID))
	w := httptest.NewRecorder()
	h.ListMatches(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("matches API status=%d body=%s", w.Code, w.Body.String())
	}
	var resp struct {
		Data []domain.OfferMatchResult `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	return resp.Data
}

func (f *listingLifecycleFixture) apiOffers(t *testing.T) []domain.ScoredOffer {
	t.Helper()
	h := handlers.NewOfferHandler(f.offers, f.matches,
		analytics.NewEngine(f.offers, postgres.NewProductRepo(f.db), postgres.NewAnalyticsRepo(f.db)))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/offers?limit=10&product_id="+f.product.ID.String(), nil)
	req = req.WithContext(context.WithValue(req.Context(), httputil.UserContextKey, buyerID))
	w := httptest.NewRecorder()
	h.List(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("offers API status=%d body=%s", w.Code, w.Body.String())
	}
	var resp struct {
		Data []domain.ScoredOffer `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	return resp.Data
}

func (f *listingLifecycleFixture) onlyOffer(t *testing.T) *domain.Offer {
	t.Helper()
	offers, total, err := f.offers.List(context.Background(), postgres.OfferFilter{ProductID: &f.product.ID, Unbounded: true})
	if err != nil || total != 1 {
		t.Fatalf("offers total=%d err=%v", total, err)
	}
	return &offers[0]
}

func (f *listingLifecycleFixture) activeDraft(t *testing.T, offerID uuid.UUID) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := f.db.Pool.QueryRow(context.Background(), `SELECT id FROM conversations
		WHERE offer_id=$1 AND state='AWAITING_APPROVAL' AND draft_key IS NOT NULL
		ORDER BY created_at DESC LIMIT 1`, offerID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *listingLifecycleFixture) approveAndQueue(t *testing.T, offer *domain.Offer, conversationID uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	if _, err := f.db.Pool.Exec(ctx, `UPDATE conversations SET state='ACTIVE',approved_at=NOW(),approved_by_user_id=$2,
		approval_offer_revision_at=$3,approval_source_message_id=$4,approval_source_item_key=$5,
		approval_interest_version=(SELECT version FROM interests WHERE id=$6),
		approval_expires_at=NOW()+INTERVAL '1 day',approval_purpose='listing_intake',
		approval_policy_version='purchasing-v1',approval_telegram_account_id=1,approval_peer_id=seller_id,
		approval_price_amount=$7,approval_price_currency=$8,approval_price_basis=$9,
		approval_pack_size=$10,approval_quantity=$11
		WHERE id=$1`, conversationID, buyerID, offer.SourceRevisionAt, offer.SourceMessageID, offer.SourceItemKey,
		f.interestID(t), offer.PriceAmount, offer.PriceCurrency, offer.PriceBasis, offer.PackSize, offer.Quantity); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,available_at)
		VALUES($1,$2,$3,'synthetic lifecycle prompt','queued',NOW())`, uuid.New(), conversationID, offer.SellerID); err != nil {
		t.Fatal(err)
	}
}

func (f *listingLifecycleFixture) countRows(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := f.db.Pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *listingLifecycleFixture) interestID(t *testing.T) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := f.db.Pool.QueryRow(context.Background(), `SELECT id FROM interests WHERE user_id=$1 AND product_id=$2`, buyerID, f.product.ID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// TestP1BWorkerListingEditExpiryDeleteLifecycleThroughAPI drives the real
// worker processor and the real buyer read APIs through one listing's complete
// lifecycle. Every edit invalidates the prior match and draft in the same SQL
// transaction that publishes the new revision; expiry and deletion do the same
// before the APIs stop returning the listing.
func TestP1BWorkerListingEditExpiryDeleteLifecycleThroughAPI(t *testing.T) {
	ctx := context.Background()
	f := newListingLifecycleFixture(t, -1003101, 601)
	f.run(t, f.msg)
	offers := f.apiOffers(t)
	matches := f.apiMatches(t)
	if len(offers) != 1 || offers[0].Offer.PriceAmount == nil || *offers[0].Offer.PriceAmount != 98_000_000 {
		t.Fatalf("initial worker listing not visible through API: %+v", offers)
	}
	if len(matches) != 1 || matches[0].OfferID != offers[0].Offer.ID {
		t.Fatalf("initial match not visible through API: %+v", matches)
	}
	original := f.onlyOffer(t)
	initialConversation := f.activeDraft(t, original.ID)
	initialMatch := matches[0]
	f.approveAndQueue(t, original, initialConversation)

	// A newer edit republishes the item and match with the new revision. The
	// previously approved draft and its queued prompt are withdrawn first.
	editRevision := f.msg.MessageDate.Add(5 * time.Minute)
	edited := *f.msg
	edited.MessageText = "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۵ میلیون تومان تهران موجودی ۳ عدد"
	edited.EditedDate = &editRevision
	f.run(t, &edited)
	offers = f.apiOffers(t)
	matches = f.apiMatches(t)
	if len(offers) != 1 || offers[0].Offer.PriceAmount == nil || *offers[0].Offer.PriceAmount != 95_000_000 {
		t.Fatalf("edited worker listing not visible through API: %+v", offers)
	}
	if len(matches) != 1 {
		t.Fatalf("edited match count=%d: %+v", len(matches), matches)
	}
	var offerHash string
	if err := f.db.Pool.QueryRow(ctx, `SELECT content_hash FROM offers WHERE id=$1`, offers[0].Offer.ID).Scan(&offerHash); err != nil {
		t.Fatal(err)
	}
	if matches[0].OfferID != offers[0].Offer.ID || matches[0].OfferRevisionAt == nil ||
		!matches[0].OfferRevisionAt.Equal(editRevision) || matches[0].OfferContentHash != offerHash ||
		matches[0].ID != initialMatch.ID {
		t.Fatalf("edited match not bound to the new revision: match=%+v offer_rev=%v edit_rev=%v hash=%q offer_hash=%q id=%s initial=%s",
			matches[0], matches[0].OfferRevisionAt, editRevision, matches[0].OfferContentHash, offerHash, matches[0].ID, initialMatch.ID)
	}
	var oldState, oldReason, oldPrompt string
	var oldApproved *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT state,approved_at,invalidated_reason FROM conversations WHERE id=$1`, initialConversation).
		Scan(&oldState, &oldApproved, &oldReason); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE conversation_id=$1`, initialConversation).Scan(&oldPrompt); err != nil {
		t.Fatal(err)
	}
	if oldState != string(domain.ConvStateClosed) || oldApproved != nil || oldReason != "listing_revision_changed" || oldPrompt != "cancelled" {
		t.Fatalf("edit left stale approval/contact: state=%q approved=%v reason=%q prompt=%q", oldState, oldApproved, oldReason, oldPrompt)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, original.SourceMessageID); n != 1 {
		t.Fatalf("edit duplicated the source item: %d", n)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1`, original.ID); n != 1 {
		t.Fatalf("edit duplicated the match: %d", n)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM price_observations WHERE offer_id=$1`, original.ID); n != 2 {
		t.Fatalf("edit lost or duplicated price history: %d", n)
	}
	currentConversation := f.activeDraft(t, original.ID)
	if currentConversation == initialConversation {
		t.Fatal("edit reused the withdrawn draft")
	}
	current := f.onlyOffer(t)
	f.approveAndQueue(t, current, currentConversation)

	// Let the listing's own validity elapse. The maintenance worker withholds
	// the offer and every derived effect before the APIs stop listing it.
	if _, err := f.db.Pool.Exec(ctx, `UPDATE offers SET listing_expires_at=NOW()-INTERVAL '1 second' WHERE id=$1`, current.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := f.offers.RetireExpired(ctx); err != nil || n != 1 {
		t.Fatalf("retire expired listings=%d err=%v", n, err)
	}
	if got := f.apiOffers(t); len(got) != 0 {
		t.Fatalf("expired listing remained visible: %+v", got)
	}
	if got := f.apiMatches(t); len(got) != 0 {
		t.Fatalf("expired listing match remained visible: %+v", got)
	}
	var state, draftKey, matchReason, outboundStatus, conversationReason string
	var approved *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT state,approved_at,COALESCE(draft_key,''),invalidated_reason FROM conversations WHERE id=$1`, currentConversation).Scan(&state, &approved, &draftKey, &conversationReason); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT invalidated_reason FROM offer_match_results WHERE offer_id=$1 AND invalidated_at IS NOT NULL`, current.ID).Scan(&matchReason); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE conversation_id=$1`, currentConversation).Scan(&outboundStatus); err != nil {
		t.Fatal(err)
	}
	if state != string(domain.ConvStateClosed) || approved != nil || draftKey != "" || conversationReason != "listing_expired" {
		t.Fatalf("expiry left a live draft: state=%q approved=%v draft=%q reason=%q", state, approved, draftKey, conversationReason)
	}
	if matchReason != "listing_expired" || outboundStatus != "cancelled" {
		t.Fatalf("expiry left derived work: match_reason=%q outbound=%q", matchReason, outboundStatus)
	}

	// A genuinely newer edit may publish the listing again.
	reviveRevision := editRevision.Add(5 * time.Minute)
	revived := *f.msg
	revived.MessageText = "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۰ میلیون تومان تهران"
	revived.EditedDate = &reviveRevision
	f.run(t, &revived)
	if got := f.apiOffers(t); len(got) != 1 || got[0].Offer.PriceAmount == nil || *got[0].Offer.PriceAmount != 90_000_000 {
		t.Fatalf("new revision did not republish: %+v", got)
	}
	if got := f.apiMatches(t); len(got) != 1 {
		t.Fatalf("new revision did not create a current match: %+v", got)
	}

	// A deletion event retires the item and all current derived work.
	deleteRevision := reviveRevision.Add(5 * time.Minute)
	deleted := revived
	deleted.Deleted = true
	deleted.EditedDate = &deleteRevision
	f.run(t, &deleted)
	if got := f.apiOffers(t); len(got) != 0 {
		t.Fatalf("deleted listing remained visible: %+v", got)
	}
	if got := f.apiMatches(t); len(got) != 0 {
		t.Fatalf("deleted listing match remained visible: %+v", got)
	}
	var deleteReason string
	if err := f.db.Pool.QueryRow(ctx, `SELECT invalidated_reason FROM offer_match_results ORDER BY invalidated_at DESC NULLS LAST LIMIT 1`).Scan(&deleteReason); err != nil {
		t.Fatal(err)
	}
	if deleteReason != "listing_deleted" {
		t.Fatalf("deletion invalidation reason=%q", deleteReason)
	}

	// Replaying the original raw revision cannot revive a deleted listing.
	f.run(t, f.msg)
	if got := f.apiOffers(t); len(got) != 0 {
		t.Fatalf("stale replay revived a deleted listing: %+v", got)
	}
	if got := f.apiMatches(t); len(got) != 0 {
		t.Fatalf("stale replay revived a deleted match: %+v", got)
	}
	var expired int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offers WHERE id=$1 AND listing_status='expired'`, original.ID).Scan(&expired); err != nil {
		t.Fatal(err)
	}
	if expired != 1 {
		t.Fatal("deleted offer did not remain withdrawn after replay")
	}
}
