//go:build audit

package audit_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/extraction"
	"github.com/perso/perso-mind/internal/policy"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type revisionFixture struct {
	db       *postgres.DB
	product  *domain.Product
	source   *domain.TelegramSource
	interest *domain.Interest
	offers   *postgres.OfferRepo
	matches  *postgres.MatchResultRepo
}

func newRevisionFixture(t *testing.T, peer int64) *revisionFixture {
	t.Helper()
	ctx := context.Background()
	db := database(t, true)
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='buyer',active=true WHERE id=$1`, buyerID); err != nil {
		t.Fatal(err)
	}
	p := product(t, db, "Revision sensor")
	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: peer,
		Title: "revision fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, source.ID, buyerID); err != nil {
		t.Fatal(err)
	}
	capAmount := int64(150)
	interest := &domain.Interest{UserID: buyerID, ProductID: p.ID, BuyEnabled: true, MaxPriceAmount: &capAmount}
	if err := postgres.NewInterestRepo(db).Create(ctx, interest); err != nil {
		t.Fatal(err)
	}
	grantContact(t, db, source.ID, buyerID)
	return &revisionFixture{db: db, product: p, source: source, interest: interest,
		offers: postgres.NewOfferRepo(db), matches: postgres.NewMatchResultRepo(db)}
}

func (f *revisionFixture) item(key string, amount int64, revision time.Time) *domain.Offer {
	price := amount
	return &domain.Offer{
		ID: uuid.New(), ProductID: &f.product.ID, SourceMessageID: "revision-message", SourceItemKey: key,
		SellerID: 4242, Quantity: 2, PriceAmount: &price, PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit", SourceRevisionAt: revision, SourceID: &f.source.ID,
	}
}

func (f *revisionFixture) match(o *domain.Offer, score float64) *domain.OfferMatchResult {
	return &domain.OfferMatchResult{ID: uuid.New(), OfferID: o.ID, InterestID: &f.interest.ID,
		UserID: buyerID, ProductID: f.product.ID, MatchScore: score,
		Decision: string(policy.DecisionEligible), DecisionReason: "fixture eligible",
		MatchedAttributes: map[string]interface{}{}, UnmatchedAttributes: map[string]interface{}{},
		CreatedAt: time.Now().UTC()}
}

func (f *revisionFixture) draft(o *domain.Offer, key string) *domain.Conversation {
	return &domain.Conversation{ID: uuid.New(), OwnerID: &buyerID, OfferID: &o.ID,
		SellerID: o.SellerID, ProductID: &f.product.ID, DraftKey: key, OriginKey: key + ":origin",
		State: domain.ConvStateAwaitingApproval, Purpose: domain.PurposeListingIntake,
		MissingFields: []domain.MissingField{domain.FieldCity}, CollectedData: map[string]any{}, MaxQuestions: 3}
}

func (f *revisionFixture) approveAndQueue(t *testing.T, conversationID uuid.UUID, o *domain.Offer) {
	t.Helper()
	ctx := context.Background()
	var interestVersion int64
	if err := f.db.Pool.QueryRow(ctx, `SELECT version FROM interests WHERE id=$1`, f.interest.ID).Scan(&interestVersion); err != nil {
		t.Fatal(err)
	}
	var price int64
	if o.PriceAmount != nil {
		price = *o.PriceAmount
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE conversations SET state='ACTIVE',approved_at=NOW(),approved_by_user_id=$2,
		approval_offer_revision_at=$3,approval_source_message_id=$4,approval_source_item_key=$5,
		approval_interest_version=$6,approval_expires_at=NOW()+INTERVAL '1 day',approval_purpose='listing_intake',
		approval_policy_version='purchasing-v1',approval_telegram_account_id=1,approval_peer_id=seller_id,
		approval_price_amount=$7,approval_price_currency=$8,approval_price_basis=$9,approval_pack_size=NULL,approval_quantity=$10
		WHERE id=$1`, conversationID, buyerID, o.SourceRevisionAt, o.SourceMessageID, o.SourceItemKey,
		interestVersion, price, o.PriceCurrency, o.PriceBasis, o.Quantity); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,available_at)
		VALUES($1,$2,$3,'synthetic listing question','queued',NOW())`, uuid.New(), conversationID, o.SellerID); err != nil {
		t.Fatal(err)
	}
}

func (f *revisionFixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := f.db.Pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestNewerRevisionBeforeOlderNeverInsertsAnUnseenOldItem covers v2-before-v1
// delivery, including an item key that was never seen. The watermark rejects
// the old revision before any item, match or draft is written; an exact replay
// is idempotent.
func TestNewerRevisionBeforeOlderNeverInsertsAnUnseenOldItem(t *testing.T) {
	f := newRevisionFixture(t, -1009000000001)
	ctx := context.Background()
	rev2 := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	rev1 := rev2.Add(-time.Hour)

	newer := f.item("new-key", 120, rev2)
	first, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: rev2,
		Items: []*domain.Offer{newer}, Matches: []*domain.OfferMatchResult{f.match(newer, 2)},
		Drafts: []*domain.Conversation{f.draft(newer, "revision-new-draft")},
	})
	if err != nil || !first.Applied {
		t.Fatalf("apply v2: %+v %v", first, err)
	}
	old := f.item("old-unseen-key", 90, rev1)
	stale, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: rev1,
		Items: []*domain.Offer{old}, Matches: []*domain.OfferMatchResult{f.match(old, 99)},
		Drafts: []*domain.Conversation{f.draft(old, "revision-old-draft")},
	})
	if err != nil || !stale.Stale || stale.Applied {
		t.Fatalf("apply v1 after v2: %+v %v", stale, err)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offers WHERE source_message_id='revision-message'`); n != 1 {
		t.Fatalf("v1 inserted offers: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offers WHERE source_item_key='old-unseen-key'`); n != 0 {
		t.Fatalf("unseen old item was inserted: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offer_match_results`); n != 1 {
		t.Fatalf("matches after stale delivery: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM conversations`); n != 1 {
		t.Fatalf("drafts after stale delivery: %d", n)
	}
	replay, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: rev2,
		Items: []*domain.Offer{f.item("new-key", 120, rev2)}, Matches: []*domain.OfferMatchResult{f.match(newer, 2)},
	})
	if err != nil || !replay.Replay || replay.Applied {
		t.Fatalf("replay v2: %+v %v", replay, err)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offer_match_results`); n != 1 {
		t.Fatalf("replay duplicated matches: %d", n)
	}
	rows, err := f.matches.ListByUserID(ctx, buyerID, 10, 0)
	if err != nil || len(rows) != 1 || rows[0].OfferID != newer.ID {
		t.Fatalf("live shortlist after stale/replay = %+v, %v", rows, err)
	}
	if rows[0].OfferContentHash == "" || rows[0].OfferRevisionAt == nil || rows[0].InterestVersion == nil {
		t.Fatalf("match is not version-bound: %+v", rows[0])
	}
}

// TestEqualTimestampConflictWithdrawsAndInvalidates proves two different
// bodies in one second are not ordered by arrival. The current item is
// withdrawn, its match invalidated, its approval cleared and its unsent prompt
// cancelled, with all evidence retained for review.
func TestEqualTimestampConflictWithdrawsAndInvalidates(t *testing.T) {
	f := newRevisionFixture(t, -1009000000002)
	ctx := context.Background()
	rev := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	original := f.item("same-key", 100, rev)
	conversation := f.draft(original, "revision-conflict-draft")
	applied, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: rev,
		Items: []*domain.Offer{original}, Matches: []*domain.OfferMatchResult{f.match(original, 1)},
		Drafts: []*domain.Conversation{conversation},
	})
	if err != nil || !applied.Applied {
		t.Fatalf("apply original: %+v %v", applied, err)
	}
	f.approveAndQueue(t, conversation.ID, original)

	conflict := f.item("same-key", 900, rev)
	result, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: rev,
		Items: []*domain.Offer{conflict}, Matches: []*domain.OfferMatchResult{f.match(conflict, 99)},
		Drafts: []*domain.Conversation{f.draft(conflict, "revision-conflict-draft-2")},
	})
	if err != nil || !result.Ambiguous || result.Applied {
		t.Fatalf("apply equal-revision conflict: %+v %v", result, err)
	}
	var status, reviewReason, invalidReason, conversationState, draftKey string
	var review *time.Time
	var invalidated, conversationInvalidated *time.Time
	var approved *time.Time
	var queuedOutbound int
	if err := f.db.Pool.QueryRow(ctx, `SELECT listing_status,review_required_at,review_reason FROM offers WHERE id=$1`, original.ID).Scan(&status, &review, &reviewReason); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT invalidated_at,invalidated_reason FROM offer_match_results WHERE offer_id=$1`, original.ID).Scan(&invalidated, &invalidReason); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state,approved_at,COALESCE(draft_key,''),invalidated_at FROM conversations WHERE id=$1`, conversation.ID).Scan(&conversationState, &approved, &draftKey, &conversationInvalidated); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='queued'`, conversation.ID).Scan(&queuedOutbound); err != nil {
		t.Fatal(err)
	}
	if status != string(domain.ListingStatusExpired) || review == nil || reviewReason != "ambiguous_same_second_revision" {
		t.Fatalf("ambiguous item status=%q review=%v reason=%q", status, review, reviewReason)
	}
	if invalidated == nil || invalidReason != "ambiguous_same_second_revision" {
		t.Fatalf("ambiguous match invalidated=%v reason=%q", invalidated, invalidReason)
	}
	if conversationState != string(domain.ConvStateClosed) || approved != nil || draftKey != "" || conversationInvalidated == nil {
		t.Fatalf("stale approval survived as current work: state=%q approved=%v draft_key=%q invalidated=%v", conversationState, approved, draftKey, conversationInvalidated)
	}
	if queuedOutbound != 0 {
		t.Fatalf("stale contact remained queued: %d", queuedOutbound)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM source_message_revisions WHERE source_message_id='revision-message' AND status='review'`); n != 1 {
		t.Fatalf("watermark was not fenced for review: %d", n)
	}
	if rows, err := f.matches.ListByUserID(ctx, buyerID, 10, 0); err != nil || len(rows) != 0 {
		t.Fatalf("ambiguous revision surfaced: %+v %v", rows, err)
	}
}

// TestRevisionTransactionRollsBackOnMidWriteFailure proves the SQL watermark
// advances with the data it describes. A failure after an item write leaves no
// partial offer and no revision fence, so the retry applies exactly once.
func TestRevisionTransactionRollsBackOnMidWriteFailure(t *testing.T) {
	f := newRevisionFixture(t, -1009000000003)
	ctx := context.Background()
	rev := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	o := f.item("crash-key", 100, rev)
	invalid := f.match(o, 1)
	invalid.UserID = uuid.New() // FK failure after the offer upsert.
	if _, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: rev,
		Items: []*domain.Offer{o}, Matches: []*domain.OfferMatchResult{invalid},
	}); err == nil {
		t.Fatal("mid-write failure was not reported")
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offers WHERE source_message_id='revision-message'`); n != 0 {
		t.Fatalf("failed revision left offers: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM source_message_revisions WHERE source_message_id='revision-message'`); n != 0 {
		t.Fatalf("failed revision advanced the watermark: %d", n)
	}
	retry, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: "revision-message", RevisionAt: rev,
		Items:   []*domain.Offer{o},
		Matches: []*domain.OfferMatchResult{f.match(o, 1)},
	})
	if err != nil || !retry.Applied {
		t.Fatalf("retry after rollback: %+v %v", retry, err)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offers WHERE source_message_id='revision-message'`); n != 1 {
		t.Fatalf("retry did not converge: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM source_message_revisions WHERE source_message_id='revision-message' AND status='applied'`); n != 1 {
		t.Fatalf("retry watermark: %d", n)
	}
}

// TestVAL018SameMessageSequenceLeavesNoObsoleteMatchRankOrContact replays the
// VAL-018 probe texts as successive edits of one Telegram message: a listing,
// then an empty body, then a price-only body. The first revision creates a
// match, ranking input and supervised contact; both later revisions withdraw
// them and leave nothing live to match, rank or contact.
func TestVAL018SameMessageSequenceLeavesNoObsoleteMatchRankOrContact(t *testing.T) {
	f := newRevisionFixture(t, -1009000000004)
	ctx := context.Background()
	texts := []string{"فروش سرنگ ۵ سی سی", "فروش", "فروش ۲۰۰۰۰۰ تومان"}
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	var firstOffer *domain.Offer
	var conversation *domain.Conversation
	for i, text := range texts {
		ext := extraction.NewExtractor().ExtractFromMessage(&domain.TelegramMessage{MessageText: text})
		revision := base.Add(time.Duration(i) * time.Minute)
		input := &postgres.ListingRevision{SourceMessageID: "revision-message", RevisionAt: revision}
		switch i {
		case 0:
			if ext.Classification != domain.ClassificationSeller || len(ext.ExtractedProducts) != 1 {
				t.Fatalf("VAL-018 first text classification=%q products=%d", ext.Classification, len(ext.ExtractedProducts))
			}
			firstOffer = f.item("val018-syringe", 100, revision)
			conversation = f.draft(firstOffer, "val018-draft")
			input.Items = []*domain.Offer{firstOffer}
			input.Matches = []*domain.OfferMatchResult{f.match(firstOffer, 1)}
			input.Drafts = []*domain.Conversation{conversation}
		default:
			if len(ext.ExtractedProducts) != 0 {
				t.Fatalf("VAL-018 text %q produced %d products, want none", text, len(ext.ExtractedProducts))
			}
		}
		result, err := f.offers.ApplyListingRevision(ctx, input)
		if err != nil || !result.Applied {
			t.Fatalf("VAL-018 revision %d: %+v %v", i, result, err)
		}
		if i == 0 {
			f.approveAndQueue(t, conversation.ID, firstOffer)
		}
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offers WHERE source_message_id='revision-message' AND listing_status='active'`); n != 0 {
		t.Fatalf("obsolete listing remained active: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offer_match_results WHERE invalidated_at IS NULL`); n != 0 {
		t.Fatalf("obsolete match remained live: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM conversations WHERE approved_at IS NOT NULL`); n != 0 {
		t.Fatalf("obsolete approval remained: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM outbound_messages WHERE status IN ('queued','sending','sent')`); n != 0 {
		t.Fatalf("obsolete contact remained: %d", n)
	}
	if rows, err := f.matches.ListByUserID(ctx, buyerID, 10, 0); err != nil || len(rows) != 0 {
		t.Fatalf("obsolete match surfaced after withdrawal: %+v %v", rows, err)
	}
}
