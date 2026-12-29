//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/redis/go-redis/v9"

	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
	"github.com/perso/perso-mind/internal/worker"
)

const (
	scenarioParentPeer = int64(-1008101)
	scenarioLinkedPeer = int64(-1008102)
)

type scenarioFixture struct {
	*listingLifecycleFixture
	redis    *queue.Client
	stream   string
	group    string
	producer *queue.Producer
	crawls   *postgres.CrawlRepo
	rec      *worker.Reconciler
	cfg      *config.Config
}

func newScenarioFixture(t *testing.T) *scenarioFixture {
	t.Helper()
	ctx := context.Background()
	base := newListingLifecycleFixture(t, scenarioParentPeer, 700)
	redis := redisFixture(t)
	f := &scenarioFixture{
		listingLifecycleFixture: base, redis: redis,
		stream: "audit:scenario:" + uuid.NewString(), group: "scenario",
		crawls: postgres.NewCrawlRepo(base.db),
		cfg: &config.Config{
			Environment: "test", TelegramSessionDir: t.TempDir(),
			TelegramSessionStorageKey: "0123456789abcdef0123456789abcdef",
			TelegramAccountID:         1, OperatorUserID: buyerID.String(),
			ConversationMaxQuestions: 3,
			ConversationFields:       []domain.MissingField{domain.FieldWarranty},
		},
	}
	if err := redis.EnsureConsumerGroup(ctx, f.stream, f.group); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = redis.Rdb.Del(context.Background(), f.stream).Err()
		_ = redis.Rdb.Del(context.Background(), f.stream+":dead").Err()
	})
	f.producer = queue.NewProducer(redis, f.stream)
	f.rec = worker.NewReconciler(base.db, base.messages, f.producer, redis, f.stream, f.group)
	linked := scenarioLinkedPeer
	if _, err := base.db.Pool.Exec(ctx, `UPDATE telegram_sources
		SET linked_discussion_peer_id=$2,linked_discussion_access_hash=$3,
		    capabilities='{"can_read_history":true,"has_discussion":true}'::jsonb
		WHERE id=$1`, base.source.ID, linked, int64(987654321012345678)); err != nil {
		t.Fatal(err)
	}
	base.source.LinkedDiscussionPeerID = &linked
	base.source.LinkedDiscussionAccessHash = 987654321012345678
	base.source.Capabilities = domain.SourceCapabilities{CanReadHistory: true, HasDiscussion: true}
	// A live discussion reply establishes this provenance row before a crawl
	// reaches it. The adapter cannot infer a parent post from a reply header.
	if _, err := base.db.Pool.Exec(ctx, `INSERT INTO discussion_post_links VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
		scenarioLinkedPeer, 30, scenarioParentPeer, 30); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *scenarioFixture) setLinkedHash(t *testing.T, hash int64) {
	t.Helper()
	if _, err := f.db.Pool.Exec(context.Background(),
		`UPDATE telegram_sources SET linked_discussion_access_hash=$2 WHERE id=$1`, f.source.ID, hash); err != nil {
		t.Fatal(err)
	}
}

func (f *scenarioFixture) sourceGap(t *testing.T) (bool, int64) {
	t.Helper()
	var fenced bool
	var generation int64
	if err := f.db.Pool.QueryRow(context.Background(), `SELECT reconciliation_required_at IS NOT NULL,
		reconciliation_generation FROM telegram_sources WHERE id=$1`, f.source.ID).Scan(&fenced, &generation); err != nil {
		t.Fatal(err)
	}
	return fenced, generation
}

func (f *scenarioFixture) observations(t *testing.T, crawlID uuid.UUID) int {
	t.Helper()
	return f.countRows(t, `SELECT COUNT(*) FROM source_crawl_observations WHERE crawl_id=$1`, crawlID)
}

func (f *scenarioFixture) entry(t *testing.T, id string) redis.XMessage {
	t.Helper()
	entries, err := f.redis.Rdb.XRangeN(context.Background(), f.stream, id, id, 1).Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("stream entry %s: %v (entries=%d)", id, err, len(entries))
	}
	return entries[0]
}

func (f *scenarioFixture) processEntry(t *testing.T, entry redis.XMessage) {
	t.Helper()
	raw, ok := entry.Values["payload"].(string)
	if !ok {
		t.Fatalf("stream entry missing payload: %v", entry.Values)
	}
	var payload queue.StreamPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Message == nil {
		t.Fatal("stream payload lost the raw message")
	}
	if err := f.processor.ProcessStreamMessage(context.Background(), entry.ID, &payload); err != nil {
		t.Fatal(err)
	}
	if err := f.redis.Rdb.XAck(context.Background(), f.stream, f.group, entry.ID).Err(); err != nil {
		t.Fatal(err)
	}
}

func (f *scenarioFixture) consumeNew(t *testing.T, consumer string) int {
	t.Helper()
	ctx := context.Background()
	processed := 0
	for {
		streams, err := f.redis.Rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: f.group, Consumer: consumer, Streams: []string{f.stream, ">"},
			Count: 10, Block: 100 * time.Millisecond,
		}).Result()
		if err == redis.Nil {
			return processed
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, stream := range streams {
			for _, entry := range stream.Messages {
				f.processEntry(t, entry)
				processed++
			}
		}
	}
}

func scenarioParentMessage(id int, text string, date time.Time, edited *time.Time) *tg.Message {
	msg := &tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: -scenarioParentPeer - 1000000000000},
		FromID: &tg.PeerUser{UserID: 7701}, Date: int(date.Unix()), Message: text}
	if edited != nil {
		msg.EditDate = int(edited.Unix())
	}
	return msg
}

func scenarioLinkedMessage(id int, text string, date time.Time) *tg.Message {
	return &tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: -scenarioLinkedPeer - 1000000000000},
		FromID: &tg.PeerUser{UserID: 8802}, Date: int(date.Unix()), Message: text,
		ReplyTo: &tg.MessageReplyHeader{ReplyToTopID: 30, ReplyToMsgID: int(id)}}
}

func scenarioDomainMessage(id int, text string, date time.Time, edited *time.Time) *domain.TelegramMessage {
	return &domain.TelegramMessage{
		TelegramChatID: scenarioParentPeer, TelegramMessageID: int64(id), TelegramPeerID: scenarioParentPeer,
		SourceID: "", SourceType: string(domain.TelegramSourceTypeSupergroup),
		ChatType: "supergroup", ChatTitle: "b12 lifecycle source",
		SenderID: 7701, SenderType: "user", SenderDisplayName: "synthetic seller",
		MessageText: text, MessageDate: date, EditedDate: edited, ReceivedAt: time.Now().UTC(),
	}
}

func (f *scenarioFixture) seedListing(t *testing.T, messageID int, key string, amount int64, revision time.Time) *domain.Offer {
	t.Helper()
	ctx := context.Background()
	interestID := f.interestID(t)
	price := amount
	offer := &domain.Offer{
		ID: uuid.New(), ProductID: &f.product.ID, SellerID: 7701, Quantity: 1,
		PriceAmount: &price, PriceCurrency: domain.CurrencyToman, PriceBasis: "unit",
		SourceRevisionAt: revision, SourceID: &f.source.ID,
		SourceMessageID: fmt.Sprintf("%d_%d", scenarioParentPeer, messageID), SourceItemKey: key,
	}
	match := &domain.OfferMatchResult{
		ID: uuid.New(), OfferID: offer.ID, InterestID: &interestID, UserID: buyerID,
		ProductID: f.product.ID, MatchScore: 1, Decision: string(policy.DecisionEligible),
		DecisionReason: "scenario eligible", MatchedAttributes: map[string]interface{}{},
		UnmatchedAttributes: map[string]interface{}{}, CreatedAt: time.Now().UTC(),
	}
	draft := &domain.Conversation{
		ID: uuid.New(), OwnerID: &buyerID, OfferID: &offer.ID, SellerID: 7701,
		ProductID: &f.product.ID, DraftKey: key + ":draft", OriginKey: key + ":origin",
		State: domain.ConvStateAwaitingApproval, Purpose: domain.PurposeListingIntake,
		MissingFields: []domain.MissingField{domain.FieldCity}, CollectedData: map[string]any{}, MaxQuestions: 3,
	}
	result, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: offer.SourceMessageID, RevisionAt: revision,
		Items: []*domain.Offer{offer}, Matches: []*domain.OfferMatchResult{match},
		Drafts: []*domain.Conversation{draft},
	})
	if err != nil || !result.Applied {
		t.Fatalf("seed listing %s: %+v err=%v", key, result, err)
	}
	return offer
}

func (f *scenarioFixture) seedMessage(t *testing.T, msg *domain.TelegramMessage) string {
	t.Helper()
	ctx := context.Background()
	if _, err := f.messages.UpsertMessageWithOutcome(ctx, msg); err != nil {
		t.Fatal(err)
	}
	id, err := f.producer.PublishMessage(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.messages.MarkDispatchedWithStream(ctx, msg, id); err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *scenarioFixture) offerState(t *testing.T, offerID uuid.UUID) (status, matchReason, draftState string, matchInvalidated, draftInvalidated bool, cancelledOutbound int) {
	t.Helper()
	ctx := context.Background()
	if err := f.db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, offerID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COALESCE(invalidated_reason,''),invalidated_at IS NOT NULL
		FROM offer_match_results WHERE offer_id=$1 ORDER BY created_at DESC LIMIT 1`, offerID).
		Scan(&matchReason, &matchInvalidated); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state,invalidated_at IS NOT NULL
		FROM conversations WHERE offer_id=$1 ORDER BY created_at DESC LIMIT 1`, offerID).
		Scan(&draftState, &draftInvalidated); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages o
		JOIN conversations c ON c.id=o.conversation_id WHERE c.offer_id=$1 AND o.status='cancelled'`, offerID).
		Scan(&cancelledOutbound); err != nil {
		t.Fatal(err)
	}
	return
}

// TestP1BIntegratedSyntheticTelegramLifecycle is the P1-B acceptance scenario.
// It drives real PostgreSQL, MongoDB, Redis, the production crawl runner with a
// synthetic Telegram history transport, the production worker/reconciler and
// the real buyer read APIs. No Telegram, LLM, outreach or payment effect is
// enabled. Each numbered step asserts one independently observable transition.
func TestP1BIntegratedSyntheticTelegramLifecycle(t *testing.T) {
	ctx := context.Background()
	f := newScenarioFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	initialRevision := now.Add(-time.Hour)
	initialText := "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۸ میلیون تومان تهران"
	parentInitial := scenarioParentMessage(30, initialText, initialRevision, nil)
	linkedReply := scenarioLinkedMessage(50, "این مدل موجوده؟", initialRevision)

	// 1. One synthetic crawl page establishes linked provenance and starts
	// independent parent/linked checkpoints.
	crawl, err := f.crawls.Create(ctx, f.source.ID, buyerID, now.Add(-48*time.Hour).Format("2006-01-02"), now)
	if err != nil {
		t.Fatal(err)
	}
	job, err := telegram.RunSyntheticCrawl(ctx, telegram.SyntheticCrawlOptions{
		Config: f.cfg, DB: f.db, Messages: f.messages, Redis: f.redis, Stream: f.stream,
		SourceID: f.source.ID, Parent: map[int][]*tg.Message{0: {parentInitial}},
		Linked: map[int][]*tg.Message{0: {linkedReply}}, MaxPages: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if job.Status == "completed" || job.OffsetID != 30 || job.LinkedOffsetID != 50 ||
		job.ParentComplete || job.LinkedComplete {
		t.Fatalf("first page did not establish independent checkpoints: %+v", job)
	}
	parent, err := f.messages.GetByChatAndMessageID(ctx, scenarioParentPeer, 30)
	if err != nil || parent == nil || parent.SourceID != f.source.ID.String() {
		t.Fatalf("parent provenance: %+v err=%v", parent, err)
	}
	linked, err := f.messages.GetByChatAndMessageID(ctx, scenarioLinkedPeer, 50)
	if err != nil || linked == nil || linked.SourceID != "" || linked.LinkedPostID == nil || *linked.LinkedPostID != 30 {
		t.Fatalf("linked provenance: %+v err=%v", linked, err)
	}
	if length, err := f.redis.Rdb.XLen(ctx, f.stream).Result(); err != nil || length != 2 {
		t.Fatalf("first page dispatched %d entries: %v", length, err)
	}

	// 2. A restarted runner resumes both checkpoints and completes without
	// replaying either peer from zero.
	job, err = telegram.RunSyntheticCrawl(ctx, telegram.SyntheticCrawlOptions{
		Config: f.cfg, DB: f.db, Messages: f.messages, Redis: f.redis, Stream: f.stream,
		SourceID: f.source.ID, Parent: map[int][]*tg.Message{}, Linked: map[int][]*tg.Message{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != "completed" || !job.ParentComplete || !job.LinkedComplete ||
		job.OffsetID != 30 || job.LinkedOffsetID != 50 {
		t.Fatalf("restarted crawl did not converge: %+v", job)
	}
	if crawl.ID != job.ID {
		t.Fatal("restarted runner did not resume the same durable crawl")
	}

	// 3. The production worker consumes both queued revisions. Only the parent
	// channel listing becomes an offer; the linked reply stays a discussion.
	if n := f.consumeNew(t, "scenario-initial-worker"); n != 2 {
		t.Fatalf("consumed %d entries, want 2", n)
	}
	offers := f.apiOffers(t)
	matches := f.apiMatches(t)
	if len(offers) != 1 || offers[0].Offer.PriceAmount == nil || *offers[0].Offer.PriceAmount != 98_000_000 {
		t.Fatalf("initial listing: %+v", offers)
	}
	if len(matches) != 1 || matches[0].OfferID != offers[0].Offer.ID {
		t.Fatalf("initial match: %+v", matches)
	}
	current := f.onlyOffer(t)
	initialMatchID := matches[0].ID
	initialDraft := f.activeDraft(t, current.ID)
	if f.countRows(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, fmt.Sprintf("%d_50", scenarioLinkedPeer)) != 0 {
		t.Fatal("linked discussion reply created an offer")
	}

	// 4. The buyer APIs expose the initial listing and its version-bound match.
	initialMatch := f.apiMatches(t)[0]
	if initialMatch.OfferContentHash == "" || initialMatch.OfferRevisionAt == nil || initialMatch.InterestVersion == nil {
		t.Fatalf("initial match is not version-bound: %+v", initialMatch)
	}

	// 5. A worker-applied edit republishes the same offer identity, invalidates
	// the old draft and makes the new price visible through the API.
	editOneRevision := initialRevision.Add(5 * time.Minute)
	editOne := *f.msg
	editOne.TelegramMessageID = 30
	editOne.TelegramChatID = scenarioParentPeer
	editOne.TelegramPeerID = scenarioParentPeer
	editOne.SourceID = f.source.ID.String()
	editOne.ChatTitle = f.source.Title
	editOne.MessageText = "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۵ میلیون تومان تهران موجودی ۳ عدد"
	editOne.MessageDate = initialRevision
	editOne.EditedDate = &editOneRevision
	f.run(t, &editOne)
	offers = f.apiOffers(t)
	matches = f.apiMatches(t)
	if len(offers) != 1 || offers[0].Offer.ID != current.ID ||
		offers[0].Offer.PriceAmount == nil || *offers[0].Offer.PriceAmount != 95_000_000 {
		t.Fatalf("edit did not update the current offer: %+v", offers)
	}
	if len(matches) != 1 || matches[0].ID != initialMatchID || matches[0].OfferRevisionAt == nil ||
		!matches[0].OfferRevisionAt.Equal(editOneRevision) {
		t.Fatalf("edit did not rebind the current match: %+v", matches)
	}
	if f.countRows(t, `SELECT COUNT(*) FROM conversations WHERE id=$1 AND state='CLOSED' AND invalidated_at IS NOT NULL`, initialDraft) != 1 {
		t.Fatal("edit did not invalidate the old draft")
	}

	// 6. A lost Redis entry after the dispatch marker is republished by the
	// reconciler; applying it once leaves one offer and one match row.
	editTwoRevision := editOneRevision.Add(5 * time.Minute)
	editTwo := scenarioDomainMessage(30, "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۴ میلیون تومان تهران", initialRevision, &editTwoRevision)
	editTwo.SourceID = f.source.ID.String()
	lostID := f.seedMessage(t, editTwo)
	if err := f.redis.Rdb.XDel(ctx, f.stream, lostID).Err(); err != nil {
		t.Fatal(err)
	}
	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil || report.Republished != 1 {
		t.Fatalf("lost queue entry: %+v err=%v", report, err)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, scenarioParentPeer, 30)
	if err != nil || stored.DispatchStreamID == "" || stored.DispatchStreamID == lostID {
		t.Fatalf("republished dispatch marker: %+v err=%v", stored, err)
	}
	if n := f.consumeNew(t, "scenario-republication-worker"); n != 1 {
		t.Fatalf("consumed %d republished entries, want 1", n)
	}
	offers = f.apiOffers(t)
	if len(offers) != 1 || offers[0].Offer.PriceAmount == nil || *offers[0].Offer.PriceAmount != 94_000_000 {
		t.Fatalf("republished revision effects: %+v", offers)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1`, current.ID); n != 1 {
		t.Fatalf("republished revision duplicated match rows: %d", n)
	}

	// 7. A crashed worker leaves its revision pending. Reconciliation defers,
	// then a replacement consumer reclaims and applies the next edit once.
	editThreeRevision := editTwoRevision.Add(5 * time.Minute)
	editThree := scenarioDomainMessage(30, "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۳ میلیون تومان تهران", initialRevision, &editThreeRevision)
	editThree.SourceID = f.source.ID.String()
	pendingID := f.seedMessage(t, editThree)
	pendingRaw, err := f.messages.GetByChatAndMessageID(ctx, scenarioParentPeer, 30)
	if err != nil || pendingRaw.DispatchStreamID != pendingID {
		t.Fatalf("pending dispatch marker: %+v err=%v", pendingRaw, err)
	}
	read, err := f.redis.Rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: f.group, Consumer: "crashed-scenario-worker", Streams: []string{f.stream, ">"}, Count: 1, Block: -1,
	}).Result()
	if err != nil || len(read) != 1 || len(read[0].Messages) != 1 || read[0].Messages[0].ID != pendingID {
		t.Fatalf("crashed worker did not claim the target revision: %+v err=%v", read, err)
	}
	report, err = f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil || report.Deferred != 1 || report.Republished != 0 {
		t.Fatalf("pending work handling: %+v err=%v", report, err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	finished := make(chan struct{})
	calls := 0
	go func() {
		_ = queue.NewConsumer(f.redis, f.stream, f.group, "replacement-scenario-worker", 1).Start(runCtx,
			func(c context.Context, id string, payload *queue.StreamPayload) error {
				calls++
				if err := f.processor.ProcessStreamMessage(c, id, payload); err != nil {
					return err
				}
				cancel()
				return nil
			})
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(14 * time.Second):
		t.Fatal("replacement consumer did not reclaim pending work")
	}
	if calls != 1 {
		t.Fatalf("replacement consumer calls=%d, want 1", calls)
	}
	if pending, err := f.redis.Rdb.XPending(ctx, f.stream, f.group).Result(); err != nil || pending.Count != 0 {
		t.Fatalf("pending entries after reclaim: %+v err=%v", pending, err)
	}
	offers = f.apiOffers(t)
	if len(offers) != 1 || offers[0].Offer.PriceAmount == nil || *offers[0].Offer.PriceAmount != 93_000_000 {
		t.Fatalf("reclaimed revision effects: %+v", offers)
	}
	editThreeDraft := f.activeDraft(t, current.ID)

	// 8. The current revision has an approved draft and a queued prompt.
	f.approveAndQueue(t, current, editThreeDraft)
	if f.countRows(t, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='queued'`, editThreeDraft) != 1 {
		t.Fatal("approved revision did not queue exactly one prompt")
	}

	// 9. Expiry invalidates the current match, closes the approved draft,
	// cancels its outbound prompt and removes the listing from buyer reads.
	if _, err := f.db.Pool.Exec(ctx, `UPDATE offers SET listing_expires_at=NOW()-INTERVAL '1 minute' WHERE id=$1`, current.ID); err != nil {
		t.Fatal(err)
	}
	if retired, err := f.offers.RetireExpired(ctx); err != nil || retired != 1 {
		t.Fatalf("retire expired: %d err=%v", retired, err)
	}
	status, matchReason, draftState, matchInvalidated, draftInvalidated, cancelled := f.offerState(t, current.ID)
	if status != "expired" || !matchInvalidated || matchReason != "listing_expired" ||
		draftState != "CLOSED" || !draftInvalidated || cancelled != 1 {
		t.Fatalf("expiry invalidation: status=%s match=%s/%v draft=%s/%v cancelled=%d",
			status, matchReason, matchInvalidated, draftState, draftInvalidated, cancelled)
	}
	if len(f.apiOffers(t)) != 0 || len(f.apiMatches(t)) != 0 {
		t.Fatal("expired listing remained visible through buyer APIs")
	}

	// 10. A 45-day-old active offer forces a long recovery window; parent and
	// linked gap callbacks collapse onto one fenced recovery crawl.
	oldRevision := now.Add(-45 * 24 * time.Hour)
	oldOffer := f.seedListing(t, 31, "scenario-old", 80_000_000, oldRevision)
	repo := postgres.NewTelegramSourceRepo(f.db)
	if err := repo.MarkPeerGap(ctx, scenarioParentPeer); err != nil {
		t.Fatal(err)
	}
	if err := repo.MarkPeerGap(ctx, scenarioLinkedPeer); err != nil {
		t.Fatal(err)
	}
	fenced, generation := f.sourceGap(t)
	recovery, err := f.crawls.Latest(ctx, f.source.ID)
	if err != nil || recovery == nil {
		t.Fatalf("recovery crawl: %+v err=%v", recovery, err)
	}
	if !fenced || generation != 1 || recovery.Status != "queued" || recovery.StartAt.After(oldRevision) {
		t.Fatalf("long gap not fenced at oldest active offer: fenced=%v generation=%d job=%+v",
			fenced, generation, recovery)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM source_crawls WHERE source_id=$1 AND status IN ('queued','running','paused','waiting')`, f.source.ID); n != 1 {
		t.Fatalf("duplicate recovery crawls: %d", n)
	}

	// 11. Recovery observes only the messages still in history. The absent old
	// offer is retired with its match/draft and the fence clears.
	recoveredParent := scenarioParentMessage(30, editThree.MessageText, initialRevision, &editThreeRevision)
	recoveryJob, err := telegram.RunSyntheticCrawl(ctx, telegram.SyntheticCrawlOptions{
		Config: f.cfg, DB: f.db, Messages: f.messages, Redis: f.redis, Stream: f.stream,
		SourceID: f.source.ID, Parent: map[int][]*tg.Message{0: {recoveredParent}},
		Linked: map[int][]*tg.Message{0: {linkedReply}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if recoveryJob.Status != "completed" || !recoveryJob.ParentComplete || !recoveryJob.LinkedComplete {
		t.Fatalf("recovery did not complete: %+v", recoveryJob)
	}
	if n := f.observations(t, recoveryJob.ID); n != 2 {
		t.Fatalf("recovery observations=%d, want 2", n)
	}
	status, matchReason, draftState, matchInvalidated, draftInvalidated, _ = f.offerState(t, oldOffer.ID)
	if status != "expired" || !matchInvalidated || matchReason != "source_message_missing_after_reconciliation" ||
		draftState != "CLOSED" || !draftInvalidated {
		t.Fatalf("absent offer retirement: status=%s match=%s/%v draft=%s/%v",
			status, matchReason, matchInvalidated, draftState, draftInvalidated)
	}
	if fenced, _ = f.sourceGap(t); fenced {
		t.Fatal("completed recovery left the source fenced")
	}

	// 12. A recovery whose linked access hash was revoked fails closed without
	// advancing cursors or invalidating live work.
	liveRevision := now.Add(-time.Hour)
	liveOffer := f.seedListing(t, 32, "scenario-live", 81_000_000, liveRevision)
	if err := repo.MarkPeerGap(ctx, scenarioParentPeer); err != nil {
		t.Fatal(err)
	}
	f.setLinkedHash(t, 0)
	failedJob, err := telegram.RunSyntheticCrawl(ctx, telegram.SyntheticCrawlOptions{
		Config: f.cfg, DB: f.db, Messages: f.messages, Redis: f.redis, Stream: f.stream,
		SourceID: f.source.ID, Parent: map[int][]*tg.Message{0: {recoveredParent}},
		Linked: map[int][]*tg.Message{0: {linkedReply}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if failedJob.Status != "failed" || failedJob.OffsetID != 0 || failedJob.LinkedOffsetID != 0 ||
		failedJob.ParentComplete || failedJob.LinkedComplete || failedJob.LastError == "" {
		t.Fatalf("revoked linked peer did not fail closed: %+v", failedJob)
	}
	if fenced, _ = f.sourceGap(t); !fenced {
		t.Fatal("failed recovery cleared the gap fence")
	}
	status, _, draftState, matchInvalidated, draftInvalidated, _ = f.offerState(t, liveOffer.ID)
	if status != "active" || matchInvalidated || draftState != "AWAITING_APPROVAL" || draftInvalidated {
		t.Fatalf("failed recovery damaged live work: status=%s matchInvalidated=%v draft=%s/%v",
			status, matchInvalidated, draftState, draftInvalidated)
	}

	// 13. Restoring access and retrying the same failed job completes recovery,
	// retires the now-unobserved live offer and clears the fence.
	f.setLinkedHash(t, 987654321012345678)
	if _, err := f.crawls.Control(ctx, f.source.ID, failedJob.ID, "retry"); err != nil {
		t.Fatal(err)
	}
	retriedJob, err := telegram.RunSyntheticCrawl(ctx, telegram.SyntheticCrawlOptions{
		Config: f.cfg, DB: f.db, Messages: f.messages, Redis: f.redis, Stream: f.stream,
		SourceID: f.source.ID, Parent: map[int][]*tg.Message{0: {recoveredParent}},
		Linked: map[int][]*tg.Message{0: {linkedReply}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if retriedJob.ID != failedJob.ID || retriedJob.Status != "completed" ||
		!retriedJob.ParentComplete || !retriedJob.LinkedComplete {
		t.Fatalf("retried recovery did not complete: %+v", retriedJob)
	}
	status, matchReason, draftState, matchInvalidated, draftInvalidated, _ = f.offerState(t, liveOffer.ID)
	if status != "expired" || !matchInvalidated || matchReason != "source_message_missing_after_reconciliation" ||
		draftState != "CLOSED" || !draftInvalidated {
		t.Fatalf("retried recovery retirement: status=%s match=%s/%v draft=%s/%v",
			status, matchReason, matchInvalidated, draftState, draftInvalidated)
	}
	if fenced, _ = f.sourceGap(t); fenced {
		t.Fatal("retried recovery left the source fenced")
	}

	// 14. An offline deletion of a fresh live listing withdraws the offer,
	// invalidates its match/draft, cancels the queued prompt and hides it.
	deleteBase := now.Add(-3 * time.Minute)
	deleteMsg := scenarioDomainMessage(34, "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۰ میلیون تومان تهران", deleteBase, nil)
	deleteMsg.SourceID = f.source.ID.String()
	f.run(t, deleteMsg)
	offers = f.apiOffers(t)
	if len(offers) != 1 {
		t.Fatalf("fresh listing not visible before deletion: %+v", offers)
	}
	deletedOffer := &offers[0].Offer
	deletedDraft := f.activeDraft(t, deletedOffer.ID)
	f.approveAndQueue(t, deletedOffer, deletedDraft)
	deleteRevision := deleteBase.Add(time.Minute)
	offlineDelete := *deleteMsg
	offlineDelete.Deleted = true
	offlineDelete.EditedDate = &deleteRevision
	f.run(t, &offlineDelete)
	status, matchReason, draftState, matchInvalidated, draftInvalidated, cancelled = f.offerState(t, deletedOffer.ID)
	if status != "expired" || !matchInvalidated || matchReason != "listing_deleted" ||
		draftState != "CLOSED" || !draftInvalidated || cancelled != 1 {
		t.Fatalf("offline delete invalidation: status=%s match=%s/%v draft=%s/%v cancelled=%d",
			status, matchReason, matchInvalidated, draftState, draftInvalidated, cancelled)
	}
	if len(f.apiOffers(t)) != 0 || len(f.apiMatches(t)) != 0 {
		t.Fatal("deleted listing remained visible through buyer APIs")
	}

	// 15. Re-delivering the pre-deletion revision is stale and cannot resurrect
	// the listing.
	f.run(t, deleteMsg)
	if status, _, _, _, _, _ = f.offerState(t, deletedOffer.ID); status != "expired" {
		t.Fatalf("stale replay resurrected a deleted offer: %s", status)
	}
	if len(f.apiOffers(t)) != 0 {
		t.Fatal("stale replay made the deleted listing visible")
	}

	// 16. Repeated queue loss exhausts the bounded attempt budget, writes a
	// minimal dead letter and audits the exhaustion.
	exhaustedMsg := scenarioDomainMessage(35, "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۲ میلیون تومان تهران", now.Add(-2*time.Minute), nil)
	exhaustedMsg.SourceID = f.source.ID.String()
	exhaustedID := f.seedMessage(t, exhaustedMsg)
	if err := f.redis.Rdb.XDel(ctx, f.stream, exhaustedID).Err(); err != nil {
		t.Fatal(err)
	}
	f.rec.SetMaxAttempts(1)
	report, err = f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil || report.Republished != 1 {
		t.Fatalf("first bounded republication: %+v err=%v", report, err)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, scenarioParentPeer, 35)
	if err != nil || stored.ReconcileAttempts != 1 || stored.DispatchStreamID == "" {
		t.Fatalf("attempt state: %+v err=%v", stored, err)
	}
	if err := f.redis.Rdb.XDel(ctx, f.stream, stored.DispatchStreamID).Err(); err != nil {
		t.Fatal(err)
	}
	report, err = f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil || report.Exhausted != 1 || report.Republished != 0 {
		t.Fatalf("exhaustion: %+v err=%v", report, err)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, scenarioParentPeer, 35)
	if err != nil || !stored.ReconcileExhausted {
		t.Fatalf("exhaustion fence: %+v err=%v", stored, err)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM audit_logs WHERE actor_id='system:reconciler' AND action='raw.reconcile_exhausted'`); n != 1 {
		t.Fatalf("exhaustion audit entries: %d", n)
	}
	dead, err := f.redis.DeadLetters(ctx, f.stream+":dead", 10)
	if err != nil || len(dead) != 1 {
		t.Fatalf("dead letters: %d err=%v", len(dead), err)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, fmt.Sprintf("%d_35", scenarioParentPeer)); n != 0 {
		t.Fatalf("exhausted revision created %d offers", n)
	}

	// 17. Explicit audited replay republishes the raw revision and removes the
	// tombstone only after a successful state transition.
	replay, err := f.rec.ReplayDeadLetters(ctx, 10)
	if err != nil || replay.Replayed != 1 {
		t.Fatalf("dead-letter replay: %+v err=%v", replay, err)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM audit_logs WHERE actor_id='system:reconciler' AND action='raw.dead_letter_replayed'`); n != 1 {
		t.Fatalf("replay audit entries: %d", n)
	}
	if left, err := f.redis.Rdb.XLen(ctx, f.stream+":dead").Result(); err != nil || left != 0 {
		t.Fatalf("dead-letter tombstone survived replay: %d err=%v", left, err)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, scenarioParentPeer, 35)
	if err != nil || stored.ReconcileExhausted || stored.ReconcileAttempts != 0 || stored.DispatchStreamID == "" {
		t.Fatalf("replay did not clear the exhaustion state: %+v err=%v", stored, err)
	}

	// 18. Replayed work applies exactly once; replaying the tombstone again is
	// empty.
	f.processEntry(t, f.entry(t, stored.DispatchStreamID))
	offers = f.apiOffers(t)
	if len(offers) != 1 || offers[0].Offer.PriceAmount == nil || *offers[0].Offer.PriceAmount != 92_000_000 {
		t.Fatalf("replayed listing: %+v", offers)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, fmt.Sprintf("%d_35", scenarioParentPeer)); n != 1 {
		t.Fatalf("replayed revision created %d offers", n)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1`, offers[0].Offer.ID); n != 1 {
		t.Fatalf("replayed revision created %d matches", n)
	}
	if second, err := f.rec.ReplayDeadLetters(ctx, 10); err != nil || second.Read != 0 {
		t.Fatalf("second replay consumed tombstones: %+v err=%v", second, err)
	}

	// 19. Linked discussion traffic never gains the parent's source grant or
	// creates a listing, even after all recovery pages.
	linked, err = f.messages.GetByChatAndMessageID(ctx, scenarioLinkedPeer, 50)
	if err != nil || linked == nil || linked.SourceID != "" || linked.LinkedPostID == nil || *linked.LinkedPostID != 30 {
		t.Fatalf("linked reply provenance after recovery: %+v err=%v", linked, err)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, fmt.Sprintf("%d_50", scenarioLinkedPeer)); n != 0 {
		t.Fatalf("linked reply created %d offers", n)
	}

	// 20. The SQL watermark holds one latest revision for the edited parent
	// message; effects remain single-row while price history accumulates.
	var watermarkRevision time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT revision_at FROM source_message_revisions WHERE source_message_id=$1`,
		fmt.Sprintf("%d_30", scenarioParentPeer)).Scan(&watermarkRevision); err != nil {
		t.Fatal(err)
	}
	if !watermarkRevision.Equal(editThreeRevision) {
		t.Fatalf("watermark revision=%s, want %s", watermarkRevision, editThreeRevision)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, fmt.Sprintf("%d_30", scenarioParentPeer)); n != 1 {
		t.Fatalf("edited message has %d offers", n)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offer_match_results WHERE offer_id=$1`, current.ID); n != 1 {
		t.Fatalf("edited message has %d match rows", n)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM price_observations WHERE offer_id=$1`, current.ID); n != 4 {
		t.Fatalf("price observations=%d, want 4", n)
	}

	// 21. Final read state contains only the replayed listing. Prior offers,
	// matches, drafts and observations remain durable evidence.
	offers = f.apiOffers(t)
	matches = f.apiMatches(t)
	if len(offers) != 1 || len(matches) != 1 || matches[0].OfferID != offers[0].Offer.ID {
		t.Fatalf("final buyer state: offers=%+v matches=%+v", offers, matches)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offers WHERE source_id=$1`, f.source.ID); n != 5 {
		t.Fatalf("historical offer rows=%d, want 5", n)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM offer_match_results m JOIN offers o ON o.id=m.offer_id WHERE o.source_id=$1`, f.source.ID); n != 5 {
		t.Fatalf("historical match rows=%d, want 5", n)
	}
	if n := f.countRows(t, `SELECT COUNT(*) FROM conversations c JOIN offers o ON o.id=c.offer_id WHERE o.source_id=$1`, f.source.ID); n < 8 {
		t.Fatalf("historical draft rows=%d, want at least 8", n)
	}
}
