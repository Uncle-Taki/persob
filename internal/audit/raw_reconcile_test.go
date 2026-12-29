//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/matching"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/worker"
)

// B25 reconciliation fixture: one synthetic seller listing, one active buyer
// interest, and an isolated raw/stream/queue namespace.
type reconcileFixture struct {
	db       *postgres.DB
	mongo    *mongodb.DB
	redis    *queue.Client
	messages *mongodb.MessagesRepo
	producer *queue.Producer
	stream   string
	group    string
	source   *domain.TelegramSource
	product  *domain.Product
	msg      *domain.TelegramMessage
	proc     *worker.MessageProcessor
	rec      *worker.Reconciler
}

func newReconcileFixture(t *testing.T, peerID, messageID int64) *reconcileFixture {
	t.Helper()
	ctx := context.Background()
	f := &reconcileFixture{
		db: database(t, true), mongo: mongoFixture(t), redis: redisFixture(t),
		stream: "audit:reconcile:" + uuid.NewString(), group: "reconcile",
	}
	activeBuyer(t, f.db, buyerID, "b25_buyer")
	f.product = product(t, f.db, "iPhone 15 Pro")
	if err := postgres.NewInterestRepo(f.db).Create(ctx, &domain.Interest{
		UserID: buyerID, ProductID: f.product.ID, BuyEnabled: true}); err != nil {
		t.Fatal(err)
	}
	f.source = buyerSource(t, f.db, buyerID, peerID, "b25 synthetic source")
	f.messages = mongodb.NewMessagesRepo(f.mongo)
	revision := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Millisecond)
	f.msg = &domain.TelegramMessage{
		TelegramChatID: peerID, TelegramMessageID: messageID, TelegramPeerID: peerID,
		SourceID: f.source.ID.String(), SourceType: string(domain.TelegramSourceTypeSupergroup),
		ChatType: "supergroup", ChatTitle: "b25 synthetic source",
		SenderID: 7701, SenderType: "user", SenderDisplayName: "synthetic seller",
		MessageText: "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۸ میلیون تومان تهران",
		MessageDate: revision, ReceivedAt: revision,
	}
	if err := f.messages.UpsertMessage(ctx, f.msg); err != nil {
		t.Fatal(err)
	}
	if err := f.redis.EnsureConsumerGroup(ctx, f.stream, f.group); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.redis.Rdb.Del(context.Background(), f.stream) })
	f.producer = queue.NewProducer(f.redis, f.stream)
	f.proc = worker.NewMessageProcessor(&config.Config{}, f.messages, mongodb.NewExtractionRepo(f.mongo),
		nil, nil, matching.NewMatcher(postgres.NewProductRepo(f.db)), postgres.NewOfferRepo(f.db),
		postgres.NewProductRepo(f.db), postgres.NewInterestRepo(f.db), postgres.NewSellerProfileRepo(f.db),
		postgres.NewMatchResultRepo(f.db), nil, nil, nil)
	f.proc.SetSourceRepo(postgres.NewTelegramSourceRepo(f.db))
	f.rec = worker.NewReconciler(f.db, f.messages, f.producer, f.redis, f.stream, f.group)
	return f
}

func (f *reconcileFixture) setDispatch(t *testing.T, streamID string) {
	t.Helper()
	if err := f.messages.MarkDispatchedWithStream(context.Background(), f.msg, streamID); err != nil {
		t.Fatal(err)
	}
}

func (f *reconcileFixture) entry(t *testing.T, id string) redis.XMessage {
	t.Helper()
	entries, err := f.redis.Rdb.XRangeN(context.Background(), f.stream, id, id, 1).Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("stream entry %s: %v (entries=%d)", id, err, len(entries))
	}
	return entries[0]
}

func (f *reconcileFixture) processEntry(t *testing.T, entry redis.XMessage) {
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
		t.Fatal("fixture stream payload lost the raw message")
	}
	if err := f.proc.ProcessStreamMessage(context.Background(), entry.ID, &payload); err != nil {
		t.Fatal(err)
	}
	if err := f.redis.Rdb.XAck(context.Background(), f.stream, f.group, entry.ID).Err(); err != nil {
		t.Fatal(err)
	}
}

func (f *reconcileFixture) effectCounts(t *testing.T) (int, int) {
	t.Helper()
	var offers, matches int
	if err := f.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM offers WHERE source_message_id=$1`,
		fmt.Sprintf("%d_%d", f.msg.TelegramChatID, f.msg.TelegramMessageID)).Scan(&offers); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM offer_match_results WHERE user_id=$1`, buyerID).Scan(&matches); err != nil {
		t.Fatal(err)
	}
	return offers, matches
}

func (f *reconcileFixture) auditCount(t *testing.T, action string) int {
	t.Helper()
	var n int
	if err := f.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM audit_logs WHERE actor_id='system:reconciler' AND action=$1`, action).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A row marked dispatched whose Redis entry disappeared must be republished,
// then applied idempotently. Once processed, reconciliation neither rescans nor
// republishes it, and duplicate delivery is a no-op.
func TestQueueLossAfterDispatchMarkerConverges(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002501, 501)
	f.setDispatch(t, "1-1")

	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Republished != 1 {
		t.Fatalf("queue loss not republished: %+v", report)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored == nil {
		t.Fatal(err)
	}
	if stored.DispatchStreamID == "" || stored.DispatchStreamID == "1-1" {
		t.Fatalf("dispatch marker was not updated after republication: %q", stored.DispatchStreamID)
	}
	f.processEntry(t, f.entry(t, stored.DispatchStreamID))
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("republished revision effects: offers=%d matches=%d, want 1/1", offers, matches)
	}

	report, err = f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 0 || report.Republished != 0 {
		t.Fatalf("processed revision was reconciled again: %+v", report)
	}
	if f.auditCount(t, "raw.reconciled") != 1 {
		t.Fatal("republication was not audited exactly once")
	}

	// A duplicate delivery after commit is a no-op for effects.
	duplicate, err := f.producer.PublishMessage(ctx, f.msg)
	if err != nil {
		t.Fatal(err)
	}
	f.processEntry(t, f.entry(t, duplicate))
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("duplicate delivery duplicated effects: offers=%d matches=%d", offers, matches)
	}
}

// A review watermark is evidence for the exact revision it names. An older
// review row must not swallow a newer edit that still needs processing.
func TestOlderReviewWatermarkDoesNotSwallowNewerEdit(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002505, 505)
	var workspace uuid.UUID
	if err := f.db.Pool.QueryRow(ctx, `SELECT workspace_id FROM telegram_sources WHERE id=$1`, f.source.ID).Scan(&workspace); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `INSERT INTO source_message_revisions(
		source_message_id,workspace_id,revision_at,content_digest,status,review_reason,committed_at)
		VALUES($1,$2,$3,'old-digest','review','ambiguous_fixture',NOW())`,
		fmt.Sprintf("%d_%d", f.msg.TelegramChatID, f.msg.TelegramMessageID), workspace,
		f.msg.MessageDate.Add(-5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	f.setDispatch(t, "1-1")

	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Republished != 1 || report.Review != 0 {
		t.Fatalf("older review watermark swallowed a newer edit: %+v", report)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored.ProcessingStatus == domain.ProcessingStatusProcessed {
		t.Fatalf("newer edit was incorrectly converged: %+v (%v)", stored, err)
	}
}

// Concurrent reconcilers lease one raw revision: only one publishes.
func TestConcurrentReconcilersPublishOnce(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002506, 506)
	f.setDispatch(t, "1-1")
	type outcome struct {
		report worker.ReconcileReport
		err    error
	}
	results := make(chan outcome, 2)
	for i := 0; i < 2; i++ {
		go func() {
			report, err := f.rec.Reconcile(ctx, time.Now(), 20)
			results <- outcome{report, err}
		}()
	}
	var republished, deferred, failedTotal int
	for i := 0; i < 2; i++ {
		res := <-results
		if res.err != nil {
			t.Fatal(res.err)
		}
		republished += res.report.Republished
		deferred += res.report.Deferred
		failedTotal += res.report.Failed
	}
	if republished != 1 {
		t.Fatalf("concurrent reconcilers republished %d times, want 1", republished)
	}
	if failedTotal != 0 {
		t.Fatalf("concurrent reconciliation failed: %d", failedTotal)
	}
	if length, _ := f.redis.Rdb.XLen(ctx, f.stream).Result(); length != 1 {
		t.Fatalf("stream length=%d, want one entry", length)
	}
}

// A worker that crashes after claiming an entry leaves it pending. The
// reconciler defers instead of duplicating work, and a restarted consumer
// reclaims and commits the same revision once.
func TestCrashBeforeAckIsReclaimedNotDuplicated(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002502, 502)
	id, err := f.producer.PublishMessage(ctx, f.msg)
	if err != nil {
		t.Fatal(err)
	}
	f.setDispatch(t, id)
	if _, err := f.redis.Rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: f.group, Consumer: "dead-worker", Streams: []string{f.stream, ">"}, Count: 1, Block: -1,
	}).Result(); err != nil {
		t.Fatal(err)
	}

	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Deferred != 1 || report.Republished != 0 {
		t.Fatalf("pending work was not deferred: %+v", report)
	}
	if length, _ := f.redis.Rdb.XLen(ctx, f.stream).Result(); length != 1 {
		t.Fatalf("reconciler duplicated pending work: stream length=%d", length)
	}

	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	finished := make(chan struct{})
	calls := 0
	go func() {
		_ = queue.NewConsumer(f.redis, f.stream, f.group, "replacement", 1).Start(runCtx,
			func(c context.Context, id string, payload *queue.StreamPayload) error {
				calls++
				if err := f.proc.ProcessStreamMessage(c, id, payload); err != nil {
					return err
				}
				cancel()
				return nil
			})
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(12 * time.Second):
		t.Fatal("replacement consumer did not finish")
	}
	if calls != 1 {
		t.Fatalf("replacement consumer calls=%d, want 1", calls)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("reclaimed revision effects: offers=%d matches=%d, want 1/1", offers, matches)
	}
	entries, err := f.redis.Rdb.XRangeN(ctx, f.stream, id, id, 1).Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("original entry disappeared: %v", err)
	}
}

// The raw row can remain pending even though PostgreSQL committed the revision:
// a crash between the SQL commit and the Mongo status write. Reconciliation
// trusts the watermark and converges without publishing or duplicating effects.
func TestSQLWatermarkConvergesWithoutRepublication(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002503, 503)
	if err := f.proc.ProcessStreamMessage(ctx, "direct", &queue.StreamPayload{
		Message: f.msg, TelegramChatID: f.msg.TelegramChatID,
		TelegramMessageID: f.msg.TelegramMessageID,
	}); err != nil {
		t.Fatal(err)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("direct revision effects: offers=%d matches=%d", offers, matches)
	}
	// Simulate losing the Mongo status/dispatch marker writes after commit.
	if _, err := f.mongo.Database.Collection("telegram_messages").UpdateOne(ctx,
		map[string]any{"telegram_chat_id": f.msg.TelegramChatID, "telegram_message_id": f.msg.TelegramMessageID},
		map[string]any{"$set": map[string]any{
			"processing_status": domain.ProcessingStatusPending,
			"dispatch_pending":  false, "dispatch_stream_id": "1-1",
			"reconcile_attempts": 0, "reconcile_exhausted": false,
		}, "$unset": map[string]any{"reconcile_claim_until": ""}}); err != nil {
		t.Fatal(err)
	}

	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Converged != 1 || report.Republished != 0 {
		t.Fatalf("watermark did not converge: %+v", report)
	}
	if length, _ := f.redis.Rdb.XLen(ctx, f.stream).Result(); length != 0 {
		t.Fatalf("converged revision was republished: %d entries", length)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored.ProcessingStatus != domain.ProcessingStatusProcessed {
		t.Fatalf("raw status did not converge: %+v (%v)", stored, err)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("convergence duplicated effects: offers=%d matches=%d", offers, matches)
	}
}

// A SQL timestamp alone cannot prove that Mongo dispatched the same payload:
// same-time edits with different bytes must reach the revision conflict path.
func TestEqualTimestampRawConflictIsNotConverged(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002506, 506)
	if err := f.proc.ProcessStreamMessage(ctx, "direct-original", &queue.StreamPayload{
		Message: f.msg, TelegramChatID: f.msg.TelegramChatID,
		TelegramMessageID: f.msg.TelegramMessageID,
	}); err != nil {
		t.Fatal(err)
	}
	changed := *f.msg
	changed.MessageText = "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۱۲۰ میلیون تومان تهران"
	if outcome, err := f.messages.UpsertMessageWithOutcome(ctx, &changed); err != nil || outcome != domain.IngestUpdated {
		t.Fatalf("same-time raw edit outcome=%q err=%v", outcome, err)
	}

	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil || report.Converged != 0 || report.Republished != 1 {
		t.Fatalf("equal-time changed payload was incorrectly converged: %+v %v", report, err)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored == nil || stored.DispatchStreamID == "" {
		t.Fatalf("reconciled raw revision missing: %+v %v", stored, err)
	}
	f.processEntry(t, f.entry(t, stored.DispatchStreamID))
	var status string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM source_message_revisions WHERE source_message_id=$1`, fmt.Sprintf("%d_%d", f.msg.TelegramChatID, f.msg.TelegramMessageID)).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "review" {
		t.Fatalf("equal-time different payload status=%q, want review", status)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("same-time conflict created duplicate effects: offers=%d matches=%d", offers, matches)
	}
}

// Repeated queue loss exhausts the bounded attempt budget, emits a minimal
// dead letter and an audit alert, and refuses further automatic publication.
// Explicit replay is audited, restores the row, deletes the tombstone, and the
// redelivered revision applies exactly once.
func TestExhaustionAlertsAndAuditedReplay(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002504, 504)
	f.rec.SetMaxAttempts(1)
	f.setDispatch(t, "1-1")

	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Republished != 1 {
		t.Fatalf("first bounded attempt did not publish: %+v", report)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored.ReconcileAttempts != 1 {
		t.Fatalf("attempt counter: %+v (%v)", stored, err)
	}
	// Lose the republished entry too. The next pass must stop automatically.
	if err := f.redis.Rdb.XDel(ctx, f.stream, stored.DispatchStreamID).Err(); err != nil {
		t.Fatal(err)
	}
	report, err = f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if report.Exhausted != 1 || report.Republished != 0 {
		t.Fatalf("attempt budget was not enforced: %+v", report)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || !stored.ReconcileExhausted {
		t.Fatalf("exhaustion fence missing: %+v (%v)", stored, err)
	}
	if f.auditCount(t, "raw.reconcile_exhausted") != 1 {
		t.Fatal("exhaustion was not audited")
	}
	dead, err := f.redis.DeadLetters(ctx, f.stream+":dead", 10)
	if err != nil || len(dead) != 1 {
		t.Fatalf("dead letter missing: %v (%d)", err, len(dead))
	}
	for _, forbidden := range []string{"payload", "entry", "message_text", "text"} {
		if _, ok := dead[0].Values[forbidden]; ok {
			t.Fatalf("dead letter leaked %q: %v", forbidden, dead[0].Values)
		}
	}
	if reason, _ := dead[0].Values["reason"].(string); reason != "reconcile_attempts_exhausted" {
		t.Fatalf("dead-letter reason=%q", reason)
	}
	// Simulate a crash after Redis publication but before Mongo/audit cleanup.
	// Retrying must reuse the same live stream row instead of duplicating work.
	firstReplayID, err := f.producer.PublishMessageOnce(ctx, f.msg, domain.RevisionKey(f.msg))
	if err != nil {
		t.Fatal(err)
	}
	secondReplayID, err := f.producer.PublishMessageOnce(ctx, f.msg, domain.RevisionKey(f.msg))
	if err != nil || secondReplayID != firstReplayID {
		t.Fatalf("idempotent replay IDs %q and %q: %v", firstReplayID, secondReplayID, err)
	}
	if length, _ := f.redis.Rdb.XLen(ctx, f.stream).Result(); length != 1 {
		t.Fatalf("partial replay retry duplicated queue work: %d entries", length)
	}

	replay, err := f.rec.ReplayDeadLetters(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if replay.Replayed != 1 {
		t.Fatalf("dead letter not replayed: %+v", replay)
	}
	if f.auditCount(t, "raw.dead_letter_replayed") != 1 {
		t.Fatal("replay was not audited")
	}
	if left, _ := f.redis.Rdb.XLen(ctx, f.stream+":dead").Result(); left != 0 {
		t.Fatalf("dead-letter tombstone survived replay: %d", left)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored.ReconcileExhausted || stored.ReconcileAttempts != 0 || stored.DispatchStreamID == "" {
		t.Fatalf("replay did not clear the exhaustion fence: %+v (%v)", stored, err)
	}
	f.processEntry(t, f.entry(t, stored.DispatchStreamID))
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("replayed revision effects: offers=%d matches=%d", offers, matches)
	}
	// Replaying the same revision again is a no-op for effects.
	if err := f.proc.ProcessStreamMessage(ctx, "duplicate", &queue.StreamPayload{
		Message: f.msg, TelegramChatID: f.msg.TelegramChatID, TelegramMessageID: f.msg.TelegramMessageID,
	}); err != nil {
		t.Fatal(err)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("duplicate replay duplicated effects: offers=%d matches=%d", offers, matches)
	}
	if second, err := f.rec.ReplayDeadLetters(ctx, 10); err != nil || second.Read != 0 {
		t.Fatalf("replay consumed tombstones more than once: %+v (%v)", second, err)
	}
}

func TestReplaySupersededTombstoneResolvesVisibly(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002507, 507)
	f.rec.SetMaxAttempts(1)
	f.setDispatch(t, "1-1")
	if report, err := f.rec.Reconcile(ctx, time.Now(), 20); err != nil || report.Republished != 1 {
		t.Fatalf("first reconciliation: %+v %v", report, err)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored == nil {
		t.Fatalf("load raw row: %+v %v", stored, err)
	}
	if err = f.redis.Rdb.XDel(ctx, f.stream, stored.DispatchStreamID).Err(); err != nil {
		t.Fatal(err)
	}
	if report, err := f.rec.Reconcile(ctx, time.Now(), 20); err != nil || report.Exhausted != 1 {
		t.Fatalf("exhaust raw revision: %+v %v", report, err)
	}
	changed := *f.msg
	changed.MessageText += " (edited)"
	if outcome, err := f.messages.UpsertMessageWithOutcome(ctx, &changed); err != nil || outcome != domain.IngestUpdated {
		t.Fatalf("update raw revision: outcome=%q err=%v", outcome, err)
	}
	replay, err := f.rec.ReplayDeadLetters(ctx, 10)
	if err != nil || replay.Missing != 1 || replay.Replayed != 0 {
		t.Fatalf("superseded tombstone result: %+v %v", replay, err)
	}
	if left, _ := f.redis.Rdb.XLen(ctx, f.stream+":dead").Result(); left != 0 {
		t.Fatalf("superseded tombstone was not resolved: %d remain", left)
	}
	if f.auditCount(t, "raw.dead_letter_superseded") != 1 {
		t.Fatal("superseded tombstone resolution was not visible in audit")
	}
	if length, _ := f.redis.Rdb.XLen(ctx, f.stream).Result(); length != 0 {
		t.Fatalf("superseded revision was enqueued: %d entries", length)
	}
}
