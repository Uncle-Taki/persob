//go:build audit

package audit_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/worker"
)

// A worker's Redis connection can disappear while its entry is pending. The
// stream and PEL survive, and a fresh connection reclaims and commits the same
// revision exactly once.
func TestB25RedisConnectionRestartReclaimsPendingWork(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002601, 601)
	id, err := f.producer.PublishMessage(ctx, f.msg)
	if err != nil {
		t.Fatal(err)
	}
	f.setDispatch(t, id)
	if _, err := f.redis.Rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: f.group, Consumer: "worker-before-redis-restart",
		Streams: []string{f.stream, ">"}, Count: 1, Block: -1,
	}).Result(); err != nil {
		t.Fatal(err)
	}
	addr := os.Getenv("PERSO_AUDIT_REDIS_ADDR")
	if addr != "127.0.0.1:56389" {
		t.Fatal("refusing non-audit Redis endpoint")
	}
	old := f.redis
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := queue.Connect(ctx, addr, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	f.redis = restarted
	t.Cleanup(func() { _ = restarted.Close() })

	runCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	finished := make(chan struct{})
	calls := 0
	go func() {
		_ = queue.NewConsumer(restarted, f.stream, f.group, "worker-after-redis-restart", 1).Start(runCtx,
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
	case <-time.After(14 * time.Second):
		t.Fatal("restarted worker did not reclaim pending work")
	}
	if calls != 1 {
		t.Fatalf("restarted worker calls=%d, want 1", calls)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("reclaimed revision effects: offers=%d matches=%d, want 1/1", offers, matches)
	}
	pending, err := restarted.Rdb.XPending(ctx, f.stream, f.group).Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("pending entries after restart: %+v err=%v", pending, err)
	}
}

// A reconciler whose MongoDB connection stalls cannot advance or lose Redis
// work. Once durable Mongo access is available again, normal reconciliation
// republishes a lost queue entry from the raw row and commits it once.
func TestB25MongoOutageLeavesDurableWorkRecoverable(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002602, 602)
	id, err := f.producer.PublishMessage(ctx, f.msg)
	if err != nil {
		t.Fatal(err)
	}
	f.setDispatch(t, id)
	gate := newTCPGate(t, os.Getenv("PERSO_AUDIT_MONGO_URI"))
	defer gate.Close()
	gated, err := mongodb.Connect(ctx, gate.URL(), f.mongo.Database.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer gated.Close(context.Background())
	gatedRec := worker.NewReconciler(f.db, mongodb.NewMessagesRepo(gated), f.producer, f.redis, f.stream, f.group)

	gate.Hold()
	offlineCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if _, err := gatedRec.Reconcile(offlineCtx, time.Now(), 20); err == nil {
		t.Fatal("reconciler succeeded while its MongoDB connection was stalled")
	}
	if length, err := f.redis.Rdb.XLen(ctx, f.stream).Result(); err != nil || length != 1 {
		t.Fatalf("Mongo outage changed Redis work: length=%d err=%v", length, err)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored.ProcessingStatus == "processed" || stored.ReconcileAttempts != 0 {
		t.Fatalf("Mongo outage changed raw work: %+v err=%v", stored, err)
	}
	gate.Close()
	// The queue entry can still be lost independently while Mongo is down.
	// Recovery must use the durable raw row, not the stalled connection.
	if err := f.redis.Rdb.XDel(ctx, f.stream, id).Err(); err != nil {
		t.Fatal(err)
	}

	report, err := f.rec.Reconcile(ctx, time.Now(), 20)
	if err != nil || report.Republished != 1 {
		t.Fatalf("recovery after Mongo outage: %+v err=%v", report, err)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored.DispatchStreamID == "" {
		t.Fatalf("recovery dispatch marker: %+v err=%v", stored, err)
	}
	f.processEntry(t, f.entry(t, stored.DispatchStreamID))
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("recovered revision effects: offers=%d matches=%d, want 1/1", offers, matches)
	}
}
