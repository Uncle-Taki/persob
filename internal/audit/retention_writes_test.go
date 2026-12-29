//go:build audit

package audit_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"go.mongodb.org/mongo-driver/bson"
)

// B05 writer-level coverage: a worker-only deployment has no gateway retention
// loop. Every writer must therefore store its own deadline, and existing
// deadlines must survive a reconnect and a repeated startup configuration.
func TestRetentionDeadlinesWithoutGatewayMaintenance(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1002601, 601)
	window := 2 * 24 * time.Hour
	if err := f.mongo.ConfigureRetention(ctx, 2); err != nil {
		t.Fatal(err)
	}

	messageID := fmt.Sprintf("%d_%d", f.msg.TelegramChatID, f.msg.TelegramMessageID)

	// The fixture runs no gateway maintenance loop. Only the startup call
	// above executed before these writes. Mark the dispatch first, matching the
	// producer path that hands work to a worker.
	f.setDispatch(t, "1-1")
	if err := f.proc.ProcessStreamMessage(ctx, "1-1", &queue.StreamPayload{
		Message:           f.msg,
		TelegramChatID:    f.msg.TelegramChatID,
		TelegramMessageID: f.msg.TelegramMessageID,
		MessageText:       f.msg.MessageText,
		MessageDate:       f.msg.MessageDate,
		ReceivedAt:        f.msg.ReceivedAt,
	}); err != nil {
		t.Fatal(err)
	}

	near := func(label string, got *time.Time, base time.Time) {
		t.Helper()
		if got == nil {
			t.Fatalf("%s has no expires_at deadline", label)
		}
		want := base.UTC().Add(window)
		delta := got.Sub(want)
		if delta < -time.Second || delta > time.Second {
			t.Fatalf("%s deadline = %s, want %s (delta %s)", label, got.UTC(), want, delta)
		}
	}

	raw, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || raw == nil {
		t.Fatalf("load processed raw message: %v", err)
	}
	if raw.ProcessingStatus != domain.ProcessingStatusProcessed {
		t.Fatalf("raw status = %s", raw.ProcessingStatus)
	}
	near("processed raw message", raw.ExpiresAt, raw.ReceivedAt)

	extracted, err := mongodb.NewExtractionRepo(f.mongo).GetByMessageID(ctx, messageID)
	if err != nil || extracted == nil {
		t.Fatalf("load extracted message: %v", err)
	}
	near("extracted message", extracted.ExpiresAt, extracted.CreatedAt)

	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	llm := &domain.LLMExtraction{MessageID: messageID, CreatedAt: base}
	if err := mongodb.NewLLMExtractionsRepo(f.mongo).Save(ctx, llm); err != nil {
		t.Fatal(err)
	}
	near("llm extraction", llm.ExpiresAt, llm.CreatedAt)

	update := &domain.TelegramUpdate{UpdateID: 9001, EventType: "synthetic", ReceivedAt: base}
	if err := mongodb.NewUpdatesRepo(f.mongo).SaveUpdate(ctx, update); err != nil {
		t.Fatal(err)
	}
	near("telegram update", update.ExpiresAt, update.ReceivedAt)

	conversation := &domain.ConversationMessage{
		ConversationID: "retention-audit", Sender: domain.SenderAssistant,
		Text: "synthetic", SentAt: base,
	}
	if err := mongodb.NewConversationRepo(f.mongo).SaveMessage(ctx, conversation); err != nil {
		t.Fatal(err)
	}
	near("conversation message", conversation.ExpiresAt, conversation.SentAt)

	event := &domain.ConversationEvent{
		ConversationID: "retention-audit", EventType: "synthetic", Timestamp: base,
	}
	if err := mongodb.NewConversationEventsRepo(f.mongo).SaveEvent(ctx, event); err != nil {
		t.Fatal(err)
	}
	near("conversation event", event.ExpiresAt, event.Timestamp)

	pending := &domain.TelegramMessage{
		TelegramChatID: -1002601, TelegramMessageID: 602,
		MessageDate: base, ReceivedAt: base, MessageText: "pending synthetic",
	}
	if err := f.messages.UpsertMessage(ctx, pending); err != nil {
		t.Fatal(err)
	}
	pendingStored, err := f.messages.GetByChatAndMessageID(ctx, pending.TelegramChatID, pending.TelegramMessageID)
	if err != nil {
		t.Fatal(err)
	}
	if pendingStored.ExpiresAt != nil {
		t.Fatal("pending raw message must remain recoverable without a TTL deadline")
	}
	if err := f.messages.UpdateRevisionProcessingStatus(ctx, pending, domain.ProcessingStatusProcessing); err != nil {
		t.Fatal(err)
	}
	pendingStored, err = f.messages.GetByChatAndMessageID(ctx, pending.TelegramChatID, pending.TelegramMessageID)
	if err != nil {
		t.Fatal(err)
	}
	if pendingStored.ExpiresAt != nil {
		t.Fatal("processing raw message must remain recoverable without a TTL deadline")
	}
	if err := f.messages.MarkDispatched(ctx, pending); err != nil {
		t.Fatal(err)
	}
	if err := f.messages.UpdateRevisionProcessingStatus(ctx, pending, domain.ProcessingStatusProcessed); err != nil {
		t.Fatal(err)
	}
	pendingStored, err = f.messages.GetByChatAndMessageID(ctx, pending.TelegramChatID, pending.TelegramMessageID)
	if err != nil {
		t.Fatal(err)
	}
	near("directly completed raw message", pendingStored.ExpiresAt, pending.ReceivedAt)

	// Reverse order: the collector publishes first, the worker finishes before
	// the collector clears dispatch_pending. The marker-clearing update must
	// stamp the deadline itself; no gateway maintenance pass is running here.
	workerFirst := &domain.TelegramMessage{
		TelegramChatID: f.msg.TelegramChatID, TelegramMessageID: 603,
		TelegramPeerID: f.msg.TelegramPeerID, SourceID: f.msg.SourceID,
		SourceType: f.msg.SourceType, ChatType: f.msg.ChatType, ChatTitle: f.msg.ChatTitle,
		SenderID: 7702, SenderType: "user", SenderDisplayName: "synthetic seller two",
		MessageText: "فروش گوشی سامسونگ ۱۲۸ گیگ قیمت ۴۵ میلیون تومان تهران",
		MessageDate: base, ReceivedAt: base,
	}
	if err := f.messages.UpsertMessage(ctx, workerFirst); err != nil {
		t.Fatal(err)
	}
	if err := f.proc.ProcessStreamMessage(ctx, "1-2", &queue.StreamPayload{
		Message:           workerFirst,
		TelegramChatID:    workerFirst.TelegramChatID,
		TelegramMessageID: workerFirst.TelegramMessageID,
		MessageText:       workerFirst.MessageText,
		MessageDate:       workerFirst.MessageDate,
		ReceivedAt:        workerFirst.ReceivedAt,
	}); err != nil {
		t.Fatal(err)
	}
	workerStored, err := f.messages.GetByChatAndMessageID(ctx, workerFirst.TelegramChatID, workerFirst.TelegramMessageID)
	if err != nil || workerStored == nil {
		t.Fatalf("load worker-first raw message: %v", err)
	}
	if workerStored.ProcessingStatus != domain.ProcessingStatusProcessed {
		t.Fatalf("worker-first status = %s", workerStored.ProcessingStatus)
	}
	if workerStored.ExpiresAt != nil {
		t.Fatal("worker-first record must remain recoverable until the dispatch marker clears")
	}
	if err := f.messages.MarkDispatchedWithStream(ctx, workerFirst, "1-2"); err != nil {
		t.Fatal(err)
	}
	workerStored, err = f.messages.GetByChatAndMessageID(ctx, workerFirst.TelegramChatID, workerFirst.TelegramMessageID)
	if err != nil || workerStored == nil {
		t.Fatalf("reload worker-first raw message: %v", err)
	}
	if workerStored.ExpiresAt == nil {
		t.Fatal("clearing dispatch_pending left a completed record without a deadline")
	}
	near("worker-first completed raw message", workerStored.ExpiresAt, workerStored.ReceivedAt)

	for _, collection := range []string{
		"telegram_messages", "extracted_messages", "llm_extractions",
		"conversation_messages", "conversation_events", "telegram_updates",
	} {
		assertRetentionTTLIndex(t, f.mongo, collection)
	}

	// A reconnect plus the startup configuration must preserve an existing
	// deadline and immediately stamp new writes from a fresh repository.
	original := *raw.ExpiresAt
	uri := os.Getenv("PERSO_AUDIT_MONGO_URI")
	reopened, err := mongodb.ConnectPrepared(ctx, uri, f.mongo.Database.Name(), 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	rawAfter, err := mongodb.NewMessagesRepo(reopened).GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || rawAfter == nil {
		t.Fatalf("load raw message after reconnect: %v", err)
	}
	if rawAfter.ExpiresAt == nil || !rawAfter.ExpiresAt.Equal(original) {
		t.Fatalf("deadline changed across reconnect: before=%v after=%v", original, rawAfter.ExpiresAt)
	}
	postRestart := &domain.ConversationEvent{
		ConversationID: "retention-audit-restart", EventType: "synthetic", Timestamp: base,
	}
	if err := mongodb.NewConversationEventsRepo(reopened).SaveEvent(ctx, postRestart); err != nil {
		t.Fatal(err)
	}
	near("post-restart conversation event", postRestart.ExpiresAt, postRestart.Timestamp)
}

func assertRetentionTTLIndex(t *testing.T, db *mongodb.DB, collection string) {
	t.Helper()
	ctx := context.Background()
	cursor, err := db.Database.Collection(collection).Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var index bson.M
		if err := cursor.Decode(&index); err != nil {
			t.Fatal(err)
		}
		if index["name"] != "retention_expiry" {
			continue
		}
		seconds, ok := index["expireAfterSeconds"]
		if !ok {
			t.Fatalf("%s retention index has no expireAfterSeconds: %#v", collection, index)
		}
		switch value := seconds.(type) {
		case int32:
			if value != 0 {
				t.Fatalf("%s TTL seconds = %d", collection, value)
			}
		case int64:
			if value != 0 {
				t.Fatalf("%s TTL seconds = %d", collection, value)
			}
		default:
			t.Fatalf("%s TTL seconds type = %T", collection, seconds)
		}
		return
	}
	if err := cursor.Err(); err != nil {
		t.Fatal(err)
	}
	t.Fatalf("%s has no retention_expiry TTL index", collection)
}
