//go:build audit

package mongodb

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"go.mongodb.org/mongo-driver/bson"
)

func dedupFixture(t *testing.T) *MessagesRepo {
	t.Helper()
	uri := os.Getenv("PERSO_AUDIT_MONGO_URI")
	if uri == "" {
		t.Skip("PERSO_AUDIT_MONGO_URI unavailable")
	}
	if uri != "mongodb://127.0.0.1:57039" {
		t.Fatal("refusing non-audit MongoDB endpoint")
	}
	ctx := context.Background()
	db, err := Connect(ctx, uri, "audit_"+strings.ReplaceAll(uuid.NewString(), "-", ""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Database.Drop(ctx); _ = db.Close(ctx) })
	// Connect is intentionally read-only startup. This fixture owns a fresh
	// disposable database, so it must explicitly prepare the collections and
	// unique/query indexes before exercising the production write path.
	if err := db.Prepare(ctx, 0); err != nil {
		t.Fatal(err)
	}
	return NewMessagesRepo(db)
}

func TestHistoryDuplicatePreservesProcessingAndDispatch(t *testing.T) {
	r := dedupFixture(t)
	ctx := context.Background()
	date := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)
	msg := &domain.TelegramMessage{TelegramChatID: -10, TelegramMessageID: 5, MessageDate: date, ReceivedAt: date, MessageText: "original"}
	checkIngest(t, r, msg, domain.IngestInserted)
	if err := r.UpdateProcessingStatus(ctx, -10, 5, domain.ProcessingStatusProcessed); err != nil {
		t.Fatal(err)
	}
	if err := r.MarkDispatched(ctx, msg); err != nil {
		t.Fatal(err)
	}
	expiry := date.Add(48 * time.Hour)
	_, err := r.coll.UpdateOne(ctx, bson.M{"telegram_message_id": 5}, bson.M{"$set": bson.M{"expires_at": expiry}})
	if err != nil {
		t.Fatal(err)
	}
	msg.ReceivedAt = date.Add(time.Hour)
	checkIngest(t, r, msg, domain.IngestUnchanged)
	assertDedupState(t, r, msg, domain.ProcessingStatusProcessed, false, true)
	stored, err := r.GetByChatAndMessageID(ctx, -10, 5)
	if err != nil {
		t.Fatal(err)
	}
	if !stored.ReceivedAt.Equal(date) || stored.OriginalMessageText != "original" {
		t.Fatalf("first-seen evidence changed: %+v", stored)
	}

	edit := date.Add(time.Minute)
	msg.EditedDate, msg.MessageText = &edit, "edited"
	checkIngest(t, r, msg, domain.IngestUpdated)
	assertDedupState(t, r, msg, domain.ProcessingStatusPending, true, false)
	if err := r.UpdateProcessingStatus(ctx, -10, 5, domain.ProcessingStatusProcessing); err != nil {
		t.Fatal(err)
	}
	if err := r.MarkDispatched(ctx, msg); err != nil {
		t.Fatal(err)
	}
	checkIngest(t, r, msg, domain.IngestUnchanged)
	assertDedupState(t, r, msg, domain.ProcessingStatusProcessing, false, false)
	stale := *msg
	stale.EditedDate, stale.MessageText = nil, "original"
	checkIngest(t, r, &stale, domain.IngestStale)
	assertDedupState(t, r, msg, domain.ProcessingStatusProcessing, false, false)
	stored, err = r.GetByChatAndMessageID(ctx, -10, 5)
	if err != nil || stored.MessageText != "edited" || stored.OriginalMessageText != "original" || stored.EditedDate == nil || !stored.EditedDate.Equal(edit) {
		t.Fatalf("stale delivery replaced edit: %+v %v", stored, err)
	}
}

func TestDeletionWinsEqualRevisionAndHasIndependentDispatch(t *testing.T) {
	r := dedupFixture(t)
	ctx := context.Background()
	date := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)
	msg := &domain.TelegramMessage{TelegramChatID: -10, TelegramMessageID: 5, MessageDate: date, EditedDate: &date, MessageText: "body"}
	checkIngest(t, r, msg, domain.IngestInserted)
	deleted := *msg
	deleted.Deleted = true
	deleted.ProcessingStatus = domain.ProcessingStatusProcessed
	checkIngest(t, r, &deleted, domain.IngestUpdated)
	// An in-flight acknowledgement of the live revision must not clear deletion.
	if err := r.MarkDispatched(ctx, msg); err != nil {
		t.Fatal(err)
	}
	assertDedupState(t, r, &deleted, domain.ProcessingStatusPending, true, false)
	checkIngest(t, r, msg, domain.IngestStale)
	got, err := r.GetByChatAndMessageID(ctx, -10, 5)
	if err != nil || !got.Deleted {
		t.Fatalf("tombstone resurrected: %+v %v", got, err)
	}
	checkIngest(t, r, &deleted, domain.IngestUnchanged)
	if err := r.MarkDispatched(ctx, &deleted); err != nil {
		t.Fatal(err)
	}
	assertDedupState(t, r, &deleted, domain.ProcessingStatusPending, false, false)
}

func TestConcurrentDuplicateInsertHasOneWinner(t *testing.T) {
	r := dedupFixture(t)
	date := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)
	const deliveries = 20
	outcomes := make(chan domain.IngestOutcome, deliveries)
	errs := make(chan error, deliveries)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < deliveries; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			msg := &domain.TelegramMessage{TelegramChatID: -10, TelegramMessageID: 5, MessageDate: date, MessageText: "same"}
			outcome, err := r.UpsertMessageWithOutcome(context.Background(), msg)
			outcomes <- outcome
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(outcomes)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	inserted, unchanged := 0, 0
	for outcome := range outcomes {
		switch outcome {
		case domain.IngestInserted:
			inserted++
		case domain.IngestUnchanged:
			unchanged++
		default:
			t.Fatalf("unexpected duplicate outcome %q", outcome)
		}
	}
	if inserted != 1 || unchanged != deliveries-1 {
		t.Fatalf("inserted=%d unchanged=%d", inserted, unchanged)
	}
	count, err := r.coll.CountDocuments(context.Background(), bson.M{})
	if err != nil || count != 1 {
		t.Fatalf("unique identity count=%d err=%v", count, err)
	}
	// Identical repost text on another Telegram message is a separate record.
	checkIngest(t, r, &domain.TelegramMessage{TelegramChatID: -10, TelegramMessageID: 6, MessageDate: date, MessageText: "same"}, domain.IngestInserted)
}

func TestConcurrentHistoryAndLiveEditKeepLatestRevision(t *testing.T) {
	r := dedupFixture(t)
	ctx := context.Background()
	date := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)
	msg := &domain.TelegramMessage{TelegramChatID: -10, TelegramMessageID: 5, MessageDate: date, MessageText: "first"}
	checkIngest(t, r, msg, domain.IngestInserted)
	const deliveries = 20
	start := make(chan struct{})
	errs := make(chan error, deliveries)
	var wg sync.WaitGroup
	for i := 0; i < deliveries; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			incoming := *msg
			if i%2 == 0 {
				edit := date.Add(time.Minute)
				incoming.EditedDate, incoming.MessageText = &edit, "latest"
			}
			_, err := r.UpsertMessageWithOutcome(ctx, &incoming)
			errs <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.GetByChatAndMessageID(ctx, -10, 5)
	if err != nil || got.MessageText != "latest" || got.OriginalMessageText != "first" {
		t.Fatalf("racing history overwrote live edit: %+v %v", got, err)
	}
}

func checkIngest(t *testing.T, r *MessagesRepo, msg *domain.TelegramMessage, want domain.IngestOutcome) {
	t.Helper()
	got, err := r.UpsertMessageWithOutcome(context.Background(), msg)
	if err != nil || got != want {
		t.Fatalf("ingest outcome=%q want=%q err=%v", got, want, err)
	}
}

func assertDedupState(t *testing.T, r *MessagesRepo, msg *domain.TelegramMessage, status domain.ProcessingStatus, pending, expiry bool) {
	t.Helper()
	var doc struct {
		Status  domain.ProcessingStatus `bson:"processing_status"`
		Pending bool                    `bson:"dispatch_pending"`
		Hash    string                  `bson:"dispatch_hash"`
		Expiry  *time.Time              `bson:"expires_at"`
	}
	err := r.coll.FindOne(context.Background(), bson.M{"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID}).Decode(&doc)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Status != status || doc.Pending != pending || doc.Hash != domain.RevisionKey(msg) || (doc.Expiry != nil) != expiry {
		t.Fatalf("unexpected processing/dispatch/TTL state: %+v", doc)
	}
}
