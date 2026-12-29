//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type p1jRetentionDoc struct {
	CorrelationID string     `json:"correlation_id"`
	Present       bool       `json:"present"`
	HasExpiresAt  bool       `json:"has_expires_at"`
	ExpiresAt     *time.Time `json:"expires_at,omitempty"`
}

type p1jRetentionScenario struct {
	Name       string                     `json:"name"`
	Before     map[string]p1jRetentionDoc `json:"before"`
	After      map[string]p1jRetentionDoc `json:"after"`
	AfterWait  map[string]p1jRetentionDoc `json:"after_wait"`
	TTLIndexes map[string]map[string]bool `json:"ttl_indexes"`
}

type p1jRetentionObservation struct {
	StartedAt   time.Time                        `json:"started_at"`
	WaitSeconds float64                          `json:"wait_seconds"`
	Scenarios   map[string]*p1jRetentionScenario `json:"scenarios"`
}

func p1jMongo(t *testing.T, label string) *mongodb.DB {
	t.Helper()
	uri := os.Getenv("PERSO_AUDIT_MONGO_URI")
	if uri == "" {
		t.Skip("PERSO_AUDIT_MONGO_URI unavailable")
	}
	if uri != "mongodb://127.0.0.1:57039" {
		t.Fatal("refusing non-audit MongoDB endpoint")
	}
	name := "p1j_" + label + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	db, err := mongodb.Connect(context.Background(), uri, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Database.Drop(context.Background())
		_ = db.Close(context.Background())
	})
	return db
}

func p1jSetTTLMonitorSleep(t *testing.T, db *mongodb.DB, seconds int) func() {
	t.Helper()
	ctx := context.Background()
	var before bson.M
	if err := db.Client.Database("admin").RunCommand(ctx, bson.D{{Key: "getParameter", Value: 1}, {Key: "ttlMonitorSleepSecs", Value: 1}}).Decode(&before); err != nil {
		t.Logf("could not read ttlMonitorSleepSecs: %v", err)
		return func() {}
	}
	if err := db.Client.Database("admin").RunCommand(ctx, bson.D{{Key: "setParameter", Value: 1}, {Key: "ttlMonitorSleepSecs", Value: seconds}}).Err(); err != nil {
		t.Logf("could not shorten disposable TTL monitor interval: %v", err)
		return func() {}
	}
	return func() {
		if value, ok := before["ttlMonitorSleepSecs"]; ok {
			_ = db.Client.Database("admin").RunCommand(ctx, bson.D{{Key: "setParameter", Value: 1}, {Key: "ttlMonitorSleepSecs", Value: value}}).Err()
		}
	}
}

func p1jLookup(db *mongodb.DB, collection string, filter bson.M) p1jRetentionDoc {
	ctx := context.Background()
	var doc bson.M
	err := db.Database.Collection(collection).FindOne(ctx, filter).Decode(&doc)
	if err == mongo.ErrNoDocuments {
		return p1jRetentionDoc{Present: false}
	}
	if err != nil {
		return p1jRetentionDoc{Present: false, CorrelationID: "error:" + err.Error()}
	}
	obs := p1jRetentionDoc{Present: true, CorrelationID: fmt.Sprint(doc["telegram_message_id"], doc["message_id"])}
	if value, ok := doc["expires_at"]; ok && value != nil {
		if expiry, ok := value.(primitiveDateTime); ok {
			t := expiry.Time().UTC()
			obs.HasExpiresAt = true
			obs.ExpiresAt = &t
		} else if parsed, ok := value.(time.Time); ok {
			t := parsed.UTC()
			obs.HasExpiresAt = true
			obs.ExpiresAt = &t
		} else {
			obs.HasExpiresAt = true
		}
	}
	return obs
}

// primitiveDateTime avoids importing primitive in the observation helper only
// for the common BSON date decode case.
type primitiveDateTime interface {
	Time() time.Time
}

func p1jTTLIndex(db *mongodb.DB, collection string) bool {
	ctx := context.Background()
	cursor, err := db.Database.Collection(collection).Indexes().List(ctx)
	if err != nil {
		return false
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var index bson.M
		if cursor.Decode(&index) != nil {
			continue
		}
		if index["name"] == "retention_expiry" {
			if _, ok := index["expireAfterSeconds"]; ok {
				return true
			}
		}
	}
	return false
}

func p1jSnapshot(db *mongodb.DB, refs map[string]struct {
	collection string
	filter     bson.M
}) map[string]p1jRetentionDoc {
	out := map[string]p1jRetentionDoc{}
	for name, ref := range refs {
		out[name] = p1jLookup(db, ref.collection, ref.filter)
	}
	return out
}

func p1jTTLIndexes(db *mongodb.DB, collections []string) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, collection := range collections {
		out[collection] = map[string]bool{"retention_expiry": p1jTTLIndex(db, collection)}
	}
	return out
}

func p1jRaw(chatID, messageID int64, text string, receivedAt time.Time, status domain.ProcessingStatus) *domain.TelegramMessage {
	return &domain.TelegramMessage{
		TelegramChatID: chatID, TelegramMessageID: messageID,
		TelegramPeerID: chatID, SourceType: "supergroup", ChatType: "supergroup",
		MessageText: text, MessageDate: receivedAt, ReceivedAt: receivedAt,
		ProcessingStatus: status,
	}
}

func p1jInsertRaw(t *testing.T, db *mongodb.DB, chatID, messageID int64, text string, receivedAt time.Time, status domain.ProcessingStatus) {
	t.Helper()
	doc := bson.M{
		"telegram_chat_id": chatID, "telegram_message_id": messageID,
		"message_text": text, "message_date": receivedAt, "received_at": receivedAt,
		"processing_status": status, "dispatch_pending": false,
		"created_at": receivedAt,
	}
	if _, err := db.Database.Collection("telegram_messages").InsertOne(context.Background(), doc); err != nil {
		t.Fatal(err)
	}
}

func p1jWarmRaw(t *testing.T, db *mongodb.DB, msg *domain.TelegramMessage, finish domain.ProcessingStatus) {
	t.Helper()
	ctx := context.Background()
	repo := mongodb.NewMessagesRepo(db)
	if err := repo.UpsertMessage(ctx, msg); err != nil {
		t.Fatal(err)
	}
	if err := repo.MarkDispatched(ctx, msg); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateRevisionProcessingStatus(ctx, msg, finish); err != nil {
		t.Fatal(err)
	}
}

func p1jCopyCollectionWithTTL(t *testing.T, src, dst *mongodb.DB, collection string) {
	t.Helper()
	ctx := context.Background()
	cursor, err := src.Database.Collection(collection).Find(ctx, bson.M{})
	if err != nil {
		t.Fatal(err)
	}
	var docs []interface{}
	for cursor.Next(ctx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			t.Fatal(err)
		}
		docs = append(docs, doc)
	}
	if err := cursor.Err(); err != nil {
		t.Fatal(err)
	}
	if err := cursor.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if len(docs) > 0 {
		if _, err := dst.Database.Collection(collection).InsertMany(ctx, docs); err != nil {
			t.Fatal(err)
		}
	}
	indexCursor, err := src.Database.Collection(collection).Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer indexCursor.Close(ctx)
	for indexCursor.Next(ctx) {
		var index bson.M
		if err := indexCursor.Decode(&index); err != nil {
			t.Fatal(err)
		}
		if index["name"] == "_id_" || index["name"] != "retention_expiry" {
			continue
		}
		var keyDoc bson.D
		if rawKey, ok := index["key"].(bson.M); ok {
			for key, value := range rawKey {
				if number, ok := value.(int32); ok {
					keyDoc = append(keyDoc, bson.E{Key: key, Value: number})
				} else if number, ok := value.(int64); ok {
					keyDoc = append(keyDoc, bson.E{Key: key, Value: number})
				}
			}
		} else if rawKey, ok := index["key"].(bson.D); ok {
			keyDoc = rawKey
		}
		model := mongo.IndexModel{Keys: keyDoc, Options: options.Index().SetExpireAfterSeconds(0).SetName("retention_expiry")}
		if _, err := dst.Database.Collection(collection).Indexes().CreateOne(ctx, model); err != nil {
			t.Fatal(err)
		}
	}
	if err := indexCursor.Err(); err != nil {
		t.Fatal(err)
	}
}

// TestP1JRetentionReconfigurationContract reproduces the approved P1-J
// retention scenarios against disposable MongoDB, then checks the chosen
// contract. It reports stored metadata/index state separately from actual
// asynchronous TTL deletion.
func TestP1JRetentionReconfigurationContract(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	expiryDelay := 30 * time.Second
	restoreTTL := p1jSetTTLMonitorSleep(t, p1jMongo(t, "param"), 5)
	t.Cleanup(restoreTTL)

	scenarios := map[string]*p1jRetentionScenario{}
	observation := p1jRetentionObservation{StartedAt: time.Now().UTC(), Scenarios: scenarios}
	collections := []string{"telegram_messages", "extracted_messages", "llm_extractions", "conversation_messages", "conversation_events", "telegram_updates"}

	// 1. Zero -> positive: existing older terminal history receives deadlines
	// and can expire after enabling retention.
	db1 := p1jMongo(t, "zero_positive")
	if err := db1.ConfigureRetention(ctx, 0); err != nil {
		t.Fatal(err)
	}
	old := now.Add(-10 * 24 * time.Hour)
	p1jInsertRaw(t, db1, -1002701, 1, "synthetic p1j s1 raw", old, domain.ProcessingStatusProcessed)
	if _, err := db1.Database.Collection("extracted_messages").InsertOne(ctx, bson.M{
		"message_id": "-1002701_1", "created_at": old, "extraction_version": 1, "confidence": 0.9,
	}); err != nil {
		t.Fatal(err)
	}
	s1 := &p1jRetentionScenario{Name: "zero_to_positive"}
	s1.Before = p1jSnapshot(db1, map[string]struct {
		collection string
		filter     bson.M
	}{
		"raw":     {"telegram_messages", bson.M{"telegram_message_id": 1}},
		"derived": {"extracted_messages", bson.M{"message_id": "-1002701_1"}},
	})
	if err := db1.ConfigureRetention(ctx, 3); err != nil {
		t.Fatal(err)
	}
	s1.After = p1jSnapshot(db1, map[string]struct {
		collection string
		filter     bson.M
	}{
		"raw":     {"telegram_messages", bson.M{"telegram_message_id": 1}},
		"derived": {"extracted_messages", bson.M{"message_id": "-1002701_1"}},
	})
	s1.TTLIndexes = p1jTTLIndexes(db1, collections)
	scenarios["zero_to_positive"] = s1

	// 2. Positive -> zero with already assigned expiry. With retention disabled,
	// metadata and TTL indexes must be removed and the records preserved.
	db2 := p1jMongo(t, "positive_zero")
	if err := db2.ConfigureRetention(ctx, 1); err != nil {
		t.Fatal(err)
	}
	msg2 := p1jRaw(-1002702, 2, "synthetic p1j s2 raw", now.Add(-24*time.Hour).Add(expiryDelay), domain.ProcessingStatusPending)
	p1jWarmRaw(t, db2, msg2, domain.ProcessingStatusProcessed)
	conv2 := &domain.ConversationMessage{ConversationID: "p1j-s2", Sender: domain.SenderAssistant, Text: "synthetic p1j s2 conv", SentAt: now.Add(-24 * time.Hour).Add(expiryDelay)}
	if err := mongodb.NewConversationRepo(db2).SaveMessage(ctx, conv2); err != nil {
		t.Fatal(err)
	}
	s2 := &p1jRetentionScenario{Name: "positive_to_zero"}
	s2.Before = p1jSnapshot(db2, map[string]struct {
		collection string
		filter     bson.M
	}{
		"raw":  {"telegram_messages", bson.M{"telegram_message_id": 2}},
		"conv": {"conversation_messages", bson.M{"conversation_id": "p1j-s2"}},
	})
	if err := db2.ConfigureRetention(ctx, 0); err != nil {
		t.Fatal(err)
	}
	s2.After = p1jSnapshot(db2, map[string]struct {
		collection string
		filter     bson.M
	}{
		"raw":  {"telegram_messages", bson.M{"telegram_message_id": 2}},
		"conv": {"conversation_messages", bson.M{"conversation_id": "p1j-s2"}},
	})
	s2.TTLIndexes = p1jTTLIndexes(db2, collections)
	scenarios["positive_to_zero"] = s2

	// 3. Positive -> longer interval with old deadlines. Existing deadlines
	// stay unchanged; new writes use the longer window.
	db3 := p1jMongo(t, "longer")
	if err := db3.ConfigureRetention(ctx, 2); err != nil {
		t.Fatal(err)
	}
	msg3 := p1jRaw(-1002703, 3, "synthetic p1j s3 raw", now.Add(-24*time.Hour), domain.ProcessingStatusPending)
	p1jWarmRaw(t, db3, msg3, domain.ProcessingStatusProcessed)
	derived3 := &domain.ExtractedMessage{MessageID: "-1002703_3", SourceRevisionAt: now.Add(-24 * time.Hour), CreatedAt: now.Add(-24 * time.Hour)}
	if err := mongodb.NewExtractionRepo(db3).SaveExtraction(ctx, derived3); err != nil {
		t.Fatal(err)
	}
	if err := db3.ConfigureRetention(ctx, 10); err != nil {
		t.Fatal(err)
	}
	s3 := &p1jRetentionScenario{Name: "positive_to_longer"}
	s3.After = p1jSnapshot(db3, map[string]struct {
		collection string
		filter     bson.M
	}{
		"raw":     {"telegram_messages", bson.M{"telegram_message_id": 3}},
		"derived": {"extracted_messages", bson.M{"message_id": "-1002703_3"}},
	})
	newMsg3 := p1jRaw(-1002703, 30, "synthetic p1j s3 new", now.Add(-time.Hour), domain.ProcessingStatusPending)
	p1jWarmRaw(t, db3, newMsg3, domain.ProcessingStatusProcessed)
	s3.Before = p1jSnapshot(db3, map[string]struct {
		collection string
		filter     bson.M
	}{
		"new_write": {"telegram_messages", bson.M{"telegram_message_id": 30}},
	})
	s3.TTLIndexes = p1jTTLIndexes(db3, collections)
	scenarios["positive_to_longer"] = s3

	// 4. Shorter interval with old history and a legacy eligible record that
	// has no deadline yet. The legacy record is backfilled at the new window;
	// its old timestamp makes it immediately TTL-eligible.
	db4 := p1jMongo(t, "shorter")
	if err := db4.ConfigureRetention(ctx, 30); err != nil {
		t.Fatal(err)
	}
	msg4 := p1jRaw(-1002704, 4, "synthetic p1j s4 raw", now.Add(-10*24*time.Hour), domain.ProcessingStatusPending)
	p1jWarmRaw(t, db4, msg4, domain.ProcessingStatusProcessed)
	p1jInsertRaw(t, db4, -1002704, 40, "synthetic p1j s4 legacy", now.Add(-10*24*time.Hour), domain.ProcessingStatusProcessed)
	s4 := &p1jRetentionScenario{Name: "shorter_interval_old_history"}
	s4.Before = p1jSnapshot(db4, map[string]struct {
		collection string
		filter     bson.M
	}{
		"existing": {"telegram_messages", bson.M{"telegram_message_id": 4}},
		"legacy":   {"telegram_messages", bson.M{"telegram_message_id": 40}},
	})
	if err := db4.ConfigureRetention(ctx, 7); err != nil {
		t.Fatal(err)
	}
	s4.After = p1jSnapshot(db4, map[string]struct {
		collection string
		filter     bson.M
	}{
		"existing": {"telegram_messages", bson.M{"telegram_message_id": 4}},
		"legacy":   {"telegram_messages", bson.M{"telegram_message_id": 40}},
	})
	s4.TTLIndexes = p1jTTLIndexes(db4, collections)
	scenarios["shorter_interval_old_history"] = s4

	// 5. Raw work protection: pending, processing, dispatch-pending, failed
	// recovery, and exhausted recovery records must never receive a TTL
	// deadline; terminal processed control history still does.
	db5 := p1jMongo(t, "work_protection")
	if err := db5.ConfigureRetention(ctx, 1); err != nil {
		t.Fatal(err)
	}
	base5 := now.Add(-24 * time.Hour).Add(expiryDelay)
	pending5 := p1jRaw(-1002705, 5, "synthetic p1j s5 pending", base5, domain.ProcessingStatusPending)
	if err := mongodb.NewMessagesRepo(db5).UpsertMessage(ctx, pending5); err != nil {
		t.Fatal(err)
	}
	processing5 := p1jRaw(-1002705, 6, "synthetic p1j s5 processing", base5, domain.ProcessingStatusPending)
	p1jWarmRaw(t, db5, processing5, domain.ProcessingStatusProcessing)
	dispatch5 := p1jRaw(-1002705, 7, "synthetic p1j s5 dispatch", base5, domain.ProcessingStatusPending)
	if err := mongodb.NewMessagesRepo(db5).UpsertMessage(ctx, dispatch5); err != nil {
		t.Fatal(err)
	}
	if err := mongodb.NewMessagesRepo(db5).UpdateRevisionProcessingStatus(ctx, dispatch5, domain.ProcessingStatusProcessed); err != nil {
		t.Fatal(err)
	}
	failed5 := p1jRaw(-1002705, 8, "synthetic p1j s5 failed", base5, domain.ProcessingStatusPending)
	p1jWarmRaw(t, db5, failed5, domain.ProcessingStatusFailed)
	exhausted5 := p1jRaw(-1002705, 9, "synthetic p1j s5 exhausted", base5, domain.ProcessingStatusPending)
	p1jWarmRaw(t, db5, exhausted5, domain.ProcessingStatusFailed)
	if err := mongodb.NewMessagesRepo(db5).MarkReconcileExhausted(ctx, exhausted5); err != nil {
		t.Fatal(err)
	}
	// Mimic an hourly gateway maintenance pass / restart under a positive policy.
	if err := db5.ConfigureRetention(ctx, 1); err != nil {
		t.Fatal(err)
	}
	control5 := p1jRaw(-1002705, 10, "synthetic p1j s5 control", now.Add(-2*24*time.Hour), domain.ProcessingStatusPending)
	p1jWarmRaw(t, db5, control5, domain.ProcessingStatusProcessed)
	// Run one more maintenance pass after all synthetic records exist.
	if err := db5.ConfigureRetention(ctx, 1); err != nil {
		t.Fatal(err)
	}
	s5 := &p1jRetentionScenario{Name: "raw_work_protection"}
	s5.Before = map[string]p1jRetentionDoc{}
	s5.After = p1jSnapshot(db5, map[string]struct {
		collection string
		filter     bson.M
	}{
		"pending":            {"telegram_messages", bson.M{"telegram_message_id": 5}},
		"processing":         {"telegram_messages", bson.M{"telegram_message_id": 6}},
		"dispatch_pending":   {"telegram_messages", bson.M{"telegram_message_id": 7}},
		"failed_recovery":    {"telegram_messages", bson.M{"telegram_message_id": 8}},
		"exhausted_recovery": {"telegram_messages", bson.M{"telegram_message_id": 9}},
		"terminal_control":   {"telegram_messages", bson.M{"telegram_message_id": 10}},
	})
	s5.TTLIndexes = p1jTTLIndexes(db5, collections)
	scenarios["raw_work_protection"] = s5

	// 6. Restored synthetic backup with previous expiry metadata and TTL index.
	// A fresh deployment configured with zero removes that metadata without
	// deleting the restored records.
	src6 := p1jMongo(t, "restore_src")
	if err := src6.ConfigureRetention(ctx, 5); err != nil {
		t.Fatal(err)
	}
	msg6 := p1jRaw(-1002706, 11, "synthetic p1j s6 raw", now.Add(-5*24*time.Hour).Add(expiryDelay), domain.ProcessingStatusPending)
	p1jWarmRaw(t, src6, msg6, domain.ProcessingStatusProcessed)
	conv6 := &domain.ConversationMessage{ConversationID: "p1j-s6", Sender: domain.SenderAssistant, Text: "synthetic p1j s6 conv", SentAt: now.Add(-5 * 24 * time.Hour).Add(expiryDelay)}
	if err := mongodb.NewConversationRepo(src6).SaveMessage(ctx, conv6); err != nil {
		t.Fatal(err)
	}
	dst6 := p1jMongo(t, "restore_dst")
	for _, collection := range []string{"telegram_messages", "conversation_messages"} {
		p1jCopyCollectionWithTTL(t, src6, dst6, collection)
	}
	s6 := &p1jRetentionScenario{Name: "restored_backup"}
	s6.Before = p1jSnapshot(dst6, map[string]struct {
		collection string
		filter     bson.M
	}{
		"raw":  {"telegram_messages", bson.M{"telegram_message_id": 11}},
		"conv": {"conversation_messages", bson.M{"conversation_id": "p1j-s6"}},
	})
	if err := dst6.ConfigureRetention(ctx, 0); err != nil {
		t.Fatal(err)
	}
	s6.After = p1jSnapshot(dst6, map[string]struct {
		collection string
		filter     bson.M
	}{
		"raw":  {"telegram_messages", bson.M{"telegram_message_id": 11}},
		"conv": {"conversation_messages", bson.M{"conversation_id": "p1j-s6"}},
	})
	s6.TTLIndexes = p1jTTLIndexes(dst6, []string{"telegram_messages", "conversation_messages"})
	scenarios["restored_backup"] = s6

	// Bounded declared wait for asynchronous TTL deletion. The disposable audit
	// mongod has its monitor sleep shortened by the test helper above; no data
	// retention window is shortened.
	minWait := time.Duration(0)
	if raw := os.Getenv("P1J_RETENTION_MIN_WAIT_SECONDS"); raw != "" {
		seconds, err := time.ParseDuration(raw + "s")
		if err != nil {
			t.Fatalf("invalid P1J_RETENTION_MIN_WAIT_SECONDS: %v", err)
		}
		minWait = seconds
	}
	deadline := time.Now().Add(75 * time.Second)
	poll := func() bool {
		for _, item := range []struct {
			key string
			db  *mongodb.DB
			ref map[string]struct {
				collection string
				filter     bson.M
			}
		}{
			{"zero_to_positive", db1, map[string]struct {
				collection string
				filter     bson.M
			}{"raw": {"telegram_messages", bson.M{"telegram_message_id": 1}}, "derived": {"extracted_messages", bson.M{"message_id": "-1002701_1"}}}},
			{"positive_to_zero", db2, map[string]struct {
				collection string
				filter     bson.M
			}{"raw": {"telegram_messages", bson.M{"telegram_message_id": 2}}, "conv": {"conversation_messages", bson.M{"conversation_id": "p1j-s2"}}}},
			{"positive_to_longer", db3, map[string]struct {
				collection string
				filter     bson.M
			}{"raw": {"telegram_messages", bson.M{"telegram_message_id": 3}}, "derived": {"extracted_messages", bson.M{"message_id": "-1002703_3"}}, "new_write": {"telegram_messages", bson.M{"telegram_message_id": 30}}}},
			{"shorter_interval_old_history", db4, map[string]struct {
				collection string
				filter     bson.M
			}{"existing": {"telegram_messages", bson.M{"telegram_message_id": 4}}, "legacy": {"telegram_messages", bson.M{"telegram_message_id": 40}}}},
			{"raw_work_protection", db5, map[string]struct {
				collection string
				filter     bson.M
			}{
				"pending":            {"telegram_messages", bson.M{"telegram_message_id": 5}},
				"processing":         {"telegram_messages", bson.M{"telegram_message_id": 6}},
				"dispatch_pending":   {"telegram_messages", bson.M{"telegram_message_id": 7}},
				"failed_recovery":    {"telegram_messages", bson.M{"telegram_message_id": 8}},
				"exhausted_recovery": {"telegram_messages", bson.M{"telegram_message_id": 9}},
				"terminal_control":   {"telegram_messages", bson.M{"telegram_message_id": 10}},
			}},
			{"restored_backup", dst6, map[string]struct {
				collection string
				filter     bson.M
			}{"raw": {"telegram_messages", bson.M{"telegram_message_id": 11}}, "conv": {"conversation_messages", bson.M{"conversation_id": "p1j-s6"}}}},
		} {
			scenarios[item.key].AfterWait = p1jSnapshot(item.db, item.ref)
		}
		return true
	}
	for {
		poll()
		if (allExpectedTTLDeletionsObserved(scenarios) && time.Since(observation.StartedAt) >= minWait) || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Second)
	}
	observation.WaitSeconds = time.Since(observation.StartedAt).Seconds()

	evidencePath := os.Getenv("P1J_RETENTION_EVIDENCE")
	if evidencePath != "" {
		payload, err := json.MarshalIndent(observation, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(evidencePath, payload, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("P1J retention observation: %s", mustJSONForTest(observation))

	// Contract assertions (these fail on the pre-correction baseline).
	raw1 := scenarios["zero_to_positive"].After["raw"]
	if !raw1.HasExpiresAt || raw1.ExpiresAt == nil {
		t.Fatalf("zero->positive did not backfill raw expiry: %+v", raw1)
	}
	if delta := raw1.ExpiresAt.Sub(old.Add(3 * 24 * time.Hour)); delta < -time.Second || delta > time.Second {
		t.Fatalf("zero->positive raw expiry = %v, want %v", raw1.ExpiresAt, old.Add(3*24*time.Hour))
	}

	for name, scenario := range map[string]*p1jRetentionScenario{"positive_to_zero": scenarios["positive_to_zero"], "restored_backup": scenarios["restored_backup"]} {
		for docName, doc := range scenario.After {
			if doc.HasExpiresAt || doc.ExpiresAt != nil {
				t.Fatalf("%s after zero still has expires_at for %s: %+v", name, docName, doc)
			}
			if !doc.Present {
				t.Fatalf("%s after zero missing %s", name, docName)
			}
		}
		for collection, indexes := range scenario.TTLIndexes {
			if indexes["retention_expiry"] {
				t.Fatalf("%s after zero still has TTL index on %s", name, collection)
			}
		}
		for docName, doc := range scenario.AfterWait {
			if !doc.Present {
				t.Fatalf("%s zero-policy record %s was TTL-deleted", name, docName)
			}
		}
	}

	raw3 := scenarios["positive_to_longer"].After["raw"]
	if raw3.ExpiresAt == nil {
		t.Fatalf("positive->longer removed existing expiry: %+v", raw3)
	}
	if delta := raw3.ExpiresAt.Sub(now.Add(24 * time.Hour)); delta < -2*time.Second || delta > 2*time.Second {
		t.Fatalf("positive->longer changed existing raw deadline: %v", raw3.ExpiresAt)
	}
	new3 := scenarios["positive_to_longer"].Before["new_write"]
	if new3.ExpiresAt == nil {
		t.Fatalf("new write after longer interval has no expiry: %+v", new3)
	}
	wantNew3 := now.Add(-time.Hour).Add(10 * 24 * time.Hour)
	if delta := new3.ExpiresAt.Sub(wantNew3); delta < -2*time.Second || delta > 2*time.Second {
		t.Fatalf("new write after longer interval expiry = %v, want ~%v", new3.ExpiresAt, wantNew3)
	}

	shorter := scenarios["shorter_interval_old_history"]
	if existing := shorter.After["existing"]; existing.ExpiresAt == nil || existing.ExpiresAt.Before(now.Add(19*24*time.Hour)) {
		t.Fatalf("shorter interval changed existing deadline: %+v", existing)
	}
	if legacy := shorter.After["legacy"]; !legacy.HasExpiresAt || legacy.ExpiresAt == nil || legacy.ExpiresAt.After(now) {
		t.Fatalf("legacy no-expiry record not backfilled at shorter window: %+v", legacy)
	}

	work := scenarios["raw_work_protection"]
	for _, name := range []string{"pending", "processing", "dispatch_pending", "failed_recovery", "exhausted_recovery"} {
		doc := work.After[name]
		if doc.HasExpiresAt || doc.ExpiresAt != nil {
			t.Fatalf("recoverable raw record %s received expires_at: %+v", name, doc)
		}
		if !work.AfterWait[name].Present {
			t.Fatalf("recoverable raw record %s was TTL-deleted", name)
		}
	}
	if control := work.After["terminal_control"]; !control.HasExpiresAt {
		t.Fatalf("terminal processed control did not receive expiry: %+v", control)
	}
	if work.AfterWait["terminal_control"].Present {
		t.Fatalf("terminal processed control was not observed TTL-deleted after bounded wait")
	}
}

func TestP1JRetentionPreviewAndApply(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	db := p1jMongo(t, "preview_apply")
	if err := db.ConfigureRetention(ctx, 2); err != nil {
		t.Fatal(err)
	}
	// Eligible record with an existing old deadline should be recomputed by an
	// explicit apply, while ConfigureRetention's normal startup path keeps it.
	existing := p1jRaw(-1002711, 1, "synthetic p1j apply raw", now.Add(-24*time.Hour), domain.ProcessingStatusPending)
	p1jWarmRaw(t, db, existing, domain.ProcessingStatusProcessed)
	legacy := p1jRaw(-1002711, 2, "synthetic p1j apply legacy", now.Add(-24*time.Hour), domain.ProcessingStatusPending)
	if _, err := db.Database.Collection("telegram_messages").InsertOne(ctx, bson.M{
		"telegram_chat_id": legacy.TelegramChatID, "telegram_message_id": legacy.TelegramMessageID,
		"message_text": legacy.MessageText, "message_date": legacy.MessageDate, "received_at": legacy.ReceivedAt,
		"processing_status": domain.ProcessingStatusProcessed, "dispatch_pending": false,
	}); err != nil {
		t.Fatal(err)
	}
	// A failed recovery revision with a stale deadline (for example restored
	// from older state) must be cleared rather than recomputed.
	if _, err := db.Database.Collection("telegram_messages").InsertOne(ctx, bson.M{
		"telegram_chat_id": -1002711, "telegram_message_id": 3,
		"message_text": "synthetic p1j apply failed", "message_date": now, "received_at": now,
		"processing_status": domain.ProcessingStatusFailed, "dispatch_pending": false,
		"expires_at": now.Add(2 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	preview, err := db.PreviewRetention(ctx, 7)
	if err != nil {
		t.Fatal(err)
	}
	if preview.Days != 7 || preview.Mode != "enabled" {
		t.Fatalf("preview header = %+v", preview)
	}
	if preview.ProtectedRecovery != 1 || preview.WouldClearExpiry != 1 {
		t.Fatalf("preview protected counts = %+v", preview)
	}
	if preview.WouldAssignExpiry != 1 || preview.WouldChangeExpiry != 1 {
		t.Fatalf("preview apply counts = %+v", preview)
	}
	// Preview must not mutate anything.
	beforeLegacy := p1jLookup(db, "telegram_messages", bson.M{"telegram_message_id": 2})
	beforeFailed := p1jLookup(db, "telegram_messages", bson.M{"telegram_message_id": 3})
	if beforeLegacy.HasExpiresAt || !beforeFailed.HasExpiresAt {
		t.Fatalf("preview mutated records: legacy=%+v failed=%+v", beforeLegacy, beforeFailed)
	}

	result, err := db.ApplyRetention(ctx, 7)
	if err != nil {
		t.Fatal(err)
	}
	if result.Days != 7 || result.Preview == nil || result.Preview.WouldChangeExpiry != 1 {
		t.Fatalf("apply result = %+v", result)
	}
	afterRaw := p1jLookup(db, "telegram_messages", bson.M{"telegram_message_id": 1})
	afterLegacy := p1jLookup(db, "telegram_messages", bson.M{"telegram_message_id": 2})
	afterFailed := p1jLookup(db, "telegram_messages", bson.M{"telegram_message_id": 3})
	wantRaw := now.Add(6 * 24 * time.Hour)
	if afterRaw.ExpiresAt == nil || deltaAbs(afterRaw.ExpiresAt, &wantRaw) > 2*time.Second {
		t.Fatalf("raw deadline after apply = %v, want ~%v", afterRaw.ExpiresAt, wantRaw)
	}
	if afterLegacy.ExpiresAt == nil {
		t.Fatalf("legacy record did not receive deadline after apply")
	}
	if afterFailed.HasExpiresAt || afterFailed.ExpiresAt != nil {
		t.Fatalf("protected failed record kept deadline after apply: %+v", afterFailed)
	}
	if !p1jTTLIndex(db, "telegram_messages") {
		t.Fatal("apply did not ensure TTL index")
	}

	zeroPreview, err := db.PreviewRetention(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if zeroPreview.Mode != "disabled" || zeroPreview.WouldClearExpiry < 2 || zeroPreview.TTLIndexesToDrop == 0 {
		t.Fatalf("zero preview = %+v", zeroPreview)
	}
	zeroResult, err := db.ApplyRetention(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if zeroResult.Days != 0 || zeroResult.Mode != "disabled" {
		t.Fatalf("zero apply result = %+v", zeroResult)
	}
	for _, id := range []int64{1, 2, 3} {
		doc := p1jLookup(db, "telegram_messages", bson.M{"telegram_message_id": id})
		if !doc.Present || doc.HasExpiresAt {
			t.Fatalf("zero apply did not preserve metadata-clean record %d: %+v", id, doc)
		}
	}
	if p1jTTLIndex(db, "telegram_messages") {
		t.Fatal("zero apply did not drop TTL index")
	}

	// Startup/maintenance configuration also clears a stale deadline from a
	// recovery-needed raw revision without changing its processing state.
	if _, err := db.Database.Collection("telegram_messages").InsertOne(ctx, bson.M{
		"telegram_chat_id": -1002711, "telegram_message_id": 50,
		"message_text": "synthetic p1j configure stale failed", "received_at": now,
		"processing_status": domain.ProcessingStatusFailed, "dispatch_pending": false,
		"expires_at": now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.ConfigureRetention(ctx, 1); err != nil {
		t.Fatal(err)
	}
	stale := p1jLookup(db, "telegram_messages", bson.M{"telegram_message_id": 50})
	if !stale.Present || stale.HasExpiresAt {
		t.Fatalf("ConfigureRetention did not clear stale protected deadline: %+v", stale)
	}
}

func deltaAbs(value, base *time.Time) time.Duration {
	if value == nil || base == nil {
		return 24 * time.Hour
	}
	delta := value.Sub(*base)
	if delta < 0 {
		return -delta
	}
	return delta
}

func allExpectedTTLDeletionsObserved(scenarios map[string]*p1jRetentionScenario) bool {
	needDeleted := func(scenario, key string) bool {
		s, ok := scenarios[scenario]
		return ok && s.AfterWait != nil && !s.AfterWait[key].Present
	}
	needPresent := func(scenario, key string) bool {
		s, ok := scenarios[scenario]
		return ok && s.AfterWait != nil && s.AfterWait[key].Present
	}
	return needDeleted("zero_to_positive", "raw") && needDeleted("zero_to_positive", "derived") &&
		needPresent("positive_to_zero", "raw") && needPresent("positive_to_zero", "conv") &&
		needDeleted("shorter_interval_old_history", "legacy") &&
		needPresent("raw_work_protection", "failed_recovery") && needPresent("raw_work_protection", "exhausted_recovery") &&
		needDeleted("raw_work_protection", "terminal_control") &&
		needPresent("restored_backup", "raw") && needPresent("restored_backup", "conv")
}

func mustJSONForTest(value any) string {
	payload, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%v", value)
	}
	return string(payload)
}
