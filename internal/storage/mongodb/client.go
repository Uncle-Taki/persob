package mongodb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type DB struct {
	Client   *mongo.Client
	Database *mongo.Database

	// retentionDays is a local writer setting only. Runtime startup configures
	// it after read-only verification of prepared state; privileged
	// preparation/maintenance commands use ConfigureRetention with the
	// preparation credential. Writers read this value directly so they stamp
	// expirable records without requiring startup DDL or the gateway.
	retentionDays atomic.Int64
}

var requiredCollections = []string{
	"telegram_messages",
	"extracted_messages",
	"conversation_messages",
	"processing_jobs",
	"llm_extractions",
	"conversation_events",
	"telegram_updates",
}

type requiredIndexSpec struct {
	Keys   bson.D
	Unique bool
}

var requiredIndexes = map[string][]requiredIndexSpec{
	"telegram_messages": {
		{Keys: bson.D{{Key: "telegram_chat_id", Value: 1}, {Key: "telegram_message_id", Value: 1}}, Unique: true},
		{Keys: bson.D{{Key: "processing_status", Value: 1}}},
		{Keys: bson.D{{Key: "received_at", Value: -1}}},
		{Keys: bson.D{{Key: "received_at", Value: 1}, {Key: "telegram_chat_id", Value: 1}, {Key: "telegram_message_id", Value: 1}}},
		{Keys: bson.D{{Key: "source_id", Value: 1}}},
		{Keys: bson.D{{Key: "topic_id", Value: 1}}},
		{Keys: bson.D{{Key: "linked_post_id", Value: 1}}},
	},
	"extracted_messages": {
		{Keys: bson.D{{Key: "message_id", Value: 1}}, Unique: true},
		{Keys: bson.D{{Key: "classification", Value: 1}}},
		{Keys: bson.D{{Key: "created_at", Value: -1}}},
	},
	"conversation_messages": {
		{Keys: bson.D{{Key: "conversation_id", Value: 1}, {Key: "sent_at", Value: 1}}},
	},
	"processing_jobs": {
		{Keys: bson.D{{Key: "job_id", Value: 1}}, Unique: true},
		{Keys: bson.D{{Key: "status", Value: 1}}},
	},
	"llm_extractions": {
		{Keys: bson.D{{Key: "message_id", Value: 1}}},
		{Keys: bson.D{{Key: "created_at", Value: -1}}},
	},
	"conversation_events": {
		{Keys: bson.D{{Key: "conversation_id", Value: 1}}},
		{Keys: bson.D{{Key: "timestamp", Value: -1}}},
	},
}

// Connect opens MongoDB without any DDL or retention mutation. Normal runtime
// processes must use ConnectPrepared; administrative preparation and
// maintenance use Prepare/ConfigureRetention with a privileged credential.
func Connect(ctx context.Context, uri, dbName string) (*DB, error) {
	clientOptions := options.Client().ApplyURI(uri)
	clientOptions.SetMaxPoolSize(50)
	clientOptions.SetMinPoolSize(5)
	clientOptions.SetConnectTimeout(10 * time.Second)

	client, err := mongo.Connect(ctx, clientOptions)
	if err != nil {
		return nil, fmt.Errorf("connect to mongodb: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := client.Ping(pingCtx, nil); err != nil {
		return nil, fmt.Errorf("ping mongodb: %w", err)
	}

	slog.Info("connected to mongodb successfully", "database", dbName)
	return &DB{
		Client:   client,
		Database: client.Database(dbName),
	}, nil
}

// ConnectPrepared opens a normal runtime connection, verifies the required
// prepared collections/indexes/retention state without repairing anything,
// and only then enables the local writer retention window.
func ConnectPrepared(ctx context.Context, uri, dbName string, retentionDays int) (*DB, error) {
	db, err := Connect(ctx, uri, dbName)
	if err != nil {
		return nil, err
	}
	if err := db.VerifyPrepared(ctx, retentionDays); err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Close(closeCtx)
		return nil, err
	}
	db.SetWriterRetention(retentionDays)
	return db, nil
}

// SetWriterRetention configures this process's writer deadline window without
// performing any database operation.
func (db *DB) SetWriterRetention(days int) {
	if days < 0 {
		days = 0
	}
	db.retentionDays.Store(int64(days))
}

func (db *DB) Close(ctx context.Context) error {
	if db.Client != nil {
		return db.Client.Disconnect(ctx)
	}
	return nil
}

// Prepare is the explicit administrative initialization path for MongoDB. It
// creates all required collections, required query/unique indexes, and the
// configured retention state (including target-zero TTL cleanup). It is
// idempotent and is never called by normal runtime startup.
func (db *DB) Prepare(ctx context.Context, days int) error {
	if days < 0 {
		days = 0
	}
	existing, err := db.existingCollections(ctx)
	if err != nil {
		return err
	}
	for _, name := range requiredCollections {
		if existing[name] {
			continue
		}
		if err := db.Database.CreateCollection(ctx, name); err != nil {
			var commandErr mongo.CommandError
			if errors.As(err, &commandErr) && commandErr.Code == 48 {
				continue
			}
			return fmt.Errorf("create required collection %s: %w", name, err)
		}
	}
	if err := db.EnsureIndexes(ctx); err != nil {
		return err
	}
	if err := db.ConfigureRetention(ctx, days); err != nil {
		return err
	}
	return db.VerifyPrepared(ctx, days)
}

func (db *DB) EnsureIndexes(ctx context.Context) error {
	for _, name := range requiredCollections {
		specs := requiredIndexes[name]
		if len(specs) == 0 {
			continue
		}
		models := make([]mongo.IndexModel, 0, len(specs))
		for _, spec := range specs {
			model := mongo.IndexModel{Keys: spec.Keys}
			if spec.Unique {
				model.Options = options.Index().SetUnique(true)
			}
			models = append(models, model)
		}
		coll := db.Database.Collection(name)
		if _, err := coll.Indexes().CreateMany(ctx, models); err != nil {
			return fmt.Errorf("create %s indexes: %w", name, err)
		}
	}
	return nil
}

type mongoIndexInfo struct {
	Name               string `bson:"name"`
	Key                bson.D `bson:"key"`
	Unique             bool   `bson:"unique"`
	ExpireAfterSeconds *int64 `bson:"expireAfterSeconds"`
}

func numericValue(value interface{}) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	case float64:
		return int64(typed), true
	default:
		return 0, false
	}
}

func indexKeysEqual(left, right bson.D) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].Key != right[i].Key {
			return false
		}
		leftValue, leftOK := numericValue(left[i].Value)
		rightValue, rightOK := numericValue(right[i].Value)
		if !leftOK || !rightOK || leftValue != rightValue {
			return false
		}
	}
	return true
}

func (db *DB) listIndexes(ctx context.Context, collection string) ([]mongoIndexInfo, error) {
	cursor, err := db.Database.Collection(collection).Indexes().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list %s indexes: %w", collection, err)
	}
	defer cursor.Close(ctx)
	var indexes []mongoIndexInfo
	for cursor.Next(ctx) {
		var index mongoIndexInfo
		if err := cursor.Decode(&index); err != nil {
			return nil, fmt.Errorf("decode %s index: %w", collection, err)
		}
		indexes = append(indexes, index)
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("list %s indexes: %w", collection, err)
	}
	return indexes, nil
}

// VerifyPrepared is read-only. It fails when the explicit preparation job has
// not created the required collections/indexes or when retention TTL state
// does not match the configured policy. It never creates or repairs anything.
func (db *DB) VerifyPrepared(ctx context.Context, days int) error {
	if days < 0 {
		days = 0
	}
	existing, err := db.existingCollections(ctx)
	if err != nil {
		return err
	}
	var missing []string
	for _, name := range requiredCollections {
		if !existing[name] {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("mongodb is not prepared: missing required collections %v; run the explicit mongo-prepare job", missing)
	}
	for _, name := range requiredCollections {
		specs := requiredIndexes[name]
		if len(specs) == 0 {
			continue
		}
		indexes, err := db.listIndexes(ctx, name)
		if err != nil {
			return err
		}
		for _, spec := range specs {
			found := false
			for _, index := range indexes {
				if index.Unique == spec.Unique && indexKeysEqual(index.Key, spec.Keys) {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("mongodb is not prepared: collection %s is missing required index %v (unique=%v); run the explicit mongo-prepare job", name, spec.Keys, spec.Unique)
			}
		}
	}
	for _, name := range retentionCollections {
		indexes, err := db.listIndexes(ctx, name)
		if err != nil {
			return err
		}
		var ttl []mongoIndexInfo
		for _, index := range indexes {
			if index.ExpireAfterSeconds != nil && indexTargetsExpiresAt(index.Key) {
				ttl = append(ttl, index)
			}
		}
		if days == 0 {
			if len(ttl) > 0 {
				return fmt.Errorf("mongodb retention is not prepared for RETENTION_DAYS=0: collection %s has TTL index %s; run the explicit mongo-prepare job", name, ttl[0].Name)
			}
			continue
		}
		if len(ttl) != 1 || ttl[0].Name != "retention_expiry" || *ttl[0].ExpireAfterSeconds != 0 || !indexKeysEqual(ttl[0].Key, bson.D{{Key: "expires_at", Value: 1}}) {
			return fmt.Errorf("mongodb retention is not prepared for positive RETENTION_DAYS: collection %s requires retention_expiry on expires_at with expireAfterSeconds=0; run the explicit mongo-prepare job", name)
		}
	}
	return nil
}

// ConfigureRetention applies the privileged retention mode. It is used by the
// explicit mongo-prepare job and scheduled maintenance, never by normal runtime
// startup. Zero preserves existing data: any previous expires_at metadata is
// removed and retention TTL indexes are dropped so restored or reconfigured
// data cannot be deleted by an old policy. A positive value enables expiry:
// recovery-needed raw revisions are cleared of stale deadlines, records without
// a deadline are backfilled, and existing eligible deadlines are left
// unchanged. Use PreviewRetention/ApplyRetention for a reviewed retroactive
// metadata update.
func (db *DB) ConfigureRetention(ctx context.Context, days int) error {
	if days < 0 {
		days = 0
	}
	db.retentionDays.Store(int64(days))
	if days == 0 {
		return db.clearRetentionMetadata(ctx)
	}
	for _, name := range retentionCollections {
		coll := db.Database.Collection(name)
		if name == "telegram_messages" {
			if _, err := coll.UpdateMany(ctx, retentionProtectedFilter(name), mongo.Pipeline{
				bson.D{{Key: "$set", Value: bson.M{"expires_at": "$$REMOVE"}}},
			}); err != nil {
				return err
			}
		}
		if _, err := coll.UpdateMany(ctx, retentionFilter(name), mongo.Pipeline{
			bson.D{{Key: "$set", Value: bson.M{"expires_at": retentionExpiryExpression(days)}}},
		}); err != nil {
			return err
		}
		if _, err := coll.Indexes().CreateOne(ctx, retentionTTLIndexModel()); err != nil {
			return err
		}
	}
	return nil
}

// ConnectForMaintenance opens MongoDB without running EnsureIndexes or
// verifying prepared state. It is used by the preview/apply retention
// commands so a preview remains non-mutating.
func ConnectForMaintenance(ctx context.Context, uri, dbName string) (*DB, error) {
	clientOptions := options.Client().ApplyURI(uri)
	clientOptions.SetMaxPoolSize(5)
	clientOptions.SetMinPoolSize(1)
	clientOptions.SetConnectTimeout(10 * time.Second)
	client, err := mongo.Connect(ctx, clientOptions)
	if err != nil {
		return nil, fmt.Errorf("connect to mongodb: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("ping mongodb: %w", err)
	}
	return &DB{Client: client, Database: client.Database(dbName)}, nil
}

func (db *DB) retentionWindow() (time.Duration, bool) {
	days := db.retentionDays.Load()
	if days <= 0 {
		return 0, false
	}
	return time.Duration(days) * 24 * time.Hour, true
}

func (db *DB) retentionDaysValue() int {
	days := db.retentionDays.Load()
	if days <= 0 {
		return 0
	}
	return int(days)
}

// expiryFrom returns the TTL deadline for a record based on the retention
// window in force when the record is written. A nil result means retention is
// disabled and no deadline should be stored.
func (db *DB) expiryFrom(base time.Time) *time.Time {
	window, enabled := db.retentionWindow()
	if !enabled {
		return nil
	}
	if base.IsZero() {
		base = time.Now().UTC()
	}
	expiry := base.UTC().Add(window)
	return &expiry
}

// rawExpiryExpression computes a raw message deadline from the stored
// received_at value. Using the document timestamp keeps reconciliation and
// processing retries from extending retention.
func (db *DB) rawExpiryExpression() (bson.M, bool) {
	days := db.retentionDaysValue()
	if days == 0 {
		return nil, false
	}
	return bson.M{"$dateAdd": bson.M{
		"startDate": bson.M{"$ifNull": bson.A{"$received_at", "$$NOW"}},
		"unit":      "day",
		"amount":    days,
	}}, true
}
