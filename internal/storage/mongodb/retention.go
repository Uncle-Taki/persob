package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var retentionCollections = []string{
	"telegram_messages",
	"extracted_messages",
	"llm_extractions",
	"conversation_messages",
	"conversation_events",
	"telegram_updates",
}

func retentionExpiryExpression(days int) bson.M {
	return bson.M{"$dateAdd": bson.M{
		"startDate": bson.M{"$ifNull": bson.A{
			"$received_at",
			bson.M{"$ifNull": bson.A{
				"$created_at",
				bson.M{"$ifNull": bson.A{"$sent_at", "$$NOW"}},
			}},
		}},
		"unit":   "day",
		"amount": days,
	}}
}

func retentionTTLIndexModel() mongo.IndexModel {
	return mongo.IndexModel{
		Keys:    bson.D{{Key: "expires_at", Value: 1}},
		Options: options.Index().SetExpireAfterSeconds(0).SetName("retention_expiry"),
	}
}

// retentionProtectedFilter selects raw revisions that still require processing
// or recovery. They must not receive a deadline: pending/processing revisions
// are still in flight, failed revisions await reconciliation, dispatch-pending
// revisions may have lost their stream entry, and exhausted revisions await an
// explicit operator replay.
func retentionProtectedFilter(collection string) bson.M {
	if collection != "telegram_messages" {
		return bson.M{"_id": bson.M{"$exists": false}}
	}
	return bson.M{"$or": bson.A{
		bson.M{"processing_status": bson.M{"$in": []string{"pending", "processing", "failed"}}},
		bson.M{"dispatch_pending": true},
		bson.M{"reconcile_exhausted": true},
	}}
}

// retentionEligibleFilter is the complement of retentionProtectedFilter for
// telegram_messages; other collections have no recovery-protected records.
func retentionEligibleFilter(collection string) bson.M {
	if collection != "telegram_messages" {
		return bson.M{}
	}
	return bson.M{
		"processing_status":   bson.M{"$nin": []string{"pending", "processing", "failed"}},
		"dispatch_pending":    bson.M{"$ne": true},
		"reconcile_exhausted": bson.M{"$ne": true},
	}
}

// retentionFilter deliberately leaves unprocessed, dispatch-pending, and
// recovery-needed raw messages without an expiry timestamp. The TTL index can
// then remove completed history while work that must remain recoverable is
// excluded.
func retentionFilter(collection string) bson.M {
	filter := bson.M{"expires_at": bson.M{"$exists": false}}
	if collection == "telegram_messages" {
		for key, value := range retentionEligibleFilter(collection) {
			filter[key] = value
		}
	}
	return filter
}

func (db *DB) existingCollections(ctx context.Context) (map[string]bool, error) {
	names, err := db.Database.ListCollectionNames(ctx, bson.M{})
	if err != nil {
		return nil, fmt.Errorf("list mongodb collections: %w", err)
	}
	out := make(map[string]bool, len(names))
	for _, name := range names {
		out[name] = true
	}
	return out, nil
}

func indexTargetsExpiresAt(raw interface{}) bool {
	switch key := raw.(type) {
	case bson.M:
		_, ok := key["expires_at"]
		return ok
	case bson.D:
		for _, item := range key {
			if item.Key == "expires_at" {
				return true
			}
		}
	case map[string]interface{}:
		_, ok := key["expires_at"]
		return ok
	}
	return false
}

func retentionTTLIndexNames(ctx context.Context, coll *mongo.Collection) ([]string, error) {
	cursor, err := coll.Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var names []string
	for cursor.Next(ctx) {
		var index bson.M
		if err := cursor.Decode(&index); err != nil {
			return nil, err
		}
		if _, isTTL := index["expireAfterSeconds"]; !isTTL {
			continue
		}
		if !indexTargetsExpiresAt(index["key"]) {
			continue
		}
		if name, ok := index["name"].(string); ok && name != "" {
			names = append(names, name)
		}
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	return names, nil
}

func (db *DB) retentionTTLIndexPresent(ctx context.Context, collection string, exists bool) (bool, error) {
	if !exists {
		return false, nil
	}
	names, err := retentionTTLIndexNames(ctx, db.Database.Collection(collection))
	if err != nil {
		return false, err
	}
	for _, name := range names {
		if name == "retention_expiry" {
			return true, nil
		}
	}
	return len(names) > 0, nil
}

func (db *DB) dropRetentionTTLIndexes(ctx context.Context, coll *mongo.Collection) (bool, error) {
	names, err := retentionTTLIndexNames(ctx, coll)
	if err != nil {
		return false, err
	}
	dropped := false
	for _, name := range names {
		if _, err := coll.Indexes().DropOne(ctx, name); err != nil {
			var commandErr mongo.CommandError
			if errors.As(err, &commandErr) && (commandErr.Code == 27 || commandErr.Code == 26) {
				continue
			}
			return dropped, err
		}
		dropped = true
	}
	return dropped, nil
}

func (db *DB) clearRetentionMetadata(ctx context.Context) error {
	existing, err := db.existingCollections(ctx)
	if err != nil {
		return err
	}
	for _, name := range retentionCollections {
		if !existing[name] {
			continue
		}
		coll := db.Database.Collection(name)
		// Drop the TTL index before removing stored deadlines so the TTL
		// monitor cannot delete a document during the reconfiguration itself.
		if _, err := db.dropRetentionTTLIndexes(ctx, coll); err != nil {
			return fmt.Errorf("drop %s retention index: %w", name, err)
		}
		if _, err := coll.UpdateMany(ctx,
			bson.M{"expires_at": bson.M{"$exists": true}},
			bson.M{"$unset": bson.M{"expires_at": ""}},
		); err != nil {
			return fmt.Errorf("clear %s expires_at metadata: %w", name, err)
		}
	}
	return nil
}

type RetentionCollectionPreview struct {
	Collection                  string `json:"collection"`
	Exists                      bool   `json:"exists"`
	Documents                   int64  `json:"documents"`
	WithExpiry                  int64  `json:"with_expiry"`
	WithoutExpiry               int64  `json:"without_expiry"`
	ProtectedRecovery           int64  `json:"protected_recovery"`
	ProtectedRecoveryWithExpiry int64  `json:"protected_recovery_with_expiry"`
	EligibleDocuments           int64  `json:"eligible_documents"`
	EligibleWithoutExpiry       int64  `json:"eligible_without_expiry"`
	EligibleDeadlineChanged     int64  `json:"eligible_deadline_changed"`
	EligibleDeadlineUnchanged   int64  `json:"eligible_deadline_unchanged"`
	WouldClearExpiry            int64  `json:"would_clear_expiry"`
	WouldAssignExpiry           int64  `json:"would_assign_expiry"`
	WouldChangeExpiry           int64  `json:"would_change_expiry"`
	WouldExpireAtOrBeforeNow    int64  `json:"would_expire_at_or_before_now"`
	TTLIndexPresent             bool   `json:"ttl_index_present"`
	WouldDropTTLIndex           bool   `json:"would_drop_ttl_index"`
	WouldEnsureTTLIndex         bool   `json:"would_ensure_ttl_index"`
}

type RetentionPreview struct {
	GeneratedAt              time.Time                    `json:"generated_at"`
	Days                     int                          `json:"days"`
	Mode                     string                       `json:"mode"`
	ApplyCommand             string                       `json:"apply_command"`
	Collections              []RetentionCollectionPreview `json:"collections"`
	Documents                int64                        `json:"documents"`
	DocumentsWithExpiry      int64                        `json:"documents_with_expiry"`
	ProtectedRecovery        int64                        `json:"protected_recovery"`
	WouldClearExpiry         int64                        `json:"would_clear_expiry"`
	WouldAssignExpiry        int64                        `json:"would_assign_expiry"`
	WouldChangeExpiry        int64                        `json:"would_change_expiry"`
	WouldExpireAtOrBeforeNow int64                        `json:"would_expire_at_or_before_now"`
	TTLIndexesToDrop         int                          `json:"ttl_indexes_to_drop"`
	TTLIndexesToEnsure       int                          `json:"ttl_indexes_to_ensure"`
}

func hasExpiryAggregationExpression() bson.M {
	return bson.M{"$ne": bson.A{bson.M{"$type": "$expires_at"}, "missing"}}
}

// PreviewRetention is non-mutating: it reports affected collections and record
// counts for the configured policy, including what a reviewed apply would
// change for existing records.
func (db *DB) PreviewRetention(ctx context.Context, days int) (*RetentionPreview, error) {
	if days < 0 {
		days = 0
	}
	existing, err := db.existingCollections(ctx)
	if err != nil {
		return nil, err
	}
	preview := &RetentionPreview{
		GeneratedAt:  time.Now().UTC(),
		Days:         days,
		Mode:         "disabled",
		ApplyCommand: fmt.Sprintf("perso retention-apply --confirm-days=%d", days),
		Collections:  make([]RetentionCollectionPreview, 0, len(retentionCollections)),
	}
	if days > 0 {
		preview.Mode = "enabled"
	}
	now := preview.GeneratedAt
	for _, name := range retentionCollections {
		item := RetentionCollectionPreview{Collection: name, Exists: existing[name]}
		tllPresent, err := db.retentionTTLIndexPresent(ctx, name, item.Exists)
		if err != nil {
			return nil, err
		}
		item.TTLIndexPresent = tllPresent
		if item.Exists {
			coll := db.Database.Collection(name)
			total, err := coll.CountDocuments(ctx, bson.M{})
			if err != nil {
				return nil, err
			}
			item.Documents = total
			if days == 0 {
				withExpiry, err := coll.CountDocuments(ctx, bson.M{"expires_at": bson.M{"$exists": true}})
				if err != nil {
					return nil, err
				}
				item.WithExpiry = withExpiry
				item.WithoutExpiry = total - withExpiry
				item.WouldClearExpiry = withExpiry
				item.WouldDropTTLIndex = tllPresent
			} else {
				var protected, protectedWithExpiry int64
				if name == "telegram_messages" {
					protected, err = coll.CountDocuments(ctx, retentionProtectedFilter(name))
					if err != nil {
						return nil, err
					}
					protectedWithExpiry, err = coll.CountDocuments(ctx, bson.M{"$and": bson.A{
						retentionProtectedFilter(name),
						bson.M{"expires_at": bson.M{"$exists": true}},
					}})
					if err != nil {
						return nil, err
					}
				}
				var row struct {
					Eligible        int64 `bson:"eligible"`
					WithExpiry      int64 `bson:"with_expiry"`
					MissingExpiry   int64 `bson:"missing_expiry"`
					ChangedExpiry   int64 `bson:"changed_expiry"`
					AlreadyEligible int64 `bson:"already_eligible"`
				}
				pipeline := mongo.Pipeline{
					bson.D{{Key: "$match", Value: retentionEligibleFilter(name)}},
					bson.D{{Key: "$set", Value: bson.M{"_p1j_computed_expiry": retentionExpiryExpression(days)}}},
					bson.D{{Key: "$group", Value: bson.M{
						"_id":         nil,
						"eligible":    bson.M{"$sum": 1},
						"with_expiry": bson.M{"$sum": bson.M{"$cond": bson.A{hasExpiryAggregationExpression(), 1, 0}}},
						"missing_expiry": bson.M{"$sum": bson.M{"$cond": bson.A{
							bson.M{"$eq": bson.A{hasExpiryAggregationExpression(), false}}, 1, 0,
						}}},
						"changed_expiry": bson.M{"$sum": bson.M{"$cond": bson.A{
							bson.M{"$and": bson.A{
								hasExpiryAggregationExpression(),
								bson.M{"$ne": bson.A{"$expires_at", "$_p1j_computed_expiry"}},
							}}, 1, 0,
						}}},
						"already_eligible": bson.M{"$sum": bson.M{"$cond": bson.A{
							bson.M{"$lte": bson.A{"$_p1j_computed_expiry", now}}, 1, 0,
						}}},
					}}},
				}
				cursor, err := coll.Aggregate(ctx, pipeline)
				if err != nil {
					return nil, err
				}
				if cursor.Next(ctx) {
					if err := cursor.Decode(&row); err != nil {
						_ = cursor.Close(ctx)
						return nil, err
					}
				}
				if err := cursor.Err(); err != nil {
					_ = cursor.Close(ctx)
					return nil, err
				}
				if err := cursor.Close(ctx); err != nil {
					return nil, err
				}
				item.ProtectedRecovery = protected
				item.ProtectedRecoveryWithExpiry = protectedWithExpiry
				item.EligibleDocuments = row.Eligible
				item.EligibleWithoutExpiry = row.MissingExpiry
				item.EligibleDeadlineChanged = row.ChangedExpiry
				item.EligibleDeadlineUnchanged = row.Eligible - row.MissingExpiry - row.ChangedExpiry
				item.WithExpiry = row.WithExpiry + protectedWithExpiry
				item.WithoutExpiry = item.Documents - item.WithExpiry
				item.WouldClearExpiry = protectedWithExpiry
				item.WouldAssignExpiry = row.MissingExpiry
				item.WouldChangeExpiry = row.ChangedExpiry
				item.WouldExpireAtOrBeforeNow = row.AlreadyEligible
				item.WouldEnsureTTLIndex = !tllPresent
			}
		} else if days > 0 {
			item.WouldEnsureTTLIndex = true
		}
		preview.Collections = append(preview.Collections, item)
		preview.Documents += item.Documents
		preview.DocumentsWithExpiry += item.WithExpiry
		preview.ProtectedRecovery += item.ProtectedRecovery
		preview.WouldClearExpiry += item.WouldClearExpiry
		preview.WouldAssignExpiry += item.WouldAssignExpiry
		preview.WouldChangeExpiry += item.WouldChangeExpiry
		preview.WouldExpireAtOrBeforeNow += item.WouldExpireAtOrBeforeNow
		if item.WouldDropTTLIndex {
			preview.TTLIndexesToDrop++
		}
		if item.WouldEnsureTTLIndex {
			preview.TTLIndexesToEnsure++
		}
	}
	return preview, nil
}

type RetentionApplyCollection struct {
	Collection             string `json:"collection"`
	Exists                 bool   `json:"exists"`
	ExpiryCleared          int64  `json:"expiry_cleared"`
	ProtectedExpiryCleared int64  `json:"protected_expiry_cleared"`
	EligibleMatched        int64  `json:"eligible_matched"`
	EligibleModified       int64  `json:"eligible_modified"`
	TTLIndexDropped        bool   `json:"ttl_index_dropped"`
	TTLIndexEnsured        bool   `json:"ttl_index_ensured"`
}

type RetentionApplyResult struct {
	Days        int                        `json:"days"`
	Mode        string                     `json:"mode"`
	Preview     *RetentionPreview          `json:"preview"`
	Collections []RetentionApplyCollection `json:"collections"`
}

// ApplyRetention performs the reviewed retroactive metadata update: for a
// positive window it recomputes eligible deadlines, clears protected raw
// revision deadlines, and ensures the TTL index; for zero it drops retention
// TTL indexes and removes stored expiry metadata without deleting records.
func (db *DB) ApplyRetention(ctx context.Context, days int) (*RetentionApplyResult, error) {
	if days < 0 {
		days = 0
	}
	db.retentionDays.Store(int64(days))
	preview, err := db.PreviewRetention(ctx, days)
	if err != nil {
		return nil, err
	}
	result := &RetentionApplyResult{Days: days, Mode: preview.Mode, Preview: preview}
	for _, item := range preview.Collections {
		name := item.Collection
		applied := RetentionApplyCollection{Collection: name, Exists: item.Exists}
		if !item.Exists {
			if days > 0 {
				coll := db.Database.Collection(name)
				if _, err := coll.Indexes().CreateOne(ctx, retentionTTLIndexModel()); err != nil {
					return nil, fmt.Errorf("ensure %s retention index: %w", name, err)
				}
				applied.TTLIndexEnsured = true
			}
			result.Collections = append(result.Collections, applied)
			continue
		}
		coll := db.Database.Collection(name)
		if days == 0 {
			dropped, err := db.dropRetentionTTLIndexes(ctx, coll)
			if err != nil {
				return nil, fmt.Errorf("drop %s retention index: %w", name, err)
			}
			update, err := coll.UpdateMany(ctx,
				bson.M{"expires_at": bson.M{"$exists": true}},
				bson.M{"$unset": bson.M{"expires_at": ""}},
			)
			if err != nil {
				return nil, fmt.Errorf("clear %s expiry metadata: %w", name, err)
			}
			applied.ExpiryCleared = update.ModifiedCount
			applied.TTLIndexDropped = dropped
			result.Collections = append(result.Collections, applied)
			continue
		}
		if name == "telegram_messages" {
			cleared, err := coll.UpdateMany(ctx,
				retentionProtectedFilter(name),
				mongo.Pipeline{bson.D{{Key: "$set", Value: bson.M{"expires_at": "$$REMOVE"}}}},
			)
			if err != nil {
				return nil, fmt.Errorf("clear protected %s expiry metadata: %w", name, err)
			}
			applied.ProtectedExpiryCleared = cleared.ModifiedCount
		}
		update, err := coll.UpdateMany(ctx,
			retentionEligibleFilter(name),
			mongo.Pipeline{bson.D{{Key: "$set", Value: bson.M{"expires_at": retentionExpiryExpression(days)}}}},
		)
		if err != nil {
			return nil, fmt.Errorf("recompute %s expiry metadata: %w", name, err)
		}
		applied.EligibleMatched = update.MatchedCount
		applied.EligibleModified = update.ModifiedCount
		if _, err := coll.Indexes().CreateOne(ctx, retentionTTLIndexModel()); err != nil {
			return nil, fmt.Errorf("ensure %s retention index: %w", name, err)
		}
		applied.TTLIndexEnsured = true
		result.Collections = append(result.Collections, applied)
	}
	return result, nil
}
