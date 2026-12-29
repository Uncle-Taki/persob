package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/perso/perso-mind/internal/domain"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type MessagesRepo struct {
	db   *DB
	coll *mongo.Collection
}

func NewMessagesRepo(db *DB) *MessagesRepo {
	return &MessagesRepo{
		db:   db,
		coll: db.Database.Collection("telegram_messages"),
	}
}

// UpsertMessage keeps both first-seen and current text, with a stable peer/message identity.
func (r *MessagesRepo) UpsertMessage(ctx context.Context, msg *domain.TelegramMessage) error {
	_, err := r.UpsertMessageWithOutcome(ctx, msg)
	return err
}

// UpsertMessageWithOutcome atomically accepts only a changed, current revision.
// Returning the preimage keeps outcomes correct when deliveries race each other
// or a worker updates processing/dispatch state concurrently.
func (r *MessagesRepo) UpsertMessageWithOutcome(ctx context.Context, msg *domain.TelegramMessage) (domain.IngestOutcome, error) {
	if msg.ReceivedAt.IsZero() {
		msg.ReceivedAt = time.Now()
	}
	if msg.ProcessingVersion == 0 {
		msg.ProcessingVersion = 1
	}
	filter := bson.M{"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID}
	literal := func(v interface{}) bson.M { return bson.M{"$literal": v} }
	storedDate := bson.M{"$ifNull": bson.A{"$message_date", literal(time.Time{})}}
	storedRevision := bson.M{"$ifNull": bson.A{"$edited_date", bson.M{"$cond": bson.A{
		bson.M{"$eq": bson.A{storedDate, literal(time.Time{})}}, "$received_at", "$message_date",
	}}}}
	revision := messageRevisionTime(msg)
	stale := bson.M{"$or": bson.A{
		bson.M{"$gt": bson.A{storedRevision, literal(revision)}},
		// At an equal revision a tombstone wins over a late history delivery.
		bson.M{"$and": bson.A{bson.M{"$eq": bson.A{"$deleted", true}}, literal(!msg.Deleted), bson.M{"$gte": bson.A{storedRevision, literal(revision)}}}},
	}}
	same := bson.M{"$and": bson.A{
		bson.M{"$eq": bson.A{"$message_text", literal(msg.MessageText)}},
		bson.M{"$eq": bson.A{bson.M{"$ifNull": bson.A{"$edited_date", nil}}, literal(msg.EditedDate)}},
		bson.M{"$eq": bson.A{bson.M{"$ifNull": bson.A{"$deleted", false}}, literal(msg.Deleted)}},
	}}
	accept := bson.M{"$and": bson.A{bson.M{"$not": bson.A{stale}}, bson.M{"$not": bson.A{same}}}}
	insertValues := bson.M{
		"telegram_peer_id": msg.TelegramPeerID,
		"received_at":      msg.ReceivedAt, "message_date": msg.MessageDate,
		"chat_type": msg.ChatType, "chat_title": msg.ChatTitle, "chat_username": msg.ChatUsername,
		"sender_id": msg.SenderID, "sender_username": msg.SenderUsername,
		"sender_display_name": msg.SenderDisplayName, "sender_type": msg.SenderType,
		"language": msg.Language,
	}
	firstSeen := bson.M{}
	for k, v := range insertValues {
		firstSeen[k] = bson.M{"$ifNull": bson.A{"$" + k, literal(v)}}
	}
	firstSeen["original_message_text"] = bson.M{"$ifNull": bson.A{"$original_message_text", bson.M{"$ifNull": bson.A{"$message_text", literal(msg.MessageText)}}}}
	current := bson.M{
		"source_id": literal(msg.SourceID),
		"deleted":   literal(msg.Deleted), "dispatch_pending": literal(true), "dispatch_hash": literal(domain.RevisionKey(msg)),
		"message_text": literal(msg.MessageText), "normalized_text": literal(msg.NormalizedText),
		"processing_status": literal(domain.ProcessingStatusPending), "processing_version": literal(msg.ProcessingVersion),
		"topic_id": literal(msg.TopicID), "linked_post_id": literal(msg.LinkedPostID),
		"source_type": literal(msg.SourceType), "reply_to_message_id": literal(msg.ReplyToMessageID),
		"media_metadata": literal(msg.MediaMetadata), "message_entities": literal(msg.MessageEntities),
		"edited_date": literal(msg.EditedDate),
		// A completed record may already have a TTL. An accepted edit must stay
		// durable until both dispatch and processing have finished again.
		"expires_at": "$$REMOVE",
		// A new body is new work: it inherits neither the exhausted recovery
		// budget nor the old stream proof, and a stale lease cannot fence it.
		"reconcile_attempts":    literal(0),
		"reconcile_exhausted":   literal(false),
		"reconcile_claim_until": "$$REMOVE",
		"reconcile_result":      "$$REMOVE",
		"dispatch_stream_id":    "$$REMOVE",
	}
	for field, value := range current {
		current[field] = bson.M{"$cond": bson.A{accept, value, "$" + field}}
	}
	// Evaluate acceptance before filling first-seen timestamps on legacy records.
	// Each stage reads a single consistent document snapshot.
	updateFields := firstSeen
	for field, value := range current {
		updateFields[field] = value
	}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: updateFields}}}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.Before)
	for attempt := 0; attempt < 2; attempt++ {
		var before domain.TelegramMessage
		err := r.coll.FindOneAndUpdate(ctx, filter, update, opts).Decode(&before)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.IngestInserted, nil
		}
		if mongo.IsDuplicateKeyError(err) && attempt == 0 {
			// Another insert won the unique peer/message index. Re-evaluate the
			// incoming revision atomically against that newly persisted document.
			continue
		}
		if err != nil {
			return "", fmt.Errorf("upsert telegram message: %w", err)
		}
		return messageIngestOutcome(&before, msg), nil
	}
	return "", errors.New("upsert telegram message: duplicate insertion retry exhausted")
}

func messageRevisionTime(msg *domain.TelegramMessage) time.Time {
	if msg.EditedDate != nil {
		return msg.EditedDate.Truncate(time.Millisecond)
	}
	if !msg.MessageDate.IsZero() {
		return msg.MessageDate.Truncate(time.Millisecond)
	}
	return msg.ReceivedAt.Truncate(time.Millisecond)
}

func messageIngestOutcome(before, incoming *domain.TelegramMessage) domain.IngestOutcome {
	previous, next := messageRevisionTime(before), messageRevisionTime(incoming)
	if previous.After(next) || (before.Deleted && !incoming.Deleted && !previous.Before(next)) {
		return domain.IngestStale
	}
	sameEdit := before.EditedDate == nil && incoming.EditedDate == nil
	if before.EditedDate != nil && incoming.EditedDate != nil {
		sameEdit = before.EditedDate.Truncate(time.Millisecond).Equal(incoming.EditedDate.Truncate(time.Millisecond))
	}
	if before.MessageText == incoming.MessageText && before.Deleted == incoming.Deleted && sameEdit {
		return domain.IngestUnchanged
	}
	return domain.IngestUpdated
}

func (r *MessagesRepo) GetByChatAndMessageID(ctx context.Context, chatID, messageID int64) (*domain.TelegramMessage, error) {
	filter := bson.M{
		"telegram_chat_id":    chatID,
		"telegram_message_id": messageID,
	}
	var msg domain.TelegramMessage
	err := r.coll.FindOne(ctx, filter).Decode(&msg)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, fmt.Errorf("find telegram message: %w", err)
	}
	return &msg, nil
}

// UpdateRevisionProcessingStatus leaves newer revisions pending when old jobs finish.
func (r *MessagesRepo) UpdateRevisionProcessingStatus(ctx context.Context, msg *domain.TelegramMessage, status domain.ProcessingStatus) error {
	return r.updateProcessingStatus(ctx, bson.M{
		"telegram_chat_id":    msg.TelegramChatID,
		"telegram_message_id": msg.TelegramMessageID,
		"dispatch_hash":       domain.RevisionKey(msg),
	}, status)
}

func (r *MessagesRepo) UpdateProcessingStatus(ctx context.Context, chatID, messageID int64, status domain.ProcessingStatus) error {
	return r.updateProcessingStatus(ctx, bson.M{
		"telegram_chat_id":    chatID,
		"telegram_message_id": messageID,
	}, status)
}

// updateProcessingStatus keeps the TTL deadline aligned with the raw-message
// state. Pending, processing, and failed records must remain recoverable; only
// terminal completed history receives a deadline here, without waiting for
// gateway maintenance.
func (r *MessagesRepo) updateProcessingStatus(ctx context.Context, filter bson.M, status domain.ProcessingStatus) error {
	set := bson.M{"processing_status": status}
	if status == domain.ProcessingStatusPending || status == domain.ProcessingStatusProcessing || status == domain.ProcessingStatusFailed {
		set["expires_at"] = "$$REMOVE"
	} else if expiry, ok := r.db.rawExpiryExpression(); ok {
		// A dispatch marker that has not been committed, or an exhausted
		// recovery record, keeps the record recoverable even if processing
		// finished first.
		set["expires_at"] = bson.M{"$cond": bson.A{
			bson.M{"$and": bson.A{
				bson.M{"$ne": bson.A{bson.M{"$ifNull": bson.A{"$dispatch_pending", false}}, true}},
				bson.M{"$ne": bson.A{bson.M{"$ifNull": bson.A{"$reconcile_exhausted", false}}, true}},
			}},
			expiry,
			"$$REMOVE",
		}}
	} else {
		set["expires_at"] = "$$REMOVE"
	}
	_, err := r.coll.UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}})
	return err
}

func (r *MessagesRepo) CountRecentProcessed(ctx context.Context, since time.Time) (int64, error) {
	filter := bson.M{
		"received_at":       bson.M{"$gte": since},
		"processing_status": domain.ProcessingStatusProcessed,
	}
	return r.coll.CountDocuments(ctx, filter)
}

func (r *MessagesRepo) GetPendingMessages(ctx context.Context, limit int64) ([]domain.TelegramMessage, error) {
	filter := bson.M{"processing_status": domain.ProcessingStatusPending}
	opts := options.Find().SetLimit(limit).SetSort(bson.D{{Key: "received_at", Value: 1}})

	cursor, err := r.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("find pending messages: %w", err)
	}
	defer cursor.Close(ctx)

	var msgs []domain.TelegramMessage
	if err := cursor.All(ctx, &msgs); err != nil {
		return nil, fmt.Errorf("decode pending messages: %w", err)
	}
	return msgs, nil
}

func (r *MessagesRepo) MarkDispatched(ctx context.Context, msg *domain.TelegramMessage) error {
	return r.MarkDispatchedWithStream(ctx, msg, "")
}

// MarkDispatchedWithStream commits the dispatch marker and retains the exact
// stream entry. Reconciliation can later prove whether that entry is still in
// Redis or was lost after the marker. Because work is published before the
// marker clears, a worker can finish first and leave a completed record with no
// deadline while dispatch_pending is still true. Clearing the marker therefore
// stamps the deadline in the same update when processing has already finished.
func (r *MessagesRepo) MarkDispatchedWithStream(ctx context.Context, msg *domain.TelegramMessage, streamID string) error {
	set := bson.M{"dispatch_pending": false}
	if streamID != "" {
		set["dispatch_stream_id"] = streamID
		msg.DispatchStreamID = streamID
	}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: set}}}
	if expiry, ok := r.db.rawExpiryExpression(); ok {
		update = append(update, bson.D{{Key: "$set", Value: bson.M{
			"expires_at": bson.M{"$cond": bson.A{
				bson.M{"$and": bson.A{
					bson.M{"$eq": bson.A{bson.M{"$in": bson.A{"$processing_status", bson.A{
						domain.ProcessingStatusPending, domain.ProcessingStatusProcessing, domain.ProcessingStatusFailed,
					}}}, false}},
					bson.M{"$ne": bson.A{bson.M{"$ifNull": bson.A{"$reconcile_exhausted", false}}, true}},
				}},
				expiry,
				"$$REMOVE",
			}},
		}}})
	} else {
		update = append(update, bson.D{{Key: "$set", Value: bson.M{"expires_at": "$$REMOVE"}}})
	}
	_, err := r.coll.UpdateOne(ctx, bson.M{"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID, "dispatch_hash": domain.RevisionKey(msg)}, update)
	return err
}
func (r *MessagesRepo) GetUndispatched(ctx context.Context) ([]domain.TelegramMessage, error) {
	cursor, err := r.coll.Find(ctx, bson.M{"dispatch_pending": true}, options.Find().SetLimit(100).SetSort(bson.D{{Key: "received_at", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var msgs []domain.TelegramMessage
	err = cursor.All(ctx, &msgs)
	return msgs, err
}

// ReconcileCandidates returns aged raw revisions whose work is still pending
// or failed. dispatch_pending is deliberately not part of the filter: a row
// marked dispatched can still have lost its queue entry.
func (r *MessagesRepo) ReconcileCandidates(ctx context.Context, olderThan, now time.Time, limit int64) ([]domain.TelegramMessage, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	filter := bson.M{
		"processing_status":   bson.M{"$in": []domain.ProcessingStatus{domain.ProcessingStatusPending, domain.ProcessingStatusFailed}},
		"reconcile_exhausted": bson.M{"$ne": true},
		"received_at":         bson.M{"$lt": olderThan},
		"$or": bson.A{
			bson.M{"reconcile_claim_until": bson.M{"$exists": false}},
			bson.M{"reconcile_claim_until": bson.M{"$lte": now}},
		},
	}
	opts := options.Find().SetLimit(limit).SetSort(bson.D{{Key: "received_at", Value: 1}, {Key: "telegram_chat_id", Value: 1}, {Key: "telegram_message_id", Value: 1}})
	cursor, err := r.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("find reconcile candidates: %w", err)
	}
	defer cursor.Close(ctx)
	var messages []domain.TelegramMessage
	if err = cursor.All(ctx, &messages); err != nil {
		return nil, fmt.Errorf("decode reconcile candidates: %w", err)
	}
	return messages, nil
}

// ClaimReconcile leases one raw revision to one reconciler and increments its
// bounded attempt counter. The conditional update makes concurrent reconcilers
// converge on a single publisher.
func (r *MessagesRepo) ClaimReconcile(ctx context.Context, msg *domain.TelegramMessage, now time.Time, lease time.Duration, maxAttempts int) (*domain.TelegramMessage, bool, error) {
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	filter := bson.M{
		"telegram_chat_id":    msg.TelegramChatID,
		"telegram_message_id": msg.TelegramMessageID,
		"dispatch_hash":       domain.RevisionKey(msg),
		"processing_status":   bson.M{"$in": []domain.ProcessingStatus{domain.ProcessingStatusPending, domain.ProcessingStatusFailed}},
		"reconcile_exhausted": bson.M{"$ne": true},
		"reconcile_attempts":  bson.M{"$not": bson.M{"$gte": maxAttempts}},
		"$or": bson.A{
			bson.M{"reconcile_claim_until": bson.M{"$exists": false}},
			bson.M{"reconcile_claim_until": bson.M{"$lte": now}},
		},
	}
	// A candidate inspected one exact dispatch generation. If another
	// reconciler republished it in the meantime, this claim must lose rather
	// than publish a second copy from its stale snapshot.
	if msg.DispatchStreamID == "" {
		filter["$and"] = bson.A{bson.M{"$or": bson.A{
			bson.M{"dispatch_stream_id": bson.M{"$exists": false}},
			bson.M{"dispatch_stream_id": ""},
		}}}
	} else {
		filter["dispatch_stream_id"] = msg.DispatchStreamID
	}
	update := bson.M{
		"$set": bson.M{"reconcile_claim_until": now.Add(lease)},
		"$inc": bson.M{"reconcile_attempts": 1},
	}
	var claimed domain.TelegramMessage
	err := r.coll.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&claimed)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("claim reconcile: %w", err)
	}
	return &claimed, true, nil
}

// MarkReconciledProcessed converges a raw revision that the SQL watermark proves
// already applied (or that needs no further work, such as review).
func (r *MessagesRepo) MarkReconciledProcessed(ctx context.Context, msg *domain.TelegramMessage, reason string) error {
	set := bson.M{
		"processing_status":     domain.ProcessingStatusProcessed,
		"dispatch_pending":      false,
		"reconcile_result":      reason,
		"reconcile_exhausted":   false,
		"reconcile_claim_until": "$$REMOVE",
	}
	if expiry, ok := r.db.rawExpiryExpression(); ok {
		set["expires_at"] = expiry
	} else {
		set["expires_at"] = "$$REMOVE"
	}
	_, err := r.coll.UpdateOne(ctx, bson.M{
		"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID,
		"dispatch_hash": domain.RevisionKey(msg),
	}, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}})
	return err
}

// MarkReconcileRepublication records the new stream entry and releases the
// lease while processing remains pending.
func (r *MessagesRepo) MarkReconcileRepublication(ctx context.Context, msg *domain.TelegramMessage, streamID string) error {
	_, err := r.coll.UpdateOne(ctx, bson.M{
		"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID,
		"dispatch_hash": domain.RevisionKey(msg),
	}, bson.M{
		"$set": bson.M{
			"dispatch_stream_id": streamID,
			"dispatch_pending":   false,
			"reconcile_result":   "republished",
		},
		"$unset": bson.M{"reconcile_claim_until": "", "expires_at": ""},
	})
	return err
}

// MarkReconcileFailure releases the lease and records the last error class
// without copying raw content into Mongo reconciliation state.
func (r *MessagesRepo) MarkReconcileFailure(ctx context.Context, msg *domain.TelegramMessage, reason string) error {
	_, err := r.coll.UpdateOne(ctx, bson.M{
		"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID,
		"dispatch_hash": domain.RevisionKey(msg),
	}, bson.M{
		"$set":   bson.M{"reconcile_result": reason},
		"$unset": bson.M{"reconcile_claim_until": "", "expires_at": ""},
	})
	return err
}

// MarkReconcileExhausted stops automatic attempts. An operator must inspect
// the alert and replay the minimal dead-letter entry explicitly.
func (r *MessagesRepo) MarkReconcileExhausted(ctx context.Context, msg *domain.TelegramMessage) error {
	_, err := r.coll.UpdateOne(ctx, bson.M{
		"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID,
		"dispatch_hash": domain.RevisionKey(msg),
	}, bson.M{
		"$set":   bson.M{"reconcile_exhausted": true, "reconcile_result": "exhausted"},
		"$unset": bson.M{"reconcile_claim_until": "", "expires_at": ""},
	})
	return err
}

// ResetReconcileForReplay clears the exhaustion fence after an explicitly
// audited dead-letter replay.
func (r *MessagesRepo) ResetReconcileForReplay(ctx context.Context, msg *domain.TelegramMessage, streamID string) error {
	_, err := r.coll.UpdateOne(ctx, bson.M{
		"telegram_chat_id": msg.TelegramChatID, "telegram_message_id": msg.TelegramMessageID,
		"dispatch_hash": domain.RevisionKey(msg),
	}, bson.M{
		"$set": bson.M{
			"dispatch_stream_id":  streamID,
			"dispatch_pending":    false,
			"reconcile_attempts":  0,
			"reconcile_exhausted": false,
			"reconcile_result":    "dlq_replayed",
		},
		"$unset": bson.M{"reconcile_claim_until": "", "expires_at": ""},
	})
	return err
}

// ListForReextract returns raw messages in a stable keyset order. The cursor
// is exclusive after the first page; callers persist the last tuple and pass
// it back to resume without loading the collection into memory.
func (r *MessagesRepo) ListForReextract(ctx context.Context, after time.Time, afterChatID, afterMessageID int64, limit int64) ([]domain.TelegramMessage, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	filter := bson.M{"message_text": bson.M{"$exists": true}}
	if !after.IsZero() {
		filter["$or"] = bson.A{
			bson.M{"received_at": bson.M{"$gt": after}},
			bson.M{"received_at": after, "telegram_chat_id": bson.M{"$gt": afterChatID}},
			bson.M{"received_at": after, "telegram_chat_id": afterChatID, "telegram_message_id": bson.M{"$gt": afterMessageID}},
		}
	}
	opts := options.Find().SetLimit(limit).SetSort(bson.D{{Key: "received_at", Value: 1}, {Key: "telegram_chat_id", Value: 1}, {Key: "telegram_message_id", Value: 1}})
	cursor, err := r.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("find messages for re-extraction: %w", err)
	}
	defer cursor.Close(ctx)
	var messages []domain.TelegramMessage
	if err := cursor.All(ctx, &messages); err != nil {
		return nil, fmt.Errorf("decode messages for re-extraction: %w", err)
	}
	return messages, nil
}

func (r *MessagesRepo) ConfigureRetention(ctx context.Context, days int) error {
	return r.db.ConfigureRetention(ctx, days)
}
