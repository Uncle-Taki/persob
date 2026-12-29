package worker

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

const reconcileAuditActor = "system:reconciler"

// Reconciler closes the gap between MongoDB raw revisions and the committed SQL
// watermark. It republishes aged pending work that Redis lost after the dispatch
// marker, converges work already committed in SQL, bounds attempts, and leaves a
// minimal, auditable dead letter when automatic recovery stops.
type Reconciler struct {
	db          *postgres.DB
	messages    *mongodb.MessagesRepo
	offers      *postgres.OfferRepo
	producer    *queue.Producer
	redis       *queue.Client
	streamKey   string
	groupName   string
	maxAttempts int
	lease       time.Duration
	now         func() time.Time
}

type ReconcileReport struct {
	Scanned     int
	Converged   int
	Republished int
	Deferred    int
	Review      int
	Exhausted   int
	Failed      int
}

type ReplayReport struct {
	Read     int
	Replayed int
	Missing  int
	Failed   int
}

func NewReconciler(db *postgres.DB, messages *mongodb.MessagesRepo, producer *queue.Producer,
	redis *queue.Client, streamKey, groupName string) *Reconciler {
	return &Reconciler{
		db: db, messages: messages, offers: postgres.NewOfferRepo(db), producer: producer,
		redis: redis, streamKey: streamKey, groupName: groupName,
		maxAttempts: 3, lease: 30 * time.Second, now: time.Now,
	}
}

func (r *Reconciler) SetMaxAttempts(n int) {
	if n > 0 {
		r.maxAttempts = n
	}
}

func (r *Reconciler) Run(ctx context.Context, interval, age time.Duration, limit int) error {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if age <= 0 {
		age = 2 * time.Minute
	}
	run := func() {
		report, err := r.Reconcile(ctx, r.now().UTC().Add(-age), limit)
		if err != nil {
			slog.Error("raw revision reconcile", "error", err)
			return
		}
		if report.Scanned > 0 {
			slog.Info("raw revision reconcile", "scanned", report.Scanned, "converged", report.Converged,
				"republished", report.Republished, "deferred", report.Deferred, "review", report.Review,
				"exhausted", report.Exhausted, "failed", report.Failed)
		}
	}
	run()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			run()
		}
	}
}

// Reconcile examines aged raw revisions regardless of the dispatch marker. A
// revision already committed in SQL is marked processed in place; otherwise a
// lost or stale queue entry is republished under a bounded lease.
func (r *Reconciler) Reconcile(ctx context.Context, olderThan time.Time, limit int) (ReconcileReport, error) {
	report := ReconcileReport{}
	now := r.now().UTC()
	candidates, err := r.messages.ReconcileCandidates(ctx, olderThan, now, int64(limit))
	if err != nil {
		return report, err
	}
	for i := range candidates {
		msg := &candidates[i]
		report.Scanned++
		revision := rawRevision(msg)
		sourceMessageID := fmt.Sprintf("%d_%d", msg.TelegramChatID, msg.TelegramMessageID)

		watermark, err := r.offers.MessageRevisionState(ctx, sourceMessageID)
		if err != nil {
			report.Failed++
			continue
		}
		// Only a watermark at or beyond this raw revision proves the work was
		// applied. An older review watermark must not swallow a newer edit.
		if watermark != nil && (watermark.RevisionAt.After(revision) ||
			(watermark.RevisionAt.Equal(revision) && watermark.RawRevisionKey != "" && watermark.RawRevisionKey == domain.RevisionKey(msg))) {
			if watermark.Status == "review" {
				// Audit the outcome before declaring the raw revision complete;
				// a later failure would otherwise lose the only completion record.
				if err := r.audit(ctx, "raw.reconcile_review", sourceMessageID+":"+domain.RevisionKey(msg),
					map[string]any{"revision_at": revision, "reason": "ambiguous_sql_revision"}); err != nil {
					report.Failed++
					continue
				}
				if err := r.messages.MarkReconciledProcessed(ctx, msg, "review_required"); err != nil {
					report.Failed++
					continue
				}
				report.Review++
				continue
			}
			if err := r.audit(ctx, "raw.reconciled", sourceMessageID+":"+domain.RevisionKey(msg),
				map[string]any{"revision_at": revision, "result": "sql_watermark"}); err != nil {
				report.Failed++
				continue
			}
			if err := r.messages.MarkReconciledProcessed(ctx, msg, "sql_watermark"); err != nil {
				report.Failed++
				continue
			}
			report.Converged++
			continue
		}

		if msg.ReconcileAttempts >= r.maxAttempts {
			r.exhaust(ctx, msg, &report)
			continue
		}

		if msg.DispatchStreamID != "" {
			state, qerr := r.redis.StreamEntryState(ctx, r.streamKey, r.groupName, msg.DispatchStreamID)
			if qerr != nil {
				report.Failed++
				continue
			}
			if state.Exists && (!state.Delivered || state.Pending) {
				// The entry is still queued or owned by a consumer. Redis has
				// not lost the work, so republication would only duplicate it.
				report.Deferred++
				continue
			}
			// A missing entry was lost after the dispatch marker. An existing,
			// delivered and acknowledged entry without the SQL watermark was
			// consumed without committing, so both require republication.
		}

		claimed, ok, err := r.messages.ClaimReconcile(ctx, msg, now, r.lease, r.maxAttempts)
		if err != nil {
			report.Failed++
			continue
		}
		if !ok {
			// Another reconciler owns the lease, or the revision completed.
			continue
		}
		streamID, err := r.producer.PublishMessage(ctx, claimed)
		if err != nil {
			_ = r.messages.MarkReconcileFailure(ctx, claimed, "publish_failed")
			_ = r.audit(ctx, "raw.reconcile_failed", sourceMessageID,
				map[string]any{"revision_at": revision, "attempt": claimed.ReconcileAttempts})
			if claimed.ReconcileAttempts >= r.maxAttempts {
				r.exhaust(ctx, claimed, &report)
			} else {
				report.Failed++
			}
			continue
		}
		if err := r.audit(ctx, "raw.reconciled", sourceMessageID+":"+domain.RevisionKey(msg), map[string]any{
			"revision_at": revision, "result": "republished", "stream_id": streamID,
			"attempt": claimed.ReconcileAttempts,
		}); err != nil {
			report.Failed++
			continue
		}
		if err := r.messages.MarkReconcileRepublication(ctx, claimed, streamID); err != nil {
			report.Failed++
			continue
		}
		report.Republished++
	}
	return report, nil
}

func (r *Reconciler) exhaust(ctx context.Context, msg *domain.TelegramMessage, report *ReconcileReport) {
	sourceMessageID := fmt.Sprintf("%d_%d", msg.TelegramChatID, msg.TelegramMessageID)
	if err := r.writeDeadLetter(ctx, msg, "reconcile_attempts_exhausted"); err != nil {
		report.Failed++
		return
	}
	if err := r.audit(ctx, "raw.reconcile_exhausted", sourceMessageID+":"+domain.RevisionKey(msg), map[string]any{
		"revision_at": rawRevision(msg), "revision_key": domain.RevisionKey(msg), "attempts": msg.ReconcileAttempts,
	}); err != nil {
		report.Failed++
		return
	}
	if err := r.messages.MarkReconcileExhausted(ctx, msg); err != nil {
		report.Failed++
		return
	}
	report.Exhausted++
}

func (r *Reconciler) writeDeadLetter(ctx context.Context, msg *domain.TelegramMessage, reason string) error {
	key := domain.RevisionKey(msg)
	return r.redis.AddDeadLetterOnce(ctx, r.deadStreamKey(), key, map[string]interface{}{
		"original_id":   fmt.Sprintf("%d_%d", msg.TelegramChatID, msg.TelegramMessageID),
		"group":         r.groupName,
		"reason":        reason,
		"chat_id":       msg.TelegramChatID,
		"msg_id":        msg.TelegramMessageID,
		"revision_at":   rawRevision(msg).UTC().Format(time.RFC3339Nano),
		"revision_key":  key,
		"tombstone_key": key,
	})
}

// ReplayDeadLetters republishes explicitly selected tombstones after fetching
// the raw revision from MongoDB. Every attempt is audited; the tombstone is
// deleted only after a successful publish.
func (r *Reconciler) ReplayDeadLetters(ctx context.Context, limit int) (ReplayReport, error) {
	report := ReplayReport{}
	entries, err := r.redis.DeadLetters(ctx, r.deadStreamKey(), int64(limit))
	if err != nil {
		return report, err
	}
	for _, entry := range entries {
		report.Read++
		chatID := int64Value(entry.Values["chat_id"])
		messageID := int64Value(entry.Values["msg_id"])
		entityID := fmt.Sprintf("%d_%d", chatID, messageID)
		if chatID == 0 || messageID == 0 {
			_ = r.audit(ctx, "raw.dead_letter_missing", entityID, map[string]any{"reason": "identity_missing"})
			report.Missing++
			continue
		}
		msg, err := r.messages.GetByChatAndMessageID(ctx, chatID, messageID)
		if err != nil || msg == nil {
			_ = r.audit(ctx, "raw.dead_letter_missing", entityID, map[string]any{"reason": "raw_message_missing"})
			report.Missing++
			continue
		}
		tombstoneKey, _ := entry.Values["revision_key"].(string)
		if tombstoneKey == "" {
			tombstoneKey, _ = entry.Values["tombstone_key"].(string)
		}
		currentKey := domain.RevisionKey(msg)
		superseded := tombstoneKey != "" && tombstoneKey != currentKey
		if tombstoneKey == "" {
			if revisionText, ok := entry.Values["revision_at"].(string); ok && revisionText != "" {
				if tombstoneRevision, parseErr := time.Parse(time.RFC3339Nano, revisionText); parseErr == nil && rawRevision(msg).After(tombstoneRevision) {
					superseded = true
				}
			}
		}
		if superseded {
			if err := r.audit(ctx, "raw.dead_letter_superseded", entry.ID, map[string]any{
				"reason": "raw_revision_changed", "tombstone_revision_key": tombstoneKey,
				"current_revision_key": currentKey,
			}); err != nil {
				report.Failed++
				continue
			}
			if err := r.redis.DeleteStreamEntry(ctx, r.deadStreamKey(), entry.ID); err != nil {
				report.Failed++
				continue
			}
			report.Missing++ // resolved as superseded; it is no longer replayable
			continue
		}
		entityID = fmt.Sprintf("%d_%d:%s", chatID, messageID, currentKey)
		watermark, err := r.offers.MessageRevisionState(ctx, fmt.Sprintf("%d_%d", chatID, messageID))
		if err != nil {
			report.Failed++
			continue
		}
		if watermark != nil && (watermark.RevisionAt.After(rawRevision(msg)) ||
			(watermark.RevisionAt.Equal(rawRevision(msg)) && watermark.RawRevisionKey == currentKey)) {
			if err := r.audit(ctx, "raw.dead_letter_already_committed", entityID, map[string]any{"result": watermark.Status}); err != nil {
				report.Failed++
				continue
			}
			if err := r.redis.DeleteStreamEntry(ctx, r.deadStreamKey(), entry.ID); err != nil {
				report.Failed++
				continue
			}
			report.Replayed++
			continue
		}
		streamID, err := r.producer.PublishMessageOnce(ctx, msg, currentKey)
		if err != nil {
			_ = r.audit(ctx, "raw.dead_letter_replay_failed", entityID, map[string]any{"reason": "publish_failed"})
			report.Failed++
			continue
		}
		if err := r.messages.ResetReconcileForReplay(ctx, msg, streamID); err != nil {
			_ = r.audit(ctx, "raw.dead_letter_replay_failed", entityID, map[string]any{"reason": "state_update_failed"})
			report.Failed++
			continue
		}
		if err := r.audit(ctx, "raw.dead_letter_replayed", entityID, map[string]any{
			"revision_at": rawRevision(msg), "stream_id": streamID,
		}); err != nil {
			report.Failed++
			continue
		}
		if err := r.redis.DeleteStreamEntry(ctx, r.deadStreamKey(), entry.ID); err != nil {
			report.Failed++
			continue
		}
		report.Replayed++
	}
	return report, nil
}

func (r *Reconciler) audit(ctx context.Context, action, entityID string, payload map[string]any) error {
	if action == "raw.reconcile_exhausted" || action == "raw.dead_letter_replayed" || action == "raw.dead_letter_superseded" || action == "raw.dead_letter_already_committed" || action == "raw.dead_letter_missing" || action == "raw.reconciled" || action == "raw.reconcile_review" {
		tx, err := r.db.Pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, action+":"+entityID); err != nil {
			return err
		}
		var exists bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM audit_logs WHERE action=$1 AND entity_type='telegram_message' AND entity_id=$2)`, action, entityID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
				VALUES($1,$2,'telegram_message',$3,$4)`, reconcileAuditActor, action, entityID, payload); err != nil {
				return err
			}
		}
		return tx.Commit(ctx)
	}
	_, err := r.db.Pool.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,$2,'telegram_message',$3,$4)`, reconcileAuditActor, action, entityID, payload)
	return err
}

func (r *Reconciler) deadStreamKey() string {
	return r.streamKey + ":dead"
}

func rawRevision(msg *domain.TelegramMessage) time.Time {
	if msg.EditedDate != nil {
		return msg.EditedDate.UTC()
	}
	if !msg.MessageDate.IsZero() {
		return msg.MessageDate.UTC()
	}
	return msg.ReceivedAt.UTC()
}

func int64Value(v interface{}) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case string:
		parsed, _ := strconv.ParseInt(n, 10, 64)
		return parsed
	default:
		return 0
	}
}
