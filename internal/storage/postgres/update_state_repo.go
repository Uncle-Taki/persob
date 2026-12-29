package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/gotd/td/telegram/updates"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/domain"
)

// UpdateStateRepo persists the gotd updates manager position and the channel
// access hashes it needs to resume after a restart.
type UpdateStateRepo struct {
	db *DB
}

func NewUpdateStateRepo(db *DB) *UpdateStateRepo { return &UpdateStateRepo{db: db} }

var (
	_ updates.StateStorage        = (*UpdateStateRepo)(nil)
	_ updates.ChannelAccessHasher = (*UpdateStateRepo)(nil)
)

func (r *UpdateStateRepo) GetState(ctx context.Context, userID int64) (updates.State, bool, error) {
	var s updates.State
	err := r.db.Pool.QueryRow(ctx, `SELECT pts,qts,date,seq FROM telegram_update_states WHERE telegram_account_id=$1`, userID).
		Scan(&s.Pts, &s.Qts, &s.Date, &s.Seq)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return updates.State{}, false, nil
		}
		return updates.State{}, false, err
	}
	return s, true, nil
}

func (r *UpdateStateRepo) SetState(ctx context.Context, userID int64, state updates.State) error {
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO telegram_update_states(telegram_account_id,pts,qts,date,seq)
		VALUES($1,$2,$3,$4,$5)
		ON CONFLICT(telegram_account_id) DO UPDATE
		SET pts=EXCLUDED.pts,qts=EXCLUDED.qts,date=EXCLUDED.date,seq=EXCLUDED.seq,updated_at=NOW()`,
		userID, state.Pts, state.Qts, state.Date, state.Seq)
	return err
}

func (r *UpdateStateRepo) updateStateField(ctx context.Context, userID int64, column string, value int) error {
	tag, err := r.db.Pool.Exec(ctx, `UPDATE telegram_update_states SET `+column+`=$2,updated_at=NOW() WHERE telegram_account_id=$1`, userID, value)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("telegram update state for account %d not found", userID)
	}
	return nil
}

func (r *UpdateStateRepo) SetPts(ctx context.Context, userID int64, pts int) error {
	return r.updateStateField(ctx, userID, "pts", pts)
}
func (r *UpdateStateRepo) SetQts(ctx context.Context, userID int64, qts int) error {
	return r.updateStateField(ctx, userID, "qts", qts)
}
func (r *UpdateStateRepo) SetDate(ctx context.Context, userID int64, date int) error {
	return r.updateStateField(ctx, userID, "date", date)
}
func (r *UpdateStateRepo) SetSeq(ctx context.Context, userID int64, seq int) error {
	return r.updateStateField(ctx, userID, "seq", seq)
}

func (r *UpdateStateRepo) SetDateSeq(ctx context.Context, userID int64, date, seq int) error {
	tag, err := r.db.Pool.Exec(ctx, `UPDATE telegram_update_states SET date=$2,seq=$3,updated_at=NOW() WHERE telegram_account_id=$1`, userID, date, seq)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("telegram update state for account %d not found", userID)
	}
	return nil
}

func (r *UpdateStateRepo) GetChannelPts(ctx context.Context, userID, channelID int64) (int, bool, error) {
	var pts int
	err := r.db.Pool.QueryRow(ctx, `SELECT pts FROM telegram_update_channel_states WHERE telegram_account_id=$1 AND channel_id=$2`, userID, channelID).Scan(&pts)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return pts, true, nil
}

func (r *UpdateStateRepo) SetChannelPts(ctx context.Context, userID, channelID int64, pts int) error {
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO telegram_update_channel_states(telegram_account_id,channel_id,pts)
		VALUES($1,$2,$3)
		ON CONFLICT(telegram_account_id,channel_id) DO UPDATE SET pts=EXCLUDED.pts,updated_at=NOW()`,
		userID, channelID, pts)
	return err
}

func (r *UpdateStateRepo) ForEachChannels(ctx context.Context, userID int64, f func(ctx context.Context, channelID int64, pts int) error) error {
	rows, err := r.db.Pool.Query(ctx, `SELECT channel_id,pts FROM telegram_update_channel_states WHERE telegram_account_id=$1 ORDER BY channel_id`, userID)
	if err != nil {
		return err
	}
	defer rows.Close()
	type channel struct {
		id  int64
		pts int
	}
	var channels []channel
	for rows.Next() {
		var c channel
		if err = rows.Scan(&c.id, &c.pts); err != nil {
			return err
		}
		channels = append(channels, c)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, c := range channels {
		if err = f(ctx, c.id, c.pts); err != nil {
			return err
		}
	}
	return nil
}

func (r *UpdateStateRepo) SetChannelAccessHash(ctx context.Context, userID, channelID, accessHash int64) error {
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO telegram_update_channel_access(telegram_account_id,channel_id,access_hash)
		VALUES($1,$2,$3)
		ON CONFLICT(telegram_account_id,channel_id) DO UPDATE SET access_hash=EXCLUDED.access_hash,updated_at=NOW()`,
		userID, channelID, accessHash)
	return err
}

func (r *UpdateStateRepo) GetChannelAccessHash(ctx context.Context, userID, channelID int64) (int64, bool, error) {
	var hash int64
	err := r.db.Pool.QueryRow(ctx, `SELECT access_hash FROM telegram_update_channel_access WHERE telegram_account_id=$1 AND channel_id=$2`, userID, channelID).Scan(&hash)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return hash, true, nil
}

// MarkUpdateGap suspends sends for the source behind a channel gap and queues a
// bounded history crawl. The advisory-free transaction relies on the single
// unfinished crawl index to collapse repeated gap callbacks.
func (r *TelegramSourceRepo) MarkUpdateGap(ctx context.Context, channelID int64) error {
	if channelID <= 0 {
		return nil
	}
	return r.MarkPeerGap(ctx, -1000000000000-channelID)
}

// MarkPeerGap fences the source that owns a peer, including a registered linked
// discussion. It is used when an update gap or an unrecoverable deletion means
// current listing terms can no longer be trusted until a crawl completes.
func (r *TelegramSourceRepo) MarkPeerGap(ctx context.Context, peerID int64) error {
	if peerID == 0 {
		return nil
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var sourceID uuid.UUID
	err = tx.QueryRow(ctx, `
		SELECT id FROM telegram_sources
		WHERE (telegram_peer_id=$1 OR linked_discussion_peer_id=$1)
		  AND workspace_id=$2 AND deleted_at IS NULL
		  AND is_active AND ingestion_status='active'
		  AND COALESCE((capabilities->>'can_read_history')::boolean,false)
		FOR UPDATE`, peerID, domain.WorkspaceID).Scan(&sourceID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}
	if err = r.markReconciliationRequired(ctx, tx, sourceID); err != nil {
		return err
	}
	if err = enqueueReconciliationCrawl(ctx, tx, sourceID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// MarkAccountGap covers the common update sequence, which is not attributable
// to one channel. Every active, readable source is fenced and queued.
func (r *TelegramSourceRepo) MarkAccountGap(ctx context.Context) error {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `
		SELECT id FROM telegram_sources
		WHERE workspace_id=$1 AND deleted_at IS NULL
		  AND is_active AND ingestion_status='active'
		  AND COALESCE((capabilities->>'can_read_history')::boolean,false)
		FOR UPDATE`, domain.WorkspaceID)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, id := range ids {
		if err = r.markReconciliationRequired(ctx, tx, id); err != nil {
			return err
		}
		if err = enqueueReconciliationCrawl(ctx, tx, id); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (r *TelegramSourceRepo) markReconciliationRequired(ctx context.Context, tx pgx.Tx, sourceID uuid.UUID) error {
	_, err := tx.Exec(ctx, `UPDATE telegram_sources
		SET reconciliation_generation=CASE WHEN reconciliation_required_at IS NULL
		      THEN reconciliation_generation+1 ELSE reconciliation_generation END,
		    reconciliation_required_at=COALESCE(reconciliation_required_at,NOW())
		WHERE id=$1`, sourceID)
	return err
}

// enqueueReconciliationCrawl asks the gateway that owns the session to re-read
// a bounded window. One unfinished recovery job per gap generation is the
// idempotency key; an unrelated operator crawl is not reused.
func enqueueReconciliationCrawl(ctx context.Context, tx pgx.Tx, sourceID uuid.UUID) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO source_crawls(id,workspace_id,source_id,requested_by,start_at,end_at,status,available_at,created_at,updated_at,reconciliation_generation)
		SELECT $1,$2,s.id,s.owner_id,
		  LEAST(
		    NOW()-INTERVAL '30 days',
		    COALESCE(s.last_synced_at,s.created_at,NOW()),
		    COALESCE((SELECT MIN(o.source_revision_at) FROM offers o
		      WHERE o.source_id=s.id AND o.listing_status='active'
		        AND o.source_revision_at>'epoch'),NOW())
		  ),
		  NOW(),'queued',NOW(),NOW(),NOW(),s.reconciliation_generation
		FROM telegram_sources s
		WHERE s.id=$3 AND s.workspace_id=$2 AND s.deleted_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM source_crawls c WHERE c.source_id=s.id
		      AND c.status IN ('queued','running','paused','waiting')
		      AND c.reconciliation_generation=s.reconciliation_generation)`,
		uuid.New(), domain.WorkspaceID, sourceID)
	return err
}
