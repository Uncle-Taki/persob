package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/perso/perso-mind/internal/domain"
)

type TelegramSourceRepo struct {
	db *DB
}

func NewTelegramSourceRepo(db *DB) *TelegramSourceRepo {
	return &TelegramSourceRepo{db: db}
}

func (r *TelegramSourceRepo) Create(ctx context.Context, s *domain.TelegramSource) error {
	if s.ID == uuid.Nil {
		s.ID = uuid.New()
	}
	now := time.Now().UTC()
	s.CreatedAt = now
	s.UpdatedAt = now

	capsJSON, err := json.Marshal(s.Capabilities)
	if err != nil {
		return fmt.Errorf("marshal capabilities: %w", err)
	}

	query := `
		INSERT INTO telegram_sources (
			id, owner_id, telegram_peer_id, telegram_access_hash, username, title,
			source_type, access_type, expected_type, detected_type, linked_discussion_peer_id, linked_discussion_access_hash,
			capabilities, is_active, ingestion_status, last_message_id, last_synced_at,
			created_at, updated_at,external_llm_allowed
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10, $11, $12,
			$13, $14, $15, $16, $17,
			$18, $19,$20
		)
		ON CONFLICT (workspace_id, telegram_peer_id) DO UPDATE SET
			is_active=CASE WHEN telegram_sources.deleted_at IS NOT NULL THEN EXCLUDED.is_active ELSE telegram_sources.is_active END,ingestion_status=CASE WHEN telegram_sources.deleted_at IS NOT NULL THEN EXCLUDED.ingestion_status ELSE telegram_sources.ingestion_status END,deleted_at=NULL,external_llm_allowed=EXCLUDED.external_llm_allowed,telegram_access_hash=EXCLUDED.telegram_access_hash,title = EXCLUDED.title,
			username = EXCLUDED.username,
			source_type = EXCLUDED.source_type,
			access_type = EXCLUDED.access_type,
			detected_type = EXCLUDED.detected_type,
			linked_discussion_peer_id = EXCLUDED.linked_discussion_peer_id,
			linked_discussion_access_hash = EXCLUDED.linked_discussion_access_hash,
			capabilities = EXCLUDED.capabilities,
			updated_at = EXCLUDED.updated_at
		RETURNING id, created_at, updated_at,workspace_id,owner_id,is_active,ingestion_status
	`

	var expectedTypeStr *string
	if s.ExpectedType != "" {
		str := string(s.ExpectedType)
		expectedTypeStr = &str
	}

	err = r.db.Pool.QueryRow(ctx, query,
		s.ID, s.OwnerID, s.TelegramPeerID, s.TelegramAccessHash, s.Username, s.Title,
		string(s.SourceType), string(s.AccessType), expectedTypeStr, string(s.DetectedType), s.LinkedDiscussionPeerID, s.LinkedDiscussionAccessHash,
		capsJSON, s.IsActive, string(s.IngestionStatus), s.LastMessageID, s.LastSyncedAt,
		s.CreatedAt, s.UpdatedAt, s.ExternalLLMAllowed,
	).Scan(&s.ID, &s.CreatedAt, &s.UpdatedAt, &s.WorkspaceID, &s.OwnerID, &s.IsActive, &s.IngestionStatus)

	if err != nil {
		return fmt.Errorf("create telegram source: %w", err)
	}

	return nil
}

func (r *TelegramSourceRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.TelegramSource, error) {
	query := `
		SELECT 
			id, owner_id, telegram_peer_id, telegram_access_hash, username, title,
			source_type, access_type, expected_type, detected_type, linked_discussion_peer_id, linked_discussion_access_hash,
			capabilities, is_active, ingestion_status, last_message_id, last_synced_at,
			created_at, updated_at,external_llm_allowed,workspace_id
		FROM telegram_sources
		WHERE id = $1 AND deleted_at IS NULL
	`
	var s domain.TelegramSource
	var capsJSON []byte
	var expectedType *string

	err := r.db.Pool.QueryRow(ctx, query, id).Scan(
		&s.ID, &s.OwnerID, &s.TelegramPeerID, &s.TelegramAccessHash, &s.Username, &s.Title,
		&s.SourceType, &s.AccessType, &expectedType, &s.DetectedType, &s.LinkedDiscussionPeerID, &s.LinkedDiscussionAccessHash,
		&capsJSON, &s.IsActive, &s.IngestionStatus, &s.LastMessageID, &s.LastSyncedAt,
		&s.CreatedAt, &s.UpdatedAt, &s.ExternalLLMAllowed, &s.WorkspaceID,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.New("source not found")
		}
		return nil, fmt.Errorf("get telegram source by id: %w", err)
	}

	if expectedType != nil {
		s.ExpectedType = domain.TelegramSourceType(*expectedType)
	}
	if len(capsJSON) > 0 {
		_ = json.Unmarshal(capsJSON, &s.Capabilities)
	}

	return &s, nil
}

func (r *TelegramSourceRepo) GetByPeerID(ctx context.Context, ownerID uuid.UUID, peerID int64) (*domain.TelegramSource, error) {
	query := `
		SELECT 
			id, owner_id, telegram_peer_id, telegram_access_hash, username, title,
			source_type, access_type, expected_type, detected_type, linked_discussion_peer_id, linked_discussion_access_hash,
			capabilities, is_active, ingestion_status, last_message_id, last_synced_at,
			created_at, updated_at,external_llm_allowed,workspace_id
		FROM telegram_sources
		WHERE owner_id = $1 AND telegram_peer_id = $2 AND deleted_at IS NULL
	`
	var s domain.TelegramSource
	var capsJSON []byte
	var expectedType *string

	err := r.db.Pool.QueryRow(ctx, query, ownerID, peerID).Scan(
		&s.ID, &s.OwnerID, &s.TelegramPeerID, &s.TelegramAccessHash, &s.Username, &s.Title,
		&s.SourceType, &s.AccessType, &expectedType, &s.DetectedType, &s.LinkedDiscussionPeerID, &s.LinkedDiscussionAccessHash,
		&capsJSON, &s.IsActive, &s.IngestionStatus, &s.LastMessageID, &s.LastSyncedAt,
		&s.CreatedAt, &s.UpdatedAt, &s.ExternalLLMAllowed, &s.WorkspaceID,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.New("source not found")
		}
		return nil, fmt.Errorf("get telegram source by peer: %w", err)
	}

	if expectedType != nil {
		s.ExpectedType = domain.TelegramSourceType(*expectedType)
	}
	if len(capsJSON) > 0 {
		_ = json.Unmarshal(capsJSON, &s.Capabilities)
	}

	return &s, nil
}

func (r *TelegramSourceRepo) ListByOwner(ctx context.Context, ownerID uuid.UUID) ([]*domain.TelegramSource, error) {
	query := `
		SELECT 
			id, owner_id, telegram_peer_id, telegram_access_hash, username, title,
			source_type, access_type, expected_type, detected_type, linked_discussion_peer_id, linked_discussion_access_hash,
			capabilities, is_active, ingestion_status, last_message_id, last_synced_at,
			created_at, updated_at,external_llm_allowed,workspace_id
		FROM telegram_sources
		WHERE owner_id = $1 AND deleted_at IS NULL
		ORDER BY created_at DESC
	`
	rows, err := r.db.Pool.Query(ctx, query, ownerID)
	if err != nil {
		return nil, fmt.Errorf("list telegram sources: %w", err)
	}
	defer rows.Close()

	var sources []*domain.TelegramSource
	for rows.Next() {
		var s domain.TelegramSource
		var capsJSON []byte
		var expectedType *string

		if err := rows.Scan(
			&s.ID, &s.OwnerID, &s.TelegramPeerID, &s.TelegramAccessHash, &s.Username, &s.Title,
			&s.SourceType, &s.AccessType, &expectedType, &s.DetectedType, &s.LinkedDiscussionPeerID, &s.LinkedDiscussionAccessHash,
			&capsJSON, &s.IsActive, &s.IngestionStatus, &s.LastMessageID, &s.LastSyncedAt,
			&s.CreatedAt, &s.UpdatedAt, &s.ExternalLLMAllowed, &s.WorkspaceID,
		); err != nil {
			return nil, fmt.Errorf("scan telegram source: %w", err)
		}

		if expectedType != nil {
			s.ExpectedType = domain.TelegramSourceType(*expectedType)
		}
		if len(capsJSON) > 0 {
			_ = json.Unmarshal(capsJSON, &s.Capabilities)
		}
		sources = append(sources, &s)
	}

	return sources, nil
}

func (r *TelegramSourceRepo) ListActiveSources(ctx context.Context) ([]*domain.TelegramSource, error) {
	query := `
		SELECT 
			id, owner_id, telegram_peer_id, telegram_access_hash, username, title,
			source_type, access_type, expected_type, detected_type, linked_discussion_peer_id, linked_discussion_access_hash,
			capabilities, is_active, ingestion_status, last_message_id, last_synced_at,
			created_at, updated_at,external_llm_allowed,workspace_id
		FROM telegram_sources
		WHERE is_active = true AND ingestion_status = 'active' AND deleted_at IS NULL
		ORDER BY created_at ASC
	`
	rows, err := r.db.Pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list active telegram sources: %w", err)
	}
	defer rows.Close()

	var sources []*domain.TelegramSource
	for rows.Next() {
		var s domain.TelegramSource
		var capsJSON []byte
		var expectedType *string

		if err := rows.Scan(
			&s.ID, &s.OwnerID, &s.TelegramPeerID, &s.TelegramAccessHash, &s.Username, &s.Title,
			&s.SourceType, &s.AccessType, &expectedType, &s.DetectedType, &s.LinkedDiscussionPeerID, &s.LinkedDiscussionAccessHash,
			&capsJSON, &s.IsActive, &s.IngestionStatus, &s.LastMessageID, &s.LastSyncedAt,
			&s.CreatedAt, &s.UpdatedAt, &s.ExternalLLMAllowed, &s.WorkspaceID,
		); err != nil {
			return nil, fmt.Errorf("scan active telegram source: %w", err)
		}

		if expectedType != nil {
			s.ExpectedType = domain.TelegramSourceType(*expectedType)
		}
		if len(capsJSON) > 0 {
			_ = json.Unmarshal(capsJSON, &s.Capabilities)
		}
		sources = append(sources, &s)
	}

	return sources, nil
}

func (r *TelegramSourceRepo) UpdateStatus(ctx context.Context, id uuid.UUID, status domain.IngestionStatus, isActive *bool) error {
	if status != domain.IngestionStatusActive || (isActive != nil && !*isActive) {
		releaseBoundary, lockErr := r.db.SendBoundaryLock(ctx, true)
		if lockErr != nil {
			return lockErr
		}
		defer releaseBoundary.Release()
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	query := `
		UPDATE telegram_sources
		SET ingestion_status = $2,
		    is_active = COALESCE($3, is_active),
		    updated_at = NOW()
		WHERE id = $1 AND deleted_at IS NULL
	`
	cmd, err := tx.Exec(ctx, query, id, string(status), isActive)
	if err != nil {
		return fmt.Errorf("update telegram source status: %w", err)
	}
	if cmd.RowsAffected() == 0 {
		return errors.New("source not found")
	}
	if status != domain.IngestionStatusActive || (isActive != nil && !*isActive) {
		if _, err = tx.Exec(ctx, `UPDATE action_approvals a SET status='revoked',revoked_at=NOW()
			FROM conversations c JOIN offers o ON o.id=c.offer_id
			WHERE a.conversation_id=c.id AND o.source_id=$1
			  AND a.revoked_at IS NULL AND a.status IN ('pending','approved','used')`, id); err != nil {
			return fmt.Errorf("revoke source approvals: %w", err)
		}
		if _, err = tx.Exec(ctx, `UPDATE conversations c SET invalidated_at=COALESCE(c.invalidated_at,NOW()),
			draft_key=NULL,invalidated_reason='source_disabled',approved_at=NULL,approval_expires_at=NULL,
			approval_action_id=NULL,approval_action_digest='',approval_requirement_id=NULL,approval_requirement_version=NULL,
			version=c.version+1,updated_at=NOW()
			FROM offers o WHERE c.offer_id=o.id AND o.source_id=$1 AND c.invalidated_at IS NULL`, id); err != nil {
			return fmt.Errorf("invalidate source conversations: %w", err)
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='source_disabled',claimed_at=NULL,
			last_error='Source disabled'
			WHERE conversation_id IN (SELECT c.id FROM conversations c JOIN offers o ON o.id=c.offer_id WHERE o.source_id=$1)
			AND (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))`, id); err != nil {
			return fmt.Errorf("cancel source outbound work: %w", err)
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages m SET status='uncertain',uncertain_reason='source_disabled_during_send',
			last_error='Delivery outcome requires review'
			FROM conversations c JOIN offers o ON o.id=c.offer_id
			WHERE m.conversation_id=c.id AND o.source_id=$1
			  AND m.status='sending' AND m.send_started_at IS NOT NULL`, id); err != nil {
			return fmt.Errorf("mark source uncertain work: %w", err)
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE source_crawls SET status='paused',claim_token=NULL,lease_until=NULL,updated_at=NOW()
 WHERE source_id=$1 AND status IN ('queued','running','waiting')
 AND EXISTS(SELECT 1 FROM telegram_sources WHERE id=$1 AND (NOT is_active OR ingestion_status<>'active'))`, id); err != nil {
		return fmt.Errorf("pause source crawls: %w", err)
	}
	return tx.Commit(ctx)
}

func (r *TelegramSourceRepo) UpdateSyncCheckpoint(ctx context.Context, id uuid.UUID, lastMsgID int64, syncedAt time.Time) error {
	query := `
		UPDATE telegram_sources
		SET last_message_id = GREATEST(last_message_id, $2),
		    last_synced_at = $3,
		    updated_at = NOW()
		WHERE id = $1 AND deleted_at IS NULL
	`
	_, err := r.db.Pool.Exec(ctx, query, id, lastMsgID, syncedAt)
	if err != nil {
		return fmt.Errorf("update sync checkpoint: %w", err)
	}
	return nil
}

func (r *TelegramSourceRepo) Delete(ctx context.Context, id uuid.UUID, ownerID uuid.UUID) error {
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var exists bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM telegram_sources WHERE id=$1 AND owner_id=$2 FOR UPDATE)`,
		id, ownerID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return errors.New("source not found")
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals a SET status='revoked',revoked_at=NOW()
		FROM conversations c JOIN offers o ON o.id=c.offer_id
		WHERE a.conversation_id=c.id AND o.source_id=$1
		  AND a.revoked_at IS NULL AND a.status IN ('pending','approved','used')`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages m SET status='cancelled',cancel_reason='source_removed',claimed_at=NULL
		FROM conversations c JOIN offers o ON o.id=c.offer_id
		WHERE m.conversation_id=c.id AND o.source_id=$1
		  AND (m.status IN ('queued','failed') OR (m.status='sending' AND m.send_started_at IS NULL))`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages m SET status='uncertain',uncertain_reason='source_removed_during_send'
		FROM conversations c JOIN offers o ON o.id=c.offer_id
		WHERE m.conversation_id=c.id AND o.source_id=$1
		  AND m.status='sending' AND m.send_started_at IS NOT NULL`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations c SET invalidated_at=COALESCE(c.invalidated_at,NOW()),
		draft_key=NULL,invalidated_reason='source_removed',approved_at=NULL,approval_expires_at=NULL,
		approval_action_id=NULL,approval_action_digest='',approval_requirement_id=NULL,approval_requirement_version=NULL,
		version=c.version+1,updated_at=NOW()
		FROM offers o WHERE c.offer_id=o.id AND o.source_id=$1 AND c.invalidated_at IS NULL`, id); err != nil {
		return err
	}
	cmd, err := tx.Exec(ctx, `DELETE FROM telegram_sources WHERE id = $1 AND owner_id = $2`, id, ownerID)
	if err != nil {
		return fmt.Errorf("delete telegram source: %w", err)
	}
	if cmd.RowsAffected() == 0 {
		return errors.New("source not found")
	}
	return tx.Commit(ctx)
}

// PeerMonitoringStatus distinguishes a paused normalized source from no registry
// entry, so the legacy allowlist cannot reactivate a paused normalized source.
func (r *TelegramSourceRepo) PeerMonitoringStatus(ctx context.Context, peerID int64) (configured, active bool, err error) {
	err = r.db.Pool.QueryRow(ctx, `SELECT COUNT(*) > 0, COALESCE(BOOL_OR(is_active AND ingestion_status = 'active' AND deleted_at IS NULL), false)
 FROM telegram_sources WHERE telegram_peer_id=$1 OR (linked_discussion_peer_id=$1 AND NOT EXISTS(SELECT 1 FROM telegram_sources direct WHERE direct.telegram_peer_id=$1))`, peerID).Scan(&configured, &active)
	return
}

type HistoryScan struct {
	Checkpoint int64
	Offset     int
	Newest     int64
}

func (r *TelegramSourceRepo) LoadHistoryScan(ctx context.Context, id uuid.UUID) (HistoryScan, error) {
	var scan HistoryScan
	err := r.db.Pool.QueryRow(ctx, `
		SELECT history_message_id, history_scan_offset, history_scan_newest
		FROM telegram_sources WHERE id=$1
	`, id).Scan(&scan.Checkpoint, &scan.Offset, &scan.Newest)
	return scan, err
}

// SaveHistoryScan records covered progress without advancing the checkpoint
// until the previous boundary or the end of accessible history is reached.
func (r *TelegramSourceRepo) SaveHistoryScan(ctx context.Context, id uuid.UUID, previous HistoryScan, offset int, newest int64, complete bool) error {
	tag, err := r.db.Pool.Exec(ctx, `
		UPDATE telegram_sources
		SET history_scan_offset=CASE WHEN $7 THEN 0 ELSE $5 END,
		    history_scan_newest=CASE WHEN $7 THEN 0 ELSE $6 END,
		    history_message_id=CASE WHEN $7 THEN GREATEST(history_message_id,$6) ELSE history_message_id END,
		    last_message_id=CASE WHEN $7 THEN GREATEST(last_message_id,$6) ELSE last_message_id END,
		    last_synced_at=CASE WHEN $7 THEN NOW() ELSE last_synced_at END
		WHERE id=$1 AND history_message_id=$2 AND history_scan_offset=$3 AND history_scan_newest=$4
		  AND is_active AND deleted_at IS NULL AND ingestion_status='active'
	`, id, previous.Checkpoint, previous.Offset, previous.Newest, offset, newest, complete)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("history checkpoint or source changed")
	}
	return nil
}

func (r *TelegramSourceRepo) AllowExternalProcessing(ctx context.Context, id string, owner uuid.UUID) (bool, error) {
	key, err := uuid.Parse(id)
	if err != nil {
		return false, nil
	}
	var allowed bool
	err = r.db.Pool.QueryRow(ctx, `SELECT external_llm_allowed AND is_active AND ingestion_status='active' FROM telegram_sources WHERE id=$1 AND owner_id=$2 AND deleted_at IS NULL`, key, owner).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return allowed, err
}
func (r *TelegramSourceRepo) ReserveLLMRequest(ctx context.Context, limit int) (bool, error) {
	var count int
	err := r.db.Pool.QueryRow(ctx, `INSERT INTO llm_usage_buckets(minute,requests)VALUES(date_trunc('minute',NOW()),1) ON CONFLICT(minute) DO UPDATE SET requests=llm_usage_buckets.requests+1 WHERE llm_usage_buckets.requests<$1 RETURNING requests`, limit).Scan(&count)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return count > 0, err
}
