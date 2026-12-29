package postgres

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/perso/perso-mind/internal/domain"
)

var (
	ErrCrawlConflict = errors.New("crawl conflicts with the current source or job state")
	ErrCrawlNotFound = errors.New("source or crawl not found")
)

type CrawlRepo struct{ db *DB }

func NewCrawlRepo(db *DB) *CrawlRepo             { return &CrawlRepo{db: db} }
func (r *TelegramSourceRepo) Crawls() *CrawlRepo { return NewCrawlRepo(r.db) }

const crawlColumns = `id,workspace_id,source_id,requested_by,start_at,end_at,status,offset_id,linked_offset_id,parent_complete,linked_complete,scanned,new_count,updated_count,skipped_count,oldest_at,attempts,available_at,created_at,updated_at,last_error,claim_token,lease_until`

func scanCrawl(row pgx.Row) (*domain.SourceCrawl, error) {
	j := new(domain.SourceCrawl)
	err := row.Scan(&j.ID, &j.WorkspaceID, &j.SourceID, &j.RequestedBy, &j.StartAt, &j.EndAt, &j.Status, &j.OffsetID, &j.LinkedOffsetID, &j.ParentComplete, &j.LinkedComplete, &j.Scanned, &j.NewCount, &j.UpdatedCount, &j.SkippedCount, &j.OldestAt, &j.Attempts, &j.AvailableAt, &j.CreatedAt, &j.UpdatedAt, &j.LastError, &j.ClaimToken, &j.LeaseUntil)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrCrawlNotFound
	}
	if err != nil {
		return nil, crawlError(err)
	}
	return j, nil
}

func crawlError(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "23505" {
		return ErrCrawlConflict
	}
	return err
}

// Lock the source before its jobs, matching pause/delete lock order. The
// composite workspace key prevents jobs from being attached to another workspace.
func lockCrawlSource(ctx context.Context, tx pgx.Tx, id uuid.UUID) (bool, error) {
	var active bool
	err := tx.QueryRow(ctx, `SELECT is_active AND ingestion_status='active' AND COALESCE((capabilities->>'can_read_history')::boolean,false) FROM telegram_sources WHERE id=$1 AND workspace_id=$2 AND deleted_at IS NULL FOR UPDATE`, id, domain.WorkspaceID).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrCrawlNotFound
	}
	return active, err
}

func (r *CrawlRepo) Create(ctx context.Context, sourceID, requester uuid.UUID, startDate string, now time.Time) (*domain.SourceCrawl, error) {
	start, err := domain.CrawlStartDate(startDate, now)
	if err != nil {
		return nil, err
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	active, err := lockCrawlSource(ctx, tx, sourceID)
	if err != nil {
		return nil, err
	}
	if !active {
		return nil, ErrCrawlConflict
	}
	j, err := scanCrawl(tx.QueryRow(ctx, `INSERT INTO source_crawls(id,workspace_id,source_id,requested_by,start_at,end_at,status,available_at,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,'queued',$6,$6,$6) RETURNING `+crawlColumns, uuid.New(), domain.WorkspaceID, sourceID, requester, start, now.UTC()))
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return j, nil
}

func (r *CrawlRepo) Latest(ctx context.Context, sourceID uuid.UUID) (*domain.SourceCrawl, error) {
	var exists bool
	if err := r.db.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM telegram_sources WHERE id=$1 AND workspace_id=$2 AND deleted_at IS NULL)`, sourceID, domain.WorkspaceID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrCrawlNotFound
	}
	j, err := scanCrawl(r.db.Pool.QueryRow(ctx, `SELECT `+crawlColumns+` FROM source_crawls WHERE source_id=$1 AND workspace_id=$2 ORDER BY created_at DESC,id DESC LIMIT 1`, sourceID, domain.WorkspaceID))
	if errors.Is(err, ErrCrawlNotFound) {
		return nil, nil
	}
	return j, err
}

func (r *CrawlRepo) Control(ctx context.Context, sourceID, jobID uuid.UUID, action string) (*domain.SourceCrawl, error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	active, err := lockCrawlSource(ctx, tx, sourceID)
	if err != nil {
		return nil, err
	}
	j, err := scanCrawl(tx.QueryRow(ctx, `SELECT `+crawlColumns+` FROM source_crawls WHERE id=$1 AND source_id=$2 AND workspace_id=$3 FOR UPDATE`, jobID, sourceID, domain.WorkspaceID))
	if err != nil {
		return nil, err
	}
	status, ok := domain.CrawlTransition(j.Status, action)
	if !ok || ((action == "resume" || action == "retry") && !active) {
		return nil, ErrCrawlConflict
	}
	j, err = scanCrawl(tx.QueryRow(ctx, `UPDATE source_crawls SET status=$2,claim_token=NULL,lease_until=NULL,available_at=NOW(),updated_at=NOW(),attempts=CASE WHEN $3='retry' THEN 0 ELSE attempts END,last_error=CASE WHEN $2='queued' THEN '' ELSE last_error END WHERE id=$1 RETURNING `+crawlColumns, jobID, status, action))
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return j, nil
}

// Claim fairly selects a single page of work, including a lease abandoned by a
// crashed gateway. Each new claim receives a fencing token.
func (r *CrawlRepo) Claim(ctx context.Context) (*domain.SourceCrawl, error) {
	j, err := scanCrawl(r.db.Pool.QueryRow(ctx, `WITH candidate AS (
 SELECT c.id FROM source_crawls c JOIN telegram_sources s ON s.id=c.source_id AND s.workspace_id=c.workspace_id
 WHERE c.workspace_id=$1 AND s.deleted_at IS NULL AND s.is_active AND s.ingestion_status='active' AND COALESCE((s.capabilities->>'can_read_history')::boolean,false)
 AND ((c.status IN ('queued','waiting') AND c.available_at<=NOW()) OR (c.status='running' AND c.lease_until<NOW()))
 ORDER BY c.available_at,c.updated_at,c.id FOR UPDATE OF c SKIP LOCKED LIMIT 1
 ) UPDATE source_crawls SET status='running',claim_token=$2,lease_until=NOW()+INTERVAL '2 minutes',updated_at=NOW()
 WHERE id=(SELECT id FROM candidate) RETURNING `+crawlColumns, domain.WorkspaceID, uuid.New()))
	if errors.Is(err, ErrCrawlNotFound) {
		return nil, nil
	}
	return j, err
}

const activeClaim = `id=$1 AND claim_token=$2 AND status='running' AND lease_until>NOW()
 AND EXISTS(SELECT 1 FROM telegram_sources s WHERE s.id=source_crawls.source_id AND s.workspace_id=source_crawls.workspace_id AND s.deleted_at IS NULL AND s.is_active AND s.ingestion_status='active' AND COALESCE((s.capabilities->>'can_read_history')::boolean,false))`

func (r *CrawlRepo) Renew(ctx context.Context, j *domain.SourceCrawl) (bool, error) {
	cmd, err := r.db.Pool.Exec(ctx, `UPDATE source_crawls SET lease_until=NOW()+INTERVAL '2 minutes' WHERE `+activeClaim, j.ID, j.ClaimToken)
	return cmd.RowsAffected() == 1, err
}

// CommitPage adds only a fully stored page, then releases its lease so another
// source can run. A paused/cancelled or superseded claim cannot commit. A
// completed reconciliation crawl clears the send fence only in the same
// transaction as its final page.
func (r *CrawlRepo) CommitPage(ctx context.Context, j *domain.SourceCrawl, offset int, p domain.CrawlProgress, complete bool) (bool, error) {
	status := "queued"
	if complete {
		status = "completed"
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	cmd, err := tx.Exec(ctx, `UPDATE source_crawls SET offset_id=$3,linked_offset_id=$4,parent_complete=$5,linked_complete=$6,scanned=scanned+$7,new_count=new_count+$8,updated_count=updated_count+$9,skipped_count=skipped_count+$10,oldest_at=LEAST(oldest_at,$11),status=$12,claim_token=NULL,lease_until=NULL,available_at=NOW(),updated_at=NOW(),attempts=0,last_error='' WHERE `+activeClaim, j.ID, j.ClaimToken, offset, j.LinkedOffsetID, j.ParentComplete, j.LinkedComplete, p.Scanned, p.NewCount, p.UpdatedCount, p.SkippedCount, p.OldestAt, status)
	if err != nil {
		return false, err
	}
	if cmd.RowsAffected() != 1 {
		return false, nil
	}
	if len(j.ObservedMessageIDs) > 0 {
		if _, err = tx.Exec(ctx, `INSERT INTO source_crawl_observations(crawl_id,source_message_id)
			SELECT $1,unnest($2::text[]) ON CONFLICT DO NOTHING`, j.ID, j.ObservedMessageIDs); err != nil {
			return false, err
		}
		// A message observed by a crawl created after a retirement is a
		// legitimate later re-observation, not a replay of the missing-history
		// evidence. Clear its tombstone in the same transaction as the
		// observation so the next raw revision may re-establish it.
		if _, err = tx.Exec(ctx, `DELETE FROM source_message_retirements r
			USING source_crawls c
			WHERE c.id=$1 AND r.workspace_id=c.workspace_id
			  AND r.source_message_id=ANY($2::text[])
			  AND c.created_at>=r.retired_at`, j.ID, j.ObservedMessageIDs); err != nil {
			return false, err
		}
	}
	if complete {
		// A completed recovery crawl proves current terms only for messages it
		// actually observed. Deleted messages are absent from Telegram history, so
		// retire active offers whose source message vanished from the covered
		// window. Operator/dated crawls never perform this retirement.
		candidates, err := tx.Query(ctx, `SELECT DISTINCT offer.source_message_id FROM offers offer
			WHERE offer.source_id=(SELECT source_id FROM source_crawls WHERE id=$1)
			  AND offer.listing_status='active'
			  AND offer.source_revision_at >= (SELECT start_at FROM source_crawls WHERE id=$1)
			  AND offer.source_revision_at <= (SELECT end_at FROM source_crawls WHERE id=$1)
			  AND (SELECT reconciliation_generation FROM source_crawls WHERE id=$1)>0
			  AND NOT EXISTS (SELECT 1 FROM source_crawl_observations obs
			      WHERE obs.crawl_id=$1 AND obs.source_message_id=offer.source_message_id)
			ORDER BY offer.source_message_id`, j.ID)
		if err != nil {
			return false, err
		}
		var candidateIDs []string
		for candidates.Next() {
			var sourceMessageID string
			if err = candidates.Scan(&sourceMessageID); err != nil {
				candidates.Close()
				return false, err
			}
			candidateIDs = append(candidateIDs, sourceMessageID)
		}
		candidates.Close()
		if err = candidates.Err(); err != nil {
			return false, err
		}
		sort.Strings(candidateIDs)
		// Serialize with ApplyListingRevision on the same message key before
		// retiring so a stale replay cannot interleave with the tombstone write.
		for _, sourceMessageID := range candidateIDs {
			if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, sourceMessageID); err != nil {
				return false, err
			}
		}
		rows, err := tx.Query(ctx, `WITH retired AS (
			UPDATE offers SET listing_status='expired',updated_at=NOW()
			WHERE source_id=(SELECT source_id FROM source_crawls WHERE id=$1)
			  AND listing_status='active'
			  AND source_revision_at >= (SELECT start_at FROM source_crawls WHERE id=$1)
			  AND source_revision_at <= (SELECT end_at FROM source_crawls WHERE id=$1)
			  AND (SELECT reconciliation_generation FROM source_crawls WHERE id=$1)>0
			  AND NOT EXISTS (SELECT 1 FROM source_crawl_observations o
			      WHERE o.crawl_id=$1 AND o.source_message_id=offers.source_message_id)
			RETURNING id,source_message_id,source_revision_at
		)
		SELECT r.id,r.source_message_id,GREATEST(r.source_revision_at,COALESCE(m.revision_at,r.source_revision_at))
		FROM retired r LEFT JOIN source_message_revisions m ON m.source_message_id=r.source_message_id`, j.ID)
		if err != nil {
			return false, err
		}
		var retired []uuid.UUID
		retiredRevisions := map[string]time.Time{}
		for rows.Next() {
			var id uuid.UUID
			var sourceMessageID string
			var retiredRevision time.Time
			if err = rows.Scan(&id, &sourceMessageID, &retiredRevision); err != nil {
				rows.Close()
				return false, err
			}
			retired = append(retired, id)
			if current, ok := retiredRevisions[sourceMessageID]; !ok || retiredRevision.After(current) {
				retiredRevisions[sourceMessageID] = retiredRevision
			}
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return false, err
		}
		if err = invalidateDerivativesTx(ctx, tx, retired, "source_message_missing_after_reconciliation"); err != nil {
			return false, err
		}
		for sourceMessageID, retiredRevision := range retiredRevisions {
			if _, err = tx.Exec(ctx, `INSERT INTO source_message_retirements(source_message_id,workspace_id,retired_revision_at,reason,crawl_id)
				SELECT $1,c.workspace_id,$2,$3,c.id FROM source_crawls c WHERE c.id=$4
				ON CONFLICT(source_message_id) DO UPDATE SET
				  retired_revision_at=EXCLUDED.retired_revision_at,
				  retired_at=NOW(),reason=EXCLUDED.reason,crawl_id=EXCLUDED.crawl_id
				WHERE EXCLUDED.retired_revision_at>=source_message_retirements.retired_revision_at`,
				sourceMessageID, retiredRevision, "source_message_missing_after_reconciliation", j.ID); err != nil {
				return false, err
			}
		}
		// Only the crawl that targeted the current gap generation proves that the
		// gap window was covered. An unrelated dated crawl leaves the fence up.
		if _, err = tx.Exec(ctx, `UPDATE telegram_sources
			SET reconciliation_required_at=NULL
			WHERE id=(SELECT source_id FROM source_crawls WHERE id=$1)
			  AND reconciliation_generation=(SELECT reconciliation_generation FROM source_crawls WHERE id=$1)
			  AND reconciliation_generation>0`, j.ID); err != nil {
			return false, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// Messages must be fixed, user-safe summaries; upstream errors can contain
// private invite links and credentials and must never be persisted here.
func (r *CrawlRepo) Defer(ctx context.Context, j *domain.SourceCrawl, delay time.Duration, message string) (bool, error) {
	cmd, err := r.db.Pool.Exec(ctx, `UPDATE source_crawls SET status='waiting',attempts=attempts+1,available_at=NOW()+($3 * INTERVAL '1 millisecond'),updated_at=NOW(),last_error=$4,claim_token=NULL,lease_until=NULL WHERE `+activeClaim, j.ID, j.ClaimToken, delay.Milliseconds(), message)
	return cmd.RowsAffected() == 1, err
}

func (r *CrawlRepo) Fail(ctx context.Context, j *domain.SourceCrawl, message string) (bool, error) {
	cmd, err := r.db.Pool.Exec(ctx, `UPDATE source_crawls SET status='failed',updated_at=NOW(),last_error=$3,claim_token=NULL,lease_until=NULL WHERE `+activeClaim, j.ID, j.ClaimToken, message)
	return cmd.RowsAffected() == 1, err
}
