package postgres

import (
	"context"
	"errors"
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

const crawlColumns = `id,workspace_id,source_id,requested_by,start_at,end_at,status,offset_id,scanned,new_count,updated_count,skipped_count,oldest_at,attempts,available_at,created_at,updated_at,last_error,claim_token,lease_until`

func scanCrawl(row pgx.Row) (*domain.SourceCrawl, error) {
	j := new(domain.SourceCrawl)
	err := row.Scan(&j.ID, &j.WorkspaceID, &j.SourceID, &j.RequestedBy, &j.StartAt, &j.EndAt, &j.Status, &j.OffsetID, &j.Scanned, &j.NewCount, &j.UpdatedCount, &j.SkippedCount, &j.OldestAt, &j.Attempts, &j.AvailableAt, &j.CreatedAt, &j.UpdatedAt, &j.LastError, &j.ClaimToken, &j.LeaseUntil)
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
// source can run. A paused/cancelled or superseded claim cannot commit.
func (r *CrawlRepo) CommitPage(ctx context.Context, j *domain.SourceCrawl, offset int, p domain.CrawlProgress, complete bool) (bool, error) {
	status := "queued"
	if complete {
		status = "completed"
	}
	cmd, err := r.db.Pool.Exec(ctx, `UPDATE source_crawls SET offset_id=$3,scanned=scanned+$4,new_count=new_count+$5,updated_count=updated_count+$6,skipped_count=skipped_count+$7,oldest_at=LEAST(oldest_at,$8),status=$9,claim_token=NULL,lease_until=NULL,available_at=NOW(),updated_at=NOW(),attempts=0,last_error='' WHERE `+activeClaim, j.ID, j.ClaimToken, offset, p.Scanned, p.NewCount, p.UpdatedCount, p.SkippedCount, p.OldestAt, status)
	return cmd.RowsAffected() == 1, err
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
