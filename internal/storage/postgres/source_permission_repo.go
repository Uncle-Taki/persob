package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// SourcePermissionRepo is the explicit register for external processing and
// contact. Missing, expired or revoked rows fail closed; a legacy boolean on
// telegram_sources is never sufficient on its own.
type SourcePermissionRepo struct {
	db *DB
}

func NewSourcePermissionRepo(db *DB) *SourcePermissionRepo {
	return &SourcePermissionRepo{db: db}
}

// Allows reports whether the exact source has a live, approved purpose. The
// contact purpose additionally requires a non-empty contact basis.
func (r *SourcePermissionRepo) Allows(ctx context.Context, sourceID uuid.UUID, purpose string) (bool, error) {
	if purpose != "external_processing" && purpose != "contact" {
		return false, fmt.Errorf("unsupported source purpose %q", purpose)
	}
	var allowed bool
	err := r.db.Pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM source_permissions p
			WHERE p.source_id=$1 AND p.purpose=$2
			  AND p.revoked_at IS NULL AND p.expires_at>NOW()
			  AND ($2<>'contact' OR btrim(p.contact_basis)<>'')
		)`, sourceID, purpose).Scan(&allowed)
	return allowed, err
}

// Retention returns the approved retention period for a live purpose. The
// caller must refuse to persist derived data that would outlive it.
func (r *SourcePermissionRepo) Retention(ctx context.Context, sourceID uuid.UUID, purpose string) (int, error) {
	var days int
	err := r.db.Pool.QueryRow(ctx, `
		SELECT retention_days FROM source_permissions
		WHERE source_id=$1 AND purpose=$2 AND revoked_at IS NULL AND expires_at>NOW()
		  AND ($2<>'contact' OR btrim(contact_basis)<>'')`, sourceID, purpose).Scan(&days)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	return days, nil
}

// Grant records an administrator-approved purpose. Callers must supply an
// explicit retention period, expiry and, for contact, the contact basis.
func (r *SourcePermissionRepo) Grant(ctx context.Context, sourceID uuid.UUID, purpose string, retentionDays int, contactBasis string, approvedBy uuid.UUID, expiresAt time.Time) error {
	if purpose != "external_processing" && purpose != "contact" {
		return fmt.Errorf("unsupported source purpose %q", purpose)
	}
	if retentionDays <= 0 || !expiresAt.After(time.Now()) {
		return fmt.Errorf("source permission requires retention and a future expiry")
	}
	if purpose == "contact" && contactBasis == "" {
		return fmt.Errorf("contact permission requires a contact basis")
	}
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO source_permissions(source_id,purpose,retention_days,contact_basis,approved_by,expires_at)
		VALUES($1,$2,$3,$4,$5,$6)
		ON CONFLICT (source_id,purpose) DO UPDATE SET retention_days=EXCLUDED.retention_days,
		  contact_basis=EXCLUDED.contact_basis,approved_by=EXCLUDED.approved_by,approved_at=NOW(),
		  expires_at=EXCLUDED.expires_at,revoked_at=NULL`, sourceID, purpose, retentionDays, contactBasis, approvedBy, expiresAt)
	return err
}

func (r *SourcePermissionRepo) Revoke(ctx context.Context, sourceID uuid.UUID, purpose string) error {
	if purpose != "external_processing" && purpose != "contact" {
		return fmt.Errorf("unsupported source purpose %q", purpose)
	}
	if purpose != "contact" {
		_, err := r.db.Pool.Exec(ctx, `UPDATE source_permissions SET revoked_at=NOW() WHERE source_id=$1 AND purpose=$2 AND revoked_at IS NULL`, sourceID, purpose)
		return err
	}

	// Contact revocation is an effect boundary. Take the same per-peer locks as
	// dispatch and seller stop for every peer that still has work, so an RPC
	// either finished before revocation took effect or observes the revocation
	// in its pre-send recheck. Locks are acquired in deterministic order.
	rows, err := r.db.Pool.Query(ctx, `
		SELECT DISTINCT m.telegram_account_id,m.seller_id
		FROM outbound_messages m
		JOIN conversations c ON c.id=m.conversation_id
		JOIN offers o ON o.id=c.offer_id
		WHERE o.source_id=$1 AND m.telegram_account_id>0
		  AND (m.status IN ('queued','failed','sending')
		       OR (m.status='sent' AND m.responded_at IS NULL))
		ORDER BY 1,2`, sourceID)
	if err != nil {
		return err
	}
	var peers [][2]int64
	for rows.Next() {
		var account, peer int64
		if err = rows.Scan(&account, &peer); err != nil {
			rows.Close()
			return err
		}
		peers = append(peers, [2]int64{account, peer})
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	release, err := r.db.PeerLocks(ctx, peers)
	if err != nil {
		return err
	}
	defer release.Release()
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return err
	}
	defer releaseBoundary.Release()

	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `UPDATE source_permissions SET revoked_at=NOW()
		WHERE source_id=$1 AND purpose=$2 AND revoked_at IS NULL`, sourceID, purpose); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals a SET status='revoked',revoked_at=NOW()
		FROM conversations c JOIN offers o ON o.id=c.offer_id
		WHERE a.conversation_id=c.id AND o.source_id=$1
		  AND a.revoked_at IS NULL AND a.status IN ('pending','approved','used')`, sourceID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages m
		SET status='cancelled',cancel_reason='contact_permission_revoked',claimed_at=NULL,last_error='Contact permission revoked'
		FROM conversations c JOIN offers o ON o.id=c.offer_id
		WHERE m.conversation_id=c.id AND o.source_id=$1
		  AND (m.status IN ('queued','failed') OR (m.status='sending' AND m.send_started_at IS NULL))`, sourceID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages m SET status='uncertain',uncertain_reason='permission_revoked_during_send',
		last_error='Delivery outcome requires review'
		FROM conversations c JOIN offers o ON o.id=c.offer_id
		WHERE m.conversation_id=c.id AND o.source_id=$1
		  AND m.status='sending' AND m.send_started_at IS NOT NULL`, sourceID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations c SET approved_at=NULL,approval_expires_at=NULL,
		approval_action_id=NULL,approval_action_digest='',approval_requirement_id=NULL,approval_requirement_version=NULL,
		version=c.version+1,updated_at=NOW()
		FROM offers o WHERE c.offer_id=o.id AND o.source_id=$1
		  AND c.invalidated_at IS NULL AND c.state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CANCELLED')`, sourceID); err != nil {
		return err
	}
	// An unanswered delivered prompt belongs to an authority that no longer
	// exists. Close the exchange explicitly; the sent row remains evidence.
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages m SET responded_at=NOW()
		FROM conversations c JOIN offers o ON o.id=c.offer_id
		WHERE m.conversation_id=c.id AND o.source_id=$1
		  AND m.status='sent' AND m.responded_at IS NULL`, sourceID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='expired',lease_until=NULL,updated_at=NOW()
		FROM outbound_messages m
		JOIN conversations c ON c.id=m.conversation_id
		JOIN offers o ON o.id=c.offer_id
		WHERE e.outbound_id=m.id AND o.source_id=$1 AND e.state IN ('sending','sent')`, sourceID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
