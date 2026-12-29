package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/perso/perso-mind/internal/domain"
)

type SellerProfileRepo struct {
	db *DB
}

func NewSellerProfileRepo(db *DB) *SellerProfileRepo {
	return &SellerProfileRepo{db: db}
}

func (r *SellerProfileRepo) Upsert(ctx context.Context, profile *domain.SellerProfile) error {
	query := `
		INSERT INTO seller_profiles (
			seller_id, username, display_name, city, tehran_area, total_offers, opted_out, cooldown_until, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, NOW(), NOW()
		)
		ON CONFLICT (seller_id) DO UPDATE SET
			username = COALESCE(NULLIF(EXCLUDED.username, ''), seller_profiles.username),
			display_name = COALESCE(NULLIF(EXCLUDED.display_name, ''), seller_profiles.display_name),
			city = COALESCE(NULLIF(EXCLUDED.city, ''), seller_profiles.city),
			tehran_area = COALESCE(NULLIF(EXCLUDED.tehran_area, ''), seller_profiles.tehran_area),
			total_offers = seller_profiles.total_offers + EXCLUDED.total_offers,
			updated_at = NOW()
		RETURNING created_at, updated_at
	`
	err := r.db.Pool.QueryRow(ctx, query,
		profile.SellerID, profile.Username, profile.DisplayName,
		profile.City, profile.TehranArea, profile.TotalOffers,
		profile.OptedOut, profile.CooldownUntil,
	).Scan(&profile.CreatedAt, &profile.UpdatedAt)

	if err != nil {
		return fmt.Errorf("upsert seller profile: %w", err)
	}

	return nil
}

func (r *SellerProfileRepo) GetByID(ctx context.Context, sellerID int64) (*domain.SellerProfile, error) {
	query := `
		SELECT seller_id, COALESCE(username, ''), COALESCE(display_name, ''), COALESCE(city, ''),
		       COALESCE(tehran_area, ''), total_offers, opted_out, cooldown_until, created_at, updated_at
		FROM seller_profiles
		WHERE seller_id = $1
	`
	var p domain.SellerProfile
	err := r.db.Pool.QueryRow(ctx, query, sellerID).Scan(
		&p.SellerID, &p.Username, &p.DisplayName, &p.City, &p.TehranArea,
		&p.TotalOffers, &p.OptedOut, &p.CooldownUntil, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.New("seller not found")
		}
		return nil, fmt.Errorf("get seller profile: %w", err)
	}

	return &p, nil
}

func (r *SellerProfileRepo) IncrementOfferCount(ctx context.Context, sellerID int64) error {
	query := `
		UPDATE seller_profiles
		SET total_offers = total_offers + 1, updated_at = NOW()
		WHERE seller_id = $1
	`
	_, err := r.db.Pool.Exec(ctx, query, sellerID)
	if err != nil {
		return fmt.Errorf("increment seller offer count: %w", err)
	}
	return nil
}

func (r *SellerProfileRepo) SetOptOut(ctx context.Context, sellerID int64, optOut bool) error {
	query := `
		INSERT INTO seller_profiles(seller_id, opted_out) VALUES ($1, $2)
		ON CONFLICT (seller_id) DO UPDATE SET opted_out=EXCLUDED.opted_out, updated_at=NOW()
	`
	_, err := r.db.Pool.Exec(ctx, query, sellerID, optOut)
	if err != nil {
		return fmt.Errorf("set seller opt out: %w", err)
	}
	return nil
}

// RecordPeerStop durably suppresses every interaction with a verified peer for
// one authenticated Telegram account. The stop, profile flag, queued prompts
// and open conversations commit together, so no buyer can resume outreach.
// Callers must not pass message text: only stop metadata is retained.
func (r *SellerProfileRepo) RecordPeerStop(ctx context.Context, accountID, sellerID int64, reason string) error {
	if accountID <= 0 || sellerID <= 0 {
		return fmt.Errorf("peer stop requires an authenticated account and positive peer")
	}
	if reason == "" {
		reason = "explicit_stop"
	}
	// Serialize with dispatch for this account/peer. A send that already owns
	// the lock is allowed to finish and record its outcome; every later send
	// observes the stop.
	release, err := r.db.PeerLock(ctx, accountID, sellerID)
	if err != nil {
		return err
	}
	defer release.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `INSERT INTO telegram_accounts(id) VALUES($1) ON CONFLICT(id) DO UPDATE SET last_seen_at=NOW()`, accountID); err != nil {
		return fmt.Errorf("record account: %w", err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO telegram_peer_stops(telegram_account_id,peer_id,reason) VALUES($1,$2,$3)
		ON CONFLICT (telegram_account_id,peer_id) DO UPDATE SET reason=EXCLUDED.reason, stopped_at=NOW()`, accountID, sellerID, reason); err != nil {
		return fmt.Errorf("record peer stop: %w", err)
	}
	// Conversation first, then outbound rows: the same order used by dispatch
	// and pause, so no lock cycle can invert a pending stop.
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='OPTED_OUT',draft_key=NULL,approval_expires_at=NULL,version=version+1,updated_at=NOW()
		WHERE seller_id=$1 AND state NOT IN ('OPTED_OUT','COMPLETED','DECLINED','CANCELLED')`, sellerID); err != nil {
		return fmt.Errorf("stop open conversations: %w", err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO seller_profiles(seller_id,opted_out) VALUES($1,true)
		ON CONFLICT (seller_id) DO UPDATE SET opted_out=true,updated_at=NOW()`, sellerID); err != nil {
		return fmt.Errorf("suppress seller: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals a SET status='revoked',revoked_at=NOW()
		FROM conversations c WHERE a.conversation_id=c.id AND c.seller_id=$1
		  AND a.revoked_at IS NULL AND a.status IN ('pending','approved','used')`, sellerID); err != nil {
		return fmt.Errorf("revoke seller approvals: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='seller_stop',claimed_at=NULL,last_error='Seller stop'
		WHERE seller_id=$1
		  AND (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))`, sellerID); err != nil {
		return fmt.Errorf("cancel queued outreach: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',uncertain_reason='seller_stop_during_send',
		last_error='Delivery outcome requires review'
		WHERE seller_id=$1 AND status='sending' AND send_started_at IS NOT NULL`, sellerID); err != nil {
		return fmt.Errorf("mark seller uncertain outreach: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='stopped',lease_until=NULL,updated_at=NOW()
		FROM outbound_messages m WHERE e.outbound_id=m.id AND m.seller_id=$1 AND e.state IN ('sending','sent')`, sellerID); err != nil {
		return fmt.Errorf("close open exchanges: %w", err)
	}
	return tx.Commit(ctx)
}

// ContactablePeer checks that the authenticated account holds a usable peer
// binding. A sender that is display-only in a channel or lacks an access hash
// must never become an outreach draft.
func (r *SellerProfileRepo) ContactablePeer(ctx context.Context, accountID, sellerID int64) (bool, error) {
	if accountID <= 0 || sellerID <= 0 {
		return false, nil
	}
	var contactable bool
	// A hash cached for another account (or an unbound legacy row) is display
	// evidence only. The authenticated sender must own the binding.
	err := r.db.Pool.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM telegram_peer_cache WHERE peer_id=$1 AND access_hash<>0
		  AND telegram_account_id=$2)`, sellerID, accountID).Scan(&contactable)
	return contactable, err
}

// IsPeerStopped reports whether the authenticated account has a durable stop
// for the peer. Unknown or unreadable state fails closed at call sites.
func (r *SellerProfileRepo) IsPeerStopped(ctx context.Context, accountID, sellerID int64) (bool, error) {
	var stopped bool
	err := r.db.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM telegram_peer_stops WHERE telegram_account_id=$1 AND peer_id=$2)`, accountID, sellerID).Scan(&stopped)
	return stopped, err
}

func (r *SellerProfileRepo) SetCooldown(ctx context.Context, sellerID int64, until time.Time) error {
	query := `
		UPDATE seller_profiles
		SET cooldown_until = $2, updated_at = NOW()
		WHERE seller_id = $1
	`
	_, err := r.db.Pool.Exec(ctx, query, sellerID, until)
	if err != nil {
		return fmt.Errorf("set seller cooldown: %w", err)
	}
	return nil
}
