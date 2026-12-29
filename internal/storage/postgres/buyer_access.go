package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ErrBuyerNotActive is the single fail-closed result for buyer reads and writes
// attempted by a disabled account or a non-buyer role. Existing rows remain
// historical evidence; they are not promoted into live buyer authority.
var ErrBuyerNotActive = errors.New("active buyer account required")

func requireActiveBuyer(ctx context.Context, db *DB, userID uuid.UUID) error {
	if userID == uuid.Nil {
		return ErrBuyerNotActive
	}
	var allowed bool
	if err := db.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users
		WHERE id=$1 AND active=true AND role='buyer')`, userID).Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return ErrBuyerNotActive
	}
	return nil
}

func requireActiveBuyerTx(ctx context.Context, tx pgx.Tx, userID uuid.UUID) error {
	if userID == uuid.Nil {
		return ErrBuyerNotActive
	}
	var active bool
	var role string
	if err := tx.QueryRow(ctx, `SELECT active,role FROM users WHERE id=$1 FOR SHARE`, userID).
		Scan(&active, &role); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrBuyerNotActive
		}
		return err
	}
	if !active || role != "buyer" {
		return ErrBuyerNotActive
	}
	return nil
}
