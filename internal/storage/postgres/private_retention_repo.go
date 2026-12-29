package postgres

import (
	"context"
)

// PrivateDataRetentionRepo enforces the source-approved contact retention on
// records copied from private seller replies. Expiry is per row, so a
// conversation that is still open cannot keep private answers past the grant.
type PrivateDataRetentionRepo struct {
	db *DB
}

func NewPrivateDataRetentionRepo(db *DB) *PrivateDataRetentionRepo {
	return &PrivateDataRetentionRepo{db: db}
}

// PurgeExpired removes expired private replies and claims and clears the
// conversation copy of collected answers. Evidence required for an open action
// is not affected: queued work, sent receipts and audit rows are separate.
func (r *PrivateDataRetentionRepo) PurgeExpired(ctx context.Context) (receipts, claims, conversations int64, err error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `DELETE FROM inbound_receipts WHERE expires_at IS NOT NULL AND expires_at<=NOW()`)
	if err != nil {
		return 0, 0, 0, err
	}
	receipts = tag.RowsAffected()

	tag, err = tx.Exec(ctx, `DELETE FROM conversation_claims WHERE expires_at IS NOT NULL AND expires_at<=NOW()`)
	if err != nil {
		return 0, 0, 0, err
	}
	claims = tag.RowsAffected()

	tag, err = tx.Exec(ctx, `UPDATE conversations
		SET collected_data='{}'::jsonb,private_data_expires_at=NULL,version=version+1,updated_at=NOW()
		WHERE private_data_expires_at IS NOT NULL AND private_data_expires_at<=NOW()`)
	if err != nil {
		return 0, 0, 0, err
	}
	conversations = tag.RowsAffected()

	if err = tx.Commit(ctx); err != nil {
		return 0, 0, 0, err
	}
	return receipts, claims, conversations, nil
}
