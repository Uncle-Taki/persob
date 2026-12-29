package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// MessageRevisionState is the committed SQL watermark for one Telegram
// message revision. Reconciliation uses it to converge raw work that already
// reached SQL or to escalate an ambiguous revision instead of re-publishing it.
type MessageRevisionState struct {
	RevisionAt     time.Time
	ContentDigest  string
	RawRevisionKey string
	Status         string
	CommittedAt    *time.Time
}

func (r *OfferRepo) MessageRevisionState(ctx context.Context, sourceMessageID string) (*MessageRevisionState, error) {
	var state MessageRevisionState
	err := r.db.Pool.QueryRow(ctx, `SELECT revision_at,content_digest,raw_revision_key,status,committed_at
		FROM source_message_revisions WHERE source_message_id=$1`, sourceMessageID).
		Scan(&state.RevisionAt, &state.ContentDigest, &state.RawRevisionKey, &state.Status, &state.CommittedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &state, nil
}
