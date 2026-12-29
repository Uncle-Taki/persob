package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/google/uuid"
)

// InboundQuarantineRepo records ambiguous private input without retaining its
// body. The payload digest lets an operator correlate a report with a message
// while the actual content stays out of this store.
type InboundQuarantineRepo struct {
	db *DB
}

func NewInboundQuarantineRepo(db *DB) *InboundQuarantineRepo {
	return &InboundQuarantineRepo{db: db}
}

func (r *InboundQuarantineRepo) Record(ctx context.Context, accountID, peerID, messageID int64, replyTo *int64, reason, payload string) error {
	if accountID <= 0 || peerID == 0 || messageID == 0 || reason == "" {
		return fmt.Errorf("quarantine requires account, peer, message and reason")
	}
	sum := sha256.Sum256([]byte(payload))
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO inbound_quarantine(id,telegram_account_id,peer_id,message_id,reply_to_message_id,reason,payload_sha256)
		VALUES($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (telegram_account_id,peer_id,message_id) DO NOTHING
	`, uuid.New(), accountID, peerID, messageID, replyTo, reason, hex.EncodeToString(sum[:]))
	if err != nil {
		return fmt.Errorf("record inbound quarantine: %w", err)
	}
	return nil
}
