//go:build audit

package telegram

import (
	"context"
	"testing"
)

// B24: every queued prompt rechecks the buyer's live authority at dispatch.
// Removing an assignment, pausing the source, disabling the account, changing
// the role, or losing the offer's provenance cancels the queued effect before
// any transport call. Historical rows remain, but they cannot be sent later.
func TestQueuedDispatchRequiresLiveBuyerGrant(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, f *outboxFixture)
	}{
		{"removed assignment", func(t *testing.T, f *outboxFixture) {
			if _, err := f.db.Pool.Exec(context.Background(),
				`DELETE FROM source_assignments WHERE source_id=$1 AND buyer_id=$2`, f.source.ID, f.owner); err != nil {
				t.Fatal(err)
			}
		}},
		{"paused source", func(t *testing.T, f *outboxFixture) {
			if _, err := f.db.Pool.Exec(context.Background(),
				`UPDATE telegram_sources SET ingestion_status='paused' WHERE id=$1`, f.source.ID); err != nil {
				t.Fatal(err)
			}
		}},
		{"disabled account", func(t *testing.T, f *outboxFixture) {
			if _, err := f.db.Pool.Exec(context.Background(),
				`UPDATE users SET active=false WHERE id=$1`, f.owner); err != nil {
				t.Fatal(err)
			}
		}},
		{"non-buyer role", func(t *testing.T, f *outboxFixture) {
			if _, err := f.db.Pool.Exec(context.Background(),
				`UPDATE users SET role='admin' WHERE id=$1`, f.owner); err != nil {
				t.Fatal(err)
			}
		}},
		{"legacy offer without source", func(t *testing.T, f *outboxFixture) {
			if _, err := f.db.Pool.Exec(context.Background(),
				`UPDATE offers SET source_id=NULL WHERE id=$1`, f.offer.ID); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newOutboxFixture(t)
			tc.mutate(t, f)
			f.dispatch(t)
			status, messageID, sent := f.status(t)
			if sent != 0 || messageID != 0 {
				t.Fatalf("queued prompt was delivered: sent=%d message_id=%d", sent, messageID)
			}
			if status != "cancelled" {
				t.Fatalf("queued prompt status=%q, want cancelled", status)
			}
			var exchanges int
			if err := f.db.Pool.QueryRow(context.Background(),
				`SELECT COUNT(*) FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchanges); err != nil || exchanges != 0 {
				t.Fatalf("cancelled prompt opened %d exchange rows, err=%v", exchanges, err)
			}
		})
	}
}
