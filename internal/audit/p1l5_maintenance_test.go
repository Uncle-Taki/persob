//go:build audit

package audit_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/maintenance"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func p1l5Runner(t *testing.T, db *postgres.DB, days int) *maintenance.Runner {
	t.Helper()
	mongoDB := p1jMongo(t, "p1l5_maintenance")
	if err := mongoDB.Prepare(context.Background(), days); err != nil {
		t.Fatal(err)
	}
	return &maintenance.Runner{Postgres: db, Mongo: mongoDB, RetentionDays: days, TaskTimeout: 2 * time.Second}
}

func TestP1L5MaintenanceRetentionRecoveryProtectionAndOverlap(t *testing.T) {
	db := database(t, true)
	runner := p1l5Runner(t, db, 0)
	ctx := context.Background()

	expiredConversation, protectedConversation := uuid.New(), uuid.New()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO conversations(id,seller_id,state,collected_data,private_data_expires_at)
		VALUES($1,7101,'ACTIVE','{"phone":"synthetic-expired"}',NOW()-INTERVAL '1 minute'),
		      ($2,7102,'ACTIVE','{"phone":"synthetic-protected"}',NOW()+INTERVAL '1 day')`, expiredConversation, protectedConversation); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO inbound_receipts(peer_id,message_id,conversation_id,text,expires_at)
		VALUES(7101,1,$1,'synthetic expired receipt',NOW()-INTERVAL '1 minute'),
		      (7102,2,$2,'synthetic protected receipt',NOW()+INTERVAL '1 day')`, expiredConversation, protectedConversation); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO conversation_claims(id,conversation_id,field,value,telegram_account_id,peer_id,source_message_id,expires_at)
		VALUES($1,$2,'phone','"expired"',1,7101,11,NOW()-INTERVAL '1 minute'),
		      ($3,$4,'phone','"protected"',1,7102,12,NOW()+INTERVAL '1 day')`, uuid.New(), expiredConversation, uuid.New(), protectedConversation); err != nil {
		t.Fatal(err)
	}

	unsent, uncertain, queued := uuid.New(), uuid.New(), uuid.New()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO conversations(id,seller_id,state,approved_at) VALUES
		($1,7201,'ACTIVE',NOW()),($2,7202,'ACTIVE',NOW()),($3,7203,'ACTIVE',NOW())`, unsent, uncertain, queued); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO outbound_messages(id,conversation_id,seller_id,text,status,claimed_at,send_started_at)
		VALUES($1,$2,7201,'synthetic never sent','sending',NOW()-INTERVAL '6 minutes',NULL),
		      ($3,$4,7202,'synthetic delivery ambiguous','sending',NOW()-INTERVAL '6 minutes',NOW()-INTERVAL '6 minutes'),
		      ($5,$6,7203,'synthetic pending protected','queued',NULL,NULL)`, uuid.New(), unsent, uuid.New(), uncertain, uuid.New(), queued); err != nil {
		t.Fatal(err)
	}

	p := product(t, db, "P1-L5 maintenance synthetic")
	o := offer(t, db, p, "p1l5-maintenance-"+uuid.NewString(), 100, domain.CurrencyToman)
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET listing_expires_at=NOW()-INTERVAL '1 minute' WHERE id=$1`, o.ID); err != nil {
		t.Fatal(err)
	}

	lock, acquired, err := db.TryMaintenanceLock(ctx)
	if err != nil || !acquired {
		t.Fatalf("hold maintenance lock acquired=%v err=%v", acquired, err)
	}
	overlap, overlapErr := runner.RunOnce(ctx)
	if overlapErr != nil || overlap.Status != "skipped_overlap" || len(overlap.Tasks) != 0 {
		t.Fatalf("overlap report=%+v err=%v", overlap, overlapErr)
	}
	lock.Release()

	report, err := runner.RunOnce(ctx)
	if err != nil || report.Status != "completed" {
		t.Fatalf("maintenance report=%+v err=%v", report, err)
	}
	var receipts, claims, privateCopies int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM inbound_receipts`).Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM conversation_claims`).Scan(&claims); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM conversations WHERE id=$1 AND collected_data='{}'::jsonb AND private_data_expires_at IS NULL`, expiredConversation).Scan(&privateCopies); err != nil {
		t.Fatal(err)
	}
	if receipts != 1 || claims != 1 || privateCopies != 1 {
		t.Fatalf("private retention receipts=%d claims=%d expired conversation copies cleared=%d; want 1/1/1", receipts, claims, privateCopies)
	}
	var protectedReceipt, protectedClaim, protectedCopy, offerStatus, unsentStatus, uncertainStatus, pendingStatus string
	if err := db.Pool.QueryRow(ctx, `SELECT text FROM inbound_receipts WHERE peer_id=7102`).Scan(&protectedReceipt); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT value::text FROM conversation_claims WHERE telegram_account_id=1 AND source_message_id=12`).Scan(&protectedClaim); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT collected_data->>'phone' FROM conversations WHERE id=$1`, protectedConversation).Scan(&protectedCopy); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, o.ID).Scan(&offerStatus); err != nil {
		t.Fatal(err)
	}
	for id, dest := range map[uuid.UUID]*string{unsent: &unsentStatus, uncertain: &uncertainStatus, queued: &pendingStatus} {
		if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE conversation_id=$1`, id).Scan(dest); err != nil {
			t.Fatal(err)
		}
	}
	if protectedReceipt != "synthetic protected receipt" || protectedClaim != `"protected"` || protectedCopy != "synthetic-protected" || offerStatus != "expired" || unsentStatus != "queued" || uncertainStatus != "uncertain" || pendingStatus != "queued" {
		t.Fatalf("protected or recovery states changed: receipt=%q claim=%q private=%q offer=%q unsent=%q uncertain=%q pending=%q", protectedReceipt, protectedClaim, protectedCopy, offerStatus, unsentStatus, uncertainStatus, pendingStatus)
	}
	var uncertaintyReason string
	if err := db.Pool.QueryRow(ctx, `SELECT uncertain_reason FROM outbound_messages WHERE conversation_id=$1`, uncertain).Scan(&uncertaintyReason); err != nil {
		t.Fatal(err)
	}
	if uncertaintyReason != "claim_lease_expired" {
		t.Fatalf("uncertain delivery reason=%q", uncertaintyReason)
	}
}

func TestP1L5MaintenancePartialFailureAndScheduledRecovery(t *testing.T) {
	db := database(t, true)
	runner := p1l5Runner(t, db, 0)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, `CREATE SEQUENCE p1l5_delete_failure_seq`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `CREATE FUNCTION p1l5_fail_first_receipt_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('p1l5_delete_failure_seq')=1 THEN RAISE EXCEPTION 'synthetic first-pass retention failure'; END IF; RETURN OLD; END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `CREATE TRIGGER p1l5_fail_first_receipt_delete BEFORE DELETE ON inbound_receipts FOR EACH ROW EXECUTE FUNCTION p1l5_fail_first_receipt_delete()`); err != nil {
		t.Fatal(err)
	}
	conversationID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO conversations(id,seller_id) VALUES($1,7301)`, conversationID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO inbound_receipts(peer_id,message_id,conversation_id,text,expires_at) VALUES(7301,1,$1,'synthetic',NOW()-INTERVAL '1 minute')`, conversationID); err != nil {
		t.Fatal(err)
	}
	report, err := runner.RunOnce(ctx)
	if err == nil || report.Status != "failed" || len(report.Errors) != 1 || len(report.Tasks) != 4 {
		t.Fatalf("partial failure report=%+v err=%v", report, err)
	}
	if report.Tasks[1].Name != "private_data_retention" || report.Tasks[1].Status != "failed" || report.Tasks[2].Status != "succeeded" || report.Tasks[3].Status != "succeeded" {
		t.Fatalf("one-shot task disposition=%+v", report.Tasks)
	}

	if _, err := db.Pool.Exec(ctx, `DROP TRIGGER p1l5_fail_first_receipt_delete ON inbound_receipts; DROP FUNCTION p1l5_fail_first_receipt_delete(); CREATE SEQUENCE p1l5_loop_failure_seq`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `CREATE FUNCTION p1l5_fail_first_scheduled_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('p1l5_loop_failure_seq')=1 THEN RAISE EXCEPTION 'synthetic scheduled first-pass failure'; END IF; RETURN OLD; END $$; CREATE TRIGGER p1l5_fail_first_scheduled_delete BEFORE DELETE ON inbound_receipts FOR EACH ROW EXECUTE FUNCTION p1l5_fail_first_scheduled_delete()`); err != nil {
		t.Fatal(err)
	}
	passes := make(chan maintenance.Report, 3)
	loopCtx, cancel := context.WithCancel(ctx)
	loopDone := make(chan error, 1)
	go func() {
		loopDone <- runner.RunLoop(loopCtx, 30*time.Millisecond, func(r maintenance.Report) {
			passes <- r
			if r.Status == "completed" {
				cancel()
			}
		})
	}()
	first := <-passes
	second := <-passes
	if first.Status != "failed" || second.Status != "completed" {
		t.Fatalf("scheduled recovery passes = %q then %q", first.Status, second.Status)
	}
	select {
	case err := <-loopDone:
		if err != nil {
			t.Fatalf("scheduled loop shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("scheduled maintenance did not stop after cancellation")
	}
}

func TestP1L5MaintenanceTimeoutAndCancellationDuringTask(t *testing.T) {
	for _, tc := range []struct {
		name       string
		timeout    time.Duration
		cancelTask bool
		wantStatus string
	}{
		{name: "timeout", timeout: 60 * time.Millisecond, wantStatus: "failed"},
		{name: "cancellation", timeout: 2 * time.Second, cancelTask: true, wantStatus: "cancelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := database(t, true)
			runner := p1l5Runner(t, db, 0)
			runner.TaskTimeout = tc.timeout
			ctx := context.Background()
			conversationID := uuid.New()
			if _, err := db.Pool.Exec(ctx, `INSERT INTO conversations(id,seller_id) VALUES($1,7401)`, conversationID); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Pool.Exec(ctx, `INSERT INTO inbound_receipts(peer_id,message_id,conversation_id,text,expires_at) VALUES(7401,1,$1,'synthetic',NOW()-INTERVAL '1 minute')`, conversationID); err != nil {
				t.Fatal(err)
			}
			locker, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer locker.Rollback(ctx)
			if _, err := locker.Exec(ctx, `SELECT peer_id FROM inbound_receipts WHERE peer_id=7401 FOR UPDATE`); err != nil {
				t.Fatal(err)
			}
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			if tc.cancelTask {
				runner.TaskTimeout = 5 * time.Second
			}
			done := make(chan struct {
				report maintenance.Report
				err    error
			}, 1)
			go func() {
				report, err := runner.RunOnce(runCtx)
				done <- struct {
					report maintenance.Report
					err    error
				}{report, err}
			}()
			deadline := time.Now().Add(time.Second)
			for {
				var waiting int
				if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE '%inbound_receipts%'`).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting > 0 {
					break
				}
				if time.Now().After(deadline) {
					cancel()
					t.Fatal("maintenance never entered the locked retention statement")
				}
				time.Sleep(5 * time.Millisecond)
			}
			if tc.cancelTask {
				cancel()
			}
			select {
			case result := <-done:
				if result.report.Status != tc.wantStatus || result.err == nil {
					t.Fatalf("maintenance result status=%s err=%v tasks=%+v", result.report.Status, result.err, result.report.Tasks)
				}
				if !strings.Contains(result.report.Tasks[1].Error, map[bool]string{true: "context canceled", false: "timed out"}[tc.cancelTask]) {
					t.Fatalf("task result=%+v", result.report.Tasks[1])
				}
			case <-time.After(2 * time.Second):
				t.Fatal("maintenance did not stop after task timeout/cancellation")
			}
		})
	}
}

func TestP1L5MaintenancePreCancelledReport(t *testing.T) {
	runner := &maintenance.Runner{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	report, err := runner.RunOnce(ctx)
	if !errors.Is(err, context.Canceled) || report.Status != "cancelled" {
		t.Fatalf("pre-cancelled report=%+v err=%v", report, err)
	}
}
