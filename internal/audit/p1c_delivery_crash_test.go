//go:build audit

package audit_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
)

const p1cDispatchHelperEnv = "PERSO_P1C_DISPATCH_HELPER"

// TestP1CDispatchHelperRun is the inert child process used by real
// dispatcher-kill tests. It constructs the production Collector in explicit
// mock mode and runs the production outbox loop against the audit schema.
func TestP1CDispatchHelperRun(t *testing.T) {
	if os.Getenv(p1cDispatchHelperEnv) != "1" {
		t.Skip("P1-C dispatcher crash helper")
	}
	ctx := context.Background()
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	schema := os.Getenv("PERSO_AUDIT_SCHEMA")
	ledgerPath := os.Getenv("PERSO_P1C_LEDGER_PATH")
	fault := os.Getenv("PERSO_P1C_TRANSPORT_FAULT")
	signalPath := os.Getenv("PERSO_P1C_SIGNAL_PATH")
	barrierPath := os.Getenv("PERSO_P1C_BARRIER_PATH")
	if dsn == "" || schema == "" || ledgerPath == "" {
		t.Fatal("P1-C dispatch helper environment is incomplete")
	}
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if poolCfg.ConnConfig.Host != "127.0.0.1" || poolCfg.ConnConfig.Port != 55439 || poolCfg.ConnConfig.Database != "perso_audit" {
		t.Fatal("refusing non-audit PostgreSQL endpoint")
	}
	poolCfg.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := &postgres.DB{Pool: pool}
	cfg := &config.Config{
		TelegramMockMode:          true,
		TelegramAccountID:         7001,
		TelegramSessionDir:        os.Getenv("PERSO_P1C_HELPER_DIR"),
		TelegramSessionStorageKey: "p1c-audit-dispatcher-key",
		OutreachEnabled:           true,
		OutboundInterval:          100 * time.Millisecond,
	}
	collector, err := telegram.NewCollector(cfg, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	collector.SetMarketplaceRepo(db)
	if err = collector.ConfigureSyntheticTransport(telegram.SyntheticTransportConfig{
		LedgerPath: ledgerPath, Fault: fault, SignalPath: signalPath, BarrierPath: barrierPath,
	}); err != nil {
		t.Fatal(err)
	}
	if err = collector.RunOutboxAudit(ctx); err != nil {
		t.Fatal(err)
	}
}

type p1cOutboxFixture struct {
	db       *postgres.DB
	owner    uuid.UUID
	source   *domain.TelegramSource
	product  *domain.Product
	offer    *domain.Offer
	request  *domain.OwnerRequirement
	conv     *domain.Conversation
	outbound uuid.UUID
}

func newP1COutboxFixture(t *testing.T, peer, account int64, greeting string) *p1cOutboxFixture {
	t.Helper()
	ctx := context.Background()
	db := database(t, true)
	owner := buyerID
	activeBuyer(t, db, owner, "p1c_outbox_owner")
	p := product(t, db, "آیفون ۱۵ پرو")
	source := buyerSource(t, db, owner, -1004100-peer, "P1-C source")
	if err := postgres.NewSourcePermissionRepo(db).Grant(ctx, source.ID, "contact", 30,
		"synthetic P1-C contact consent", owner, time.Now().Add(30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	amount := int64(90_000_000)
	o := listing(t, db, p, source.ID, "p1c"+fmt.Sprintf("%d", peer), peer, &amount,
		domain.CurrencyToman, "unit", nil, 10, domain.ListingStatusActive)
	req, _ := confirmedRequirement(t, db, owner,
		"خرید ۱۰ عدد آیفون ۱۵ پرو تا ۹۸۰۰۰۰۰۰ تومان تهران تا ۳ روز", []domain.Product{*p})
	c := buyerConversation(t, db, owner, o, peer, domain.ConvStateAwaitingApproval)
	repo := postgres.NewConversationRepo(db)
	approved, err := repo.ApproveConversation(ctx, c.ID, owner, false, account, greeting)
	if err != nil {
		t.Fatalf("approve fixture greeting: %v", err)
	}
	var outbound uuid.UUID
	if err = db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 ORDER BY created_at,id LIMIT 1`, approved.ID).Scan(&outbound); err != nil {
		t.Fatal(err)
	}
	return &p1cOutboxFixture{db: db, owner: owner, source: source, product: p, offer: o,
		request: req, conv: approved, outbound: outbound}
}

type syntheticLedgerEntry struct {
	State     string `json:"state"`
	ActionID  string `json:"action_id"`
	PeerID    int64  `json:"peer_id"`
	Text      string `json:"text"`
	MessageID int64  `json:"message_id"`
	Error     string `json:"error"`
	PID       int    `json:"pid"`
}

func readSyntheticLedger(t *testing.T, path string) []syntheticLedgerEntry {
	t.Helper()
	raw, err := os.ReadFile(path)
	if errorsIsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var entries []syntheticLedgerEntry
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry syntheticLedgerEntry
		if err = json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode ledger line %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	if err = scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return entries
}

func countLedgerState(entries []syntheticLedgerEntry, state string) int {
	n := 0
	for _, entry := range entries {
		if entry.State == state {
			n++
		}
	}
	return n
}

func errorsIsNotExist(err error) bool {
	return err != nil && os.IsNotExist(err)
}

type dispatcherChild struct {
	cmd    *exec.Cmd
	output *bytes.Buffer
	killed bool
}

func startDispatcherChild(t *testing.T, f *p1cOutboxFixture, schema, ledger, fault, signalPath, barrierPath string) *dispatcherChild {
	t.Helper()
	if os.Getenv("PERSO_AUDIT_DATABASE_URL") == "" {
		t.Skip("PERSO_AUDIT_DATABASE_URL unavailable")
	}
	dir := t.TempDir()
	env := make([]string, 0, len(os.Environ())+10)
	for _, entry := range os.Environ() {
		switch {
		case strings.HasPrefix(entry, "PERSO_P1C_DISPATCH_HELPER="),
			strings.HasPrefix(entry, "PERSO_AUDIT_SCHEMA="),
			strings.HasPrefix(entry, "PERSO_P1C_LEDGER_PATH="),
			strings.HasPrefix(entry, "PERSO_P1C_TRANSPORT_FAULT="),
			strings.HasPrefix(entry, "PERSO_P1C_SIGNAL_PATH="),
			strings.HasPrefix(entry, "PERSO_P1C_BARRIER_PATH="),
			strings.HasPrefix(entry, "PERSO_P1C_HELPER_DIR="):
			continue
		default:
			env = append(env, entry)
		}
	}
	env = append(env,
		p1cDispatchHelperEnv+"=1",
		"PERSO_AUDIT_SCHEMA="+schema,
		"PERSO_P1C_LEDGER_PATH="+ledger,
		"PERSO_P1C_TRANSPORT_FAULT="+fault,
		"PERSO_P1C_SIGNAL_PATH="+signalPath,
		"PERSO_P1C_BARRIER_PATH="+barrierPath,
		"PERSO_P1C_HELPER_DIR="+dir,
	)
	cmd := exec.Command(os.Args[0], "-test.run=^TestP1CDispatchHelperRun$", "-test.timeout=2m")
	cmd.Env = env
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	child := &dispatcherChild{cmd: cmd, output: &output}
	t.Cleanup(func() {
		if !child.killed && child.cmd.Process != nil {
			_ = child.cmd.Process.Kill()
			_ = child.cmd.Wait()
		}
	})
	return child
}

func (c *dispatcherChild) kill(t *testing.T) {
	t.Helper()
	if c.killed {
		return
	}
	if err := c.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = c.cmd.Wait()
	c.killed = true
}

func currentAuditSchema(t *testing.T, db *postgres.DB) string {
	t.Helper()
	var schema string
	if err := db.Pool.QueryRow(context.Background(), `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	return schema
}

func waitFor(t *testing.T, timeout time.Duration, label string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", label)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitForSignal(t *testing.T, path, event string, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, "synthetic signal "+event, func() bool {
		raw, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		return strings.Contains(string(raw), `"event":"`+event+`"`)
	})
}

// A real child dispatcher killed after claiming but before the send-start
// marker leaves the prompt provably unsent. The independent ledger has no
// request at all; a replacement dispatcher recovers and sends exactly once.
func TestP1CWorkerKilledBeforeTransportRecoversProvablyUnsent(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5101, 7001, "P1-C first contact")
	schema := currentAuditSchema(t, f.db)
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signalPath := filepath.Join(dir, "signal.jsonl")
	barrierPath := filepath.Join(dir, "release")

	// Hold the peer lock so the child can claim the row but cannot reach the
	// send boundary or the transport.
	peerLock, err := f.db.PeerLock(ctx, 7001, 5101)
	if err != nil {
		t.Fatal(err)
	}
	child := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultNormal, signalPath, barrierPath)
	waitFor(t, 10*time.Second, "child dispatch claim", func() bool {
		var status string
		var marker *time.Time
		if err := f.db.Pool.QueryRow(ctx, `SELECT status,send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &marker); err != nil {
			return false
		}
		return status == "sending" && marker == nil
	})
	child.kill(t)
	peerLock.Release()
	// Age the dead synthetic claim past the production five-minute threshold so
	// this regression tests recovery without a five-minute wait.
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET claimed_at=NOW()-INTERVAL '6 minutes' WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_exchanges
		SET lease_until=NOW()-INTERVAL '1 second' WHERE outbound_id=$1 AND state='sending'`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if recovered, err := postgres.NewConversationRepo(f.db).RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("maintenance recovery of unsent claim=%d err=%v", recovered, err)
	}
	if entries := readSyntheticLedger(t, ledger); countLedgerState(entries, "request_started") != 0 ||
		countLedgerState(entries, "accepted") != 0 {
		t.Fatalf("killed-before-transport child produced ledger effects: %+v", entries)
	}

	replacement := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultNormal, signalPath, barrierPath)
	waitFor(t, 20*time.Second, "replacement recovery and delivery", func() bool {
		var status string
		if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status); err != nil {
			return false
		}
		return status == "sent"
	})
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 1 {
		t.Fatalf("recovery ledger counts = started:%d accepted:%d returned:%d",
			countLedgerState(entries, "request_started"), countLedgerState(entries, "accepted"),
			countLedgerState(entries, "response_returned"))
	}
	replacement.kill(t)
	if len(readSyntheticLedger(t, ledger)) != 3 {
		t.Fatalf("replacement produced duplicate ledger entries: %+v", readSyntheticLedger(t, ledger))
	}
}

// A real child killed after the fake transport accepted the request but before
// SQL persistence leaves an unresolved delivery. Restart recovers it as
// visible uncertainty, preserves the exact action identity, and never repeats
// the external effect.
func TestP1CWorkerKilledAfterAcceptanceBecomesVisibleUncertainty(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5102, 7001, "P1-C acceptance crash")
	schema := currentAuditSchema(t, f.db)
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signalPath := filepath.Join(dir, "signal.jsonl")
	barrierPath := filepath.Join(dir, "release")

	child := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultBlockAfterAccepted, signalPath, barrierPath)
	waitForSignal(t, signalPath, "after_accepted", 10*time.Second)
	waitFor(t, 5*time.Second, "durable accepted ledger entry", func() bool {
		return countLedgerState(readSyntheticLedger(t, ledger), "accepted") == 1
	})
	child.kill(t)
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET claimed_at=NOW()-INTERVAL '6 minutes',send_started_at=NOW()-INTERVAL '6 minutes'
		WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_exchanges
		SET lease_until=NOW()-INTERVAL '1 second' WHERE outbound_id=$1 AND state='sending'`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if recovered, err := postgres.NewConversationRepo(f.db).RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("maintenance recovery of accepted claim=%d err=%v", recovered, err)
	}

	var status, reason, convState string
	var marker *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &marker); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason == "" || marker == nil {
		t.Fatalf("independent maintenance recovery status=%q reason=%q marker=%v", status, reason, marker)
	}

	replacement := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultNormal, signalPath, barrierPath)
	waitFor(t, 20*time.Second, "replacement preserves uncertain state", func() bool {
		var s string
		if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&s); err != nil {
			return false
		}
		return s == "uncertain"
	})
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),claim_generation FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, new(int64)); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conv.ID).Scan(&convState); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason == "" || convState != "PAUSED" {
		t.Fatalf("recovered state status=%q reason=%q conversation=%q", status, reason, convState)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "accepted") != 1 || countLedgerState(entries, "response_returned") != 0 {
		t.Fatalf("post-restart ledger accepted=%d returned=%d, want 1/0",
			countLedgerState(entries, "accepted"), countLedgerState(entries, "response_returned"))
	}
	for _, entry := range entries {
		if entry.State == "request_started" && entry.ActionID != f.outbound.String() {
			t.Fatalf("ledger action identity=%q want %q", entry.ActionID, f.outbound.String())
		}
	}
	// Give the replacement time to prove it does not blindly retry the
	// uncertain row.
	time.Sleep(600 * time.Millisecond)
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("replacement repeated uncertain effect: started=%d accepted=%d",
			countLedgerState(entries, "request_started"), countLedgerState(entries, "accepted"))
	}
	replacement.kill(t)
	var audits int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs
		WHERE action='outbound.claim_recovered' AND entity_id=$1`, f.outbound.String()).Scan(&audits); err != nil || audits != 1 {
		t.Fatalf("recovery audit count=%d err=%v", audits, err)
	}
}

// A response returned to the worker but persistence was interrupted by killing
// the process is distinct in the ledger from acceptance-only or lost response.
// Restart exposes uncertainty and records no second external effect.
func TestP1CWorkerKilledAfterResponseBeforePersistence(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5103, 7001, "P1-C response persistence crash")
	schema := currentAuditSchema(t, f.db)
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signalPath := filepath.Join(dir, "signal.jsonl")
	barrierPath := filepath.Join(dir, "release")

	child := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultBlockAfterResponse, signalPath, barrierPath)
	waitForSignal(t, signalPath, "after_response", 10*time.Second)
	waitFor(t, 5*time.Second, "durable response_returned ledger entry", func() bool {
		return countLedgerState(readSyntheticLedger(t, ledger), "response_returned") == 1
	})
	child.kill(t)
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET claimed_at=NOW()-INTERVAL '6 minutes',send_started_at=NOW()-INTERVAL '6 minutes'
		WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_exchanges
		SET lease_until=NOW()-INTERVAL '1 second' WHERE outbound_id=$1 AND state='sending'`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if recovered, err := postgres.NewConversationRepo(f.db).RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("maintenance recovery of response-returned claim=%d err=%v", recovered, err)
	}

	var status string
	var marker *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &marker); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || marker == nil {
		t.Fatalf("independent maintenance recovery status=%q marker=%v", status, marker)
	}
	replacement := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultNormal, signalPath, barrierPath)
	waitFor(t, 20*time.Second, "replacement preserves post-response uncertainty", func() bool {
		var s string
		if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&s); err != nil {
			return false
		}
		return s == "uncertain"
	})
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "accepted") != 1 || countLedgerState(entries, "response_returned") != 1 ||
		countLedgerState(entries, "request_started") != 1 {
		t.Fatalf("ledger after post-response crash: started=%d accepted=%d returned=%d",
			countLedgerState(entries, "request_started"), countLedgerState(entries, "accepted"),
			countLedgerState(entries, "response_returned"))
	}
	replacement.kill(t)
}

// A fake transport that accepted the request and then lost the response is an
// unresolved external effect locally. No later dispatch may resend it.
func TestP1CAcceptedLostResponseIsUncertainWithoutBlindRetry(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5104, 7001, "P1-C lost response")
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultAcceptedLostResponse,
	})
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	var status, reason string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,'') FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason == "" {
		t.Fatalf("lost response status=%q reason=%q", status, reason)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_lost") != 1 || countLedgerState(entries, "response_returned") != 0 {
		t.Fatalf("lost response ledger: %+v", entries)
	}
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "accepted") != 1 || countLedgerState(entries, "request_started") != 1 {
		t.Fatalf("lost response was retried: %+v", entries)
	}
}

// A request that started but was explicitly not accepted is still visibly
// uncertain locally. No automatic retry occurs. An authorized operator may
// record not_sent; resume then requires the same live exact approval and a
// fresh dispatch, which produces exactly one accepted effect.
func TestP1CStartedNotAcceptedCanBeDisposedAndRecoveredSafely(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5105, 7001, "P1-C not accepted")
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultStartedNotAccepted,
	})
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "not_accepted") != 1 ||
		countLedgerState(entries, "accepted") != 0 {
		t.Fatalf("not-accepted ledger: %+v", entries)
	}
	repo := postgres.NewConversationRepo(f.db)
	if _, _, err := repo.ResolveDeliveryDisposition(ctx, f.owner, f.conv.ID, f.outbound, "not_sent", "fake ledger shows not accepted"); err != nil {
		t.Fatal(err)
	}
	resumed, err := repo.Resume(ctx, f.conv.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.State == domain.ConvStateAwaitingApproval {
		t.Fatalf("live approval was dropped on not_sent resume: %q", resumed.State)
	}
	collector2 := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if err := collector2.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 2 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("post-disposition ledger: %+v", entries)
	}
	var status string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status); err != nil || status != "sent" {
		t.Fatalf("recovered prompt status=%q err=%v", status, err)
	}
}

// A result-persistence failure after provider acceptance leaves the durable
// start marker in sending. Recovery produces audited uncertainty and no repeat.
func TestP1CResultPersistenceFailureBecomesAuditedUncertainty(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5106, 7001, "P1-C persistence failure")
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if _, err := f.db.Pool.Exec(ctx, `CREATE FUNCTION p1c_fail_sent_update() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.status='sent' THEN
				RAISE EXCEPTION 'synthetic persistence interruption';
			END IF;
			RETURN NEW;
		END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `CREATE TRIGGER p1c_fail_sent_update BEFORE UPDATE ON outbound_messages
		FOR EACH ROW EXECUTE FUNCTION p1c_fail_sent_update()`); err != nil {
		t.Fatal(err)
	}
	if err := collector.DispatchOnceAudit(ctx); err == nil {
		t.Fatal("dispatch hid result-persistence failure")
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "accepted") != 1 || countLedgerState(entries, "response_returned") != 1 {
		t.Fatalf("persistence failure ledger: %+v", entries)
	}
	var status string
	var marker *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &marker); err != nil {
		t.Fatal(err)
	}
	if status != "sending" || marker == nil {
		t.Fatalf("persistence failure state status=%q marker=%v", status, marker)
	}
	if _, err := f.db.Pool.Exec(ctx, `DROP TRIGGER p1c_fail_sent_update ON outbound_messages`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_exchanges SET lease_until=NOW()-INTERVAL '1 second' WHERE outbound_id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if recovered, err := postgres.NewConversationRepo(f.db).RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("recover persistence failure=%d err=%v", recovered, err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status); err != nil || status != "uncertain" {
		t.Fatalf("recovered after persistence failure status=%q err=%v", status, err)
	}
	var audits int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs
		WHERE action='outbound.claim_recovered' AND entity_id=$1`, f.outbound.String()).Scan(&audits); err != nil || audits != 1 {
		t.Fatalf("persistence failure audit=%d err=%v", audits, err)
	}
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	if countLedgerState(readSyntheticLedger(t, ledger), "accepted") != 1 {
		t.Fatalf("persistence failure was blindly retried: %+v", readSyntheticLedger(t, ledger))
	}
}

// A child killed after dispatch has passed the start marker but before the
// mock transport begins is provably not-started in the ledger. Recovery still
// represents it conservatively as uncertainty; authorized not_sent disposition
// plus live approval revalidation recovers it exactly once.
func TestP1CWorkerKilledBeforeRequestIsDistinctInLedger(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5107, 7001, "P1-C before request crash")
	schema := currentAuditSchema(t, f.db)
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signalPath := filepath.Join(dir, "signal.jsonl")
	barrierPath := filepath.Join(dir, "release")
	child := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultBlockBeforeRequest, signalPath, barrierPath)
	waitForSignal(t, signalPath, "before_request", 10*time.Second)
	child.kill(t)
	entries := readSyntheticLedger(t, ledger)
	if len(entries) != 0 {
		t.Fatalf("request-not-started ledger had entries: %+v", entries)
	}
	var status string
	var marker *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &marker); err != nil {
		t.Fatal(err)
	}
	if status != "sending" || marker == nil {
		t.Fatalf("pre-request crash state status=%q marker=%v", status, marker)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_exchanges SET lease_until=NOW()-INTERVAL '1 second' WHERE outbound_id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewConversationRepo(f.db)
	if recovered, err := repo.RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("recover pre-request crash=%d err=%v", recovered, err)
	}
	if _, _, err := repo.ResolveDeliveryDisposition(ctx, f.owner, f.conv.ID, f.outbound, "not_sent", "ledger proves request not started"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Resume(ctx, f.conv.ID); err != nil {
		t.Fatal(err)
	}
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("recovered pre-request effect ledger: %+v", entries)
	}
}

func syntheticNormalConfig(ledger string) telegram.SyntheticTransportConfig {
	return telegram.SyntheticTransportConfig{LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal}
}

func newP1CAuditedCollector(t *testing.T, db *postgres.DB, account int64, transport telegram.SyntheticTransportConfig) *telegram.Collector {
	t.Helper()
	c, err := telegram.NewCollector(&config.Config{
		TelegramMockMode:          true,
		TelegramAccountID:         account,
		TelegramSessionDir:        t.TempDir(),
		TelegramSessionStorageKey: "p1c-audit-fixture-key",
		OutreachEnabled:           true,
	}, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	c.SetMarketplaceRepo(db)
	if err = c.ConfigureSyntheticTransport(transport); err != nil {
		t.Fatal(err)
	}
	return c
}
