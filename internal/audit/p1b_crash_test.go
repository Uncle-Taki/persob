//go:build audit

package audit_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.mongodb.org/mongo-driver/bson"

	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/matching"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/worker"
)

const p1bCrashModeEnv = "PERSO_P1B_CRASH_MODE"

// TestP1BWorkerCrashHelper is the real child process used by the crash tests.
// It connects to the same disposable stores, claims Redis work through the
// production consumer, and executes the production processor until the parent
// kills it. It is inert unless the parent sets the helper environment.
func TestP1BWorkerCrashHelper(t *testing.T) {
	if os.Getenv(p1bCrashModeEnv) != "worker" {
		t.Skip("crash helper")
	}
	ctx := context.Background()
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	schema := os.Getenv("PERSO_AUDIT_SCHEMA")
	mongoURI := os.Getenv("PERSO_AUDIT_MONGO_URI")
	mongoDBName := os.Getenv("PERSO_AUDIT_MONGO_DB")
	redisAddr := os.Getenv("PERSO_AUDIT_REDIS_ADDR")
	stream := os.Getenv("PERSO_AUDIT_STREAM")
	group := os.Getenv("PERSO_AUDIT_GROUP")
	if dsn == "" || schema == "" || mongoURI == "" || mongoDBName == "" || redisAddr == "" || stream == "" || group == "" {
		t.Fatal("crash helper environment is incomplete")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := &postgres.DB{Pool: pool}
	mongoDB, err := mongodb.Connect(ctx, mongoURI, mongoDBName)
	if err != nil {
		t.Fatal(err)
	}
	if err = mongoDB.Prepare(ctx, 0); err != nil {
		t.Fatal(err)
	}
	defer mongoDB.Close(context.Background())
	redisClient, err := queue.Connect(ctx, redisAddr, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer redisClient.Close()
	messages := mongodb.NewMessagesRepo(mongoDB)
	proc := worker.NewMessageProcessor(&config.Config{}, messages, mongodb.NewExtractionRepo(mongoDB),
		nil, nil, matching.NewMatcher(postgres.NewProductRepo(db)), postgres.NewOfferRepo(db),
		postgres.NewProductRepo(db), postgres.NewInterestRepo(db), postgres.NewSellerProfileRepo(db),
		postgres.NewMatchResultRepo(db), nil, nil, nil)
	proc.SetSourceRepo(postgres.NewTelegramSourceRepo(db))
	if err := queue.NewConsumer(redisClient, stream, group, "crashing-worker", 1).Start(ctx,
		func(c context.Context, id string, payload *queue.StreamPayload) error {
			return proc.ProcessStreamMessage(c, id, payload)
		}); err != nil {
		t.Fatalf("crashing consumer exited: %v", err)
	}
}

// TestP1BPostgresConnectionCrashMidRevisionRollsBack terminates the real
// PostgreSQL backend while the revision transaction is inserting an offer.
// The server aborts the transaction, leaving no partial item and no watermark;
// the same revision then applies exactly once on retry.
func TestP1BPostgresConnectionCrashMidRevisionRollsBack(t *testing.T) {
	f := newRevisionFixture(t, -1004101)
	ctx := context.Background()
	const sourceMessage = "b13-connection-crash"
	rev := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	item := f.item("connection-crash-key", 100, rev)
	item.SourceMessageID = sourceMessage

	if _, err := f.db.Pool.Exec(ctx, `CREATE OR REPLACE FUNCTION b13_pause_offer_insert() RETURNS trigger AS $$
		BEGIN
		  IF NEW.source_message_id = 'b13-connection-crash' THEN
		    PERFORM pg_sleep(60);
		  END IF;
		  RETURN NEW;
		END $$ LANGUAGE plpgsql`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `CREATE TRIGGER b13_pause_offer_insert BEFORE INSERT ON offers
		FOR EACH ROW EXECUTE FUNCTION b13_pause_offer_insert()`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = f.db.Pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS b13_pause_offer_insert ON offers`)
		_, _ = f.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS b13_pause_offer_insert()`)
	})

	type outcome struct {
		result *postgres.ListingRevisionResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
			SourceMessageID: sourceMessage, RevisionAt: rev, Items: []*domain.Offer{item},
		})
		done <- outcome{result, err}
	}()

	var pid int
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		err := f.db.Pool.QueryRow(ctx, `SELECT pid FROM pg_stat_activity
			WHERE datname=current_database() AND query ILIKE '%INSERT INTO offers(%'
			  AND wait_event='PgSleep' LIMIT 1`).Scan(&pid)
		if err == nil {
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pid == 0 {
		_, _ = f.db.Pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE datname=current_database() AND query ILIKE '%INSERT INTO offers(%'`)
		<-done
		t.Fatal("revision transaction never reached the offer insert")
	}
	if _, err := f.db.Pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, pid); err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-done:
		if out.err == nil {
			t.Fatalf("terminated backend reported success: %+v", out.result)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("terminated revision transaction did not return")
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, sourceMessage); n != 0 {
		t.Fatalf("connection crash left %d partial offers", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM source_message_revisions WHERE source_message_id=$1`, sourceMessage); n != 0 {
		t.Fatalf("connection crash advanced the revision watermark: %d", n)
	}
	if _, err := f.db.Pool.Exec(ctx, `DROP TRIGGER b13_pause_offer_insert ON offers`); err != nil {
		t.Fatal(err)
	}
	retryItem := f.item("connection-crash-key", 100, rev)
	retryItem.SourceMessageID = sourceMessage
	retry, err := f.offers.ApplyListingRevision(ctx, &postgres.ListingRevision{
		SourceMessageID: sourceMessage, RevisionAt: rev, Items: []*domain.Offer{retryItem},
	})
	if err != nil || retry == nil || !retry.Applied {
		t.Fatalf("retry after connection crash: %+v %v", retry, err)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM offers WHERE source_message_id=$1`, sourceMessage); n != 1 {
		t.Fatalf("retry did not converge exactly once: %d", n)
	}
	if n := f.count(t, `SELECT COUNT(*) FROM source_message_revisions WHERE source_message_id=$1 AND status='applied'`, sourceMessage); n != 1 {
		t.Fatalf("retry watermark count=%d", n)
	}
}

// TestP1BWorkerSIGKILLKeepsDurableWork drives the production consumer and
// processor in a real child process, then kills it with SIGKILL after SQL has
// committed the revision but while MongoDB is holding the raw-status document.
// The Redis entry stays pending and the raw row stays pending. A replacement
// process reclaims the same entry, converges on the SQL watermark, and creates
// no duplicate offer or match.
func TestP1BWorkerSIGKILLKeepsDurableWork(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1004102, 702)
	streamID, err := f.producer.PublishMessage(ctx, f.msg)
	if err != nil {
		t.Fatal(err)
	}
	f.setDispatch(t, streamID)
	var schema string
	if err := f.db.Pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}

	// Route the child's Mongo traffic through a delaying gate. SQL commits
	// normally; the completion update is still in the gate when the parent
	// holds it, so the raw document cannot be marked processed.
	gate := newTCPGate(t, os.Getenv("PERSO_AUDIT_MONGO_URI"))
	defer gate.Close()
	env := []string{}
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "PERSO_AUDIT_MONGO_URI=") {
			env = append(env, entry)
		}
	}
	env = append(env,
		"PERSO_AUDIT_MONGO_URI="+gate.URL(),
		p1bCrashModeEnv+"=worker",
		"PERSO_AUDIT_SCHEMA="+schema,
		"PERSO_AUDIT_MONGO_DB="+f.mongo.Database.Name(),
		"PERSO_AUDIT_STREAM="+f.stream,
		"PERSO_AUDIT_GROUP="+f.group,
	)

	cmd := exec.Command(os.Args[0], "-test.run=^TestP1BWorkerCrashHelper$", "-test.timeout=2m")
	cmd.Env = env
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	killed := false
	defer func() {
		if !killed {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if offers, _ := f.effectCounts(t); offers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if offers, _ := f.effectCounts(t); offers != 1 {
		t.Fatalf("child never committed SQL; child output:\n%s", output.String())
	}
	gate.Hold()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	killed = true

	if pending, err := f.redis.Rdb.XPending(ctx, f.stream, f.group).Result(); err != nil || pending.Count != 1 {
		t.Fatalf("crashed worker did not leave exactly one pending entry: %+v %v output:\n%s", pending, err, output.String())
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored == nil || stored.ProcessingStatus == domain.ProcessingStatusProcessed {
		t.Fatalf("raw row converged before a replacement worker ran: %+v %v", stored, err)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("crash window effects: offers=%d matches=%d", offers, matches)
	}

	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	replacementDone := make(chan error, 1)
	go func() {
		replacementDone <- queue.NewConsumer(f.redis, f.stream, f.group, "replacement-worker", 1).Start(runCtx,
			func(c context.Context, id string, payload *queue.StreamPayload) error {
				if err := f.proc.ProcessStreamMessage(c, id, payload); err != nil {
					return err
				}
				cancel()
				return nil
			})
	}()
	select {
	case err := <-replacementDone:
		if err != nil && err != context.Canceled && err != context.DeadlineExceeded {
			t.Fatalf("replacement consumer: %v", err)
		}
	case <-time.After(35 * time.Second):
		t.Fatal("replacement consumer did not converge")
	}
	if pending, err := f.redis.Rdb.XPending(ctx, f.stream, f.group).Result(); err != nil || pending.Count != 0 {
		t.Fatalf("replacement left pending work: %+v %v", pending, err)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, f.msg.TelegramChatID, f.msg.TelegramMessageID)
	if err != nil || stored == nil || stored.ProcessingStatus != domain.ProcessingStatusProcessed {
		t.Fatalf("replacement did not complete the raw revision: %+v %v", stored, err)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("replacement duplicated effects: offers=%d matches=%d", offers, matches)
	}
}

// TestP1BOldWorkerCannotCompleteNewerRawRevision fences the completion write to
// the exact raw revision. After a newer edit is processed, an old worker's
// status write must not mark the new payload processed or regress its state.
func TestP1BOldWorkerCannotCompleteNewerRawRevision(t *testing.T) {
	ctx := context.Background()
	f := newReconcileFixture(t, -1004103, 703)
	old := *f.msg
	if err := f.proc.ProcessStreamMessage(ctx, "old-worker", &queue.StreamPayload{
		Message: &old, TelegramChatID: old.TelegramChatID, TelegramMessageID: old.TelegramMessageID,
	}); err != nil {
		t.Fatal(err)
	}
	edited := *f.msg
	edited.MessageText = "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۹ میلیون تومان تهران"
	editRevision := edited.MessageDate.Add(5 * time.Minute)
	edited.EditedDate = &editRevision
	if outcome, err := f.messages.UpsertMessageWithOutcome(ctx, &edited); err != nil || outcome != domain.IngestUpdated {
		t.Fatalf("edit outcome=%q err=%v", outcome, err)
	}
	// The old worker finishes late while the newer raw revision is still
	// pending. Its write is bound to the old dispatch hash and must not touch
	// that newer row.
	if err := f.messages.UpdateRevisionProcessingStatus(ctx, &old, domain.ProcessingStatusProcessed); err != nil {
		t.Fatal(err)
	}
	stored, err := f.messages.GetByChatAndMessageID(ctx, edited.TelegramChatID, edited.TelegramMessageID)
	if err != nil || stored == nil {
		t.Fatal(err)
	}
	if stored.ProcessingStatus == domain.ProcessingStatusProcessed {
		t.Fatalf("old worker marked the newer revision processed: %+v", stored)
	}
	var raw struct {
		DispatchHash string `bson:"dispatch_hash"`
	}
	if err := f.mongo.Database.Collection("telegram_messages").FindOne(ctx,
		bson.M{"telegram_chat_id": edited.TelegramChatID, "telegram_message_id": edited.TelegramMessageID}).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	if raw.DispatchHash == domain.RevisionKey(&old) {
		t.Fatal("old worker restored an obsolete dispatch hash")
	}
	// The current worker now processes and completes its own revision.
	if err := f.proc.ProcessStreamMessage(ctx, "new-worker", &queue.StreamPayload{
		Message: &edited, TelegramChatID: edited.TelegramChatID, TelegramMessageID: edited.TelegramMessageID,
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.messages.UpdateRevisionProcessingStatus(ctx, &edited, domain.ProcessingStatusProcessed); err != nil {
		t.Fatal(err)
	}
	stored, err = f.messages.GetByChatAndMessageID(ctx, edited.TelegramChatID, edited.TelegramMessageID)
	if err != nil || stored == nil || stored.ProcessingStatus != domain.ProcessingStatusProcessed {
		t.Fatalf("current worker completion: %+v %v", stored, err)
	}
	var price int64
	if err := f.db.Pool.QueryRow(ctx, `SELECT price_amount FROM offers WHERE source_message_id=$1`, fmt.Sprintf("%d_%d", edited.TelegramChatID, edited.TelegramMessageID)).Scan(&price); err != nil {
		t.Fatal(err)
	}
	if price != 99_000_000 {
		t.Fatalf("newer revision price=%d", price)
	}
	if offers, matches := f.effectCounts(t); offers != 1 || matches != 1 {
		t.Fatalf("old completion duplicated effects: offers=%d matches=%d", offers, matches)
	}
}

// tcpGate delays client-to-server bytes so the parent can hold a request before
// MongoDB applies it. Server responses are not delayed.
type tcpGate struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	cond     *sync.Cond
	holding  bool
	closed   bool
	conns    map[net.Conn]struct{}
}

func newTCPGate(t *testing.T, target string) *tcpGate {
	t.Helper()
	addr := strings.TrimPrefix(target, "mongodb://")
	if strings.Contains(addr, "/") {
		addr = strings.SplitN(addr, "/", 2)[0]
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := &tcpGate{listener: ln, target: addr, conns: map[net.Conn]struct{}{}}
	g.cond = sync.NewCond(&g.mu)
	go g.accept()
	return g
}

func (g *tcpGate) URL() string { return "mongodb://" + g.listener.Addr().String() }

func (g *tcpGate) accept() {
	for {
		client, err := g.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", g.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		g.mu.Lock()
		g.conns[client], g.conns[server] = struct{}{}, struct{}{}
		g.mu.Unlock()
		go g.forward(client, server)
		go func() {
			_, _ = io.Copy(client, server)
			_ = client.Close()
			_ = server.Close()
		}()
	}
}

func (g *tcpGate) forward(client, server net.Conn) {
	defer client.Close()
	defer server.Close()
	buf := make([]byte, 32*1024)
	for {
		n, err := client.Read(buf)
		if n > 0 {
			time.Sleep(100 * time.Millisecond)
			g.mu.Lock()
			for g.holding && !g.closed {
				g.cond.Wait()
			}
			closed := g.closed
			g.mu.Unlock()
			if closed {
				return
			}
			if _, writeErr := server.Write(buf[:n]); writeErr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (g *tcpGate) Hold() {
	g.mu.Lock()
	g.holding = true
	g.mu.Unlock()
}

func (g *tcpGate) Close() {
	g.mu.Lock()
	g.closed = true
	g.holding = false
	g.cond.Broadcast()
	conns := make([]net.Conn, 0, len(g.conns))
	for c := range g.conns {
		conns = append(conns, c)
	}
	g.mu.Unlock()
	_ = g.listener.Close()
	for _, c := range conns {
		_ = c.Close()
	}
}
