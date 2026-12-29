//go:build audit

package telegram

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// A transient linked-discussion provenance lookup must stop the message before
// any cursor acknowledgement. The source checkpoint is only advanced after a
// durable ingestion outcome.
func TestLinkedDiscussionLookupErrorDoesNotAcknowledgeCursor(t *testing.T) {
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	if dsn == "" {
		t.Skip("PERSO_AUDIT_DATABASE_URL unavailable")
	}
	if dsn != "postgres://postgres@127.0.0.1:55439/perso_audit?sslmode=disable" {
		t.Fatal("refusing non-audit PostgreSQL endpoint")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "linkerr_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	db := &postgres.DB{Pool: pool}
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	owner := uuid.New()
	if _, err = pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,'link-error-buyer','buyer',true)", owner); err != nil {
		t.Fatal(err)
	}
	const parentPeer = int64(-1000000000011)
	const linkedPeer = int64(-1000000000012)
	source := &domain.TelegramSource{OwnerID: owner, TelegramPeerID: parentPeer,
		Title: "linked lookup parent", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive, LinkedDiscussionPeerID: int64Ptr(linkedPeer)}
	if err = postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	// Force the discussion provenance query to fail with a real PostgreSQL error.
	if _, err = pool.Exec(ctx, "ALTER TABLE discussion_post_links RENAME TO discussion_post_links_unavailable"); err != nil {
		t.Fatal(err)
	}
	c := &Collector{
		cfg:                &config.Config{Environment: "test"},
		telegramSourceRepo: postgres.NewTelegramSourceRepo(db),
		marketDB:           db,
	}
	msg := &tg.Message{
		ID:      42,
		PeerID:  &tg.PeerChannel{ChannelID: -linkedPeer - 1000000000000},
		Message: "synthetic linked reply",
		Date:    int(time.Now().Unix()),
		ReplyTo: &tg.MessageReplyHeader{ReplyToTopID: 10, ReplyToMsgID: 11},
	}
	err = c.handleTelegramMessageClass(ctx, tg.Entities{}, msg, false)
	if err == nil || !strings.Contains(err.Error(), "lookup linked discussion post") {
		t.Fatalf("linked lookup failure = %v", err)
	}
	var lastMessage int64
	var synced *time.Time
	if err = pool.QueryRow(ctx, "SELECT last_message_id,last_synced_at FROM telegram_sources WHERE id=$1", source.ID).Scan(&lastMessage, &synced); err != nil {
		t.Fatal(err)
	}
	if lastMessage != 0 || synced != nil {
		t.Fatalf("cursor acknowledged after lookup failure: last=%d synced=%v", lastMessage, synced)
	}
}

// A deletion whose original body is gone cannot prove which listing items it
// retired. The source is fenced so stale offers and prompts cannot remain live
// until a reconciliation crawl establishes current terms.
func TestDeletionWithoutStoredBodyFencesSource(t *testing.T) {
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	if dsn == "" {
		t.Skip("PERSO_AUDIT_DATABASE_URL unavailable")
	}
	mongoURI := os.Getenv("PERSO_AUDIT_MONGO_URI")
	if mongoURI == "" {
		t.Skip("PERSO_AUDIT_MONGO_URI unavailable")
	}
	if dsn != "postgres://postgres@127.0.0.1:55439/perso_audit?sslmode=disable" {
		t.Fatal("refusing non-audit PostgreSQL endpoint")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "delgap_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	db := &postgres.DB{Pool: pool}
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	owner := uuid.New()
	if _, err = pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,'deletion-gap-buyer','buyer',true)", owner); err != nil {
		t.Fatal(err)
	}
	const peer = int64(-1000000000021)
	source := &domain.TelegramSource{OwnerID: owner, TelegramPeerID: peer,
		Title: "deletion gap source", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err = postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	mongoDB, err := mongodb.Connect(ctx, mongoURI, "perso_audit_del_"+strings.ReplaceAll(uuid.NewString(), "-", ""))
	if err != nil {
		t.Fatal(err)
	}
	if err = mongoDB.Prepare(ctx, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = mongoDB.Database.Drop(context.Background())
		_ = mongoDB.Close(context.Background())
	})
	c := &Collector{
		cfg:                &config.Config{Environment: "test"},
		telegramSourceRepo: postgres.NewTelegramSourceRepo(db),
		messagesRepo:       mongodb.NewMessagesRepo(mongoDB),
		marketDB:           db,
	}
	if err = c.deleteMessages(ctx, peer, []int{999}); err != nil {
		t.Fatal(err)
	}
	var fenced bool
	var crawls int
	if err = pool.QueryRow(ctx, "SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1", source.ID).Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM source_crawls WHERE source_id=$1 AND status='queued'", source.ID).Scan(&crawls); err != nil {
		t.Fatal(err)
	}
	if !fenced || crawls != 1 {
		t.Fatalf("deletion fallback fenced=%v crawls=%d", fenced, crawls)
	}
}

// Dated history uses the same provenance boundary as live updates. A linked
// lookup failure must defer the page instead of committing its offset.
func TestDatedCrawlLinkedLookupFailureDoesNotCommitPage(t *testing.T) {
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	if dsn == "" {
		t.Skip("PERSO_AUDIT_DATABASE_URL unavailable")
	}
	if dsn != "postgres://postgres@127.0.0.1:55439/perso_audit?sslmode=disable" {
		t.Fatal("refusing non-audit PostgreSQL endpoint")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "linkcrawl_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	db := &postgres.DB{Pool: pool}
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	owner := uuid.New()
	if _, err = pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,'link-crawl-buyer','buyer',true)", owner); err != nil {
		t.Fatal(err)
	}
	const parentPeer = int64(-1000000000031)
	const linkedPeer = int64(-1000000000032)
	source := &domain.TelegramSource{OwnerID: owner, TelegramPeerID: parentPeer,
		Title: "dated linked parent", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive, LinkedDiscussionPeerID: int64Ptr(linkedPeer),
		LinkedDiscussionAccessHash: 987654321012345678}
	if err = postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "ALTER TABLE discussion_post_links RENAME TO discussion_post_links_unavailable"); err != nil {
		t.Fatal(err)
	}
	c := &Collector{
		cfg:                &config.Config{Environment: "test"},
		telegramSourceRepo: postgres.NewTelegramSourceRepo(db),
		marketDB:           db,
	}
	now := time.Now().UTC()
	job := &domain.SourceCrawl{ID: uuid.New(), WorkspaceID: domain.WorkspaceID, SourceID: source.ID,
		StartAt: now.Add(-24 * time.Hour), EndAt: now, Status: "running"}
	jobs := &recordingCrawlJobs{job: job}
	runner := crawlRunner{
		jobs: jobs, source: c.telegramSourceRepo.GetByID,
		fetch: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return crawlHistoryPage{}, nil
		},
		fetchLinked: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return crawlHistoryPage{messages: []tg.MessageClass{&tg.Message{
				ID: 42, PeerID: &tg.PeerChannel{ChannelID: -linkedPeer - 1000000000000},
				Message: "synthetic dated linked reply", Date: int(now.Unix()),
				ReplyTo: &tg.MessageReplyHeader{ReplyToTopID: 10, ReplyToMsgID: 11},
			}}}, nil
		},
		ingest: c.ingestCrawlMessage,
	}
	if err = runner.runOne(ctx); err != nil {
		t.Fatal(err)
	}
	if jobs.committed || !jobs.deferred || jobs.failed {
		t.Fatalf("dated failure committed=%v deferred=%v failed=%v", jobs.committed, jobs.deferred, jobs.failed)
	}
}

type recordingCrawlJobs struct {
	job                 *domain.SourceCrawl
	committed, deferred bool
	failed              bool
}

func (r *recordingCrawlJobs) Claim(context.Context) (*domain.SourceCrawl, error) { return r.job, nil }
func (r *recordingCrawlJobs) Renew(context.Context, *domain.SourceCrawl) (bool, error) {
	return true, nil
}
func (r *recordingCrawlJobs) CommitPage(context.Context, *domain.SourceCrawl, int, domain.CrawlProgress, bool) (bool, error) {
	r.committed = true
	return true, nil
}
func (r *recordingCrawlJobs) Defer(context.Context, *domain.SourceCrawl, time.Duration, string) (bool, error) {
	r.deferred = true
	return true, nil
}
func (r *recordingCrawlJobs) Fail(context.Context, *domain.SourceCrawl, string) (bool, error) {
	r.failed = true
	return true, nil
}

func int64Ptr(v int64) *int64 { return &v }
