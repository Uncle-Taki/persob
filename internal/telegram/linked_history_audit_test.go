//go:build audit

package telegram

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type linkedCrawlFixture struct {
	ctx    context.Context
	pool   *pgxpool.Pool
	db     *postgres.DB
	source *domain.TelegramSource
	crawl  *domain.SourceCrawl
	mongo  *mongodb.MessagesRepo
	redis  *queue.Client
	stream string
}

func newLinkedCrawlFixture(t *testing.T, linkedHash int64) *linkedCrawlFixture {
	t.Helper()
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	mongoURI := os.Getenv("PERSO_AUDIT_MONGO_URI")
	addr := os.Getenv("PERSO_AUDIT_REDIS_ADDR")
	if dsn == "" || mongoURI == "" || addr == "" {
		t.Skip("disposable audit infrastructure is not configured")
	}
	if dsn != "postgres://postgres@127.0.0.1:55439/perso_audit?sslmode=disable" || mongoURI != "mongodb://127.0.0.1:57039" || addr != "127.0.0.1:56389" {
		t.Fatal("refusing non-audit infrastructure")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "linked_" + strings.ReplaceAll(uuid.NewString(), "-", "")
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
	if _, err = pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,'linked-history-buyer','buyer',true)", owner); err != nil {
		t.Fatal(err)
	}
	mongoDB, err := mongodb.Connect(ctx, mongoURI, schema)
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
	redisClient, err := queue.Connect(ctx, addr, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = redisClient.Rdb.Del(context.Background(), "audit:"+schema).Err()
		_ = redisClient.Close()
	})
	const parentPeer = int64(-1000000000101)
	const linkedPeer = int64(-1000000000102)
	linked := linkedPeer
	source := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: parentPeer, TelegramAccessHash: 111222333444555,
		Title: "linked history parent", SourceType: domain.TelegramSourceTypeBroadcastChannel,
		DetectedType: domain.TelegramSourceTypeBroadcastChannel, AccessType: domain.AccessTypePublic,
		LinkedDiscussionPeerID: &linked, LinkedDiscussionAccessHash: linkedHash,
		Capabilities: domain.SourceCapabilities{CanReadHistory: true, HasDiscussion: true},
		IsActive:     true, IngestionStatus: domain.IngestionStatusActive,
	}
	if err = postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	crawl, err := postgres.NewCrawlRepo(db).Create(ctx, source.ID, owner, now.Add(-48*time.Hour).Format("2006-01-02"), now)
	if err != nil {
		t.Fatal(err)
	}
	// The linked adapter cannot derive the parent post from a reply header alone;
	// seed the provenance row that a real live discussion reply would establish.
	if _, err = pool.Exec(ctx, `INSERT INTO discussion_post_links VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, linkedPeer, 10, parentPeer, 10); err != nil {
		t.Fatal(err)
	}
	return &linkedCrawlFixture{ctx: ctx, pool: pool, db: db, source: source, crawl: crawl,
		mongo: mongodb.NewMessagesRepo(mongoDB), redis: redisClient, stream: "audit:" + schema}
}

func (f *linkedCrawlFixture) collector(t *testing.T) *Collector {
	t.Helper()
	c, err := NewCollector(&config.Config{
		Environment: "test", TelegramSessionDir: t.TempDir(),
		TelegramSessionStorageKey: "0123456789abcdef0123456789abcdef",
	}, nil, postgres.NewTelegramSourceRepo(f.db), f.mongo, nil, queue.NewProducer(f.redis, f.stream))
	if err != nil {
		t.Fatal(err)
	}
	c.SetMarketplaceRepo(f.db)
	return c
}

func (f *linkedCrawlFixture) job(t *testing.T) *domain.SourceCrawl {
	t.Helper()
	job, err := postgres.NewCrawlRepo(f.db).Latest(f.ctx, f.source.ID)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

const (
	linkedAuditParentPeer = int64(-1000000000101)
	linkedAuditLinkedPeer = int64(-1000000000102)
)

func parentPage(now time.Time, ids ...int) crawlHistoryPage {
	page := crawlHistoryPage{}
	for _, id := range ids {
		page.messages = append(page.messages, &tg.Message{ID: id,
			PeerID: &tg.PeerChannel{ChannelID: -linkedAuditParentPeer - 1000000000000},
			Date:   int(now.Add(-time.Hour).Unix()), Message: "parent listing"})
	}
	return page
}

func linkedPage(now time.Time, ids ...int) crawlHistoryPage {
	page := crawlHistoryPage{}
	for _, id := range ids {
		page.messages = append(page.messages, &tg.Message{ID: id,
			PeerID: &tg.PeerChannel{ChannelID: -linkedAuditLinkedPeer - 1000000000000},
			Date:   int(now.Add(-time.Hour).Unix()), Message: "linked reply",
			ReplyTo: &tg.MessageReplyHeader{ReplyToTopID: 10, ReplyToMsgID: 11}})
	}
	return page
}

// Parent and linked histories have independent cursors. Restarting the gateway
// between pages resumes both boundaries from PostgreSQL without replaying a
// completed peer or certifying the other one early.
func TestLinkedHistoryIndependentCheckpointsSurviveRestart(t *testing.T) {
	f := newLinkedCrawlFixture(t, 987654321012345678)
	c := f.collector(t)
	now := time.Now().UTC()
	parentOffsets := []int{}
	linkedOffsets := []int{}
	fetch := func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
		parentOffsets = append(parentOffsets, offset)
		switch offset {
		case 0:
			return parentPage(now, 30, 29), nil
		case 29:
			return parentPage(now, 28), nil
		default:
			return crawlHistoryPage{}, nil
		}
	}
	fetchLinked := func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
		linkedOffsets = append(linkedOffsets, offset)
		switch offset {
		case 0:
			return linkedPage(now, 50, 49), nil
		case 49:
			return linkedPage(now, 48), nil
		default:
			return crawlHistoryPage{}, nil
		}
	}
	newRunner := func() *crawlRunner {
		return &crawlRunner{jobs: postgres.NewCrawlRepo(f.db), source: postgres.NewTelegramSourceRepo(f.db).GetByID,
			fetch: fetch, fetchLinked: fetchLinked, ingest: c.ingestCrawlMessage}
	}
	for i := 0; i < 5; i++ {
		if err := newRunner().runOne(f.ctx); err != nil {
			t.Fatal(err)
		}
		job := f.job(t)
		if job.Status == "completed" {
			break
		}
	}
	job := f.job(t)
	if job.Status != "completed" || job.OffsetID != 28 || job.LinkedOffsetID != 48 || !job.ParentComplete || !job.LinkedComplete {
		t.Fatalf("linked checkpoints not independently completed: %+v", job)
	}
	wantParent := []int{0, 29, 28}
	wantLinked := []int{0, 49, 48}
	if len(parentOffsets) != len(wantParent) || len(linkedOffsets) != len(wantLinked) {
		t.Fatalf("parent and linked pages fetched unevenly: parent=%v linked=%v", parentOffsets, linkedOffsets)
	}
	for i := range wantParent {
		if parentOffsets[i] != wantParent[i] || linkedOffsets[i] != wantLinked[i] {
			t.Fatalf("independent cursors: parent=%v linked=%v", parentOffsets, linkedOffsets)
		}
	}
	parent, err := f.mongo.GetByChatAndMessageID(f.ctx, -1000000000101, 30)
	if err != nil || parent == nil || parent.SourceID != f.source.ID.String() {
		t.Fatalf("parent message not stored with exact provenance: %+v err=%v", parent, err)
	}
	linked, err := f.mongo.GetByChatAndMessageID(f.ctx, -1000000000102, 50)
	if err != nil || linked == nil {
		t.Fatalf("linked message not stored: %+v err=%v", linked, err)
	}
	if linked.SourceID != "" || linked.LinkedPostID == nil || *linked.LinkedPostID != 10 {
		t.Fatalf("linked provenance leaked parent grant or lost post link: %+v", linked)
	}
	if n, err := f.redis.Rdb.XLen(f.ctx, f.stream).Result(); err != nil || n != 6 {
		t.Fatalf("linked traversal did not dispatch every stored item exactly once: count=%d err=%v", n, err)
	}
}

// A configured linked peer without its own access hash cannot be traversed.
// The crawl must fail visibly instead of committing a parent-only completion.
func TestLinkedHistoryWithoutAccessHashFailsClosed(t *testing.T) {
	f := newLinkedCrawlFixture(t, 0)
	c := f.collector(t)
	linkedCalled := false
	runner := &crawlRunner{
		jobs: postgres.NewCrawlRepo(f.db), source: postgres.NewTelegramSourceRepo(f.db).GetByID,
		fetch: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return crawlHistoryPage{}, nil
		},
		fetchLinked: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			linkedCalled = true
			return crawlHistoryPage{}, nil
		},
		ingest: c.ingestCrawlMessage,
	}
	if err := runner.runOne(f.ctx); err != nil {
		t.Fatal(err)
	}
	job := f.job(t)
	if job.Status != "failed" || job.LastError == "" || linkedCalled || job.OffsetID != 0 || job.LinkedOffsetID != 0 || job.ParentComplete || job.LinkedComplete {
		t.Fatalf("linked source without access hash was not fenced: %+v", job)
	}
}

// A transient linked-page failure must preserve the parent page boundary so a
// retry does not skip unprocessed linked replies.
func TestLinkedHistoryFetchFailureDoesNotCommitParentCursor(t *testing.T) {
	f := newLinkedCrawlFixture(t, 987654321012345678)
	c := f.collector(t)
	now := time.Now().UTC()
	runner := &crawlRunner{
		jobs: postgres.NewCrawlRepo(f.db), source: postgres.NewTelegramSourceRepo(f.db).GetByID,
		fetch: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return parentPage(now, 30), nil
		},
		fetchLinked: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return crawlHistoryPage{}, errors.New("connection reset while reading linked discussion")
		},
		ingest: c.ingestCrawlMessage,
	}
	if err := runner.runOne(f.ctx); err != nil {
		t.Fatal(err)
	}
	job := f.job(t)
	if job.Status != "waiting" || job.OffsetID != 0 || job.LinkedOffsetID != 0 || job.ParentComplete || job.LinkedComplete {
		t.Fatalf("failed linked page advanced a cursor: %+v", job)
	}
	if job.LastError != "Collection interrupted; retry scheduled automatically." {
		t.Fatalf("linked failure leaked internal details or lost classification: %q", job.LastError)
	}
}

// A linked page containing an unrelated peer must not inject that peer's text.
func TestLinkedHistoryIgnoresUnauthorizedPeerMessages(t *testing.T) {
	f := newLinkedCrawlFixture(t, 987654321012345678)
	c := f.collector(t)
	now := time.Now().UTC()
	page := crawlHistoryPage{messages: []tg.MessageClass{&tg.Message{
		ID: 77, PeerID: &tg.PeerChannel{ChannelID: 999}, Date: int(now.Add(-time.Hour).Unix()), Message: "unrelated channel data"}}}
	runner := &crawlRunner{
		jobs: postgres.NewCrawlRepo(f.db), source: postgres.NewTelegramSourceRepo(f.db).GetByID,
		fetch: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return crawlHistoryPage{}, nil
		},
		fetchLinked: func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
			if offset == 0 {
				return page, nil
			}
			return crawlHistoryPage{}, nil
		},
		ingest: c.ingestCrawlMessage,
	}
	for range 2 {
		if err := runner.runOne(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := f.mongo.GetByChatAndMessageID(f.ctx, 999, 77); err != nil || got != nil {
		t.Fatalf("unauthorized peer message was stored: %+v err=%v", got, err)
	}
}

// A real runner page persists its observations through CommitPage. On the final
// page, an offer whose message was absent from that history is retired and the
// gap fence is cleared in the same transaction.
func TestRecoveryCrawlObservationRetiresAbsentOffer(t *testing.T) {
	f := newLinkedCrawlFixture(t, 987654321012345678)
	if _, err := f.pool.Exec(f.ctx, `UPDATE source_crawls SET status='cancelled' WHERE id=$1`, f.crawl.ID); err != nil {
		t.Fatal(err)
	}
	observedOffer, missingOffer := uuid.New(), uuid.New()
	now := time.Now().UTC()
	for _, row := range []struct {
		id      uuid.UUID
		message string
		key     string
	}{{observedOffer, fmt.Sprintf("%d_30", linkedAuditParentPeer), "observed"},
		{missingOffer, fmt.Sprintf("%d_31", linkedAuditParentPeer), "missing"}} {
		if _, err := f.pool.Exec(f.ctx, `INSERT INTO offers(id,source_message_id,source_item_key,seller_id,listing_status,source_revision_at,content_hash,source_id,workspace_id)
			VALUES($1,$2,$3,904,'active',$4,'hash',$5,$6)`,
			row.id, row.message, row.key, now.Add(-time.Hour), f.source.ID, domain.WorkspaceID); err != nil {
			t.Fatal(err)
		}
	}
	if err := postgres.NewTelegramSourceRepo(f.db).MarkUpdateGap(f.ctx, -linkedAuditParentPeer-1000000000000); err != nil {
		t.Fatal(err)
	}
	c := f.collector(t)
	runner := &crawlRunner{
		jobs: postgres.NewCrawlRepo(f.db), source: postgres.NewTelegramSourceRepo(f.db).GetByID,
		fetch: func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
			if offset == 0 {
				return parentPage(now, 30), nil
			}
			return crawlHistoryPage{}, nil
		},
		fetchLinked: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return crawlHistoryPage{}, nil
		},
		ingest: c.ingestCrawlMessage,
	}
	for range 3 {
		if err := runner.runOne(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	var observedStatus, missingStatus string
	var fenced bool
	if err := f.pool.QueryRow(f.ctx, `SELECT listing_status FROM offers WHERE id=$1`, observedOffer).Scan(&observedStatus); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(f.ctx, `SELECT listing_status FROM offers WHERE id=$1`, missingOffer).Scan(&missingStatus); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(f.ctx, `SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1`, f.source.ID).Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if observedStatus != "active" || missingStatus != "expired" || fenced {
		t.Fatalf("runner retirement observed=%s missing=%s fenced=%v", observedStatus, missingStatus, fenced)
	}
	var observations int
	if err := f.pool.QueryRow(f.ctx, `SELECT COUNT(*) FROM source_crawl_observations WHERE crawl_id=(SELECT id FROM source_crawls WHERE source_id=$1 AND reconciliation_generation>0 ORDER BY created_at DESC LIMIT 1)`, f.source.ID).Scan(&observations); err != nil {
		t.Fatal(err)
	}
	if observations != 1 {
		t.Fatalf("runner persisted %d observations, want 1", observations)
	}
}
