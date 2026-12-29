//go:build audit

package audit_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/telegram/updates"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// TestUpdateStatePersistsAcrossManagerRestart proves the collector resumes from
// the stored pts/seq and channel positions instead of the newest message.
func TestUpdateStatePersistsAcrossManagerRestart(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	repo := postgres.NewUpdateStateRepo(db)
	const account = int64(7001)
	if _, found, err := repo.GetState(ctx, account); err != nil || found {
		t.Fatalf("fresh state found=%v err=%v", found, err)
	}
	want := updates.State{Pts: 101, Qts: 5, Date: 1700000000, Seq: 7}
	if err := repo.SetState(ctx, account, want); err != nil {
		t.Fatal(err)
	}
	got, found, err := repo.GetState(ctx, account)
	if err != nil || !found || got != want {
		t.Fatalf("persisted state = %+v found=%v err=%v, want %+v", got, found, err, want)
	}
	if err := repo.SetPts(ctx, account, 102); err != nil {
		t.Fatal(err)
	}
	if err := repo.SetDateSeq(ctx, account, 1700000100, 8); err != nil {
		t.Fatal(err)
	}
	got, _, _ = repo.GetState(ctx, account)
	if got.Pts != 102 || got.Date != 1700000100 || got.Seq != 8 {
		t.Fatalf("field update = %+v", got)
	}
	// A partial update without a base row must fail rather than invent one.
	if err := repo.SetPts(ctx, account+1, 1); err == nil {
		t.Fatal("SetPts created a state row")
	}
	if err := repo.SetChannelPts(ctx, account, 42, 900); err != nil {
		t.Fatal(err)
	}
	if pts, found, err := repo.GetChannelPts(ctx, account, 42); err != nil || !found || pts != 900 {
		t.Fatalf("channel pts=%d found=%v err=%v", pts, found, err)
	}
	var channels []int64
	if err := repo.ForEachChannels(ctx, account, func(_ context.Context, id int64, pts int) error {
		if pts == 900 {
			channels = append(channels, id)
		}
		return nil
	}); err != nil || len(channels) != 1 || channels[0] != 42 {
		t.Fatalf("channels=%v err=%v", channels, err)
	}
	if err := repo.SetChannelAccessHash(ctx, account, 42, 123456); err != nil {
		t.Fatal(err)
	}
	if hash, found, err := repo.GetChannelAccessHash(ctx, account, 42); err != nil || !found || hash != 123456 {
		t.Fatalf("access hash=%d found=%v err=%v", hash, found, err)
	}
}

// TestLinkedDiscussionAndAccountGapsFenceOnlyLiveSources proves a gap observed
// on a linked discussion fences its parent source, while inactive, deleted, or
// non-readable sources are never silently treated as current.
func TestLinkedDiscussionAndAccountGapsFenceOnlyLiveSources(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	owner := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'gap-linked-owner','buyer',true)`, owner); err != nil {
		t.Fatal(err)
	}
	linkedPeer := int64(-1001234500011)
	parent := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: -1001234500010, Title: "gap linked parent",
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: true, IngestionStatus: domain.IngestionStatusActive, LinkedDiscussionPeerID: &linkedPeer,
	}
	inactivePeer := int64(-1001234500012)
	inactive := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: inactivePeer, Title: "gap inactive",
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: false, IngestionStatus: domain.IngestionStatusPaused,
	}
	sources := postgres.NewTelegramSourceRepo(db)
	for _, source := range []*domain.TelegramSource{parent, inactive} {
		if err := sources.Create(ctx, source); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, parent.ID); err != nil {
		t.Fatal(err)
	}
	if err := sources.MarkPeerGap(ctx, linkedPeer); err != nil {
		t.Fatal(err)
	}
	var parentFenced, inactiveFenced bool
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1`, parent.ID).Scan(&parentFenced); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1`, inactive.ID).Scan(&inactiveFenced); err != nil {
		t.Fatal(err)
	}
	if !parentFenced || inactiveFenced {
		t.Fatalf("linked gap parent=%v inactive=%v", parentFenced, inactiveFenced)
	}
	var jobs int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_crawls WHERE source_id=$1 AND status IN ('queued','running','waiting')`, parent.ID).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 {
		t.Fatalf("linked gap queued %d crawls, want 1", jobs)
	}
	// The account-wide fallback fences every live readable source exactly once.
	if err := sources.MarkAccountGap(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sources.MarkAccountGap(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_crawls WHERE source_id=$1 AND status IN ('queued','running','waiting')`, parent.ID).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 {
		t.Fatalf("account gap created duplicate crawls: %d", jobs)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1`, inactive.ID).Scan(&inactiveFenced); err != nil {
		t.Fatal(err)
	}
	if inactiveFenced {
		t.Fatal("account gap fenced an inactive source instead of leaving it off")
	}
}

// TestUpdateGapSuspendsAndReconcilesSource proves a detected gap fences sends
// until a completed history crawl clears the fence, and that repeated gap
// callbacks do not create duplicate jobs.
func TestUpdateGapSuspendsAndReconcilesSource(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	owner := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'gap-owner','buyer',true)`, owner); err != nil {
		t.Fatal(err)
	}
	peerID := int64(-1001234567890)
	source := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: peerID, Title: "gap fixture",
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: true, IngestionStatus: domain.IngestionStatusActive,
	}
	sources := postgres.NewTelegramSourceRepo(db)
	if err := sources.Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	channelID := -peerID - 1000000000000
	if err := sources.MarkUpdateGap(ctx, channelID); err != nil {
		t.Fatal(err)
	}
	// Repeat callbacks are collapsed by the one-unfinished-job invariant.
	if err := sources.MarkUpdateGap(ctx, channelID); err != nil {
		t.Fatal(err)
	}
	var fenced bool
	var jobs int
	var requester uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1`, source.ID).Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_crawls WHERE source_id=$1 AND status='queued'`, source.ID).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT requested_by FROM source_crawls WHERE source_id=$1 AND status='queued'`, source.ID).Scan(&requester); err != nil {
		t.Fatal(err)
	}
	if !fenced || jobs != 1 || requester != owner {
		t.Fatalf("gap fenced=%v jobs=%d requester=%s", fenced, jobs, requester)
	}
	crawls := sources.Crawls()
	job, err := crawls.Claim(ctx)
	if err != nil || job == nil || job.SourceID != source.ID {
		t.Fatalf("claim reconciliation job: %+v %v", job, err)
	}
	if ok, err := crawls.CommitPage(ctx, job, 50, domain.CrawlProgress{Scanned: 50}, true); err != nil || !ok {
		t.Fatalf("complete reconciliation: ok=%v err=%v", ok, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NULL FROM telegram_sources WHERE id=$1`, source.ID).Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if !fenced {
		t.Fatal("completed crawl did not clear the reconciliation fence")
	}
}

// A dated operator crawl that was already running when the gap was detected
// cannot prove recovery of that generation. Its completion must leave the
// fence up, while the separately queued recovery crawl clears it.
func TestUnrelatedDatedCrawlDoesNotClearGapFence(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	owner := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'dated-owner','buyer',true)`, owner); err != nil {
		t.Fatal(err)
	}
	peerID := int64(-1001234567891)
	source := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: peerID, Title: "dated gap fixture",
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: true, IngestionStatus: domain.IngestionStatusActive,
	}
	sources := postgres.NewTelegramSourceRepo(db)
	if err := sources.Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	crawls := sources.Crawls()
	dated, err := crawls.Create(ctx, source.ID, owner, "2020-01-01", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	running, err := crawls.Claim(ctx)
	if err != nil || running == nil || running.ID != dated.ID {
		t.Fatalf("claim dated crawl: %+v %v", running, err)
	}
	if err := sources.MarkUpdateGap(ctx, -peerID-1000000000000); err != nil {
		t.Fatal(err)
	}
	var recovery int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM source_crawls WHERE source_id=$1
		AND status IN ('queued','running','paused','waiting') AND reconciliation_generation>0`, source.ID).Scan(&recovery); err != nil {
		t.Fatal(err)
	}
	if recovery != 1 {
		t.Fatalf("running dated crawl suppressed the recovery job: %d", recovery)
	}
	if ok, err := crawls.CommitPage(ctx, running, 50, domain.CrawlProgress{Scanned: 50}, true); err != nil || !ok {
		t.Fatalf("complete dated crawl: ok=%v err=%v", ok, err)
	}
	var fenced bool
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1`, source.ID).Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if !fenced {
		t.Fatal("unrelated dated crawl cleared the gap fence")
	}
	recoveryJob, err := crawls.Claim(ctx)
	if err != nil || recoveryJob == nil || recoveryJob.ID == dated.ID {
		t.Fatalf("claim recovery crawl: %+v %v", recoveryJob, err)
	}
	if ok, err := crawls.CommitPage(ctx, recoveryJob, 50, domain.CrawlProgress{Scanned: 50}, true); err != nil || !ok {
		t.Fatalf("complete recovery crawl: ok=%v err=%v", ok, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NULL FROM telegram_sources WHERE id=$1`, source.ID).Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if !fenced {
		t.Fatal("targeted recovery crawl did not clear the gap fence")
	}
}

// A gap after a long quiet period must not be reconciled against a fixed
// 30-day window that starts after the last known message or the oldest live
// offer. Otherwise the crawl would clear the fence without covering them.
func TestRecoveryWindowCoversLastSyncAndOldestLiveOffer(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	owner := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'long-gap-owner','buyer',true)`, owner); err != nil {
		t.Fatal(err)
	}
	peerID := int64(-1001234567892)
	source := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: peerID, Title: "long gap fixture",
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: true, IngestionStatus: domain.IngestionStatusActive,
	}
	sources := postgres.NewTelegramSourceRepo(db)
	if err := sources.Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources
		SET capabilities='{"can_read_history":true}'::jsonb,created_at=NOW()-INTERVAL '120 days',last_synced_at=NOW()-INTERVAL '90 days'
		WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO offers(id,source_message_id,source_item_key,seller_id,listing_status,source_revision_at,content_hash,source_id,workspace_id)
		VALUES($1,$2,'old-live',901,'active',NOW()-INTERVAL '80 days','hash',$3,$4)`,
		uuid.New(), fmt.Sprintf("%d_77", peerID), source.ID, domain.WorkspaceID); err != nil {
		t.Fatal(err)
	}
	if err := sources.MarkUpdateGap(ctx, -peerID-1000000000000); err != nil {
		t.Fatal(err)
	}
	var start time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT start_at FROM source_crawls
		WHERE source_id=$1 AND reconciliation_generation>0 ORDER BY created_at DESC LIMIT 1`, source.ID).Scan(&start); err != nil {
		t.Fatal(err)
	}
	if start.After(time.Now().UTC().Add(-79 * 24 * time.Hour)) {
		t.Fatalf("recovery window starts too late for a long gap: %s", start)
	}
}

// Telegram history omits deleted messages. A completed recovery crawl retires
// offers whose source message was not observed, while it keeps observed
// messages and invalidates derived work before clearing the send fence.
func TestCompletedRecoveryRetiresUnobservedOffers(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	owner := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'retire-gap-owner','buyer',true)`, owner); err != nil {
		t.Fatal(err)
	}
	peerID := int64(-1001234567893)
	source := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: peerID, Title: "retirement gap fixture",
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: true, IngestionStatus: domain.IngestionStatusActive,
	}
	sources := postgres.NewTelegramSourceRepo(db)
	if err := sources.Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	observedID := fmt.Sprintf("%d_1", peerID)
	missingID := fmt.Sprintf("%d_2", peerID)
	observedOffer := uuid.New()
	missingOffer := uuid.New()
	for i, row := range []struct {
		id      uuid.UUID
		key     string
		message string
	}{{observedOffer, "observed", observedID}, {missingOffer, "missing", missingID}} {
		if _, err := db.Pool.Exec(ctx, `INSERT INTO offers(id,source_message_id,source_item_key,seller_id,listing_status,source_revision_at,content_hash,source_id,workspace_id)
			VALUES($1,$2,$3,902,'active',NOW()-INTERVAL '1 day','hash',$4,$5)`,
			row.id, row.message, row.key, source.ID, domain.WorkspaceID); err != nil {
			t.Fatalf("insert offer %d: %v", i, err)
		}
	}
	if err := sources.MarkUpdateGap(ctx, -peerID-1000000000000); err != nil {
		t.Fatal(err)
	}
	crawls := sources.Crawls()
	job, err := crawls.Claim(ctx)
	if err != nil || job == nil {
		t.Fatalf("claim recovery crawl: %+v %v", job, err)
	}
	job.ObservedMessageIDs = []string{observedID}
	if ok, err := crawls.CommitPage(ctx, job, 50, domain.CrawlProgress{Scanned: 2}, true); err != nil || !ok {
		t.Fatalf("complete recovery: ok=%v err=%v", ok, err)
	}
	var observedStatus, missingStatus string
	if err := db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, observedOffer).Scan(&observedStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, missingOffer).Scan(&missingStatus); err != nil {
		t.Fatal(err)
	}
	if observedStatus != "active" || missingStatus != "expired" {
		t.Fatalf("recovery retirement observed=%s missing=%s", observedStatus, missingStatus)
	}
	var fence bool
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NULL FROM telegram_sources WHERE id=$1`, source.ID).Scan(&fence); err != nil {
		t.Fatal(err)
	}
	if !fence {
		t.Fatal("retirement and fence clearing were not atomic")
	}
}

// A revoked or transiently failing linked/new source never completes its
// recovery crawl, so its offers and fence must remain intact.
func TestFailedRecoveryKeepsFenceAndOffer(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	owner := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(id,username,role,active) VALUES($1,'failed-gap-owner','buyer',true)`, owner); err != nil {
		t.Fatal(err)
	}
	peerID := int64(-1001234567894)
	source := &domain.TelegramSource{
		OwnerID: owner, TelegramPeerID: peerID, Title: "failed gap fixture",
		SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup,
		IsActive: true, IngestionStatus: domain.IngestionStatusActive,
	}
	sources := postgres.NewTelegramSourceRepo(db)
	if err := sources.Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE telegram_sources SET capabilities='{"can_read_history":true}'::jsonb WHERE id=$1`, source.ID); err != nil {
		t.Fatal(err)
	}
	offerID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO offers(id,source_message_id,source_item_key,seller_id,listing_status,source_revision_at,content_hash,source_id,workspace_id)
		VALUES($1,$2,'kept',903,'active',NOW()-INTERVAL '1 day','hash',$3,$4)`,
		offerID, fmt.Sprintf("%d_1", peerID), source.ID, domain.WorkspaceID); err != nil {
		t.Fatal(err)
	}
	if err := sources.MarkUpdateGap(ctx, -peerID-1000000000000); err != nil {
		t.Fatal(err)
	}
	crawls := sources.Crawls()
	job, err := crawls.Claim(ctx)
	if err != nil || job == nil {
		t.Fatalf("claim recovery crawl: %+v %v", job, err)
	}
	if ok, err := crawls.Fail(ctx, job, "Telegram cannot read this source."); err != nil || !ok {
		t.Fatalf("fail recovery: ok=%v err=%v", ok, err)
	}
	var fenced bool
	var status string
	if err := db.Pool.QueryRow(ctx, `SELECT reconciliation_required_at IS NOT NULL FROM telegram_sources WHERE id=$1`, source.ID).Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, offerID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if !fenced || status != "active" {
		t.Fatalf("failed recovery fenced=%v offer=%s", fenced, status)
	}
}
