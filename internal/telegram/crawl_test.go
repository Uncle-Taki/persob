package telegram

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/perso/perso-mind/internal/domain"
)

type crawlTestJobs struct {
	job       domain.SourceCrawl
	progress  domain.CrawlProgress
	renewals  int
	pauseAt   int
	commits   int
	delay     time.Duration
	claimErr  error
	commitErr error
}

func (f *crawlTestJobs) Claim(context.Context) (*domain.SourceCrawl, error) {
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	if f.job.Status != "queued" && f.job.Status != "waiting" {
		return nil, nil
	}
	f.job.Status = "running"
	j := f.job
	return &j, nil
}
func (f *crawlTestJobs) Renew(context.Context, *domain.SourceCrawl) (bool, error) {
	f.renewals++
	if f.pauseAt > 0 && f.renewals == f.pauseAt {
		f.job.Status = "paused"
	}
	return f.job.Status == "running", nil
}
func (f *crawlTestJobs) CommitPage(_ context.Context, _ *domain.SourceCrawl, offset int, p domain.CrawlProgress, complete bool) (bool, error) {
	if f.commitErr != nil {
		return false, f.commitErr
	}
	if f.job.Status != "running" {
		return false, nil
	}
	f.commits++
	f.job.OffsetID = offset
	f.progress.Scanned += p.Scanned
	f.progress.NewCount += p.NewCount
	f.progress.UpdatedCount += p.UpdatedCount
	f.progress.SkippedCount += p.SkippedCount
	f.job.Status = "queued"
	if complete {
		f.job.Status = "completed"
	}
	return true, nil
}
func (f *crawlTestJobs) Defer(_ context.Context, _ *domain.SourceCrawl, delay time.Duration, message string) (bool, error) {
	f.delay = delay
	f.job.Attempts++
	f.job.Status = "waiting"
	f.job.LastError = message
	return true, nil
}
func (f *crawlTestJobs) Fail(_ context.Context, _ *domain.SourceCrawl, message string) (bool, error) {
	f.job.Status = "failed"
	f.job.LastError = message
	return true, nil
}

func crawlTestRunner() (*crawlRunner, *crawlTestJobs) {
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	f := &crawlTestJobs{job: domain.SourceCrawl{ID: uuid.New(), SourceID: uuid.New(), Status: "queued", StartAt: now.Add(-24 * time.Hour), EndAt: now}}
	r := &crawlRunner{
		jobs:   f,
		source: func(context.Context, uuid.UUID) (*domain.TelegramSource, error) { return &domain.TelegramSource{}, nil },
		fetch: func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
			return crawlHistoryPage{}, nil
		},
		ingest: func(context.Context, *domain.TelegramSource, tg.Entities, *tg.Message) (domain.IngestOutcome, error) {
			return domain.IngestInserted, nil
		},
	}
	return r, f
}

func TestCrawlTraversesBeyondAutomaticLimitAndKeepsDateBoundaries(t *testing.T) {
	r, jobs := crawlTestRunner()
	const total = 1250
	jobs.job.StartAt = jobs.job.EndAt.Add(-time.Duration(total-1) * time.Second)
	start := jobs.job.StartAt
	collected := map[int]bool{}
	requests := 0
	r.fetch = func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
		requests++
		if offset == 0 {
			offset = total + 2
		}
		page := crawlHistoryPage{}
		for id := offset - 1; id > 0 && len(page.messages) < 100; id-- {
			page.messages = append(page.messages, &tg.Message{ID: id, Date: int(start.Add(time.Duration(id-1) * time.Second).Unix())})
		}
		return page, nil
	}
	r.ingest = func(_ context.Context, _ *domain.TelegramSource, _ tg.Entities, m *tg.Message) (domain.IngestOutcome, error) {
		if collected[m.ID] {
			t.Fatalf("unexpected duplicate page message %d", m.ID)
		}
		collected[m.ID] = true
		if m.ID%2 == 0 {
			return domain.IngestUnchanged, nil
		}
		return domain.IngestInserted, nil
	}
	for i := 0; jobs.job.Status != "completed" && i < 20; i++ {
		if err := r.runOne(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if jobs.job.Status != "completed" || len(collected) != total || !collected[1] || !collected[total] || collected[total+1] || requests < 13 {
		t.Fatalf("range truncated: status=%s collected=%d requests=%d", jobs.job.Status, len(collected), requests)
	}
	if jobs.progress.NewCount != total/2 || jobs.progress.SkippedCount != total/2+1 {
		t.Fatalf("outcome counts: %+v", jobs.progress)
	}
}

func TestCrawlDoesNotCommitPageWhenMidPageIngestFails(t *testing.T) {
	r, jobs := crawlTestRunner()
	date := jobs.job.EndAt
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{messages: []tg.MessageClass{
			&tg.Message{ID: 2, Date: int(date.Unix())},
			&tg.Message{ID: 1, Date: int(date.Unix())},
		}}, nil
	}
	calls := 0
	r.ingest = func(context.Context, *domain.TelegramSource, tg.Entities, *tg.Message) (domain.IngestOutcome, error) {
		calls++
		if calls == 2 {
			return "", errors.New("transient provenance lookup")
		}
		return domain.IngestInserted, nil
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if jobs.commits != 0 {
		t.Fatalf("page committed after a mid-page failure: %d", jobs.commits)
	}
	if jobs.job.OffsetID != 0 || jobs.job.Status != "waiting" {
		t.Fatalf("cursor advanced after a mid-page failure: offset=%d status=%s", jobs.job.OffsetID, jobs.job.Status)
	}
	if calls != 2 {
		t.Fatalf("ingest calls = %d, want 2", calls)
	}
}

func TestCrawlFiltersOldMessagesButProcessesEntireBoundaryPage(t *testing.T) {
	r, jobs := crawlTestRunner()
	date := jobs.job.StartAt
	seen := []int{}
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{messages: []tg.MessageClass{
			&tg.Message{ID: 4, Date: int(date.Unix()) - 1},
			&tg.Message{ID: 3, Date: int(date.Unix())},
			&tg.Message{ID: 2, Date: int(jobs.job.EndAt.Unix())},
			&tg.Message{ID: 1, Date: int(jobs.job.EndAt.Unix()) + 1},
		}}, nil
	}
	r.ingest = func(_ context.Context, _ *domain.TelegramSource, _ tg.Entities, m *tg.Message) (domain.IngestOutcome, error) {
		seen = append(seen, m.ID)
		return domain.IngestUpdated, nil
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(seen) != "[3 2]" || jobs.job.Status != "completed" || jobs.progress.UpdatedCount != 2 {
		t.Fatalf("boundary: seen=%v job=%+v", seen, jobs.job)
	}
}

func TestCrawlServiceOnlyAndShortPagesAdvanceUntilEmpty(t *testing.T) {
	r, jobs := crawlTestRunner()
	requests := 0
	r.fetch = func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
		requests++
		switch offset {
		case 0:
			return crawlHistoryPage{messages: []tg.MessageClass{&tg.MessageService{ID: 3}, &tg.MessageEmpty{ID: 2}}}, nil
		case 2:
			return crawlHistoryPage{messages: []tg.MessageClass{&tg.Message{ID: 1, Date: int(jobs.job.EndAt.Unix())}}}, nil
		default:
			return crawlHistoryPage{}, nil
		}
	}
	for range 3 {
		if err := r.runOne(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if requests != 3 || jobs.job.Status != "completed" || jobs.progress.NewCount != 1 || jobs.progress.SkippedCount != 2 {
		t.Fatalf("service page failed: requests=%d status=%s progress=%+v", requests, jobs.job.Status, jobs.progress)
	}
}

func TestCrawlPauseStopsBetweenMessagesAndResumesFromCheckpoint(t *testing.T) {
	r, jobs := crawlTestRunner()
	jobs.pauseAt = 3 // initial check, first message, then pause before second.
	stored := map[int]bool{}
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{messages: []tg.MessageClass{&tg.Message{ID: 3, Date: int(jobs.job.EndAt.Unix())}, &tg.Message{ID: 2, Date: int(jobs.job.EndAt.Unix())}}}, nil
	}
	r.ingest = func(_ context.Context, _ *domain.TelegramSource, _ tg.Entities, m *tg.Message) (domain.IngestOutcome, error) {
		outcome := domain.IngestInserted
		if stored[m.ID] {
			outcome = domain.IngestUnchanged
		}
		stored[m.ID] = true
		return outcome, nil
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(stored) != 1 || jobs.job.Status != "paused" || jobs.job.OffsetID != 0 || jobs.commits != 0 {
		t.Fatalf("pause advanced incomplete page: %+v", jobs)
	}
	jobs.job.Status = "queued"
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(stored) != 2 || jobs.job.OffsetID != 2 || jobs.commits != 1 {
		t.Fatalf("resume skipped data: %+v", jobs)
	}
}

func TestCrawlFailureNeverAdvancesIncompletePage(t *testing.T) {
	r, jobs := crawlTestRunner()
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{messages: []tg.MessageClass{&tg.Message{ID: 5, Date: int(jobs.job.EndAt.Unix())}}}, nil
	}
	r.ingest = func(context.Context, *domain.TelegramSource, tg.Entities, *tg.Message) (domain.IngestOutcome, error) {
		return "", errors.New("private storage payload should not be exposed")
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if jobs.job.OffsetID != 0 || jobs.commits != 0 || jobs.job.Status != "waiting" || jobs.delay != 5*time.Second || jobs.job.LastError != "Collection interrupted; retry scheduled automatically." {
		t.Fatalf("failed page advanced or leaked: %+v", jobs)
	}
}

func TestCrawlRetryClassificationAndBoundedBackoff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		attempts int
		status   string
		delay    time.Duration
	}{
		{"flood wait", tgerr.New(420, "FLOOD_WAIT_120"), 4, "waiting", 120 * time.Second},
		{"access denied", tgerr.New(400, "CHANNEL_PRIVATE"), 0, "failed", 0},
		{"unauthorized", tgerr.New(401, "AUTH_KEY_UNREGISTERED"), 0, "failed", 0},
		{"transient", errors.New("connection reset"), 3, "waiting", 40 * time.Second},
		{"retry exhausted", errors.New("connection reset"), 4, "failed", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, jobs := crawlTestRunner()
			jobs.job.Attempts = tc.attempts
			r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
				return crawlHistoryPage{}, tc.err
			}
			if err := r.runOne(context.Background()); err != nil {
				t.Fatal(err)
			}
			if jobs.job.Status != tc.status || jobs.delay != tc.delay || jobs.commits != 0 {
				t.Fatalf("retry classification: %+v", jobs)
			}
		})
	}
}

func TestCrawlNonAdvancingPageFailsAndCancelledContextKeepsLease(t *testing.T) {
	r, jobs := crawlTestRunner()
	jobs.job.OffsetID = 4
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{messages: []tg.MessageClass{&tg.MessageEmpty{ID: 4}}}, nil
	}
	if err := r.runOne(context.Background()); err != nil || jobs.job.Status != "failed" {
		t.Fatalf("nonadvancing page not failed: %v %+v", err, jobs)
	}
	r, jobs = crawlTestRunner()
	ctx, cancel := context.WithCancel(context.Background())
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		cancel()
		return crawlHistoryPage{}, ctx.Err()
	}
	if err := r.runOne(ctx); !errors.Is(err, context.Canceled) || jobs.job.Status != "running" || jobs.commits != 0 {
		t.Fatalf("shutdown changed durable state: err=%v job=%+v", err, jobs)
	}
}

func TestCrawlTypedOutcomesAndAdapterFailurePreserveCheckpoint(t *testing.T) {
	r, jobs := crawlTestRunner()
	outcomes := map[int]domain.IngestOutcome{
		5: domain.IngestInserted,
		4: domain.IngestUpdated,
		3: domain.IngestUnchanged,
		2: domain.IngestStale,
	}
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{messages: []tg.MessageClass{
			&tg.Message{ID: 5, Date: int(jobs.job.EndAt.Unix())},
			&tg.Message{ID: 4, Date: int(jobs.job.EndAt.Unix())},
			&tg.Message{ID: 3, Date: int(jobs.job.EndAt.Unix())},
			&tg.Message{ID: 2, Date: int(jobs.job.EndAt.Unix())},
		}}, nil
	}
	r.ingest = func(_ context.Context, _ *domain.TelegramSource, _ tg.Entities, m *tg.Message) (domain.IngestOutcome, error) {
		return outcomes[m.ID], nil
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Unchanged and stale deliveries are intentional skips, not failures and
	// not inserted/updated counts.
	if jobs.job.Status != "queued" || jobs.job.OffsetID != 2 || jobs.progress.NewCount != 1 || jobs.progress.UpdatedCount != 1 || jobs.progress.SkippedCount != 2 {
		t.Fatalf("typed outcomes: job=%+v progress=%+v", jobs.job, jobs.progress)
	}
	// A registry/adapter/persistence failure after the first row must leave the
	// committed page boundary untouched.
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{messages: []tg.MessageClass{
			&tg.Message{ID: 1, Date: int(jobs.job.EndAt.Unix())},
			&tg.Message{ID: 0, Date: int(jobs.job.EndAt.Unix())},
		}}, nil
	}
	calls := 0
	r.ingest = func(context.Context, *domain.TelegramSource, tg.Entities, *tg.Message) (domain.IngestOutcome, error) {
		calls++
		return "", errors.New("adapter failed after partial page")
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || jobs.job.Status != "waiting" || jobs.job.OffsetID != 2 || jobs.commits != 1 {
		t.Fatalf("adapter failure advanced page: calls=%d job=%+v", calls, jobs.job)
	}
}

func TestHistoryGateHonorsFloodCooldownWithoutClient(t *testing.T) {
	c := &Collector{historyNotBefore: time.Now().Add(time.Minute)}
	_, err := c.getHistory(context.Background(), &tg.MessagesGetHistoryRequest{})
	if delay, ok := tgerr.AsFloodWait(err); !ok || delay < 59*time.Second {
		t.Fatalf("account flood gate ignored: %v", err)
	}
}

func TestCrawlSourceLookupFailurePreservesCursor(t *testing.T) {
	r, jobs := crawlTestRunner()
	r.source = func(context.Context, uuid.UUID) (*domain.TelegramSource, error) {
		return nil, errors.New("registry connection reset")
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if jobs.job.Status != "waiting" || jobs.job.OffsetID != 0 || jobs.commits != 0 {
		t.Fatalf("registry failure advanced state: %+v", jobs.job)
	}
}

func TestLinkedDiscussionRevokedAccessFailsWithoutCursorAdvance(t *testing.T) {
	r, jobs := crawlTestRunner()
	linked := int64(-1000000000222)
	r.source = func(context.Context, uuid.UUID) (*domain.TelegramSource, error) {
		return &domain.TelegramSource{LinkedDiscussionPeerID: &linked, LinkedDiscussionAccessHash: 333}, nil
	}
	r.fetch = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{}, nil
	}
	r.fetchLinked = func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error) {
		return crawlHistoryPage{}, tgerr.New(400, "CHANNEL_PRIVATE")
	}
	if err := r.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if jobs.job.Status != "failed" || jobs.job.OffsetID != 0 || jobs.job.LinkedOffsetID != 0 || jobs.commits != 0 {
		t.Fatalf("revoked linked access advanced state: %+v", jobs.job)
	}
}
