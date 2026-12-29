//go:build audit

package telegram

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// SyntheticCrawlOptions runs the production crawl runner against an in-memory
// Telegram history transport. It exists only in audit builds so acceptance tests
// can exercise real persistence and checkpointing without a Telegram connection.
type SyntheticCrawlOptions struct {
	Config    *config.Config
	DB        *postgres.DB
	Messages  *mongodb.MessagesRepo
	Redis     *queue.Client
	Stream    string
	SourceID  uuid.UUID
	Parent    map[int][]*tg.Message
	Linked    map[int][]*tg.Message
	ParentErr map[int]error
	LinkedErr map[int]error
	// MaxPages stops after N claimed pages, leaving durable checkpoints for a
	// later call to resume. Zero runs until the job reaches a terminal state.
	MaxPages int
}

// RunSyntheticCrawl processes the newest crawl job for one source until it
// reaches a terminal state. Pages absent from the maps are empty, which is how
// Telegram history signals exhaustion.
func RunSyntheticCrawl(ctx context.Context, opts SyntheticCrawlOptions) (*domain.SourceCrawl, error) {
	if opts.Config == nil || opts.DB == nil || opts.Messages == nil || opts.Redis == nil || opts.Stream == "" {
		return nil, fmt.Errorf("synthetic crawl is not configured")
	}
	sources := postgres.NewTelegramSourceRepo(opts.DB)
	collector, err := NewCollector(opts.Config, nil, sources, opts.Messages, nil, queue.NewProducer(opts.Redis, opts.Stream))
	if err != nil {
		return nil, err
	}
	collector.SetMarketplaceRepo(opts.DB)
	page := func(offset int, messages []*tg.Message, failures map[int]error) (crawlHistoryPage, error) {
		if failures != nil {
			if failure := failures[offset]; failure != nil {
				return crawlHistoryPage{}, failure
			}
		}
		out := crawlHistoryPage{}
		for _, message := range messages {
			out.messages = append(out.messages, message)
		}
		return out, nil
	}
	runner := &crawlRunner{
		jobs: sources.Crawls(), source: sources.GetByID,
		fetch: func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
			return page(offset, opts.Parent[offset], opts.ParentErr)
		},
		fetchLinked: func(_ context.Context, _ *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
			return page(offset, opts.Linked[offset], opts.LinkedErr)
		},
		ingest: collector.ingestCrawlMessage,
	}
	for i := 0; i < 24; i++ {
		if err := runner.runOne(ctx); err != nil {
			return nil, err
		}
		job, err := sources.Crawls().Latest(ctx, opts.SourceID)
		if err != nil {
			return nil, err
		}
		if job == nil {
			return nil, fmt.Errorf("crawl job disappeared")
		}
		switch job.Status {
		case "completed", "failed", "cancelled":
			return job, nil
		}
		if opts.MaxPages > 0 && i+1 >= opts.MaxPages {
			return job, nil
		}
		// A deferred transient failure is not claimable before available_at.
		if job.Status == "waiting" && job.AvailableAt.After(time.Now()) {
			return job, nil
		}
	}
	return nil, fmt.Errorf("synthetic crawl did not reach a terminal state")
}
