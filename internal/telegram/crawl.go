package telegram

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/perso/perso-mind/internal/domain"
)

// Explicit imports have their own cursor and budget. Only the gateway owning
// the connected session runs this loop; HTTP requests only persist job intent.
type crawlJobs interface {
	Claim(context.Context) (*domain.SourceCrawl, error)
	Renew(context.Context, *domain.SourceCrawl) (bool, error)
	CommitPage(context.Context, *domain.SourceCrawl, int, domain.CrawlProgress, bool) (bool, error)
	Defer(context.Context, *domain.SourceCrawl, time.Duration, string) (bool, error)
	Fail(context.Context, *domain.SourceCrawl, string) (bool, error)
}

type crawlHistoryPage struct {
	messages []tg.MessageClass
	entities tg.Entities
}

type crawlRunner struct {
	jobs        crawlJobs
	source      func(context.Context, uuid.UUID) (*domain.TelegramSource, error)
	fetch       func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error)
	fetchLinked func(context.Context, *domain.TelegramSource, int) (crawlHistoryPage, error)
	ingest      func(context.Context, *domain.TelegramSource, tg.Entities, *tg.Message) (domain.IngestOutcome, error)
}

var (
	ErrLinkedHistoryUnavailable = errors.New("linked discussion history is unavailable; re-resolve the source")
	errHistoryNotAdvancing      = errors.New("history pagination did not advance")
)

func (c *Collector) runHistoryCrawls(ctx context.Context) {
	if c.telegramSourceRepo == nil {
		return
	}
	runner := crawlRunner{
		jobs: c.telegramSourceRepo.Crawls(), source: c.telegramSourceRepo.GetByID,
		fetch: c.fetchCrawlPage, fetchLinked: c.fetchLinkedCrawlPage, ingest: c.ingestCrawlMessage,
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := runner.runOne(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("history crawl page failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type crawlPageResult struct {
	offset   int
	progress domain.CrawlProgress
	complete bool
}

// consumePage stores every item before advancing its peer cursor. A stalled
// page fails the job instead of certifying history that was never reached.
func (r *crawlRunner) consumePage(ctx context.Context, job *domain.SourceCrawl, source *domain.TelegramSource, page crawlHistoryPage, offset int) (crawlPageResult, error) {
	result := crawlPageResult{offset: offset, complete: len(page.messages) == 0}
	for _, item := range page.messages {
		// Service and deleted placeholders also advance pagination. Otherwise a
		// service-only page can loop forever without reaching older messages.
		if id := item.GetID(); id > 0 && (result.offset == 0 || id < result.offset) {
			result.offset = id
		}
		if ok, err := r.jobs.Renew(ctx, job); err != nil || !ok {
			return result, err
		}
		result.progress.Scanned++
		msg, ok := item.(*tg.Message)
		if !ok {
			result.progress.SkippedCount++
			continue
		}
		published := time.Unix(int64(msg.Date), 0).UTC()
		if result.progress.OldestAt == nil || published.Before(*result.progress.OldestAt) {
			result.progress.OldestAt = &published
		}
		if published.Before(job.StartAt) {
			result.complete = true
			result.progress.SkippedCount++
			continue
		}
		if published.After(job.EndAt) {
			result.progress.SkippedCount++
			continue
		}
		// History never returns deleted messages. Recording every message that
		// still exists lets a completed recovery crawl retire offers whose source
		// message is absent, without guessing from a short page.
		if observed := crawlObservationID(source, msg); observed != "" {
			job.ObservedMessageIDs = append(job.ObservedMessageIDs, observed)
		}
		outcome, err := r.ingest(ctx, source, page.entities, msg)
		if err != nil {
			return result, err
		}
		switch outcome {
		case domain.IngestInserted:
			result.progress.NewCount++
		case domain.IngestUpdated:
			result.progress.UpdatedCount++
		default:
			result.progress.SkippedCount++
		}
	}
	// Do not infer exhaustion from a short page: Telegram may return fewer
	// messages than requested while older accessible history still exists.
	if !result.complete && (result.offset == 0 || (offset != 0 && result.offset >= offset)) {
		return result, errHistoryNotAdvancing
	}
	return result, nil
}

func addCrawlProgress(dst *domain.CrawlProgress, src domain.CrawlProgress) {
	dst.Scanned += src.Scanned
	dst.NewCount += src.NewCount
	dst.UpdatedCount += src.UpdatedCount
	dst.SkippedCount += src.SkippedCount
	if src.OldestAt != nil && (dst.OldestAt == nil || src.OldestAt.Before(*dst.OldestAt)) {
		dst.OldestAt = src.OldestAt
	}
}

func (r *crawlRunner) runOne(ctx context.Context) error {
	job, err := r.jobs.Claim(ctx)
	if err != nil || job == nil {
		return err
	}
	// A page is bounded independently of the renewable database claim.
	pageCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	source, err := r.source(pageCtx, job.SourceID)
	if err != nil {
		return r.recordError(ctx, job, errors.New("source lookup failed"))
	}
	if ok, err := r.jobs.Renew(pageCtx, job); err != nil || !ok {
		return err
	}

	progress := domain.CrawlProgress{}
	offset := job.OffsetID
	parentComplete := job.ParentComplete
	if !parentComplete {
		page, err := r.fetch(pageCtx, source, job.OffsetID)
		if err != nil {
			return r.recordError(ctx, job, err)
		}
		result, err := r.consumePage(pageCtx, job, source, page, job.OffsetID)
		if errors.Is(err, errHistoryNotAdvancing) {
			_, failErr := r.jobs.Fail(ctx, job, "History pagination did not advance. Retry after checking source access.")
			return failErr
		}
		if err != nil {
			return r.recordError(ctx, job, err)
		}
		offset, parentComplete = result.offset, result.complete
		addCrawlProgress(&progress, result.progress)
	}

	linkedComplete := true
	if source.LinkedDiscussionPeerID != nil {
		linkedComplete = job.LinkedComplete
		if !linkedComplete {
			if r.fetchLinked == nil || source.LinkedDiscussionAccessHash == 0 {
				return r.recordError(ctx, job, ErrLinkedHistoryUnavailable)
			}
			page, err := r.fetchLinked(pageCtx, source, job.LinkedOffsetID)
			if err != nil {
				return r.recordError(ctx, job, err)
			}
			result, err := r.consumePage(pageCtx, job, source, page, job.LinkedOffsetID)
			if errors.Is(err, errHistoryNotAdvancing) {
				_, failErr := r.jobs.Fail(ctx, job, "Linked discussion history pagination did not advance. Retry after checking source access.")
				return failErr
			}
			if err != nil {
				return r.recordError(ctx, job, err)
			}
			job.LinkedOffsetID, linkedComplete = result.offset, result.complete
			addCrawlProgress(&progress, result.progress)
		}
	}

	job.ParentComplete, job.LinkedComplete = parentComplete, linkedComplete
	_, err = r.jobs.CommitPage(pageCtx, job, offset, progress, parentComplete && linkedComplete)
	return err
}

func (r *crawlRunner) recordError(ctx context.Context, job *domain.SourceCrawl, cause error) error {
	if ctx.Err() != nil {
		// Shutdown leaves the last complete page checkpoint intact. Another
		// gateway invocation can reclaim the expired lease.
		return ctx.Err()
	}
	if errors.Is(cause, ErrLinkedHistoryUnavailable) {
		_, err := r.jobs.Fail(ctx, job, "Linked discussion history is not available. Re-resolve the source with an account that can read both peers.")
		return err
	}
	if delay, ok := tgerr.AsFloodWait(cause); ok {
		_, err := r.jobs.Defer(ctx, job, max(delay, time.Second), "Telegram rate limit; collection will resume automatically.")
		return err
	}
	var rpc *tgerr.Error
	if errors.As(cause, &rpc) && rpc.Code >= 400 && rpc.Code < 500 {
		_, err := r.jobs.Fail(ctx, job, "Telegram cannot read this source. Check account access, then retry.")
		return err
	}
	if job.Attempts >= 4 {
		_, err := r.jobs.Fail(ctx, job, "Collection failed after repeated attempts. Check the service, then retry.")
		return err
	}
	delay := min(5*time.Second*time.Duration(1<<min(job.Attempts, 6)), 5*time.Minute)
	_, err := r.jobs.Defer(ctx, job, delay, "Collection interrupted; retry scheduled automatically.")
	return err
}

func sourceInputPeer(s *domain.TelegramSource) tg.InputPeerClass {
	if s.SourceType == domain.TelegramSourceTypeBasicGroup {
		return &tg.InputPeerChat{ChatID: -s.TelegramPeerID}
	}
	return &tg.InputPeerChannel{ChannelID: -s.TelegramPeerID - 1000000000000, AccessHash: s.TelegramAccessHash}
}

func linkedInputPeer(s *domain.TelegramSource) (tg.InputPeerClass, error) {
	if s.LinkedDiscussionPeerID == nil || *s.LinkedDiscussionPeerID == 0 || s.LinkedDiscussionAccessHash == 0 {
		return nil, ErrLinkedHistoryUnavailable
	}
	return &tg.InputPeerChannel{ChannelID: -*s.LinkedDiscussionPeerID - 1000000000000, AccessHash: s.LinkedDiscussionAccessHash}, nil
}

// crawlObservationID mirrors the processor's source_message_id identity. Only
// messages belonging to the configured parent or its linked discussion count;
// a history page cannot assert that an unrelated peer's message was observed.
func crawlObservationID(source *domain.TelegramSource, msg *tg.Message) string {
	peerID := extractPeerID(msg.PeerID)
	if peerID == 0 {
		return ""
	}
	if peerID != source.TelegramPeerID && (source.LinkedDiscussionPeerID == nil || *source.LinkedDiscussionPeerID != peerID) {
		return ""
	}
	return fmt.Sprintf("%d_%d", peerID, msg.ID)
}

// Both automatic recovery and explicit crawls share the account's history RPC
// gate, including FloodWait cooldowns, without blocking live update callbacks.
func (c *Collector) getHistory(ctx context.Context, req *tg.MessagesGetHistoryRequest) (tg.MessagesMessagesClass, error) {
	if c.historyFn != nil {
		return c.historyFn(ctx, req)
	}
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	if wait := time.Until(c.historyNotBefore); wait > 0 {
		return nil, tgerr.New(420, fmt.Sprintf("FLOOD_WAIT_%d", int(math.Ceil(wait.Seconds()))))
	}
	c.mu.Lock()
	client := c.tgClient
	c.mu.Unlock()
	if client == nil {
		if c.mockClient != nil {
			// Mock mode has no remote history. It never invents real Telegram
			// data or falls through to a second session.
			return &tg.MessagesMessages{}, nil
		}
		return nil, ErrResolverUnavailable
	}
	callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	response, err := client.API().MessagesGetHistory(callCtx, req)
	if wait, ok := tgerr.AsFloodWait(err); ok {
		c.historyNotBefore = time.Now().Add(wait)
	}
	return response, err
}

func (c *Collector) fetchCrawlPage(ctx context.Context, source *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
	return c.fetchCrawlPeer(ctx, sourceInputPeer(source), offset)
}

func (c *Collector) fetchLinkedCrawlPage(ctx context.Context, source *domain.TelegramSource, offset int) (crawlHistoryPage, error) {
	peer, err := linkedInputPeer(source)
	if err != nil {
		return crawlHistoryPage{}, err
	}
	return c.fetchCrawlPeer(ctx, peer, offset)
}

func (c *Collector) fetchCrawlPeer(ctx context.Context, peer tg.InputPeerClass, offset int) (crawlHistoryPage, error) {
	response, err := c.getHistory(ctx, &tg.MessagesGetHistoryRequest{Peer: peer, OffsetID: offset, Limit: 100})
	if err != nil {
		return crawlHistoryPage{}, err
	}
	data, ok := response.(interface {
		GetMessages() []tg.MessageClass
		GetUsers() []tg.UserClass
		GetChats() []tg.ChatClass
	})
	if !ok {
		return crawlHistoryPage{}, errors.New("unexpected history response")
	}
	entities := tg.Entities{Users: map[int64]*tg.User{}, Chats: map[int64]*tg.Chat{}, Channels: map[int64]*tg.Channel{}}
	for _, user := range data.GetUsers() {
		if v, ok := user.(*tg.User); ok {
			entities.Users[v.ID] = v
		}
	}
	for _, chat := range data.GetChats() {
		switch v := chat.(type) {
		case *tg.Chat:
			entities.Chats[v.ID] = v
		case *tg.Channel:
			entities.Channels[v.ID] = v
		}
	}
	return crawlHistoryPage{messages: data.GetMessages(), entities: entities}, nil
}

func (c *Collector) ingestCrawlMessage(ctx context.Context, source *domain.TelegramSource, entities tg.Entities, msg *tg.Message) (domain.IngestOutcome, error) {
	peerID := extractPeerID(msg.PeerID)
	isLinked := source.LinkedDiscussionPeerID != nil && *source.LinkedDiscussionPeerID == peerID
	if (peerID != source.TelegramPeerID && !isLinked) || (msg.Out && !allowOutgoingSourceMessage(c.cfg.Environment, msg.PeerID)) {
		return domain.IngestUnchanged, nil
	}
	if err := c.cacheEntities(ctx, entities); err != nil {
		return "", err
	}
	outcome, _, err := c.ingestSourceMessage(ctx, source, entities, msg, peerID, msg.EditDate != 0)
	return outcome, err
}
