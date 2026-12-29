package telegram

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/nlp"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

var floodWaitRegex = regexp.MustCompile(`FLOOD_WAIT_(\d+)`)

type Collector struct {
	historyMu        sync.Mutex
	historyNotBefore time.Time

	marketDB *postgres.DB

	cfg                *config.Config
	sessionStorage     *EncryptedSessionStorage
	watchSourceRepo    *postgres.WatchSourceRepo
	telegramSourceRepo *postgres.TelegramSourceRepo
	messagesRepo       *mongodb.MessagesRepo
	updatesRepo        *mongodb.UpdatesRepo
	producer           *queue.Producer
	mockClient         *MockClient
	tgClient           *telegram.Client
	resolver           *Resolver
	authorized         bool
	accountID          int64
	replyHandler       func(context.Context, int64, *tg.Message) error
	historyFn          func(context.Context, *tg.MessagesGetHistoryRequest) (tg.MessagesMessagesClass, error)
	historyMessages    func(context.Context, tg.Entities, *tg.Message, bool) error
	historyScan        historyScanStore
	running            bool
	mu                 sync.Mutex
}

// historyScanStore is the persisted boundary used by automatic history sync.
// Explicit crawls have their own durable job cursor.
type historyScanStore interface {
	LoadHistoryScan(context.Context, uuid.UUID) (postgres.HistoryScan, error)
	SaveHistoryScan(context.Context, uuid.UUID, postgres.HistoryScan, int, int64, bool) error
}

func NewCollector(
	cfg *config.Config,
	watchSourceRepo *postgres.WatchSourceRepo,
	telegramSourceRepo *postgres.TelegramSourceRepo,
	messagesRepo *mongodb.MessagesRepo,
	updatesRepo *mongodb.UpdatesRepo,
	producer *queue.Producer,
) (*Collector, error) {
	sessionStorage, err := NewEncryptedSessionStorage(
		cfg.TelegramSessionDir,
		"perso_session.dat",
		cfg.TelegramSessionStorageKey,
	)
	if err != nil {
		return nil, fmt.Errorf("init session storage: %w", err)
	}

	c := &Collector{
		cfg:                cfg,
		sessionStorage:     sessionStorage,
		watchSourceRepo:    watchSourceRepo,
		telegramSourceRepo: telegramSourceRepo,
		messagesRepo:       messagesRepo,
		updatesRepo:        updatesRepo,
		producer:           producer,
	}

	if cfg.TelegramMockMode {
		slog.Info("initializing explicitly configured mock telegram client")
		c.mockClient = NewMockClient()
		c.mockClient.SetMessageHandler(c.processIncomingMessage)
		c.accountID = cfg.TelegramAccountID
		c.resolver = NewResolver(nil, true)
	} else {
		c.resolver = NewResolver(nil, false)
	}

	return c, nil
}

// Start runs the collector until ctx is canceled
func (c *Collector) Start(ctx context.Context) error {
	if c.mockClient == nil && c.cfg.TelegramAppID <= 0 {
		return fmt.Errorf("real Telegram ingestion requires credentials; mock mode must be explicit")
	}
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return fmt.Errorf("collector is already running")
	}
	c.running = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.running = false
		c.mu.Unlock()
		_ = c.sessionStorage.UnlockSession()
	}()

	// Lock session to prevent multiple collectors running on same session file
	if err := c.sessionStorage.LockSession(); err != nil {
		return fmt.Errorf("acquire session lock: %w", err)
	}

	if c.mockClient != nil {
		return c.runMockLoop(ctx)
	}

	go c.reconcileDispatch(ctx)
	return c.runMTProtoLoop(ctx)
}

func (c *Collector) runMockLoop(ctx context.Context) error {
	go c.reconcileDispatch(ctx)
	go c.runOutbox(ctx)
	slog.Info("starting telegram mock collector loop")
	_ = c.mockClient.Start(ctx)
	go c.runHistoryCrawls(ctx)

	// Emit synthetic initial demo marketplace message for verification
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
			demoMsg := &domain.TelegramMessage{
				TelegramChatID:    -1001234567890,
				TelegramMessageID: 101,
				ChatTitle:         "بازار موبایل و لپتاپ پایتخت",
				ChatType:          "channel",
				SenderID:          987654321,
				SenderUsername:    "tehran_apple_store",
				SenderDisplayName: "فروشگاه اپل استور علاءالدین",
				MessageText:       "فروش فوری آیفون ۱۵ پرو ۲۵۶ گیگ رنگ نچرال تیتانیوم بسیار تمیز، قیمت ۹۸ میلیون تومان. علاءالدین طبقه ۲",
				MessageDate:       time.Now(),
				ReceivedAt:        time.Now(),
			}
			if c.cfg.TelegramMockHealthcare {
				demoMsg.ChatTitle = "بازار آزمایشی سلامت"
				demoMsg.SenderUsername = "perso_synthetic_supplier"
				demoMsg.SenderDisplayName = "فروشنده آزمایشی"
				demoMsg.MessageText = "فروش سرم نرمال سالین 500ml تعداد ۱۲ عدد، ۲۵۰۰۰ تومان، تهران پاستور"
			}
			slog.Info("injecting mock demo marketplace message...")
			if err := c.mockClient.InjectMessage(ctx, demoMsg); err != nil {
				slog.Error("failed to inject demo message", "error", err)
			}
		}
	}()

	<-ctx.Done()
	_ = c.mockClient.Stop()
	return nil
}

func (c *Collector) runMTProtoLoop(ctx context.Context) error {
	slog.Info("starting gotd MTProto telegram collector...")

	dispatcher := tg.NewUpdateDispatcher()

	dispatcher.OnAnyNewMessage(func(msgCtx context.Context, e tg.Entities, msg tg.MessageClass) error {
		return c.handleTelegramMessageClass(msgCtx, e, msg, false)
	})

	dispatcher.OnAnyEditMessage(func(msgCtx context.Context, e tg.Entities, msg tg.MessageClass) error {
		return c.handleTelegramMessageClass(msgCtx, e, msg, true)
	})

	dispatcher.OnDeleteChannelMessages(func(ctx context.Context, e tg.Entities, u *tg.UpdateDeleteChannelMessages) error {
		return c.deleteMessages(ctx, -1000000000000-u.ChannelID, u.Messages)
	})
	// The manager verifies pts/seq ordering and fetches missing updates after a
	// reconnect. Its state is persisted so a restart resumes at the last applied
	// update instead of silently beginning at the newest one.
	var updateManager *updates.Manager
	var updateHandler telegram.UpdateHandler = dispatcher
	if c.marketDB != nil {
		state := postgres.NewUpdateStateRepo(c.marketDB)
		updateManager = updates.New(updates.Config{
			Handler:          dispatcher,
			Storage:          state,
			AccessHasher:     state,
			StopOnApplyError: true,
			OnChannelGap: func(gap updates.ChannelGap) {
				c.suspendSourceForGap(gap.ChannelID)
			},
			OnChannelTooLong: c.suspendSourceForGap,
			OnTooLong:        c.suspendAllSourcesForGap,
			OnLoadUserStateFailed: func() {
				slog.Warn("telegram update state missing; fencing sends until reconciliation")
				c.suspendAllSourcesForGap()
			},
		})
		updateHandler = updateManager
	} else {
		slog.Warn("telegram update manager has no durable storage; gaps will not survive a restart")
	}
	resolver, err := telegramProxyResolver(c.cfg.TelegramProxyURL)
	if err != nil {
		return err
	}
	opts := telegram.Options{
		Resolver:       resolver,
		SessionStorage: c.sessionStorage,
		UpdateHandler:  updateHandler,
	}

	client := telegram.NewClient(c.cfg.TelegramAppID, c.cfg.TelegramAppHash, opts)
	c.mu.Lock()
	c.tgClient = client
	c.resolver = NewResolver(client, false)
	c.mu.Unlock()

	return client.Run(ctx, func(runCtx context.Context) error {
		// Check authorization status
		status, err := client.Auth().Status(runCtx)
		if err != nil {
			return fmt.Errorf("check telegram auth status: %w", err)
		}

		if !status.Authorized {
			slog.Warn("telegram client is not authorized. MTProto session required via CLI auth.")
			// In production, user authorizes via separate login tool or CLI
			<-runCtx.Done()
			return runCtx.Err()
		}

		c.mu.Lock()
		c.authorized = true
		c.mu.Unlock()
		defer func() { c.mu.Lock(); c.authorized = false; c.mu.Unlock() }()
		self, selfErr := client.Self(runCtx)
		if selfErr != nil || self == nil || self.ID <= 0 {
			return fmt.Errorf("resolve authenticated telegram account identity: %w", selfErr)
		}
		c.mu.Lock()
		c.accountID = self.ID
		c.mu.Unlock()
		go c.syncSources(runCtx)
		go c.runHistoryCrawls(runCtx)
		go c.runOutbox(runCtx)
		slog.Info("telegram client authorized successfully and listening for updates")
		if updateManager != nil {
			managerErr := make(chan error, 1)
			go func() {
				managerErr <- updateManager.Run(runCtx, client.API(), self.ID, updates.AuthOptions{})
			}()
			select {
			case <-runCtx.Done():
				return runCtx.Err()
			case err := <-managerErr:
				if err != nil && runCtx.Err() == nil {
					// Fail closed: a handler/storage failure means the persisted
					// position did not advance. The supervisor restarts from it.
					return fmt.Errorf("telegram update manager stopped: %w", err)
				}
				return runCtx.Err()
			}
		}
		<-runCtx.Done()
		return runCtx.Err()
	})
}

// suspendSourceForGap fences outbound sends from stale listing terms and queues
// a bounded history crawl. It is called from the update manager callback, which
// has no request context of its own.
func (c *Collector) suspendSourceForGap(channelID int64) {
	if c.telegramSourceRepo == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := c.telegramSourceRepo.MarkUpdateGap(ctx, channelID); err != nil {
		slog.Error("mark telegram update gap", "channel_id", channelID, "error", err)
	}
}

func (c *Collector) suspendAllSourcesForGap() {
	if c.telegramSourceRepo == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.telegramSourceRepo.MarkAccountGap(ctx); err != nil {
		slog.Error("mark telegram account update gap", "error", err)
	}
}

func (c *Collector) handleTelegramMessageClass(ctx context.Context, e tg.Entities, msgClass tg.MessageClass, isEdit bool) error {
	msg, ok := msgClass.(*tg.Message)
	if !ok {
		return nil
	}
	if msg.Out && !allowOutgoingSourceMessage(c.cfg.Environment, msg.PeerID) {
		// Development permits self-authored source fixtures, but never routes
		// outgoing private messages back into the seller reply handler.
		return nil
	}

	if err := c.cacheEntities(ctx, e); err != nil {
		return err
	}
	if _, private := msg.PeerID.(*tg.PeerUser); private {
		if c.replyHandler != nil {
			return c.replyHandler(ctx, c.AccountID(), msg)
		}
		return nil
	}
	peerID := extractPeerID(msg.PeerID)
	if peerID == 0 {
		return nil
	}

	// 1. Check normalized telegram_sources registry
	var matchedSource *domain.TelegramSource
	if c.telegramSourceRepo != nil {
		configured, active, err := c.telegramSourceRepo.PeerMonitoringStatus(ctx, peerID)
		if err != nil {
			return fmt.Errorf("check normalized source: %w", err)
		}
		if configured && !active {
			return nil
		}
		activeSources, err := c.telegramSourceRepo.ListActiveSources(ctx)
		if err != nil {
			return fmt.Errorf("list active sources: %w", err)
		}
		{
			for _, s := range activeSources {
				if s.TelegramPeerID == peerID {
					matchedSource = s
					break
				}
				if s.LinkedDiscussionPeerID != nil && *s.LinkedDiscussionPeerID == peerID {
					matchedSource = s
				}
			}
		}
	}

	// 2. Fallback check to legacy watch sources
	if matchedSource == nil && c.watchSourceRepo != nil {
		monitored, err := c.watchSourceRepo.IsChatMonitored(ctx, peerID)
		if err != nil {
			return fmt.Errorf("check legacy watch source: %w", err)
		}
		if !monitored && c.mockClient == nil {
			return nil
		}
	}

	_, isDiscussion, err := c.ingestSourceMessage(ctx, matchedSource, e, msg, peerID, isEdit)
	if err != nil {
		return err
	}
	if matchedSource != nil && c.telegramSourceRepo != nil && !isDiscussion {
		return c.telegramSourceRepo.UpdateSyncCheckpoint(ctx, matchedSource.ID, int64(msg.ID), time.Now().UTC())
	}

	return nil
}

// Both live updates and dated history cross this boundary, so linked discussion
// provenance cannot be skipped by one ingestion path.
func (c *Collector) ingestSourceMessage(ctx context.Context, source *domain.TelegramSource, e tg.Entities, msg *tg.Message, peerID int64, isEdit bool) (domain.IngestOutcome, bool, error) {
	isDiscussion := false
	sourceType := domain.TelegramSourceTypeSupergroup
	if source != nil {
		sourceType = source.SourceType
		if source.LinkedDiscussionPeerID != nil && *source.LinkedDiscussionPeerID == peerID {
			isDiscussion = true
		}
	}

	adapter := GetIngestionAdapter(sourceType, isDiscussion)
	telegramMsg, err := adapter.AdaptMessage(ctx, e, msg, source)
	if err != nil {
		return "", isDiscussion, fmt.Errorf("adapt telegram message: %w", err)
	}

	if isDiscussion && c.marketDB != nil {
		if telegramMsg.LinkedPostID != nil {
			if _, err = c.marketDB.Pool.Exec(ctx, `INSERT INTO discussion_post_links VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, peerID, msg.ID, source.TelegramPeerID, *telegramMsg.LinkedPostID); err != nil {
				return "", isDiscussion, err
			}
		} else if header, ok := msg.ReplyTo.(*tg.MessageReplyHeader); ok {
			root := header.ReplyToTopID
			if root == 0 {
				root = header.ReplyToMsgID
			}
			var original int64
			lookupErr := c.marketDB.Pool.QueryRow(ctx, `SELECT channel_message_id FROM discussion_post_links WHERE discussion_peer_id=$1 AND discussion_message_id=$2 AND channel_peer_id=$3`, peerID, root, source.TelegramPeerID).Scan(&original)
			if lookupErr == nil {
				telegramMsg.LinkedPostID = &original
			} else if !errors.Is(lookupErr, pgx.ErrNoRows) {
				// A transient lookup failure must stop the page. Returning nil here
				// would acknowledge the cursor without a durable provenance outcome.
				return "", isDiscussion, fmt.Errorf("lookup linked discussion post: %w", lookupErr)
			}
		}
	}
	if isEdit && msg.EditDate != 0 {
		t := time.Unix(int64(msg.EditDate), 0)
		telegramMsg.EditedDate = &t
	}

	outcome, err := c.processIncomingMessageWithOutcome(ctx, telegramMsg)
	return outcome, isDiscussion, err
}

func allowOutgoingSourceMessage(environment string, peer tg.PeerClass) bool {
	if environment != "development" {
		return false
	}
	switch peer.(type) {
	case *tg.PeerChat, *tg.PeerChannel:
		return true
	default:
		return false
	}
}

func (c *Collector) processIncomingMessage(ctx context.Context, msg *domain.TelegramMessage) error {
	_, err := c.processIncomingMessageWithOutcome(ctx, msg)
	return err
}

func (c *Collector) processIncomingMessageWithOutcome(ctx context.Context, msg *domain.TelegramMessage) (domain.IngestOutcome, error) {

	// The normalized registry takes precedence, including pauses. Fall back only
	// for peers which have no normalized source configuration.
	var configured, monitored bool
	var err error
	if c.telegramSourceRepo != nil {
		configured, monitored, err = c.telegramSourceRepo.PeerMonitoringStatus(ctx, msg.TelegramChatID)
		if err != nil {
			return "", fmt.Errorf("check normalized source: %w", err)
		}
	}
	if !configured && c.watchSourceRepo != nil {
		monitored, err = c.watchSourceRepo.IsChatMonitored(ctx, msg.TelegramChatID)
		if err != nil {
			return "", fmt.Errorf("check legacy source: %w", err)
		}
	}
	if !monitored && (configured || c.mockClient == nil) {
		return domain.IngestUnchanged, nil
	}

	// Bind raw provenance to the exact registered peer. Parent channel grants
	// must never leak linked-discussion text. Derive identity server-side even for
	// mock/legacy payloads, rather than trusting the supplied source_id.
	msg.SourceID = ""
	if c.telegramSourceRepo != nil {
		sourceID, err := c.telegramSourceRepo.SourceForPeer(ctx, msg.TelegramChatID)
		if err != nil {
			return "", err
		}
		if sourceID != nil {
			msg.SourceID = sourceID.String()
		}
	}
	// 2. Pre-normalize text for search indexing
	msg.NormalizedText = nlp.Normalize(msg.MessageText)

	// 3. Upsert into MongoDB raw messages collection (idempotent, original text preserved)
	outcome, err := c.messagesRepo.UpsertMessageWithOutcome(ctx, msg)
	if err != nil {
		slog.Error("failed to upsert raw telegram message into mongodb", "error", err)
		return "", err
	}
	if outcome == domain.IngestInserted || outcome == domain.IngestUpdated {
		streamID, err := c.producer.PublishMessage(ctx, msg)
		if err != nil {
			return "", err
		}
		if err = c.messagesRepo.MarkDispatchedWithStream(ctx, msg, streamID); err != nil {
			return "", err
		}
	}
	return outcome, nil

}

func extractPeerID(peer tg.PeerClass) int64 {
	switch p := peer.(type) {
	case *tg.PeerChannel:
		return -1000000000000 - p.ChannelID
	case *tg.PeerChat:
		return -p.ChatID
	case *tg.PeerUser:
		return p.UserID
	default:
		return 0
	}
}

func extractPeerType(peer tg.PeerClass) string {
	switch peer.(type) {
	case *tg.PeerChannel:
		return "channel"
	case *tg.PeerChat:
		return "group"
	case *tg.PeerUser:
		return "user"
	default:
		return "unknown"
	}
}

// HandleFloodWait checks if an error is a Telegram flood wait error and waits if applicable
func HandleFloodWait(ctx context.Context, err error) (bool, error) {
	if err == nil {
		return false, nil
	}
	if wait, ok := tgerr.AsFloodWait(err); ok {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return true, ctx.Err()
		case <-timer.C:
			return true, nil
		}
	}
	m := floodWaitRegex.FindStringSubmatch(err.Error())
	if len(m) > 1 {
		seconds, _ := strconv.Atoi(m[1])
		slog.Warn("telegram flood wait encountered", "wait_seconds", seconds)
		select {
		case <-ctx.Done():
			return true, ctx.Err()
		case <-time.After(time.Duration(seconds) * time.Second):
			return true, nil
		}
	}
	return false, nil
}

func (c *Collector) MockClient() *MockClient {
	return c.mockClient
}

func (c *Collector) Resolver() *Resolver {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.resolver
}

func (c *Collector) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.authorized || c.mockClient != nil
}
func (c *Collector) SetReplyHandler(h func(context.Context, int64, *tg.Message) error) {
	c.replyHandler = h
}

// AccountID returns the authenticated Telegram user ID. It is zero until the
// gateway has proven the session identity.
func (c *Collector) AccountID() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.accountID
}
func (c *Collector) reconcileDispatch(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			msgs, err := c.messagesRepo.GetUndispatched(ctx)
			if err != nil {
				slog.Error("dispatch reconciliation", "error", err)
				continue
			}
			for i := range msgs {
				streamID, err := c.producer.PublishMessage(ctx, &msgs[i])
				if err != nil {
					break
				}
				if err = c.messagesRepo.MarkDispatchedWithStream(ctx, &msgs[i], streamID); err != nil {
					slog.Error("dispatch marker", "error", err)
				}
			}
		}
	}
}

func (c *Collector) deleteMessages(ctx context.Context, peer int64, ids []int) error {
	for _, id := range ids {
		msg, err := c.messagesRepo.GetByChatAndMessageID(ctx, peer, int64(id))
		if err != nil {
			return err
		}
		if msg == nil {
			// The body is no longer available, so this deletion cannot prove which
			// listing items it retired. Fence the source and let reconciliation
			// resolve current terms instead of leaving stale effects live.
			if c.telegramSourceRepo != nil {
				if err = c.telegramSourceRepo.MarkPeerGap(ctx, peer); err != nil {
					return err
				}
			}
			continue
		}
		now := time.Now().UTC()
		msg.Deleted = true
		msg.EditedDate = &now
		if err = c.processIncomingMessage(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}
