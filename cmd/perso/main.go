package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/analytics"
	"github.com/perso/perso-mind/internal/api"
	"github.com/perso/perso-mind/internal/api/handlers"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/identity"
	"github.com/perso/perso-mind/internal/llm"
	"github.com/perso/perso-mind/internal/maintenance"
	"github.com/perso/perso-mind/internal/matching"
	"github.com/perso/perso-mind/internal/proxybridge"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
	"github.com/perso/perso-mind/internal/worker"
	"golang.org/x/sync/errgroup"
)

type parsedCommand struct {
	name        string
	confirmDays int
}

var noArgumentCommands = map[string]bool{
	"telegram-proxy-relay": true,
	"migrate":              true,
	"mongo-prepare":        true,
	"queue-prepare":        true,
	"maintenance":          true,
	"maintenance-loop":     true,
	"login":                true,
	"login-qr":             true,
	"bootstrap-admin":      true,
	"api":                  true,
	"worker":               true,
	"collector":            true,
	"gateway":              true,
	"all":                  true,
	"reconcile":            true,
	"replay-dead":          true,
	"retention-preview":    true,
}

// parseCommand validates command names and argument shape before configuration
// loading or any database/service connection. This prevents an invalid command
// from causing unrelated initialization side effects or work.
func parseCommand(args []string) (parsedCommand, error) {
	command := parsedCommand{name: "all", confirmDays: -1}
	if len(args) == 0 {
		return command, nil
	}
	command.name = args[0]
	rest := args[1:]
	if command.name == "retention-apply" {
		flags := flag.NewFlagSet("retention-apply", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		flags.IntVar(&command.confirmDays, "confirm-days", -1, "configured RETENTION_DAYS value being applied")
		if err := flags.Parse(rest); err != nil {
			return command, fmt.Errorf("invalid retention-apply arguments: %w", err)
		}
		if flags.NArg() != 0 {
			return command, fmt.Errorf("unexpected retention-apply arguments")
		}
		if command.confirmDays < 0 {
			return command, fmt.Errorf("retention-apply requires --confirm-days=<configured RETENTION_DAYS> after reviewing retention-preview")
		}
		return command, nil
	}
	if !noArgumentCommands[command.name] {
		return command, fmt.Errorf("unknown command %q", command.name)
	}
	if len(rest) != 0 {
		return command, fmt.Errorf("command %s takes no arguments", command.name)
	}
	return command, nil
}

func main() {
	command, err := parseCommand(os.Args[1:])
	if err != nil {
		slog.Error("invalid command", "error", err)
		os.Exit(1)
	}
	cmd := command.name

	if cmd == "telegram-proxy-relay" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		socket := os.Getenv("TELEGRAM_PROXY_SOCKET")
		if socket == "" {
			socket = "/data/proxy/socks.sock"
		}
		target := os.Getenv("TELEGRAM_PROXY_TARGET")
		if target == "" {
			target = "127.0.0.1:10808"
		}
		if err := proxybridge.Run(ctx, socket, target); err != nil {
			slog.Error("Telegram proxy relay failed", "error", err)
			os.Exit(1)
		}
		return
	}

	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}

	setupLogger(cfg.LogLevel)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	switch cmd {
	case "migrate":
		if err := runMigrateCommand(ctx, cfg); err != nil {
			slog.Error("fatal postgres migration error", "error", err)
			os.Exit(1)
		}
		return
	case "mongo-prepare":
		if err := runMongoPrepareCommand(ctx, cfg); err != nil {
			slog.Error("fatal mongodb preparation error", "error", err)
			os.Exit(1)
		}
		return
	case "queue-prepare":
		if err := runQueuePrepareCommand(ctx, cfg); err != nil {
			slog.Error("fatal redis queue preparation error", "error", err)
			os.Exit(1)
		}
		return
	case "retention-preview", "retention-apply":
		if err := runRetentionCommand(ctx, cfg, cmd, command.confirmDays); err != nil {
			slog.Error("retention command failed", "error", err)
			os.Exit(1)
		}
		return
	case "maintenance", "maintenance-loop":
		if err := runMaintenanceCommand(ctx, cfg, cmd); err != nil {
			slog.Error("maintenance command failed", "error", err)
			os.Exit(1)
		}
		return
	case "login":
		if err := telegram.Login(ctx, cfg); err != nil {
			slog.Error("Telegram login failed", "error", err)
			os.Exit(1)
		}
		return
	case "login-qr":
		if err := telegram.LoginQR(ctx, cfg); err != nil {
			slog.Error("Telegram QR login failed", "error", err)
			os.Exit(1)
		}
		return
	}
	slog.Info("starting Perso Marketplace Platform", "command", cmd, "env", cfg.Environment)

	// Normal runtime processes only verify PostgreSQL compatibility; schema
	// changes belong exclusively to the explicit migrate command/job.
	pgDB, err := postgres.Connect(ctx, cfg.PostgresDSN())
	if err != nil {
		slog.Error("fatal postgres connection error", "error", err)
		os.Exit(1)
	}
	defer pgDB.Close()
	if err := pgDB.VerifyCompatibility(ctx); err != nil {
		slog.Error("fatal postgres schema compatibility error", "error", err)
		os.Exit(1)
	}

	identityService := identity.New(pgDB.Pool, cfg.AuthCookieSecure)
	if cmd == "api" || cmd == "all" || cmd == "bootstrap-admin" {
		if err := identityService.Bootstrap(ctx, *cfg.OwnerID(), cfg.BootstrapUsername, cfg.BootstrapPassword); err != nil {
			slog.Error("account bootstrap failed", "error", err)
			os.Exit(1)
		}
		if cmd == "bootstrap-admin" {
			return
		}
	}

	// Normal runtime startup verifies prepared MongoDB collections/indexes/TTL
	// state without creating or repairing anything, then enables the local
	// writer retention window.
	mongoDB, err := mongodb.ConnectPrepared(ctx, cfg.MongoURI, cfg.MongoDB, cfg.RetentionDays)
	if err != nil {
		slog.Error("fatal mongodb preparation/compatibility error", "error", err)
		os.Exit(1)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mongoDB.Close(closeCtx)
	}()

	redisClient, err := queue.Connect(ctx, cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		slog.Error("fatal redis connection error", "error", err)
		os.Exit(1)
	}
	defer redisClient.Close()

	// Worker startup verifies the explicitly prepared consumer group without
	// creating it. API, gateway, collector, and maintenance neither create nor
	// require the worker consumer group.
	if cmd == "worker" || cmd == "all" {
		if err := redisClient.VerifyConsumerGroup(ctx, cfg.RedisStreamKey, cfg.RedisConsumerGroup); err != nil {
			slog.Error("fatal worker queue initialization error", "error", err)
			os.Exit(1)
		}
	}

	// Repositories

	productRepo := postgres.NewProductRepo(pgDB)
	interestRepo := postgres.NewInterestRepo(pgDB)
	watchSourceRepo := postgres.NewWatchSourceRepo(pgDB)
	telegramSourceRepo := postgres.NewTelegramSourceRepo(pgDB)
	sellerProfileRepo := postgres.NewSellerProfileRepo(pgDB)
	matchResultRepo := postgres.NewMatchResultRepo(pgDB)
	offerRepo := postgres.NewOfferRepo(pgDB)
	analyticsRepo := postgres.NewAnalyticsRepo(pgDB)
	convRepo := postgres.NewConversationRepo(pgDB)
	auditRepo := postgres.NewAuditRepo(pgDB)

	messagesRepo := mongodb.NewMessagesRepo(mongoDB)
	updatesRepo := mongodb.NewUpdatesRepo(mongoDB)
	extractionRepo := mongodb.NewExtractionRepo(mongoDB)
	llmExtractionsRepo := mongodb.NewLLMExtractionsRepo(mongoDB)
	mongoConvRepo := mongodb.NewConversationRepo(mongoDB)
	jobsRepo := mongodb.NewJobsRepo(mongoDB)

	// Retain the configured operator identity for administrative intake only.
	// Unknown legacy listing/conversation ownership is never adopted at startup.
	owner := cfg.OwnerID()
	if _, err := pgDB.Pool.Exec(ctx, `INSERT INTO users(id,username,role) VALUES($1,$2,'buyer') ON CONFLICT(id) DO NOTHING`, *owner, "operator_"+owner.String()); err != nil {
		slog.Error("operator initialization", "error", err)
		os.Exit(1)
	}

	// Queue Producer
	producer := queue.NewProducer(redisClient, cfg.RedisStreamKey)

	// Operator reconciliation commands: one bounded pass over aged raw
	// revisions, or an explicitly audited replay of exhausted dead letters.
	if cmd == "reconcile" || cmd == "replay-dead" {
		reconciler := worker.NewReconciler(pgDB, messagesRepo, producer, redisClient, cfg.RedisStreamKey, cfg.RedisConsumerGroup)
		if cmd == "reconcile" {
			report, err := reconciler.Reconcile(ctx, time.Now().UTC().Add(-2*time.Minute), 100)
			if err != nil {
				slog.Error("raw revision reconcile failed", "error", err)
				os.Exit(1)
			}
			slog.Info("raw revision reconcile complete", "scanned", report.Scanned,
				"converged", report.Converged, "republished", report.Republished,
				"deferred", report.Deferred, "review", report.Review,
				"exhausted", report.Exhausted, "failed", report.Failed)
		} else {
			report, err := reconciler.ReplayDeadLetters(ctx, 100)
			if err != nil {
				slog.Error("raw dead-letter replay failed", "error", err)
				os.Exit(1)
			}
			slog.Info("raw dead-letter replay complete", "read", report.Read,
				"replayed", report.Replayed, "missing", report.Missing, "failed", report.Failed)
		}
		return
	}

	// Matching and Analytics engines
	matcher := matching.NewMatcher(productRepo)
	analyticsEngine := analytics.NewEngine(offerRepo, productRepo, analyticsRepo)

	// LLM Provider
	var llmProvider llm.Provider
	if cfg.LLMEnabled {
		switch cfg.LLMProvider {
		case "gemini":
			slog.Info("initializing gemini llm provider", "model", cfg.GeminiModel)
			llmProvider = llm.NewGeminiProvider(cfg.GeminiAPIKey, cfg.GeminiModel, cfg.LLMTimeoutSecs, cfg.LLMMaxRetries, llm.NetworkOptions{DNSServer: cfg.LLMDNSServer, ForceIPv4: cfg.LLMForceIPv4})
		case "openai_compatible":
			slog.Info("initializing openai-compatible llm provider", "base_url", cfg.LLMBaseURL, "model", cfg.LLMModel)
			llmProvider = llm.NewOpenAICompatibleProvider(cfg.LLMBaseURL, cfg.LLMModel, cfg.LLMAPIKey, cfg.LLMTimeoutSecs, cfg.LLMMaxRetries, llm.NetworkOptions{DNSServer: cfg.LLMDNSServer, ForceIPv4: cfg.LLMForceIPv4})
		}
	} else {
		slog.Info("using mock llm provider (llm disabled by default for privacy compliance)")
		llmProvider = llm.NewMockProvider()
	}

	gateway := telegram.NewGatewayClient(cfg.GatewayURL, cfg.GatewayToken)

	// Conversation Manager
	convManager := conversation.NewManager(cfg, convRepo, mongoConvRepo, auditRepo, nil, llmProvider)
	convManager.SetSellerRepo(sellerProfileRepo)

	// Worker Processor
	processor := worker.NewMessageProcessor(
		cfg, messagesRepo, extractionRepo, llmExtractionsRepo, jobsRepo, matcher,
		offerRepo, productRepo, interestRepo, sellerProfileRepo, matchResultRepo,
		convManager, analyticsEngine, llmProvider,
	)

	processor.SetSourceRepo(telegramSourceRepo)
	processor.SetSourcePermissionRepo(postgres.NewSourcePermissionRepo(pgDB))
	// Only the gateway constructs or locks an MTProto session.
	var collector *telegram.Collector
	if cmd == "collector" || cmd == "gateway" || cmd == "all" {
		collector, err = telegram.NewCollector(cfg, watchSourceRepo, telegramSourceRepo, messagesRepo, updatesRepo, producer)
		if err != nil {
			slog.Error("gateway initialization", "error", err)
			os.Exit(1)
		}
		inboundRouter := conversation.NewInboundRouter(convRepo, convManager, sellerProfileRepo, postgres.NewInboundQuarantineRepo(pgDB))
		collector.SetReplyHandler(inboundRouter.HandlePrivateMessage)
		collector.SetMarketplaceRepo(pgDB)
	}
	group, runCtx := errgroup.WithContext(ctx)
	if cmd == "collector" || cmd == "gateway" || cmd == "all" {
		group.Go(func() error { return collector.RunGateway(runCtx) })
	}
	if cmd == "worker" || cmd == "all" {
		group.Go(func() error {
			return runWorker(runCtx, cfg, redisClient, processor, pgDB, messagesRepo, producer)
		})
	}
	if cmd == "api" || cmd == "all" {
		group.Go(func() error {
			return runAPIServer(runCtx, cfg, pgDB, mongoDB, redisClient, interestRepo, productRepo, watchSourceRepo, telegramSourceRepo, matchResultRepo, gateway, offerRepo, convRepo, mongoConvRepo, convManager, analyticsRepo, messagesRepo, analyticsEngine)
		})
	}
	if err = group.Wait(); err != nil && ctx.Err() == nil {
		slog.Error("service failed", "error", err)
		os.Exit(1)
	}
}

func runMigrateCommand(ctx context.Context, cfg *config.Config) error {
	pgDB, err := postgres.Connect(ctx, cfg.PostgresDSN())
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pgDB.Close()
	if err := pgDB.Migrate(ctx); err != nil {
		return err
	}
	slog.Info("migration completed successfully. Exiting.")
	return nil
}

func runMongoPrepareCommand(ctx context.Context, cfg *config.Config) error {
	mongoDB, err := mongodb.Connect(ctx, cfg.MongoMaintenanceURI(), cfg.MongoDB)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mongoDB.Close(closeCtx)
	}()
	days := cfg.RetentionDays
	if days < 0 {
		days = 0
	}
	if err := mongoDB.Prepare(ctx, days); err != nil {
		return err
	}
	slog.Info("mongodb preparation completed successfully", "retention_days", days)
	return nil
}

func runQueuePrepareCommand(ctx context.Context, cfg *config.Config) error {
	redisClient, err := queue.Connect(ctx, cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		return err
	}
	defer redisClient.Close()
	if err := redisClient.EnsureConsumerGroup(ctx, cfg.RedisStreamKey, cfg.RedisConsumerGroup); err != nil {
		return err
	}
	slog.Info("redis queue preparation completed successfully", "stream", cfg.RedisStreamKey, "group", cfg.RedisConsumerGroup)
	return nil
}

func runMaintenanceCommand(ctx context.Context, cfg *config.Config, cmd string) error {
	// Keep logs off stdout when single-pass JSON output is emitted.
	setupStderrLogger(cfg.LogLevel)
	pgDB, err := postgres.Connect(ctx, cfg.PostgresDSN())
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pgDB.Close()
	if err := pgDB.VerifyCompatibility(ctx); err != nil {
		return fmt.Errorf("postgres schema compatibility: %w", err)
	}
	mongoDB, err := mongodb.ConnectForMaintenance(ctx, cfg.MongoMaintenanceURI(), cfg.MongoDB)
	if err != nil {
		return fmt.Errorf("connect mongodb: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mongoDB.Close(closeCtx)
	}()
	runner := &maintenance.Runner{
		Postgres:      pgDB,
		Mongo:         mongoDB,
		RetentionDays: cfg.RetentionDays,
		TaskTimeout:   cfg.MaintenanceTaskTimeout,
	}
	if cmd == "maintenance" {
		report, runErr := runner.RunOnce(ctx)
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		if encodeErr := encoder.Encode(report); encodeErr != nil {
			if runErr != nil {
				return fmt.Errorf("%w (and encode report: %v)", runErr, encodeErr)
			}
			return encodeErr
		}
		return runErr
	}
	return runner.RunLoop(ctx, cfg.MaintenanceInterval, nil)
}

func runAPIServer(
	ctx context.Context,
	cfg *config.Config,
	pgDB *postgres.DB,
	mongoDB *mongodb.DB,
	redisClient *queue.Client,
	interestRepo *postgres.InterestRepo,
	productRepo *postgres.ProductRepo,
	watchSourceRepo *postgres.WatchSourceRepo,
	telegramSourceRepo *postgres.TelegramSourceRepo,
	matchResultRepo *postgres.MatchResultRepo,
	resolver telegram.SourceResolver,
	offerRepo *postgres.OfferRepo,
	convRepo *postgres.ConversationRepo,
	mongoConvRepo *mongodb.ConversationRepo,
	convManager *conversation.Manager,
	analyticsRepo *postgres.AnalyticsRepo,
	messagesRepo *mongodb.MessagesRepo,
	analyticsEngine *analytics.Engine,
) error {
	healthH := handlers.NewHealthHandler(pgDB, mongoDB, redisClient)
	interestH := handlers.NewInterestHandler(interestRepo, productRepo)
	watchSourceH := handlers.NewWatchSourceHandler(watchSourceRepo)
	telegramSourceH := handlers.NewTelegramSourceHandler(telegramSourceRepo, resolver)
	productH := handlers.NewProductHandler(productRepo, analyticsEngine)
	offerH := handlers.NewOfferHandler(offerRepo, matchResultRepo, analyticsEngine, messagesRepo)
	convH := handlers.NewConversationHandler(convRepo, mongoConvRepo, convManager)
	analyticsH := handlers.NewAnalyticsHandler(analyticsRepo, offerRepo, productRepo, messagesRepo, analyticsEngine)
	buyerH := handlers.NewBuyerHandler(postgres.NewOwnerRequestRepo(pgDB), productRepo,
		postgres.NewShortlistRepo(pgDB), postgres.NewEvidenceRepo(pgDB),
		postgres.NewActionApprovalRepo(pgDB), postgres.NewQuoteRepo(pgDB))
	buyerH.SetConversationService(convRepo, convManager)

	router := api.NewRouter(&api.Handlers{
		Identity: identity.New(pgDB.Pool, cfg.AuthCookieSecure), OutreachEnabled: cfg.OutreachEnabled, AllowDemoAuth: cfg.DemoAuthEnabled, APIToken: cfg.APIToken, OperatorUserID: *cfg.OwnerID(), GatewayHandler: telegram.NewGatewayClient(cfg.GatewayURL, cfg.GatewayToken).StatusHandler(),
		HealthHandler:         healthH,
		InterestHandler:       interestH,
		WatchSourceHandler:    watchSourceH,
		TelegramSourceHandler: telegramSourceH,
		ProductHandler:        productH,
		OfferHandler:          offerH,
		ConversationHandler:   convH,
		AnalyticsHandler:      analyticsH,
		BuyerHandler:          buyerH,
	})

	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	srv := &http.Server{
		Addr:         addr,
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	errors := make(chan error, 1)
	go func() {
		err := srv.ListenAndServe()
		if err == http.ErrServerClosed {
			err = nil
		}
		errors <- err
	}()
	select {
	case err := <-errors:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}
func runWorker(ctx context.Context, cfg *config.Config, client *queue.Client, p *worker.MessageProcessor,
	pgDB *postgres.DB, messagesRepo *mongodb.MessagesRepo, producer *queue.Producer) error {
	group, runCtx := errgroup.WithContext(ctx)
	reconciler := worker.NewReconciler(pgDB, messagesRepo, producer, client, cfg.RedisStreamKey, cfg.RedisConsumerGroup)
	group.Go(func() error { return reconciler.Run(runCtx, 30*time.Second, 2*time.Minute, 100) })
	for i := 0; i < cfg.WorkerConcurrency; i++ {
		name := fmt.Sprintf("%s-%s-%d", cfg.RedisConsumerName, uuid.NewString(), i)
		group.Go(func() error {
			return queue.NewConsumer(client, cfg.RedisStreamKey, cfg.RedisConsumerGroup, name, cfg.BatchSize).Start(runCtx, p.ProcessStreamMessage)
		})
	}
	return group.Wait()
}

// runRetentionCommand provides a reviewed metadata maintenance path without
// running startup services. Preview writes a JSON report to stdout and
// performs no writes. Apply requires --confirm-days to match the configured
// RETENTION_DAYS value. Both use the privileged preparation credential and
// keep normal runtime services free of prep privileges.
func runRetentionCommand(ctx context.Context, cfg *config.Config, cmd string, confirmDays int) error {
	setupStderrLogger(cfg.LogLevel)

	configuredDays := cfg.RetentionDays
	if configuredDays < 0 {
		configuredDays = 0
	}
	if cmd == "retention-preview" && confirmDays != -1 {
		return fmt.Errorf("retention-preview takes no arguments")
	}
	if cmd == "retention-apply" {
		if confirmDays < 0 {
			return fmt.Errorf("retention-apply requires --confirm-days=<configured RETENTION_DAYS> after reviewing retention-preview")
		}
		if confirmDays != configuredDays {
			return fmt.Errorf("--confirm-days=%d does not match configured RETENTION_DAYS=%d", confirmDays, configuredDays)
		}
	}

	db, err := mongodb.ConnectForMaintenance(ctx, cfg.MongoMaintenanceURI(), cfg.MongoDB)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Close(closeCtx)
	}()

	var report interface{}
	if cmd == "retention-preview" {
		report, err = db.PreviewRetention(ctx, configuredDays)
	} else {
		report, err = db.ApplyRetention(ctx, configuredDays)
	}
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}

func setupStderrLogger(levelStr string) {
	var level slog.Level
	switch levelStr {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
}

func setupLogger(levelStr string) {
	var level slog.Level
	switch levelStr {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
	})
	slog.SetDefault(slog.New(handler))
}
