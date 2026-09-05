package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	grpcmw "github.com/hushine-tech/golang-lib/middleware/grpc"
	httpmw "github.com/hushine-tech/golang-lib/middleware/httpserver"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"google.golang.org/grpc"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/catalog"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/credential"
	"github.com/hushine-tech/core-service/internal/exchange"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/httpserver"
	"github.com/hushine-tech/core-service/internal/income"
	"github.com/hushine-tech/core-service/internal/logger"
	"github.com/hushine-tech/core-service/internal/notification"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	orderlifecycle "github.com/hushine-tech/core-service/internal/order/lifecycle"
	ordernotify "github.com/hushine-tech/core-service/internal/order/notification"
	orderportfoliometa "github.com/hushine-tech/core-service/internal/order/portfoliometa"
	orderrepository "github.com/hushine-tech/core-service/internal/order/repository"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	ordersvc "github.com/hushine-tech/core-service/internal/order/service"
	"github.com/hushine-tech/core-service/internal/reconciliation"
	"github.com/hushine-tech/core-service/internal/repository"
	"github.com/hushine-tech/core-service/internal/service"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to config.yaml")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			log.Printf("config file %q not found; using built-in defaults + env overrides", *configPath)
			cfg = config.Default()
		} else {
			log.Fatalf("load config: %v", err)
		}
	}
	if err := cfg.ApplyEnvOverrides(); err != nil {
		log.Fatalf("apply config environment overrides: %v", err)
	}
	productCapabilityPolicy := newProductCapabilityPolicy(cfg)

	// ── Logger ────────────────────────────────────────────────────────────────
	if err := logger.InitWithConfig(&cfg.Log); err != nil {
		log.Fatalf("init logger: %v", err)
	}
	defer logger.Close()

	if cfg.Log.Tracing.Enabled {
		if tracerShutdown, err := elog.InitTracerFromConfig(cfg.Log.Tracing); err != nil {
			log.Printf("init tracer: %v (continuing without tracing)", err)
		} else {
			defer tracerShutdown(context.Background())
		}
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var backgroundWG sync.WaitGroup

	logger.Info(ctx, "system", "core-service starting")

	// ── TimescaleDB ───────────────────────────────────────────────────────────
	repo, err := repository.NewTimescaleRepository(cfg.Database.DSN(), logger.Instance())
	if err != nil {
		log.Fatalf("init timescaledb: %v", err)
	}
	logger.Info(ctx, "system", "timescaledb connected")

	orderRepository, err := orderrepository.NewTimescaleRepository(cfg.OrderDatabase.DSN(), logger.Instance())
	if err != nil {
		log.Fatalf("init order timescaledb: %v", err)
	}
	defer func() {
		if err := orderRepository.Close(); err != nil {
			logger.Warn(context.Background(), "system", fmt.Sprintf("close order repository: %v", err))
		}
	}()
	logger.Info(ctx, "system", "order timescaledb connected")

	// ── Exchange Adapters ─────────────────────────────────────────────────────
	//
	// Adapters are environment-scoped (one per provider+environment). They do
	// NOT hold credentials; per-portfolio api_key/api_secret is read from
	// portfolios.api_key at request time (Phase A decision).
	fetchers := map[exchange.ExchangeTarget]exchange.OnlineInfoFetcher{}
	if cfg.Exchange.MockBinance {
		mock := exchange.NewIntegrationMockFetcher()
		fetchers[exchange.ExchangeTarget{Provider: exchange.ProviderBinance, Environment: exchange.EnvLive}] = mock
		fetchers[exchange.ExchangeTarget{Provider: exchange.ProviderBinance, Environment: exchange.EnvDemo}] = mock
		logger.Info(ctx, "system", "mock_binance=true: using mock exchange fetcher (no real Binance)")
	} else {
		fetchers[exchange.ExchangeTarget{Provider: exchange.ProviderBinance, Environment: exchange.EnvLive}] = exchange.NewBinanceLiveAdapter(logger.Instance())
		fetchers[exchange.ExchangeTarget{Provider: exchange.ProviderBinance, Environment: exchange.EnvDemo}] = exchange.NewBinanceTestnetAdapter(logger.Instance())
		logger.Info(ctx, "system", "binance live+demo adapters initialized (per-portfolio credentials from DB)")
	}

	router := exchange.NewAdapterRouter(fetchers, repo.GetPortfolioState)
	exchangeRegistry := exchangeadapter.NewRegistry()
	registerExchangeFactories(exchangeRegistry, logger.Instance())
	defer func() { _ = exchangeRegistry.Close() }()
	symbolCatalog := catalog.New(cfg.Exchange.SymbolCacheDuration(), logger.Instance())

	var credentialManager *credential.Manager
	if cfg.Credential.EncryptionKey != "" {
		credentialManager, err = credential.NewManager(cfg.Credential.EncryptionKey, cfg.Credential.KeyVersion)
		if err != nil {
			log.Fatalf("init credential manager: %v", err)
		}
	}

	// ── Phase C reconciliation (async shadow compare) ────────────────────────
	// LaunchAsync no-ops when cfg.Exchange.Reconciliation.Enabled is false,
	// so this is safe to wire unconditionally.
	reconciler := reconciliation.NewService(cfg.Exchange.Reconciliation, repo)
	if cfg.Exchange.Reconciliation.Enabled {
		logger.Info(ctx, "system", "reconciliation enabled: async shadow compare service is wired")
	}

	// ── Notification management ──────────────────────────────────────────────
	var telegramClient *notification.TelegramClient
	var telegramSender notification.TelegramSender
	if cfg.Notification.Telegram.Enabled && cfg.Notification.Telegram.BotToken != "" {
		telegramClient = notification.NewTelegramClient(
			cfg.Notification.Telegram.BotToken,
			time.Duration(cfg.Notification.Delivery.SendTimeoutSeconds)*time.Second,
		)
		telegramSender = telegramClient
	}
	notificationDeliveryEnabled := cfg.Notification.Delivery.Enabled
	notificationSvc := notification.NewService(repo, telegramSender, notification.Config{
		BotUsername:      cfg.Notification.Telegram.BotUsername,
		BindCodeTTL:      time.Duration(cfg.Notification.Telegram.BindCodeTTLSeconds) * time.Second,
		SendTimeout:      time.Duration(cfg.Notification.Delivery.SendTimeoutSeconds) * time.Second,
		CustomRateWindow: time.Minute,
		DeliveryEnabled:  &notificationDeliveryEnabled,
	}, time.Now)
	strategyLeverageOutboxDrainer := notification.NewStrategyLeverageOutboxDrainer(
		repo,
		notificationSvc,
		notification.StrategyLeverageOutboxConfig{
			OnError: func(err error) {
				logger.Error(
					context.Background(),
					"system",
					fmt.Sprintf("strategy leverage notification outbox drain failed: %v", err),
				)
			},
		},
		time.Now,
	)
	backgroundWG.Add(1)
	go func() {
		defer backgroundWG.Done()
		if err := strategyLeverageOutboxDrainer.Run(ctx); err != nil {
			logger.Error(context.Background(), "system", fmt.Sprintf("strategy leverage notification outbox stopped: %v", err))
		}
	}()
	if cfg.Notification.Enabled {
		backgroundWG.Add(1)
		go func() {
			defer backgroundWG.Done()
			if err := notification.RunKafkaConsumer(ctx, cfg.Notification.Kafka.Brokers, cfg.Notification.Kafka.GroupID, cfg.Notification.Kafka.Topic, notificationSvc); err != nil {
				logger.Error(context.Background(), "system", fmt.Sprintf("notification kafka consumer stopped: %v", err))
			}
		}()
		logger.Info(ctx, "system", fmt.Sprintf("notification kafka consumer enabled: topic=%s brokers=%v", cfg.Notification.Kafka.Topic, cfg.Notification.Kafka.Brokers))
		if !cfg.Notification.Delivery.Enabled {
			logger.Warn(ctx, "system", "notification delivery disabled: events will be consumed and marked disabled without sending Telegram messages")
		}
	}
	if cfg.Notification.Telegram.Enabled && telegramClient != nil {
		backgroundWG.Add(1)
		go func() {
			defer backgroundWG.Done()
			interval := time.Duration(cfg.Notification.Telegram.PollIntervalSeconds) * time.Second
			if err := notification.RunTelegramPolling(ctx, notificationSvc, telegramClient, interval); err != nil {
				logger.Error(context.Background(), "system", fmt.Sprintf("telegram notification poller stopped: %v", err))
			}
		}()
		logger.Info(ctx, "system", "telegram notification polling enabled")
	}

	// ── Order Service Wiring ──────────────────────────────────────────────────
	orderRouter := orderexecutor.NewAdapterRouter(exchangeRegistry)

	var orderPublisher ordernotify.Publisher = ordernotify.NoopPublisher{}
	var orderPublisherCloser interface{ Close() error }
	if cfg.Notification.Enabled {
		publisher, err := ordernotify.NewKafkaPublisher(cfg.Notification.Kafka.Brokers, cfg.Notification.Kafka.Topic, "core-service-order-notification")
		if err != nil {
			logger.Warn(ctx, "system", fmt.Sprintf("order notification kafka publisher disabled: %v", err))
		} else {
			orderPublisher = publisher
			orderPublisherCloser = publisher
			logger.Info(ctx, "system", fmt.Sprintf("order notification kafka publisher enabled: topic=%s brokers=%v", cfg.Notification.Kafka.Topic, cfg.Notification.Kafka.Brokers))
		}
	}
	defer func() {
		if orderPublisherCloser != nil {
			if err := orderPublisherCloser.Close(); err != nil {
				logger.Warn(context.Background(), "system", fmt.Sprintf("close order notification publisher: %v", err))
			}
		}
	}()

	orderMetaGetter := orderportfoliometa.NewAdapter(repo, credentialManager)
	orderService := ordersvc.NewOrderGRPCService(orderMetaGetter, orderRouter, orderRepository, orderPublisher)
	orderService.SetProductCapabilityPolicy(productCapabilityPolicy)
	spotFactsReader := orderrisk.NewRoutedSpotFactsReader(
		orderrisk.NewAdapterSpotFactsReader(exchangeRegistry),
		orderrisk.NewBacktestSpotFactsReader(repo, time.Now, 24*time.Hour),
	)
	orderService.SetSpotFactsReader(spotFactsReader)
	orderService.SetRiskGate(orderrisk.NewDefaultGate(orderrisk.DefaultGateConfig{
		CapabilityReader:    orderrisk.NewAdapterCapabilityReader(exchangeRegistry),
		SnapshotReader:      orderrisk.NewVenueWalletSnapshotReader(repo),
		PendingReader:       orderrisk.NewOpenOrderPendingReader(orderRepository),
		SymbolRulesReader:   orderrisk.NewAdapterSymbolRulesReader(exchangeRegistry),
		SpotFactsReader:     spotFactsReader,
		SessionConfigReader: orderrisk.NewStrategySessionConfigReader(repo),
	}))
	orderRecoveryClient := orderexecutor.NewAdapterRecoveryClient(exchangeRegistry, orderMetaGetter)
	spotReconnectRepairer := &spotReconnectCoordinatorAdapter{}
	fundingProjector := income.NewPositionProjector()
	fundingProjectionRecovery := income.NewPositionProjectionRecovery(fundingProjector, repo, orderRepository)
	var fundingPoller *income.Poller
	fundingCoordinator := income.NewCoordinator(exchangeRegistry, repo, fundingProjector, income.CoordinatorConfig{
		Trigger: func(route exchangeadapter.Route, sessionID, settlementKey string) {
			if fundingPoller != nil {
				fundingPoller.TriggerSettlement(route, sessionID, settlementKey)
			}
		},
	})
	fundingPoller = income.NewPoller(
		exchangeRegistry,
		repo,
		fundingCredentialProvider{meta: orderMetaGetter, router: orderRouter},
		fundingCoordinator,
		income.NewWeightedLimiter(cfg.FundingIncome.RequestWeight),
		income.PollerConfig{
			Overlap: cfg.FundingIncome.OverlapDuration(), HealthyInterval: cfg.FundingIncome.HealthyIntervalDuration(),
			MaxJitter: cfg.FundingIncome.MaxJitterDuration(), HardGrace: cfg.FundingIncome.HardGraceDuration(),
			FundingDelay: cfg.FundingIncome.FundingDelayDuration(), SweepInterval: cfg.FundingIncome.SweepIntervalDuration(),
			RequestWeight: cfg.FundingIncome.RequestWeight, PageLimit: cfg.FundingIncome.PageLimit,
			Jitter: func(maximum time.Duration) time.Duration {
				if maximum <= 0 {
					return 0
				}
				return time.Duration(rand.Int64N(int64(maximum) + 1))
			},
			Alert: func(candidate income.ReconciliationCandidate, err error) {
				logger.Error(context.Background(), "system", fmt.Sprintf(
					"Funding Income reconciliation alert: session_id=%s venue_id=%d err=%v",
					candidate.SessionID, candidate.Route.VenueID, err,
				))
			},
		},
	)
	orderUserDataStreamManager := orderexecutor.NewUserDataStreamManager(exchangeRegistry, orderMetaGetter, orderRepository, orderexecutor.UserDataStreamManagerConfig{
		BatchSize: 50, SpotReconnectRepairer: spotReconnectRepairer, SpotOrderEventRepairer: spotReconnectRepairer,
		FundingCandidates: repo, FundingAccount: fundingCoordinator, FundingPositions: fundingProjector,
		FundingRecovery: fundingProjectionRecovery, FundingReconnect: fundingPoller.Trigger,
		FundingError: func(route exchangeadapter.Route, err error) {
			logger.Error(context.Background(), "system", fmt.Sprintf(
				"Funding Account handling alert: venue_id=%d exchange=%d environment=%d market=%d err=%v",
				route.VenueID, route.Exchange, route.Environment, route.Market, err,
			))
		},
		FundingHardGrace: cfg.FundingIncome.HardGraceDuration(),
	})
	spotRepairCoordinator := reconciliation.NewSpotCoordinator(
		spotLifecycleRepairAdapter{manager: orderUserDataStreamManager},
		spotAuthoritativeAccountAdapter{client: orderRecoveryClient},
		repo,
		reconciliation.NewThresholds(cfg.Exchange.Reconciliation.Thresholds),
	)
	spotReconnectRepairer.coordinator = spotRepairCoordinator
	spotCloseReconciler, err := newSpotCloseReconciler(repo, spotRepairCoordinator)
	if err != nil {
		log.Fatalf("init Spot close reconciler: %v", err)
	}
	if err := configureProductionSpotClose(
		orderService, orderMetaGetter, repo, productCapabilityPolicy,
		exchangeRegistry, spotFactsReader, orderRepository, spotCloseReconciler,
	); err != nil {
		log.Fatalf("init Spot close planner: %v", err)
	}
	backgroundWG.Add(1)
	go func() {
		defer backgroundWG.Done()
		if err := fundingPoller.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error(context.Background(), "system", fmt.Sprintf("Funding Income poller stopped: %v", err))
		}
	}()
	logger.Info(ctx, "system", "Funding Income reconciliation enabled for Futures Demo/Live routes")
	backgroundWG.Add(1)
	go func() {
		defer backgroundWG.Done()
		runOrderUserDataStreamManager(ctx, orderUserDataStreamManager, 15*time.Second)
	}()
	logger.Info(ctx, "system", "order user data stream manager enabled: batch=50 interval=15s")
	orderRecoveryScanner := orderlifecycle.NewScanner(orderRepository, orderRecoveryClient, orderlifecycle.ScannerConfig{
		BatchSize:            50,
		InitialBackoff:       5 * time.Second,
		MaxBackoff:           60 * time.Second,
		RecoveryDeadline:     14 * 24 * time.Hour,
		OnAuthoritativeState: newSpotAcceptedTimeoutObserver(orderMetaGetter, spotRepairCoordinator),
	})
	backgroundWG.Add(1)
	go func() {
		defer backgroundWG.Done()
		runOrderRecoveryScanner(ctx, orderRecoveryScanner, 15*time.Second)
	}()
	logger.Info(ctx, "system", "order recovery scanner enabled: batch=50 backoff=5s/60s deadline=14d")
	attemptRecoveryScanner := ordersvc.NewAttemptRecoveryScanner(orderService, orderRepository, ordersvc.AttemptRecoveryScannerConfig{BatchSize: 50})
	backgroundWG.Add(1)
	go func() {
		defer backgroundWG.Done()
		runOrderRecoveryScanner(ctx, attemptRecoveryScanner, 15*time.Second)
	}()
	logger.Info(ctx, "system", "recovering attempt scanner enabled: batch=50 interval=15s deadline=14d")

	// ── HTTP Server ───────────────────────────────────────────────────────────
	httpAddr := cfg.Server.HTTPAddr
	if httpAddr == "" {
		httpAddr = ":8080"
	}
	httpHandler := httpmw.Middleware(logger.Instance())(httpserver.NewMux(repo))
	httpSrv := &http.Server{
		Addr:         httpAddr,
		Handler:      httpHandler,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
	}
	go func() {
		logger.Info(ctx, "system", fmt.Sprintf("http server listening on %s", httpAddr))
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("http server error: %v", err)
		}
	}()

	// ── gRPC Server ───────────────────────────────────────────────────────────
	grpcAddr := cfg.Server.GRPCAddr
	if grpcAddr == "" {
		grpcAddr = ":50051"
	}
	grpcSrv := grpc.NewServer(
		grpc.UnaryInterceptor(grpcmw.UnaryServerInterceptor(logger.Instance())),
	)
	portfoliov1.RegisterPortfolioServiceServer(grpcSrv, service.NewPortfolioGRPCService(repo, router, symbolCatalog, reconciler, notificationSvc, service.WithCredentialManager(credentialManager), service.WithExchangeRegistry(exchangeRegistry), service.WithProductCapabilityPolicy(productCapabilityPolicy), service.WithSpotRepairCoordinator(spotRepairCoordinator), service.WithStrategyLeverageOutboxDrainer(strategyLeverageOutboxDrainer), service.WithIncomeCoordinator(fundingCoordinator)))
	orderv1.RegisterOrderServiceServer(grpcSrv, orderService)

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}
	go func() {
		logger.Info(ctx, "system", fmt.Sprintf("grpc server listening on %s", grpcAddr))
		if err := grpcSrv.Serve(lis); err != nil {
			log.Printf("grpc server error: %v", err)
		}
	}()

	// ── Graceful Shutdown ─────────────────────────────────────────────────────
	<-ctx.Done()
	logger.Info(context.Background(), "system", "shutting down")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	_ = httpSrv.Shutdown(shutdownCtx)
	grpcStopped := make(chan struct{})
	go func() {
		grpcSrv.GracefulStop()
		close(grpcStopped)
	}()
	select {
	case <-grpcStopped:
	case <-shutdownCtx.Done():
		logger.Warn(context.Background(), "system", "grpc graceful shutdown timed out; forcing stop")
		grpcSrv.Stop()
		<-grpcStopped
	}
	waitForBackgroundTasks(5*time.Second, backgroundWG.Wait, func() {
		logger.Warn(context.Background(), "system", "background worker graceful shutdown timed out")
	})

	logger.Info(context.Background(), "system", "core-service stopped")
}

func newProductCapabilityPolicy(cfg *config.Config) *capability.Policy {
	if cfg == nil {
		return capability.NewDisabledPolicy()
	}
	return capability.NewPolicy(cfg.ProductCapabilities.SpotUSDT)
}
