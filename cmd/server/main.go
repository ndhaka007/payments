package main

import (
	"context"
	"errors"
	"flag"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/compliance"
	"github.com/ndhaka007/payments/internal/config"
	"github.com/ndhaka007/payments/internal/grpcserver"
	"github.com/ndhaka007/payments/internal/health"
	"github.com/ndhaka007/payments/internal/idempotency"
	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/journal"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/internal/outbox"
	"github.com/ndhaka007/payments/internal/payment"
	"github.com/ndhaka007/payments/internal/payment/history"
	"github.com/ndhaka007/payments/internal/payment/legs"
	"github.com/ndhaka007/payments/internal/payment/payments"
	"github.com/ndhaka007/payments/internal/quote"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/internal/webhook"
	"github.com/ndhaka007/payments/pkg/crypto"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

func main() {
	configDir := flag.String("config-dir", "configs", "directory containing TOML config files")
	flag.Parse()

	cfg, err := config.Load(*configDir)
	if err != nil {
		panic("server: load config: " + err.Error())
	}

	log := logger.Init(cfg.App.Env, cfg.App.LogLevel)
	defer logger.Sync()

	// Initialize AES-256-GCM PII encryption cipher for sensitive fields at rest
	if cfg.Auth.PIIEncryptionKey != "" {
		if _, err := crypto.InitDefault(cfg.Auth.PIIEncryptionKey); err != nil {
			log.Fatal("failed to initialize PII cipher", zap.Error(err))
		}
		log.Info("PII AES-256-GCM encryption enabled")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. GORM / PostgreSQL (supports single primary OR multi-shard tenant routing)
	shardRouter, err := store.OpenShards(cfg.Database)
	if err != nil {
		log.Fatal("failed to connect to postgres shards", zap.Error(err))
	}
	defer shardRouter.Close()
	db := shardRouter.Primary()
	log.Info("connected to PostgreSQL via GORM", zap.String("env", cfg.App.Env), zap.Int("db_shards", shardRouter.Count()))

	// 2. Redis (Fast-path distributed idempotency locks)
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})
	defer func() { _ = rdb.Close() }()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Warn("redis ping failed; idempotency will degrade gracefully to postgres", zap.Error(err))
	} else {
		log.Info("connected to Redis", zap.String("addr", cfg.Redis.Addr))
	}

	// 3. Register Rail Factories & Pluggable Bank + Stablecoin Rails
	registry := rail.GlobalRegistry()
	registry.RegisterFactory(rail.RailTypeBankAPI, rail.NewMockBankAdapter)
	registry.RegisterFactory(rail.RailTypeBankHostedPage, rail.NewMockBankAdapter)
	registry.RegisterFactory(rail.RailTypeStablecoin, rail.NewMockStablecoinAdapter)

	defaultRails := []rail.AdapterConfig{
		{RailID: "bank_ach_primary", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 10},
		{RailID: "bank_ach_backup", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 5},
		{RailID: "bank_hosted_eu_sepa", RailType: rail.RailTypeBankHostedPage, Assets: []string{"EUR", "INR"}, Priority: 10},
		{RailID: "stable_usdc_base", RailType: rail.RailTypeStablecoin, Assets: []string{"USDC_BASE"}, Priority: 10},
		{RailID: "stable_usdc_sol", RailType: rail.RailTypeStablecoin, Assets: []string{"USDC_SOL"}, Priority: 8},
	}
	for _, rc := range defaultRails {
		if _, err := registry.BuildAndRegister(rc); err != nil {
			log.Fatal("failed to register rail", zap.String("rail_id", rc.RailID), zap.Error(err))
		}
	}

	// 4. Wire Single-Responsibility Entity Repos & Domain Cores
	txMgr := store.NewGormTxManager(db)

	ledgerCore := ledger.NewCore(
		account.NewRepo(db),
		journal.NewRepo(db),
		posting.NewRepo(db),
		txMgr,
	)

	quoteCore := quote.NewCore(quote.NewRepo(db), quote.StaticRateProvider{}, 60*time.Second, 50)

	paymentCore := payment.NewCore(
		payments.NewCore(payments.NewRepo(db)),
		legs.NewCore(legs.NewRepo(db)),
		history.NewRepo(db),
		quoteCore,
		ledgerCore,
		rail.NewSmartRouter(registry),
		outbox.NewGormWriter(db),
		txMgr,
	)
	paymentCore.SetCompliance(compliance.NewPipeline(
		compliance.NewSanctionsRule(nil, []string{"OFAC Blocked"}),
		compliance.NewAmountLimitRule(
			map[string]*big.Int{"USD": big.NewInt(1_000_000)},  // > $10,000 -> REVIEW
			map[string]*big.Int{"USD": big.NewInt(10_000_000)}, // > $100,000 -> DENY
		),
		compliance.NewVelocityRule(rdb, 60),
	))

	idemStore := idempotency.NewHybridStore(db, rdb)
	jwtMgr := auth.NewJWTManager(cfg.Auth.JWTIssuer, cfg.Auth.JWTSecret, time.Duration(cfg.Auth.JWTTTLMinutes)*time.Minute)

	// 5. Primary gRPC Server (:9090) + Health/Prometheus/Webhook HTTP Server (:8080)
	healthCore := health.NewCore(db, rdb)
	grpcSrv := grpcserver.New(
		ledger.NewServer(ledgerCore),
		payment.NewServer(paymentCore),
		quote.NewServer(quoteCore),
		rail.NewServer(registry),
		healthCore,
		shardRouter,
		jwtMgr,
		cfg.Auth.RequireAuth,
		rdb,
		cfg.RateLimit.RequestsPerMinute,
		idemStore,
		cfg.IdempotencyTTL(),
	)

	httpMux := http.NewServeMux()
	health.NewServer(healthCore).RegisterRoutes(httpMux)
	webhook.NewHandler(webhook.NewRepo(db), registry, paymentCore, cfg.Auth.WebhookSecret).RegisterRoutes(httpMux)

	httpSrv := &http.Server{
		Addr:              cfg.Server.HTTPAddr,
		Handler:           httpMux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// 6. Coordinated Lifecycle & Graceful Shutdown via errgroup
	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		lis, err := net.Listen("tcp", cfg.Server.GRPCAddr)
		if err != nil {
			return err
		}
		log.Info("gRPC server listening", zap.String("addr", cfg.Server.GRPCAddr))
		return grpcSrv.Serve(lis)
	})

	g.Go(func() error {
		log.Info("webhook/health HTTP server listening", zap.String("addr", cfg.Server.HTTPAddr))
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})

	g.Go(func() error {
		<-gCtx.Done()
		log.Info("graceful shutdown initiated")
		grpcSrv.GracefulStop()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout())
		defer cancel()
		return httpSrv.Shutdown(shutdownCtx)
	})

	if err := g.Wait(); err != nil {
		log.Error("server exited with error", zap.Error(err))
		os.Exit(1)
	}
	log.Info("server stopped cleanly")
}
