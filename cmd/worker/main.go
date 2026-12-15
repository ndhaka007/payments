package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ndhaka007/payments/internal/config"
	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/journal"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/internal/notifier"
	"github.com/ndhaka007/payments/internal/outbox"
	"github.com/ndhaka007/payments/internal/payment"
	"github.com/ndhaka007/payments/internal/payment/history"
	"github.com/ndhaka007/payments/internal/payment/legs"
	"github.com/ndhaka007/payments/internal/payment/payments"
	"github.com/ndhaka007/payments/internal/quote"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/internal/reconciler"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/crypto"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// Dedicated background worker binary for independent horizontal scaling:
//  1. Outbox Relay: polls PostgreSQL outbox_events (SKIP LOCKED) -> Kafka.
//  2. Ambiguous-Leg Status Poller: resolves STATUS_UNKNOWN legs via GetTransferStatus.
func main() {
	configDir := flag.String("config-dir", "configs", "directory containing TOML config files")
	flag.Parse()

	cfg, err := config.Load(*configDir)
	if err != nil {
		panic("worker: load config: " + err.Error())
	}

	log := logger.Init(cfg.App.Env, cfg.App.LogLevel)
	defer logger.Sync()

	if cfg.Auth.PIIEncryptionKey != "" {
		if _, err := crypto.InitDefault(cfg.Auth.PIIEncryptionKey); err != nil {
			log.Fatal("worker: failed to initialize PII cipher", zap.Error(err))
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.OpenGORM(cfg.Database)
	if err != nil {
		log.Fatal("worker: failed to connect to postgres", zap.Error(err))
	}
	sqlDB, err := db.DB()
	if err != nil {
		log.Fatal("worker: failed to unwrap sql.DB", zap.Error(err))
	}
	defer func() { _ = sqlDB.Close() }()

	// Register rails so the ambiguous-leg poller can query GetTransferStatus
	registry := rail.GlobalRegistry()
	registry.RegisterFactory(rail.RailTypeBankAPI, rail.NewMockBankAdapter)
	registry.RegisterFactory(rail.RailTypeBankHostedPage, rail.NewMockBankAdapter)
	registry.RegisterFactory(rail.RailTypeStablecoin, rail.NewMockStablecoinAdapter)
	for _, rc := range []rail.AdapterConfig{
		{RailID: "bank_ach_primary", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 10},
		{RailID: "bank_ach_backup", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 5},
		{RailID: "bank_hosted_eu_sepa", RailType: rail.RailTypeBankHostedPage, Assets: []string{"EUR", "INR"}, Priority: 10},
		{RailID: "stable_usdc_base", RailType: rail.RailTypeStablecoin, Assets: []string{"USDC_BASE"}, Priority: 10},
		{RailID: "stable_usdc_sol", RailType: rail.RailTypeStablecoin, Assets: []string{"USDC_SOL"}, Priority: 8},
	} {
		_, _ = registry.BuildAndRegister(rc)
	}

	txMgr := store.NewGormTxManager(db)
	ledgerCore := ledger.NewCore(account.NewRepo(db), journal.NewRepo(db), posting.NewRepo(db), txMgr)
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

	kafkaPub := outbox.NewKafkaPublisher(cfg.Kafka.Brokers, cfg.Kafka.Topic)
	defer func() { _ = kafkaPub.Close() }()
	relay := outbox.NewRelay(db, kafkaPub, cfg.OutboxPollInterval(), cfg.Outbox.BatchSize)
	recon := reconciler.NewCore(db, 30*time.Second)

	disp := notifier.NewDispatcher(
		cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Notifier.DLQTopic,
		"payments-notifier", cfg.Notifier.MerchantWebhookURL,
		cfg.Auth.WebhookSecret, cfg.Notifier.MaxRetries,
	)
	defer disp.Close()

	g, gCtx := errgroup.WithContext(ctx)

	// Worker 1: Transactional Outbox -> Kafka Relay
	g.Go(func() error {
		return relay.Run(gCtx)
	})

	// Worker 2: Continuous Ledger Zero-Sum & Balance-Drift Reconciler
	g.Go(func() error {
		return recon.Run(gCtx)
	})

	// Worker 3: Outbound Signed Merchant Webhook Dispatcher (Kafka Consumer -> HTTP + DLQ)
	g.Go(func() error {
		return disp.Run(gCtx)
	})

	// Worker 4: Periodic Hot-Account Shard Sweeper (fees:revenue -> master)
	g.Go(func() error {
		ticker := time.NewTicker(1 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-gCtx.Done():
				return nil
			case <-ticker.C:
				_, _ = ledgerCore.SweepShardsToMaster(gCtx, "tn_default0001", "fees:revenue:USD", "USD", account.TypeRevenue)
			}
		}
	})

	// Worker 2: Ambiguous STATUS_UNKNOWN Leg Poller
	g.Go(func() error {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		log.Info("ambiguous-leg status poller started")
		for {
			select {
			case <-gCtx.Done():
				return nil
			case <-ticker.C:
				resolved, err := paymentCore.PollUnknownLegs(gCtx, registry, 20)
				if err != nil {
					log.Warn("ambiguous-leg poll error", zap.Error(err))
				} else if resolved > 0 {
					log.Info("resolved ambiguous legs", zap.Int("count", resolved))
				}
			}
		}
	})

	if err := g.Wait(); err != nil {
		log.Error("worker exited with error", zap.Error(err))
		os.Exit(1)
	}
}
