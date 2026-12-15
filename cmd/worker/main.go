package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/ndhaka007/payments/internal/config"
	"github.com/ndhaka007/payments/internal/outbox"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

// Dedicated background worker binary for independent horizontal scaling.
// Polls PostgreSQL outbox_events via SELECT ... FOR UPDATE SKIP LOCKED and publishes to Kafka.
func main() {
	configDir := flag.String("config-dir", "configs", "directory containing TOML config files")
	flag.Parse()

	cfg, err := config.Load(*configDir)
	if err != nil {
		panic("worker: load config: " + err.Error())
	}

	log := logger.Init(cfg.App.Env, cfg.App.LogLevel)
	defer logger.Sync()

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

	kafkaPub := outbox.NewKafkaPublisher(cfg.Kafka.Brokers, cfg.Kafka.Topic)
	defer func() { _ = kafkaPub.Close() }()

	relay := outbox.NewRelay(db, kafkaPub, cfg.OutboxPollInterval(), cfg.Outbox.BatchSize)
	log.Info("starting payments outbox worker",
		zap.String("env", cfg.App.Env),
		zap.Strings("kafka_brokers", cfg.Kafka.Brokers),
		zap.String("kafka_topic", cfg.Kafka.Topic),
	)

	if err := relay.Run(ctx); err != nil {
		log.Error("outbox worker exited with error", zap.Error(err))
		os.Exit(1)
	}
}
