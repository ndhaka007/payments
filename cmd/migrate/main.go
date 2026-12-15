package main

import (
	"context"
	"flag"
	"os"

	"github.com/ndhaka007/payments/configs"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/migrations"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/pressly/goose/v3"
	"go.uber.org/zap"
)

// Dedicated migration binary (never run migrations inside cmd/server on startup).
// Usage:
//   migrate -cmd up
//   migrate -cmd down
//   migrate -cmd status
func main() {
	cmd := flag.String("cmd", "up", "goose migration command: up | down | status | version")
	configDir := flag.String("config-dir", "configs", "directory containing TOML config files")
	flag.Parse()

	cfg, err := configs.Load(*configDir)
	if err != nil {
		panic("migrate: load config: " + err.Error())
	}

	log := logger.Init(cfg.App.Env, cfg.App.LogLevel)
	defer logger.Sync()

	db, err := store.OpenGORM(cfg.Database)
	if err != nil {
		log.Fatal("failed to open database", zap.Error(err))
	}
	sqlDB, err := db.DB()
	if err != nil {
		log.Fatal("failed to unwrap sql.DB", zap.Error(err))
	}
	defer func() { _ = sqlDB.Close() }()

	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		log.Fatal("goose dialect error", zap.Error(err))
	}

	ctx := context.Background()
	log.Info("running goose migration", zap.String("command", *cmd), zap.String("env", cfg.App.Env))

	switch *cmd {
	case "up":
		err = goose.UpContext(ctx, sqlDB, ".")
	case "down":
		err = goose.DownContext(ctx, sqlDB, ".")
	case "status":
		err = goose.StatusContext(ctx, sqlDB, ".")
	case "version":
		var v int64
		v, err = goose.GetDBVersionContext(ctx, sqlDB)
		if err == nil {
			log.Info("current schema version", zap.Int64("version", v))
		}
	default:
		log.Error("unknown migration command", zap.String("command", *cmd))
		os.Exit(2)
	}

	if err != nil {
		log.Fatal("goose migration failed", zap.String("command", *cmd), zap.Error(err))
	}
	log.Info("goose migration completed successfully", zap.String("command", *cmd))
}
