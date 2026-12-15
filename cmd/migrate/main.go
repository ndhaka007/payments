package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/ndhaka007/payments/internal/config"
	_ "github.com/ndhaka007/payments/migrations" // Registers all Go migrations via init()
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/pressly/goose/v3"
	"go.uber.org/zap"
)

var (
	flags     = flag.NewFlagSet("goose", flag.ExitOnError)
	dir       = flags.String("dir", "migrations", "directory with migration files")
	configDir = flags.String("config-dir", "configs", "directory with TOML config files")
	env       = flags.String("env", "", "application env: local/staging/prod (defaults to APP_ENV or 'local')")
	dbURL     = flags.String("db", "", "PostgreSQL database URL override")
)

const (
	cmdCreate    = "create"
	argHelp      = "--help"
	argShortHelp = "-h"
)

// Dedicated PostgreSQL migration CLI binary (never run migrations inside cmd/server on startup).
func main() {
	flags.Usage = usage
	_ = flags.Parse(os.Args[1:])

	args := flags.Args()
	if len(args) < 1 || args[0] == argHelp || args[0] == argShortHelp {
		flags.Usage()
		return
	}

	ctx := context.Background()

	// `create` scaffolds a new Go/SQL migration file without needing a live database connection.
	if len(args) > 1 && args[0] == cmdCreate {
		log := logger.Init("local", "info")
		defer logger.Sync()
		if err := goose.RunContext(ctx, cmdCreate, nil, *dir, args[1:]...); err != nil {
			log.Fatal("goose create failed", zap.Error(err))
		}
		log.Info("migration file created", zap.Strings("args", args[1:]))
		return
	}

	if _, err := config.LoadConfig(*configDir, *env); err != nil {
		panic("migrate: failed to load config: " + err.Error())
	}
	cfg := config.GetConfig()

	log := logger.Init(cfg.App.Env, cfg.App.LogLevel)
	defer logger.Sync()

	dbstring := cfg.Database.URL()
	if *dbURL != "" {
		dbstring = *dbURL
	}

	if err := goose.SetDialect("postgres"); err != nil {
		log.Fatal("failed to set goose postgres dialect", zap.Error(err))
	}

	db, err := sql.Open("pgx", dbstring)
	if err != nil {
		log.Fatal("failed to open PostgreSQL connection", zap.Error(err))
	}
	defer func() { _ = db.Close() }()

	if err := db.PingContext(ctx); err != nil {
		log.Fatal("PostgreSQL ping failed", zap.Error(err))
	}

	command := args[0]
	var arguments []string
	if len(args) > 1 {
		arguments = append(arguments, args[1:]...)
	}

	log.Info("executing goose migration",
		zap.String("command", command),
		zap.String("env", cfg.App.Env),
		zap.String("dir", *dir),
	)

	if err := goose.RunContext(ctx, command, db, *dir, arguments...); err != nil {
		log.Fatal("goose migration failed", zap.String("command", command), zap.Error(err))
	}

	log.Info("goose migration completed", zap.String("command", command))
}

func usage() {
	fmt.Println(usagePrefix)
	flags.PrintDefaults()
	fmt.Println(usageCommands)
}

var (
	usagePrefix = `Payments PostgreSQL Migration CLI (powered by Goose v3)
Usage: go run ./cmd/migrate [OPTIONS] COMMAND
       or: ./bin/payments-migrate [OPTIONS] COMMAND

Options:
`

	usageCommands = `
Commands:
    up                   Migrate the DB to the most recent version available
    up-to VERSION        Migrate the DB to a specific VERSION
    down                 Roll back the version by 1
    down-to VERSION      Roll back to a specific VERSION
    redo                 Re-run the latest migration
    status               Dump the migration status for the current DB
    version              Print the current version of the database
    create NAME [go|sql] Creates new migration file with next version

Examples:
    go run ./cmd/migrate status
    go run ./cmd/migrate up
    go run ./cmd/migrate down
    go run ./cmd/migrate create add_audit_logs go
    go run ./cmd/migrate -env staging status
`
)
