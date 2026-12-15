package logger

import (
	"strings"
	"sync"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	once     sync.Once
	instance *zap.Logger
)

// Init initializes the process-wide Zap logger (Singleton pattern).
// Uses colorized human-readable console logs in "local" env and structured JSON in staging/prod.
func Init(env, level string) *zap.Logger {
	once.Do(func() {
		var cfg zap.Config
		if strings.EqualFold(env, "local") {
			cfg = zap.NewDevelopmentConfig()
			cfg.EncoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
		} else {
			cfg = zap.NewProductionConfig()
		}

		var lvl zapcore.Level
		if err := lvl.UnmarshalText([]byte(strings.ToLower(level))); err != nil {
			lvl = zapcore.InfoLevel
		}
		cfg.Level = zap.NewAtomicLevelAt(lvl)

		l, err := cfg.Build(zap.AddCallerSkip(0))
		if err != nil {
			l = zap.NewNop()
		}
		instance = l
		zap.ReplaceGlobals(instance)
	})
	return instance
}

// Default returns the singleton Zap logger (defaults to production JSON at INFO if Init wasn't called).
func Default() *zap.Logger {
	if instance == nil {
		return Init("prod", "info")
	}
	return instance
}

// Sync flushes any buffered log entries on graceful shutdown.
func Sync() {
	if instance != nil {
		_ = instance.Sync()
	}
}
