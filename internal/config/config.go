package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/knadh/koanf/parsers/toml/v2"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
)

var (
	cfgMu     sync.RWMutex
	globalCfg Config
	loaded    bool
)

// Config is the strongly-typed application configuration loaded from layered TOML + env vars.
type Config struct {
	App         AppConfig         `koanf:"app"`
	Server      ServerConfig      `koanf:"server"`
	Database    DatabaseConfig    `koanf:"database"`
	Redis       RedisConfig       `koanf:"redis"`
	Kafka       KafkaConfig       `koanf:"kafka"`
	Outbox      OutboxConfig      `koanf:"outbox"`
	Idempotency IdempotencyConfig `koanf:"idempotency"`
	Auth        AuthConfig        `koanf:"auth"`
	RateLimit   RateLimitConfig   `koanf:"rate_limit"`
	Notifier    NotifierConfig    `koanf:"notifier"`
}

type AppConfig struct {
	Env      string `koanf:"env"`
	LogLevel string `koanf:"log_level"`
}

type ServerConfig struct {
	GRPCAddr           string `koanf:"grpc_addr"`
	HTTPAddr           string `koanf:"http_addr"`
	ShutdownTimeoutSec int    `koanf:"shutdown_timeout_sec"`
}

type DatabaseConfig struct {
	Dialect            string   `koanf:"dialect"`
	DSN                string   `koanf:"dsn"`
	ShardDSNs          []string `koanf:"shard_dsns"`
	MaxOpenConns       int      `koanf:"max_open_conns"`
	MaxIdleConns       int      `koanf:"max_idle_conns"`
	ConnMaxLifetimeMin int      `koanf:"conn_max_lifetime_min"`
}

// URL returns the configured database connection string (DSN).
func (d DatabaseConfig) URL() string {
	return d.DSN
}

type RedisConfig struct {
	Addr     string `koanf:"addr"`
	Password string `koanf:"password"`
	DB       int    `koanf:"db"`
}

type KafkaConfig struct {
	Brokers []string `koanf:"brokers"`
	Topic   string   `koanf:"topic"`
}

type OutboxConfig struct {
	PollIntervalMs int `koanf:"poll_interval_ms"`
	BatchSize      int `koanf:"batch_size"`
}

type IdempotencyConfig struct {
	TTLHours int `koanf:"ttl_hours"`
}

type AuthConfig struct {
	JWTIssuer        string `koanf:"jwt_issuer"`
	JWTSecret        string `koanf:"jwt_secret"`
	JWTTTLMinutes    int    `koanf:"jwt_ttl_minutes"`
	RequireAuth      bool   `koanf:"require_auth"`
	WebhookSecret    string `koanf:"webhook_secret"`
	PIIEncryptionKey string `koanf:"pii_encryption_key"`
}

type RateLimitConfig struct {
	RequestsPerMinute int `koanf:"requests_per_minute"`
}

type NotifierConfig struct {
	MerchantWebhookURL string `koanf:"merchant_webhook_url"`
	DLQTopic           string `koanf:"dlq_topic"`
	MaxRetries         int    `koanf:"max_retries"`
}

func (c Config) OutboxPollInterval() time.Duration {
	if c.Outbox.PollIntervalMs <= 0 {
		return time.Second
	}
	return time.Duration(c.Outbox.PollIntervalMs) * time.Millisecond
}

func (c Config) IdempotencyTTL() time.Duration {
	if c.Idempotency.TTLHours <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(c.Idempotency.TTLHours) * time.Hour
}

func (c Config) ShutdownTimeout() time.Duration {
	if c.Server.ShutdownTimeoutSec <= 0 {
		return 10 * time.Second
	}
	return time.Duration(c.Server.ShutdownTimeoutSec) * time.Second
}

// GetConfig returns the last loaded global Config singleton.
func GetConfig() Config {
	cfgMu.RLock()
	defer cfgMu.RUnlock()
	return globalCfg
}

// Load is a convenience wrapper around LoadConfig using APP_ENV.
func Load(configDir string) (Config, error) {
	return LoadConfig(configDir, "")
}

// LoadConfig reads layered TOML configuration and stores it in the global singleton:
//  1. <configDir>/base.toml
//  2. <configDir>/<env>.toml (envOverride -> APP_ENV -> APPLICATION_ENVIRONMENT -> "local")
//  3. Environment variables prefixed with PAYMENTS_ (e.g. PAYMENTS_DATABASE__DSN -> database.dsn)
func LoadConfig(configDir, envOverride string) (Config, error) {
	if configDir == "" {
		configDir = os.Getenv("CONFIG_DIR")
	}
	if configDir == "" {
		configDir = "configs"
	}

	appEnv := strings.TrimSpace(envOverride)
	if appEnv == "" {
		appEnv = strings.TrimSpace(os.Getenv("APP_ENV"))
	}
	if appEnv == "" {
		appEnv = strings.TrimSpace(os.Getenv("APPLICATION_ENVIRONMENT"))
	}
	if appEnv == "" {
		appEnv = "local"
	}

	k := koanf.New(".")

	basePath := filepath.Join(configDir, "base.toml")
	if err := k.Load(file.Provider(basePath), toml.Parser()); err != nil {
		return Config{}, fmt.Errorf("config: load %s: %w", basePath, err)
	}

	envPath := filepath.Join(configDir, fmt.Sprintf("%s.toml", appEnv))
	if _, err := os.Stat(envPath); err == nil {
		if err := k.Load(file.Provider(envPath), toml.Parser()); err != nil {
			return Config{}, fmt.Errorf("config: load %s: %w", envPath, err)
		}
	}

	// Environment variable overrides: PAYMENTS_DATABASE__DSN -> database.dsn
	err := k.Load(env.Provider("PAYMENTS_", ".", func(s string) string {
		trimmed := strings.TrimPrefix(s, "PAYMENTS_")
		return strings.ToLower(strings.ReplaceAll(trimmed, "__", "."))
	}), nil)
	if err != nil {
		return Config{}, fmt.Errorf("config: load env: %w", err)
	}

	var cfg Config
	if err := k.Unmarshal("", &cfg); err != nil {
		return Config{}, fmt.Errorf("config: unmarshal: %w", err)
	}
	if cfg.App.Env == "" {
		cfg.App.Env = appEnv
	}
	if cfg.Database.Dialect == "" {
		cfg.Database.Dialect = "postgres"
	}

	// Support standard shortcuts if explicitly provided
	if v := os.Getenv("DATABASE_URL"); v != "" {
		cfg.Database.DSN = v
	}
	if v := os.Getenv("DATABASE_SHARD_DSNS"); v != "" {
		cfg.Database.ShardDSNs = strings.Split(v, ",")
	}
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		cfg.Redis.Addr = v
	}
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		cfg.Kafka.Brokers = strings.Split(v, ",")
	}
	if v := os.Getenv("JWT_SECRET"); v != "" {
		cfg.Auth.JWTSecret = v
	}
	if v := os.Getenv("PII_ENCRYPTION_KEY"); v != "" {
		cfg.Auth.PIIEncryptionKey = v
	}

	cfgMu.Lock()
	globalCfg = cfg
	loaded = true
	cfgMu.Unlock()

	return cfg, nil
}

// IsLoaded reports whether LoadConfig has been called.
func IsLoaded() bool {
	cfgMu.RLock()
	defer cfgMu.RUnlock()
	return loaded
}
