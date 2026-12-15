package configs

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/knadh/koanf/parsers/toml/v2"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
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
	DSN                string `koanf:"dsn"`
	MaxOpenConns       int    `koanf:"max_open_conns"`
	MaxIdleConns       int    `koanf:"max_idle_conns"`
	ConnMaxLifetimeMin int    `koanf:"conn_max_lifetime_min"`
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
	JWTIssuer     string `koanf:"jwt_issuer"`
	JWTSecret     string `koanf:"jwt_secret"`
	JWTTTLMinutes int    `koanf:"jwt_ttl_minutes"`
	RequireAuth   bool   `koanf:"require_auth"`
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

// Load reads layered TOML configuration:
//  1. <configDir>/base.toml
//  2. <configDir>/<APP_ENV>.toml (defaults to "local")
//  3. Environment variables prefixed with PAYMENTS_ (double underscore "__" maps to nested keys,
//     e.g. PAYMENTS_DATABASE__DSN overrides database.dsn).
func Load(configDir string) (Config, error) {
	if configDir == "" {
		configDir = os.Getenv("CONFIG_DIR")
	}
	if configDir == "" {
		configDir = "configs"
	}

	appEnv := strings.TrimSpace(os.Getenv("APP_ENV"))
	if appEnv == "" {
		appEnv = "local"
	}

	k := koanf.New(".")

	basePath := filepath.Join(configDir, "base.toml")
	if err := k.Load(file.Provider(basePath), toml.Parser()); err != nil {
		return Config{}, fmt.Errorf("configs: load %s: %w", basePath, err)
	}

	envPath := filepath.Join(configDir, fmt.Sprintf("%s.toml", appEnv))
	if _, err := os.Stat(envPath); err == nil {
		if err := k.Load(file.Provider(envPath), toml.Parser()); err != nil {
			return Config{}, fmt.Errorf("configs: load %s: %w", envPath, err)
		}
	}

	// Environment variable overrides: PAYMENTS_DATABASE__DSN -> database.dsn
	err := k.Load(env.Provider("PAYMENTS_", ".", func(s string) string {
		trimmed := strings.TrimPrefix(s, "PAYMENTS_")
		return strings.ToLower(strings.ReplaceAll(trimmed, "__", "."))
	}), nil)
	if err != nil {
		return Config{}, fmt.Errorf("configs: load env: %w", err)
	}

	var cfg Config
	if err := k.Unmarshal("", &cfg); err != nil {
		return Config{}, fmt.Errorf("configs: unmarshal: %w", err)
	}
	if cfg.App.Env == "" {
		cfg.App.Env = appEnv
	}

	// Support standard DATABASE_URL / REDIS_ADDR shortcuts if explicitly provided
	if v := os.Getenv("DATABASE_URL"); v != "" {
		cfg.Database.DSN = v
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

	return cfg, nil
}
