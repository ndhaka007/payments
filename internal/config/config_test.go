package config_test

import (
	"testing"

	"github.com/ndhaka007/payments/internal/config"
)

func TestLayeredTOMLAndEnvOverrides(t *testing.T) {
	t.Setenv("PAYMENTS_AUTH__JWT_SECRET", "override-secret-123")

	cfg, err := config.LoadConfig("../../configs", "staging")
	if err != nil {
		t.Fatalf("config.LoadConfig failed: %v", err)
	}
	if cfg.App.Env != "staging" {
		t.Fatalf("expected env=staging, got %s", cfg.App.Env)
	}
	if cfg.Database.Dialect != "postgres" {
		t.Fatalf("expected dialect=postgres, got %s", cfg.Database.Dialect)
	}
	if cfg.Database.MaxOpenConns != 50 {
		t.Fatalf("expected staging max_open_conns=50, got %d", cfg.Database.MaxOpenConns)
	}
	if cfg.Auth.JWTSecret != "override-secret-123" {
		t.Fatalf("expected env override jwt_secret, got %s", cfg.Auth.JWTSecret)
	}
	if config.GetConfig().App.Env != "staging" {
		t.Fatalf("expected singleton GetConfig() to return loaded config")
	}
}
