package configs_test

import (
	"testing"

	"github.com/ndhaka007/payments/configs"
)

func TestLayeredTOMLAndEnvOverrides(t *testing.T) {
	t.Setenv("APP_ENV", "staging")
	t.Setenv("PAYMENTS_AUTH__JWT_SECRET", "override-secret-123")

	cfg, err := configs.Load(".")
	if err != nil {
		t.Fatalf("configs.Load failed: %v", err)
	}
	if cfg.App.Env != "staging" {
		t.Fatalf("expected env=staging, got %s", cfg.App.Env)
	}
	if cfg.Database.MaxOpenConns != 50 {
		t.Fatalf("expected staging max_open_conns=50, got %d", cfg.Database.MaxOpenConns)
	}
	if cfg.Auth.JWTSecret != "override-secret-123" {
		t.Fatalf("expected env override jwt_secret, got %s", cfg.Auth.JWTSecret)
	}
}
