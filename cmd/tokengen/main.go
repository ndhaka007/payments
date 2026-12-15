package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/config"
)

// Dev helper CLI to mint a signed JWT for local grpcurl / Postman testing.
// Usage: make token (or go run ./cmd/tokengen -tenant tn_default0001 -actor dev_user)
func main() {
	configDir := flag.String("config-dir", "configs", "directory containing TOML config files")
	tenantID := flag.String("tenant", "tn_default0001", "14-char tenant_id claim")
	actorID := flag.String("actor", "dev_admin", "actor_id claim")
	flag.Parse()

	cfg, err := config.Load(*configDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	mgr := auth.NewJWTManager(cfg.Auth.JWTIssuer, cfg.Auth.JWTSecret, time.Duration(cfg.Auth.JWTTTLMinutes)*time.Minute)
	token, err := mgr.Sign(*tenantID, *actorID, []string{"ledger:write", "payment:write", "quote:write", "rail:read"})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to sign jwt: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(token)
}
