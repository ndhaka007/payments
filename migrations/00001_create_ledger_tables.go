package migrations

import (
	"context"
	"database/sql"

	"github.com/pressly/goose/v3"
)

func init() {
	goose.AddMigrationContext(up00001CreateLedgerTables, down00001CreateLedgerTables)
}

// BUCKET A (Part 1): Core Ledger Tables — assets, accounts, account_balances + seed assets.
func up00001CreateLedgerTables(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS assets (
			code          VARCHAR(32) PRIMARY KEY,
			asset_class   VARCHAR(16) NOT NULL CHECK (asset_class IN ('FIAT', 'STABLECOIN', 'CRYPTO')),
			decimals      SMALLINT NOT NULL CHECK (decimals >= 0 AND decimals <= 18),
			network       VARCHAR(32),
			contract_addr VARCHAR(128),
			created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,
		`CREATE TABLE IF NOT EXISTS accounts (
			id              VARCHAR(14) PRIMARY KEY,
			tenant_id       VARCHAR(14) NOT NULL,
			code            VARCHAR(128) NOT NULL,
			asset_code      VARCHAR(32) NOT NULL REFERENCES assets(code),
			account_type    VARCHAR(16) NOT NULL CHECK (account_type IN ('ASSET', 'LIABILITY', 'EQUITY', 'REVENUE', 'EXPENSE')),
			normal_balance  VARCHAR(6) NOT NULL CHECK (normal_balance IN ('DEBIT', 'CREDIT')),
			allow_overdraft BOOLEAN NOT NULL DEFAULT FALSE,
			status          VARCHAR(16) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
			created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (tenant_id, code)
		);`,
		`CREATE TABLE IF NOT EXISTS account_balances (
			account_id      VARCHAR(14) PRIMARY KEY REFERENCES accounts(id),
			posted_balance  NUMERIC(38, 0) NOT NULL DEFAULT 0,
			pending_debit   NUMERIC(38, 0) NOT NULL DEFAULT 0,
			pending_credit  NUMERIC(38, 0) NOT NULL DEFAULT 0,
			version         BIGINT NOT NULL DEFAULT 0,
			updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,
		`INSERT INTO assets (code, asset_class, decimals, network, contract_addr) VALUES
			('USD',       'FIAT',       2, NULL,     NULL),
			('EUR',       'FIAT',       2, NULL,     NULL),
			('INR',       'FIAT',       2, NULL,     NULL),
			('USDC_BASE', 'STABLECOIN', 6, 'base',   '0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913'),
			('USDC_SOL',  'STABLECOIN', 6, 'solana', 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v')
		ON CONFLICT (code) DO NOTHING;`,
	}

	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func down00001CreateLedgerTables(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`DROP TABLE IF EXISTS account_balances;`,
		`DROP TABLE IF EXISTS accounts;`,
		`DROP TABLE IF EXISTS assets;`,
	}
	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
