package migrations

import (
	"context"
	"database/sql"

	"github.com/pressly/goose/v3"
)

func init() {
	goose.AddMigrationContext(up00002CreatePaymentTables, down00002CreatePaymentTables)
}

// BUCKET B: Payment Orchestration Tables — quotes, payments, payment_legs, payment_status_history.
func up00002CreatePaymentTables(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS quotes (
			id             VARCHAR(14) PRIMARY KEY,
			tenant_id      VARCHAR(14) NOT NULL,
			source_asset   VARCHAR(32) NOT NULL REFERENCES assets(code),
			dest_asset     VARCHAR(32) NOT NULL REFERENCES assets(code),
			source_amount  NUMERIC(38, 0) NOT NULL CHECK (source_amount > 0),
			dest_amount    NUMERIC(38, 0) NOT NULL CHECK (dest_amount > 0),
			exchange_rate  NUMERIC(38, 18) NOT NULL CHECK (exchange_rate > 0),
			fee_amount     NUMERIC(38, 0) NOT NULL CHECK (fee_amount >= 0),
			fee_asset      VARCHAR(32) NOT NULL REFERENCES assets(code),
			expires_at     TIMESTAMPTZ NOT NULL,
			status         VARCHAR(16) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'CONSUMED', 'EXPIRED')),
			created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,
		`CREATE TABLE IF NOT EXISTS payments (
			id                VARCHAR(14) PRIMARY KEY,
			tenant_id         VARCHAR(14) NOT NULL,
			idempotency_key   VARCHAR(128) NOT NULL,
			source_account_id VARCHAR(14) NOT NULL REFERENCES accounts(id),
			source_asset      VARCHAR(32) NOT NULL REFERENCES assets(code),
			source_amount     NUMERIC(38, 0) NOT NULL CHECK (source_amount > 0),
			dest_asset        VARCHAR(32) NOT NULL REFERENCES assets(code),
			dest_amount       NUMERIC(38, 0) NOT NULL CHECK (dest_amount > 0),
			dest_rail_id      VARCHAR(64) NOT NULL,
			dest_details      JSONB NOT NULL,
			quote_id          VARCHAR(14) REFERENCES quotes(id),
			status            VARCHAR(32) NOT NULL,
			failure_reason    TEXT,
			version           BIGINT NOT NULL DEFAULT 0,
			metadata          JSONB NOT NULL DEFAULT '{}',
			created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (tenant_id, idempotency_key)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_payments_tenant_status ON payments (tenant_id, status);`,
		`CREATE TABLE IF NOT EXISTS payment_legs (
			id            VARCHAR(14) PRIMARY KEY,
			payment_id    VARCHAR(14) NOT NULL REFERENCES payments(id),
			leg_index     SMALLINT NOT NULL,
			leg_type      VARCHAR(24) NOT NULL CHECK (leg_type IN ('PAYIN', 'FX_BRIDGE', 'PAYOUT', 'REVERSAL')),
			rail_id       VARCHAR(64) NOT NULL,
			external_ref  VARCHAR(64) NOT NULL UNIQUE,
			rail_tx_id    VARCHAR(128),
			redirect_url  TEXT,
			asset_code    VARCHAR(32) NOT NULL REFERENCES assets(code),
			amount        NUMERIC(38, 0) NOT NULL CHECK (amount > 0),
			status        VARCHAR(32) NOT NULL,
			failure_code  VARCHAR(64),
			created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (payment_id, leg_index)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_payment_legs_payment_id ON payment_legs (payment_id);`,
		`CREATE TABLE IF NOT EXISTS payment_status_history (
			id          VARCHAR(14) PRIMARY KEY,
			payment_id  VARCHAR(14) NOT NULL REFERENCES payments(id),
			from_status VARCHAR(32),
			to_status   VARCHAR(32) NOT NULL,
			reason      TEXT,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,
	}

	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func down00002CreatePaymentTables(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`DROP TABLE IF EXISTS payment_status_history;`,
		`DROP TABLE IF EXISTS payment_legs;`,
		`DROP TABLE IF EXISTS payments;`,
		`DROP TABLE IF EXISTS quotes;`,
	}
	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
