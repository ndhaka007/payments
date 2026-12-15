package migrations

import (
	"context"
	"database/sql"

	"github.com/pressly/goose/v3"
)

func init() {
	goose.AddMigrationContext(up00005ScalingIndexesAndSnapshots, down00005ScalingIndexesAndSnapshots)
}

// Production performance indexes for Hot-Account Striping, Ambiguous-Leg Polling,
// TTL pruning, and the account_balance_snapshots table for S3 Parquet cold-storage archiving.
func up00005ScalingIndexesAndSnapshots(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		// Enables index-only prefix lookups (`LIKE 'fees:revenue:USD:shard_%'`) under UTF-8 locales.
		`CREATE INDEX IF NOT EXISTS idx_accounts_tenant_code_prefix
			ON accounts (tenant_id, code varchar_pattern_ops);`,

		// Partial index making cmd/worker's 10s PollUnknownLegs scan O(1) instead of a full table scan.
		`CREATE INDEX IF NOT EXISTS idx_payment_legs_unknown
			ON payment_legs (created_at ASC)
			WHERE status = 'STATUS_UNKNOWN';`,

		// Partial index for active quote expiry lookups.
		`CREATE INDEX IF NOT EXISTS idx_quotes_active_expires
			ON quotes (expires_at)
			WHERE status = 'ACTIVE';`,

		// Supports fast periodic pruning of expired idempotency_keys rows.
		`CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
			ON idempotency_keys (expires_at);`,

		// Monthly closing-balance checkpoints so old postings partitions can be detached and
		// archived to S3 Parquet (WORM) without losing fast historical balance auditability.
		`CREATE TABLE IF NOT EXISTS account_balance_snapshots (
			id              VARCHAR(14) PRIMARY KEY,
			account_id      VARCHAR(14) NOT NULL REFERENCES accounts(id),
			asset_code      VARCHAR(32) NOT NULL REFERENCES assets(code),
			period_end      TIMESTAMPTZ NOT NULL,
			closing_balance NUMERIC(38, 0) NOT NULL,
			last_journal_id VARCHAR(14) REFERENCES journal_entries(id),
			created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (account_id, period_end)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_balance_snapshots_period
			ON account_balance_snapshots (period_end DESC);`,
	}

	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func down00005ScalingIndexesAndSnapshots(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`DROP TABLE IF EXISTS account_balance_snapshots;`,
		`DROP INDEX IF EXISTS idx_idempotency_keys_expires_at;`,
		`DROP INDEX IF EXISTS idx_quotes_active_expires;`,
		`DROP INDEX IF EXISTS idx_payment_legs_unknown;`,
		`DROP INDEX IF EXISTS idx_accounts_tenant_code_prefix;`,
	}
	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
