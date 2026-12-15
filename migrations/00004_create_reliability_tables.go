package migrations

import (
	"context"
	"database/sql"

	"github.com/pressly/goose/v3"
)

func init() {
	goose.AddMigrationContext(up00004CreateReliabilityTables, down00004CreateReliabilityTables)
}

// BUCKET C: Reliability Glue — idempotency_keys, outbox_events (Kafka), inbox_events (Webhooks).
func up00004CreateReliabilityTables(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS idempotency_keys (
			tenant_id       VARCHAR(14) NOT NULL,
			endpoint        VARCHAR(128) NOT NULL,
			idempotency_key VARCHAR(128) NOT NULL,
			request_hash    CHAR(64) NOT NULL,
			status          VARCHAR(16) NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
			response_code   SMALLINT,
			response_body   JSONB,
			expires_at      TIMESTAMPTZ NOT NULL,
			created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (tenant_id, endpoint, idempotency_key)
		);`,
		`CREATE TABLE IF NOT EXISTS outbox_events (
			id             VARCHAR(14) PRIMARY KEY,
			aggregate_type VARCHAR(32) NOT NULL,
			aggregate_id   VARCHAR(14) NOT NULL,
			event_type     VARCHAR(64) NOT NULL,
			payload        JSONB NOT NULL,
			attempts       SMALLINT NOT NULL DEFAULT 0,
			next_retry_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			published_at   TIMESTAMPTZ,
			created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,
		`CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (next_retry_at)
			WHERE published_at IS NULL;`,
		`CREATE TABLE IF NOT EXISTS inbox_events (
			rail_id       VARCHAR(64) NOT NULL,
			provider_id   VARCHAR(128) NOT NULL,
			processed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (rail_id, provider_id)
		);`,
	}

	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func down00004CreateReliabilityTables(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`DROP TABLE IF EXISTS inbox_events;`,
		`DROP TABLE IF EXISTS outbox_events;`,
		`DROP TABLE IF EXISTS idempotency_keys;`,
	}
	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
