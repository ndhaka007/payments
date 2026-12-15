package migrations

import (
	"context"
	"database/sql"

	"github.com/pressly/goose/v3"
)

func init() {
	goose.AddMigrationContext(up00003CreateJournalAndPostings, down00003CreateJournalAndPostings)
}

// BUCKET A (Part 2): Immutable Journal Entries, Postings, and the PostgreSQL
// DEFERRABLE zero-sum double-entry invariant trigger.
func up00003CreateJournalAndPostings(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS journal_entries (
			id                VARCHAR(14) PRIMARY KEY,
			tenant_id         VARCHAR(14) NOT NULL,
			payment_id        VARCHAR(14) REFERENCES payments(id),
			payment_leg_id    VARCHAR(14) REFERENCES payment_legs(id),
			idempotency_key   VARCHAR(128) NOT NULL,
			reference_type    VARCHAR(32) NOT NULL,
			reference_id      VARCHAR(14) NOT NULL,
			reverses_entry_id VARCHAR(14) REFERENCES journal_entries(id),
			description       TEXT,
			metadata          JSONB NOT NULL DEFAULT '{}',
			posted_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (tenant_id, idempotency_key)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_journal_entries_payment_id ON journal_entries (payment_id);`,
		`CREATE TABLE IF NOT EXISTS postings (
			id               VARCHAR(14) PRIMARY KEY,
			journal_entry_id VARCHAR(14) NOT NULL REFERENCES journal_entries(id),
			account_id       VARCHAR(14) NOT NULL REFERENCES accounts(id),
			asset_code       VARCHAR(32) NOT NULL REFERENCES assets(code),
			direction        VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
			amount           NUMERIC(38, 0) NOT NULL CHECK (amount > 0),
			created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);`,
		`CREATE INDEX IF NOT EXISTS idx_postings_journal_entry_id ON postings (journal_entry_id);`,
		`CREATE INDEX IF NOT EXISTS idx_postings_account_id ON postings (account_id);`,
		`CREATE OR REPLACE FUNCTION enforce_journal_entry_balanced() RETURNS TRIGGER AS $$
		DECLARE
			unbalanced_count INT;
		BEGIN
			SELECT COUNT(*) INTO unbalanced_count
			FROM (
				SELECT asset_code,
				       SUM(CASE WHEN direction = 'DEBIT' THEN amount ELSE 0 END) AS total_debit,
				       SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE 0 END) AS total_credit
				FROM postings
				WHERE journal_entry_id = NEW.id
				GROUP BY asset_code
			) t
			WHERE t.total_debit <> t.total_credit;

			IF unbalanced_count > 0 THEN
				RAISE EXCEPTION 'double-entry violation: journal_entry % is not balanced per asset', NEW.id;
			END IF;

			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;`,
		`DROP TRIGGER IF EXISTS trg_journal_entry_balanced ON journal_entries;`,
		`CREATE CONSTRAINT TRIGGER trg_journal_entry_balanced
			AFTER INSERT ON journal_entries
			DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW
			EXECUTE FUNCTION enforce_journal_entry_balanced();`,
	}

	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func down00003CreateJournalAndPostings(ctx context.Context, tx *sql.Tx) error {
	queries := []string{
		`DROP TRIGGER IF EXISTS trg_journal_entry_balanced ON journal_entries;`,
		`DROP FUNCTION IF EXISTS enforce_journal_entry_balanced();`,
		`DROP TABLE IF EXISTS postings;`,
		`DROP TABLE IF EXISTS journal_entries;`,
	}
	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}
