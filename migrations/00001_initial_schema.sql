-- +goose Up
-- ============================================================================
-- 00001_initial_schema.sql (Managed by pressly/goose)
--
-- MENTAL MODEL — 3 Clean Buckets:
--   BUCKET A (Ledger)      : assets, accounts, account_balances, journal_entries, postings
--   BUCKET B (Payments)    : quotes, payments, payment_legs, payment_status_history
--   BUCKET C (Reliability) : idempotency_keys, outbox_events, inbox_events
--
-- DESIGN RULES:
--   1. All entity primary keys & references are VARCHAR(14) (compact base62 IDs).
--   2. All money amounts are NUMERIC(38, 0) in smallest atomic units (NEVER floats).
--   3. journal_entries & postings are APPEND-ONLY (never UPDATE or DELETE).
--   4. Every journal_entry MUST balance: SUM(DEBIT) == SUM(CREDIT) per asset.
-- ============================================================================

CREATE TABLE IF NOT EXISTS assets (
    code          VARCHAR(32) PRIMARY KEY,
    asset_class   VARCHAR(16) NOT NULL CHECK (asset_class IN ('FIAT', 'STABLECOIN', 'CRYPTO')),
    decimals      SMALLINT NOT NULL CHECK (decimals >= 0 AND decimals <= 18),
    network       VARCHAR(32),
    contract_addr VARCHAR(128),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS accounts (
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
);

CREATE TABLE IF NOT EXISTS account_balances (
    account_id      VARCHAR(14) PRIMARY KEY REFERENCES accounts(id),
    posted_balance  NUMERIC(38, 0) NOT NULL DEFAULT 0,
    pending_debit   NUMERIC(38, 0) NOT NULL DEFAULT 0,
    pending_credit  NUMERIC(38, 0) NOT NULL DEFAULT 0,
    version         BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS quotes (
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
);

CREATE TABLE IF NOT EXISTS payments (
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
);

CREATE INDEX IF NOT EXISTS idx_payments_tenant_status ON payments (tenant_id, status);

CREATE TABLE IF NOT EXISTS payment_legs (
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
);

CREATE INDEX IF NOT EXISTS idx_payment_legs_payment_id ON payment_legs (payment_id);

CREATE TABLE IF NOT EXISTS payment_status_history (
    id          VARCHAR(14) PRIMARY KEY,
    payment_id  VARCHAR(14) NOT NULL REFERENCES payments(id),
    from_status VARCHAR(32),
    to_status   VARCHAR(32) NOT NULL,
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS journal_entries (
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
);

CREATE INDEX IF NOT EXISTS idx_journal_entries_payment_id ON journal_entries (payment_id);

CREATE TABLE IF NOT EXISTS postings (
    id               VARCHAR(14) PRIMARY KEY,
    journal_entry_id VARCHAR(14) NOT NULL REFERENCES journal_entries(id),
    account_id       VARCHAR(14) NOT NULL REFERENCES accounts(id),
    asset_code       VARCHAR(32) NOT NULL REFERENCES assets(code),
    direction        VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount           NUMERIC(38, 0) NOT NULL CHECK (amount > 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_postings_journal_entry_id ON postings (journal_entry_id);
CREATE INDEX IF NOT EXISTS idx_postings_account_id ON postings (account_id);

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION enforce_journal_entry_balanced() RETURNS TRIGGER AS $$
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
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

DROP TRIGGER IF EXISTS trg_journal_entry_balanced ON journal_entries;
CREATE CONSTRAINT TRIGGER trg_journal_entry_balanced
    AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION enforce_journal_entry_balanced();

CREATE TABLE IF NOT EXISTS idempotency_keys (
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
);

CREATE TABLE IF NOT EXISTS outbox_events (
    id             VARCHAR(14) PRIMARY KEY,
    aggregate_type VARCHAR(32) NOT NULL,
    aggregate_id   VARCHAR(14) NOT NULL,
    event_type     VARCHAR(64) NOT NULL,
    payload        JSONB NOT NULL,
    attempts       SMALLINT NOT NULL DEFAULT 0,
    next_retry_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at   TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (next_retry_at)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS inbox_events (
    rail_id       VARCHAR(64) NOT NULL,
    provider_id   VARCHAR(128) NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (rail_id, provider_id)
);

INSERT INTO assets (code, asset_class, decimals, network, contract_addr) VALUES
    ('USD',       'FIAT',       2, NULL,     NULL),
    ('EUR',       'FIAT',       2, NULL,     NULL),
    ('INR',       'FIAT',       2, NULL,     NULL),
    ('USDC_BASE', 'STABLECOIN', 6, 'base',   '0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913'),
    ('USDC_SOL',  'STABLECOIN', 6, 'solana', 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v')
ON CONFLICT (code) DO NOTHING;

-- +goose Down
DROP TRIGGER IF EXISTS trg_journal_entry_balanced ON journal_entries;
DROP FUNCTION IF EXISTS enforce_journal_entry_balanced();
DROP TABLE IF EXISTS inbox_events;
DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS postings;
DROP TABLE IF EXISTS journal_entries;
DROP TABLE IF EXISTS payment_status_history;
DROP TABLE IF EXISTS payment_legs;
DROP TABLE IF EXISTS payments;
DROP TABLE IF EXISTS quotes;
DROP TABLE IF EXISTS account_balances;
DROP TABLE IF EXISTS accounts;
DROP TABLE IF EXISTS assets;
