# Technical Specification (v1.0): Extensible Double-Entry Payments & Ledger System

> [!NOTE]
> **Version:** 1.0 (Baseline Specification)  
> **Status:** Approved & Phase 1 Implemented  
> **Scope:** Core Double-Entry Ledger, Pluggable Rail Adapter Framework (Banking & Stablecoin), Smart Rail Router, Cross-Border Orchestration, and Financial-Grade Reliability Patterns.

---

## 1. Executive Summary & Goals

This specification defines the architecture for a unified, extensible payments platform capable of processing **domestic banking payments**, **stablecoin transfers**, and **cross-border payments** (including fiat-to-stablecoin-to-fiat corridors) backed by an immutable **double-entry bookkeeping ledger**.

### Core Goals
1. **Strict Financial Integrity:** Every balance change is backed by a balanced, immutable, append-only double-entry journal entry ($\sum \text{debits} = \sum \text{credits}$ per asset).
2. **Rail Agnosticism & Extensibility:** Adding a new bank API, hosted bank payment page (e.g., Open Banking / UPI / bank redirect), or stablecoin network (e.g., USDC on Base, Solana, Ethereum) requires implementing a single standardized `RailAdapter` contract—without modifying core ledger or orchestration logic.
3. **Cross-Border Native:** First-class support for multi-asset/multi-currency accounts, FX quote locking, liquidity pools, and multi-leg settlement sagas.
4. **Production-Grade Reliability:** End-to-end idempotency (Redis + PostgreSQL), two-phase balance holds, transactional outbox/inbox (PostgreSQL → Kafka), deadlock-free locking, smart routing with circuit breakers, automated 3-way reconciliation, and compliance hooks.

### Non-Goals (v1)
- Direct card-network acquiring / PCI-DSS Level 1 card vaulting (can be added later via a tokenized PSP rail adapter).
- Running proprietary blockchain validator nodes (use managed RPC providers with multi-provider failover).
- Operating as a licensed core banking ledger for interest-bearing loans or credit lines.

---

## 2. System Architecture

```mermaid
flowchart TB
    Client["Client / Merchant / Internal App"] --> Gateway["API Gateway (AuthN, Rate Limit, Idempotency)"]
    Gateway --> Orchestrator["Payment Orchestrator (State Machine & Sagas)"]
    Gateway --> LedgerAPI["Ledger Query API"]

    subgraph Core["Core Financial Engine"]
        Orchestrator --> Compliance["Compliance & Risk Engine (KYC/KYB, Sanctions, Limits)"]
        Orchestrator --> FX["FX & Quote Engine"]
        Orchestrator --> Router["Rail Router (Cost, Speed, Corridor)"]
        Orchestrator --> Ledger["Double-Entry Ledger Service"]
        Ledger --> LedgerDB[("PostgreSQL (Ledger + Outbox)")]
    end

    LedgerDB --> OutboxRelay["Outbox Relay (SKIP LOCKED Poller)"]
    OutboxRelay --> EventBus["Event Bus (Apache Kafka)"]

    subgraph Adapters["Extensible Rail Adapter Layer"]
        Router --> AdapterRegistry["Rail Adapter Registry"]
        AdapterRegistry --> BankAdapter["Banking Adapters (ACH, SEPA, FedNow, SWIFT, Hosted Bank Pages)"]
        AdapterRegistry --> StableAdapter["Stablecoin Adapters (EVM, Solana, Custody/MPC, Gas/Nonce)"]
    end

    BankAdapter --> ExternalBanks["External Banks / PSPs / Open Banking"]
    StableAdapter --> Chains["Blockchains / Custody (MPC/KMS)"]

    ExternalBanks -. "Webhooks & camt.053/NACHA" .-> Ingress["Webhook & Chain Indexer Ingress (Inbox Dedup)"]
    Chains -. "RPC Events & Finality" .-> Ingress
    Ingress --> EventBus

    EventBus --> Orchestrator
    EventBus --> Recon["3-Way Reconciliation Engine"]
    EventBus --> WebhookOut["Merchant Webhook Dispatcher (HMAC Signed)"]
```

### Component Responsibilities
- **API Gateway:** TLS termination, OAuth2 / mTLS / scoped API key authentication, tenant rate limiting, and edge idempotency key validation (Redis + PostgreSQL).
- **Payment Orchestrator:** Owns the payment lifecycle state machine, coordinates compliance checks, FX locks, two-phase ledger holds, rail dispatch, and compensation sagas.
- **Double-Entry Ledger Service:** Single source of truth for all balances and accounting records. Exposes atomic posting APIs; never performs external network calls inside a database transaction.
- **Rail Adapter Layer:** Isolates all external rail protocols behind a uniform interface. Each rail runs as an independent plugin/module or microservice with its own credentials, retry policies, and webhook parsers.
- **3-Way Reconciliation Engine:** Continuously compares **(1) Internal Ledger**, **(2) Rail Settlement Files / APIs**, and **(3) On-Chain State / Bank Statements** to detect and route discrepancies.

---

## 3. Core Double-Entry Ledger Design

### 3.1 Accounting Model & Chart of Accounts (CoA)
Every account has a fixed **Asset**, **Account Type** (`ASSET`, `LIABILITY`, `EQUITY`, `REVENUE`, `EXPENSE`), and **Normal Balance** (`DEBIT` for Assets/Expenses; `CREDIT` for Liabilities/Equity/Revenue).

| Account Namespace | Type | Normal Balance | Purpose |
| :--- | :--- | :--- | :--- |
| `user:{id}:available:{asset}` | Liability | Credit | User's spendable balance |
| `user:{id}:pending:{asset}` | Liability | Credit | Funds reserved/in-flight (two-phase hold) |
| `rail:{rail_id}:clearing:{asset}` | Asset | Debit | Funds in transit with external bank/chain |
| `rail:{rail_id}:settlement:{asset}` | Asset | Debit | Settled omnibus/nostro or on-chain hot wallet balance |
| `treasury:fx_pool:{asset}` | Asset | Debit | Liquidity pool used to bridge multi-currency legs |
| `fees:revenue:{asset}` | Revenue | Credit | Platform transaction & FX spread revenue |
| `fees:network_expense:{asset}` | Expense | Debit | Bank wire fees & blockchain gas fees |
| `suspense:{rail_id}:{asset}` | Liability/Asset | Variable | Unmatched deposits or reconciliation breaks pending ops review |

### 3.2 Precision & Multi-Asset Representation
> [!IMPORTANT]
> **Never use floating-point types (`float`, `double`) anywhere in the payment or ledger stack.**

- All monetary amounts are stored as exact integers (`NUMERIC(38, 0)` in PostgreSQL, `big.Int` in Go) representing the **smallest atomic unit** of the asset.
- An `assets` registry defines the display scale and rounding rules:
  - `USD`: scale `2` (100 = \$1.00)
  - `JPY`: scale `0` (100 = ¥100)
  - `USDC_BASE`: scale `6` (1,000,000 = 1.000000 USDC)
  - `ETH`: scale `18` (wei)
- FX rates are stored as rational pairs or `NUMERIC(38, 18)` with explicit rounding mode (`HALF_EVEN` or `FLOOR` favoring platform/customer per corridor policy) and residual "dust" posted to `fees:fx_rounding:{asset}`.

### 3.3 Database Schema (PostgreSQL)

> [!NOTE]
> **ID Strategy (`VARCHAR(14)`):** All primary keys and entity references use `VARCHAR(14)` (14-character base62 compact prefixed IDs like `ac_9xK2mP7qR4a` / `py_8vL3nQ5wT1b` / `je_4kM9pR2xW6c`). IDs are generated application-side so they can be propagated deterministically to external rails before commit.

```sql
CREATE TABLE assets (
    code          VARCHAR(32) PRIMARY KEY, -- e.g. 'USD', 'EUR', 'USDC_BASE'
    asset_class   VARCHAR(16) NOT NULL,    -- 'FIAT' | 'STABLECOIN' | 'CRYPTO'
    decimals      SMALLINT NOT NULL,
    network       VARCHAR(32),             -- NULL for fiat, 'base', 'solana', 'ethereum'
    contract_addr VARCHAR(128)
);

CREATE TABLE accounts (
    id              VARCHAR(14) PRIMARY KEY,
    tenant_id       VARCHAR(14) NOT NULL,
    code            VARCHAR(128) NOT NULL, -- e.g. 'user:u123:available:USD'
    asset_code      VARCHAR(32) NOT NULL REFERENCES assets(code),
    account_type    VARCHAR(16) NOT NULL,  -- 'ASSET'|'LIABILITY'|'EQUITY'|'REVENUE'|'EXPENSE'
    normal_balance  VARCHAR(6) NOT NULL,   -- 'DEBIT' | 'CREDIT'
    allow_overdraft BOOLEAN NOT NULL DEFAULT FALSE,
    status          VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, code)
);

-- Materialized balance table for O(1) balance reads & row-level locking
CREATE TABLE account_balances (
    account_id      VARCHAR(14) PRIMARY KEY REFERENCES accounts(id),
    posted_balance  NUMERIC(38, 0) NOT NULL DEFAULT 0, -- Signed per normal_balance
    pending_debit   NUMERIC(38, 0) NOT NULL DEFAULT 0,
    pending_credit  NUMERIC(38, 0) NOT NULL DEFAULT 0,
    version         BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Immutable header for an atomic accounting event
CREATE TABLE journal_entries (
    id                VARCHAR(14) PRIMARY KEY,
    tenant_id         VARCHAR(14) NOT NULL,
    payment_id        VARCHAR(14) REFERENCES payments(id), -- NULL for non-payment ops (e.g. treasury funding)
    payment_leg_id    VARCHAR(14) REFERENCES payment_legs(id),
    idempotency_key   VARCHAR(128) NOT NULL,
    reference_type    VARCHAR(32) NOT NULL, -- 'RESERVE', 'PAYIN', 'FX_LEG', 'PAYOUT', 'FEE', 'SETTLEMENT', 'REVERSAL'
    reference_id      VARCHAR(14) NOT NULL,
    reverses_entry_id VARCHAR(14) REFERENCES journal_entries(id),
    description       TEXT,
    metadata          JSONB NOT NULL DEFAULT '{}',
    posted_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, idempotency_key)
);

-- Append-only ledger lines (NEVER updated or deleted)
CREATE TABLE postings (
    id               VARCHAR(14) PRIMARY KEY,
    journal_entry_id VARCHAR(14) NOT NULL REFERENCES journal_entries(id),
    account_id       VARCHAR(14) NOT NULL REFERENCES accounts(id),
    asset_code       VARCHAR(32) NOT NULL REFERENCES assets(code),
    direction        VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount           NUMERIC(38, 0) NOT NULL CHECK (amount > 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 3.4 Payment Orchestration, Legs, Idempotency & Outbox Schema

A **single `payment`** represents the end-to-end business intent and tracks its mutable lifecycle state (`CREATED` → `AUTHORIZED` / `FUNDS_RESERVED` → `SUBMITTED_TO_RAIL` → `SETTLING` → `SETTLED` / `COMPLETED`, `FAILED`, `REVERSED`).

As money moves across hops (e.g., **Bank → Our System → Stablecoin Chain → Destination Account**), each hop is tracked in `payment_legs`, and **every actual money movement creates a new immutable `journal_entry`** linked to `payment_id` (and `payment_leg_id`). Crucially, updating `payments.status`, inserting the new `journal_entry` + `postings`, and inserting into `outbox_events` all happen in the **same PostgreSQL transaction**.

```mermaid
erDiagram
    PAYMENTS ||--o{ PAYMENT_LEGS : "has hops"
    PAYMENTS ||--o{ JOURNAL_ENTRIES : "generates 1..N entries"
    PAYMENT_LEGS ||--o{ JOURNAL_ENTRIES : "records leg movements"
    JOURNAL_ENTRIES ||--|{ POSTINGS : "contains balanced lines"
    ACCOUNTS ||--o{ POSTINGS : "debited/credited"
    ACCOUNTS ||--|| ACCOUNT_BALANCES : "materialized balance"
```

```sql
-- FX quotes locked for cross-border payments
CREATE TABLE quotes (
    id             VARCHAR(14) PRIMARY KEY,
    tenant_id      VARCHAR(14) NOT NULL,
    source_asset   VARCHAR(32) NOT NULL REFERENCES assets(code),
    dest_asset     VARCHAR(32) NOT NULL REFERENCES assets(code),
    source_amount  NUMERIC(38, 0) NOT NULL,
    dest_amount    NUMERIC(38, 0) NOT NULL,
    exchange_rate  NUMERIC(38, 18) NOT NULL,
    fee_amount     NUMERIC(38, 0) NOT NULL,
    fee_asset      VARCHAR(32) NOT NULL REFERENCES assets(code),
    expires_at     TIMESTAMPTZ NOT NULL,
    status         VARCHAR(16) NOT NULL DEFAULT 'ACTIVE', -- 'ACTIVE'|'CONSUMED'|'EXPIRED'
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Mutable business-level payment state (1 payment -> N legs -> N journal entries)
CREATE TABLE payments (
    id                VARCHAR(14) PRIMARY KEY,
    tenant_id         VARCHAR(14) NOT NULL,
    idempotency_key   VARCHAR(128) NOT NULL,
    source_account_id VARCHAR(14) NOT NULL REFERENCES accounts(id),
    source_asset      VARCHAR(32) NOT NULL REFERENCES assets(code),
    source_amount     NUMERIC(38, 0) NOT NULL CHECK (source_amount > 0),
    dest_asset        VARCHAR(32) NOT NULL REFERENCES assets(code),
    dest_amount       NUMERIC(38, 0) NOT NULL CHECK (dest_amount > 0),
    dest_rail_id      VARCHAR(64) NOT NULL,
    dest_details      JSONB NOT NULL, -- IBAN, routing/acct, or wallet address
    quote_id          VARCHAR(14) REFERENCES quotes(id),
    status            VARCHAR(32) NOT NULL, -- 'CREATED'|'COMPLIANCE_PENDING'|'FUNDS_RESERVED'|'FX_CONVERTING'|'SUBMITTED_TO_RAIL'|'SETTLING'|'COMPLETED'|'FAILED'|'REVERSED'|'MANUAL_REVIEW'
    failure_reason    TEXT,
    version           BIGINT NOT NULL DEFAULT 0, -- Optimistic locking
    metadata          JSONB NOT NULL DEFAULT '{}',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, idempotency_key)
);

-- Individual hops of a payment (e.g. Leg 1: Bank Pay-in, Leg 2: USDC Bridge, Leg 3: Dest Payout)
CREATE TABLE payment_legs (
    id            VARCHAR(14) PRIMARY KEY,
    payment_id    VARCHAR(14) NOT NULL REFERENCES payments(id),
    leg_index     SMALLINT NOT NULL, -- 1, 2, 3...
    leg_type      VARCHAR(24) NOT NULL, -- 'PAYIN'|'FX_BRIDGE'|'PAYOUT'|'REVERSAL'
    rail_id       VARCHAR(64) NOT NULL,
    external_ref  VARCHAR(64) NOT NULL UNIQUE, -- Deterministic ref passed to rail for idempotency
    rail_tx_id    VARCHAR(128),                -- Bank trace ID or on-chain tx_hash
    asset_code    VARCHAR(32) NOT NULL REFERENCES assets(code),
    amount        NUMERIC(38, 0) NOT NULL CHECK (amount > 0),
    status        VARCHAR(32) NOT NULL, -- 'PENDING'|'SUBMITTED'|'SETTLING'|'SETTLED'|'FAILED'|'REVERSED'
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (payment_id, leg_index)
);

-- Immutable audit trail of every payment state transition
CREATE TABLE payment_status_history (
    id          VARCHAR(14) PRIMARY KEY,
    payment_id  VARCHAR(14) NOT NULL REFERENCES payments(id),
    from_status VARCHAR(32),
    to_status   VARCHAR(32) NOT NULL,
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- API-level idempotency store
CREATE TABLE idempotency_keys (
    tenant_id       VARCHAR(14) NOT NULL,
    endpoint        VARCHAR(128) NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    request_hash    CHAR(64) NOT NULL, -- SHA-256 of canonical request body
    status          VARCHAR(16) NOT NULL, -- 'IN_PROGRESS'|'COMPLETED'
    response_code   SMALLINT,
    response_body   JSONB,
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, endpoint, idempotency_key)
);

-- Transactional Outbox (polled with SELECT ... FOR UPDATE SKIP LOCKED)
CREATE TABLE outbox_events (
    id             VARCHAR(14) PRIMARY KEY,
    aggregate_type VARCHAR(32) NOT NULL, -- 'PAYMENT', 'JOURNAL_ENTRY'
    aggregate_id   VARCHAR(14) NOT NULL,
    event_type     VARCHAR(64) NOT NULL, -- e.g. 'payment.funds_reserved', 'payment.completed'
    payload        JSONB NOT NULL,
    attempts       SMALLINT NOT NULL DEFAULT 0,
    next_retry_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at   TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Inbox deduplication for incoming webhooks & chain events
CREATE TABLE inbox_events (
    rail_id       VARCHAR(64) NOT NULL,
    provider_id   VARCHAR(128) NOT NULL, -- Provider webhook/event ID or tx_hash:log_index
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (rail_id, provider_id)
);
```

### 3.5 Invariants, Immutability, Hot-Account Striping & Database Scaling
1. **Zero-Sum Enforcement:** Every `journal_entry` MUST satisfy $\sum \text{DEBIT} = \sum \text{CREDIT}$ per `asset_code`. Enforced both in application logic and via a `DEFERRABLE INITIALLY DEFERRED` PostgreSQL constraint trigger on `journal_entries`/`postings` at `COMMIT` time, and verified continuously by `internal/reconciler` (`payments_ledger_invariant_violations` Prometheus gauge).
2. **Append-Only Immutability:** Database permissions revoke `UPDATE` and `DELETE` on `journal_entries` and `postings`. Refunds, chargebacks, and error corrections are recorded as **new reversing journal entries** pointing to `reverses_entry_id`.
3. **Deadlock-Free Locking:** Before mutating `account_balances`, the ledger service sorts all involved `account_id`s in ascending lexicographical order and locks them via `SELECT ... FROM account_balances WHERE account_id = ANY($1) ORDER BY account_id ASC FOR UPDATE`.
4. **Hot-Account Striping (Solving High-TPS Contention):**
   - Only hot system/omnibus/mega-merchant accounts are striped (`fees:revenue:{asset}:shard_00..N`, `rail:{id}:settlement:{asset}:shard_00..N`, `treasury:fx_pool:{asset}:shard_00..N`), hashed deterministically by `payment_id` (`account.StripedCode`). Normal user accounts stay single-row.
   - **Reading total balance:** Rolled up via `SUM(posted_balance) WHERE code LIKE '<prefix>%'` (`account.Repo.GetTotalBalanceByPrefix`, < 0.2ms for 32 shards) or cached in Redis.
   - **Spending combined balance across shards:**
     - *Pattern A (Sweep to Master — best for mega-merchants):* High-TPS pay-ins credit `incoming:shard_00..31`; a periodic/on-demand sweeper consolidates shards into a single `master` account, which low-frequency payouts debit.
     - *Pattern B (Multi-Shard Gather Debit):* Lock shards in ascending `account_id` order and greedily debit across shards in one atomic balanced journal entry.
     - *Pattern C (Overdraft-Allowed Shards + Netting — best for internal rail omnibus accounts):* Shards allow temporary negative balances; only the cross-shard sum represents the bank omnibus balance.
5. **Database Scaling & Cold Storage Archiving (Hot → Cold S3 Pipeline):**
   - **Read Replicas & PgBouncer:** Route `GetBalance`, `GetPayment`, `ListRails`, and `reconciler` queries to read replicas; run PgBouncer (transaction pooling) in front of PostgreSQL as `server`/`worker` pods scale horizontally.
   - **Time-Range Partitioning:** Monthly `RANGE (created_at)` partitions for `postings` / `journal_entries`; daily partitions for operational tables (`outbox_events`, `idempotency_keys`, safe to drop after 7–30 days).
   - **Zero-Downtime S3 Archiving (Never Lose Financial Data):**
     1. Checkpoint monthly closing balances in `account_balance_snapshots`.
     2. `ALTER TABLE postings DETACH PARTITION postings_YYYY_MM CONCURRENTLY;` (zero table lock).
     3. Export detached partition to compressed **Apache Parquet** + SHA-256 manifest → upload to **S3** with **S3 Object Lock (WORM / Compliance Mode)** and lifecycle transition to **Glacier Instant Retrieval / Deep Archive**.
     4. Verify `row_count`, `SUM(DEBIT) == SUM(CREDIT)`, and checksum on S3 before running `DROP TABLE postings_YYYY_MM;` locally. Auditors query S3 Parquet directly via **AWS Athena / DuckDB / Trino**.
   - **Horizontal App & Tenant DB Sharding (Simulated in `docker-compose.scale.yml`):** Application-level tenant shard router (`internal/store/shard.go`, `fnv32a(tenant_id) % N`) wired via `ShardInterceptor` routes each tenant's transactions transparently to its owning PostgreSQL shard (`DATABASE_SHARD_DSNS`), with **Envoy L7 HTTP/2** load balancing gRPC across multiple stateless `payments-server` replicas (`make scale-up && make perf-scale`).
6. **Two-Phase Holds (Pending → Settled):** Outbound payments first move funds from `user:available` to `user:pending` (Step 1: Reserve). Only upon rail finality does a second entry move `user:pending` → `rail:settlement` (Step 2: Capture). On failure, a compensating entry moves `user:pending` → `user:available` (Release).

---

## 4. Extensible Rail Adapter Architecture

To seamlessly plug in new **bank APIs, hosted bank payment pages, and stablecoin networks**, all external integrations implement a unified `RailAdapter` contract.

### 4.1 Core `RailAdapter` Interface (Go)

```go
type RailType string

const (
	RailTypeBankAPI        RailType = "BANK_API"
	RailTypeBankHostedPage RailType = "BANK_HOSTED_PAGE"
	RailTypeStablecoin     RailType = "STABLECOIN"
)

type RailCapabilities struct {
	RailID                     string
	RailType                   RailType
	SupportedAssets            []string // e.g. ["USD"] or ["USDC_BASE"]
	SupportsPayin              bool
	SupportsPayout             bool
	SupportsHostedRedirect     bool     // True for bank pages / Open Banking / UPI intent
	SupportsReversal           bool
	SettlementModel            string   // "INSTANT" | "BATCH" | "ONCHAIN_FINALITY"
	EstimatedSettlementSeconds int
}

type RailAdapter interface {
	Capabilities() RailCapabilities

	// Validate bank account (IBAN/routing/SWIFT) or wallet address (checksum/chain)
	ValidateDestination(ctx context.Context, dest RailDestination) error

	// Outbound payout: MUST pass deterministic ExternalRef for rail-side idempotency
	InitiatePayout(ctx context.Context, req PayoutRequest) (RailSubmissionResult, error)

	// Inbound payin: returns bank transfer instructions, hosted bank page URL, or deposit address
	InitiatePayin(ctx context.Context, req PayinRequest) (PayinInstructions, error)

	// Active status polling fallback when webhooks are delayed/missed
	GetTransferStatus(ctx context.Context, externalRef string) (RailStatus, error)

	// Verify signature & normalize provider webhook into canonical RailEvents
	ParseWebhook(ctx context.Context, headers http.Header, rawBody []byte) ([]RailEvent, error)
}
```

### 4.2 Banking Rail & Hosted Bank Page Specifics
- **Hosted Bank Pages (Open Banking PIS, Bank Redirects, UPI):**
  - `InitiatePayin()` returns `{ Type: "HOSTED_REDIRECT", RedirectURL, ExpiresAt, ReferenceCode }`.
  - The orchestrator moves payment to `AWAITING_CUSTOMER_ACTION`.
  - Return redirects are treated as **untrusted UI signals only**; ledger credit occurs strictly upon signed server-to-server webhook or verified status poll.
- **Batch & Asynchronous Settlement (ACH, SEPA, SWIFT):**
  - Supports cut-off windows, ISO 20022 (`pain.001` outbound, `camt.053` / `camt.054` statements), and NACHA return codes (e.g., `R01` Insufficient Funds, `R03` No Account).
  - Late returns (e.g., ACH return at T+2 after funds were credited) trigger an automated **Return/Chargeback Saga** that debits `user:available` (allowing negative balance / receivable if already withdrawn) and alerts risk operations.

### 4.3 Stablecoin Rail Specifics
- **Chain & Custody Abstraction:**
  - Private keys are never stored in application servers or environment variables. Signing is delegated to an **MPC/HSM Custody Provider** (e.g., Fireblocks, Turnkey, AWS KMS) with policy rules (whitelists, velocity caps).
- **Nonce & Gas Management:**
  - Dedicated per-wallet transaction queue with deterministic nonce allocation, EIP-1559 fee bumping (RBF) for stuck transactions, and gas-wallet low-balance alerts.
  - Blockchain gas fees are explicitly booked in the ledger (`DEBIT fees:network_expense:ETH`, `CREDIT rail:eth_gas_wallet:ETH`).
- **Finality & Reorg Safety:**
  - Deposits are only credited to `user:available` after chain-specific finality thresholds (e.g., Ethereum finalized epoch / 12+ confirmations, Base L1-safe/finalized, Solana `finalized` commitment). Unconfirmed deposits may be surfaced in `user:pending`.
- **On-Chain Compliance:**
  - Every inbound deposit address and outbound destination wallet is screened via KYT (e.g., Chainalysis / TRM Labs) and Travel Rule messaging (IVMS-101) where required.

### 4.4 Smart Rail Router, Health Scoring & Safe Failover

When multiple rails serve the same corridor (e.g., Bank Gateway A vs. Bank Gateway B, FedNow vs. ACH, or USDC on Base vs. Solana), the **Rail Router** dynamically selects the optimal rail and handles failover during outages to maximize payment success rates.

#### 1. Routing Pipeline (`Filter → Score → Select`)
1. **Hard Filters (Eligibility):**
   - Supports `(source_asset, dest_asset, destination_type)` and transfer amount within rail min/max bounds.
   - Within operating hours / bank cut-off window (or eligible for next-day batch if allowed by payment SLA).
   - Circuit breaker is not `OPEN` (unless in `HALF_OPEN` probe budget).
2. **Dynamic Weighted Scoring:** Eligible rails are ranked by a configurable composite score:
   $$\text{Score}(r) = w_1 \cdot \text{SR}_{\text{EWMA}}(r) - w_2 \cdot \text{NormCost}(r) - w_3 \cdot \text{NormLatency}(r) + w_4 \cdot \text{Priority}(r)$$
   - **`SR_EWMA`:** Exponentially weighted moving average of real-time success rate, updated from rail responses and webhook outcomes.
   - **Canary / Traffic Splitting:** Supports percentage-based routing rules (e.g., route 5% to a newly onboarded bank rail) and tenant-level overrides.

#### 2. Per-Rail Circuit Breaker
- **`CLOSED` (Healthy):** Normal traffic according to score.
- **`OPEN` (Degraded/Down):** Triggered automatically when consecutive hard failures exceed a threshold or sliding-window success rate drops below a floor. Traffic immediately shifts to backup rails.
- **`HALF_OPEN` (Probing):** After a cooldown (e.g., 30–60s), allows probe requests to test recovery; closes on success or re-opens on failure.

#### 3. Safe Failover Rules (Preventing Double Payouts)
> [!CAUTION]
> **Never fail over blindly on an ambiguous network timeout.** Failing over to Rail B when Rail A may have already accepted the request causes a **double payout**.

| Failure Type on Primary Rail (Rail A) | Safe to Auto-Failover to Rail B? | Required Action |
| :--- | :--- | :--- |
| **Definitive pre-execution error** (`503`, `429`, `RAIL_DOWN`, connection refused before write) | **Yes — Immediate** | Mark `leg_1` `FAILED`, create `leg_2` on Rail B with a new `external_ref`. Funds stay in `user:pending` (no duplicate debit). |
| **Definitive business/validation rejection** (invalid IBAN, closed account, sanctions block) | **No** | Fail payment immediately and release `user:pending` → `user:available`; another rail will also reject. |
| **Ambiguous error** (`504 Gateway Timeout`, TCP reset after send) | **No — Verify First** | Mark `leg_1` `STATUS_UNKNOWN`. Poll `GetTransferStatus(externalRef)` on Rail A with backoff. Only fail over to Rail B if Rail A definitively confirms `NOT_FOUND` or `FAILED`; otherwise escalate to `MANUAL_REVIEW`. |

---

## 5. Payment Orchestration & Cross-Border Flows

### 5.1 Payment State Machine

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> COMPLIANCE_PENDING
    COMPLIANCE_PENDING --> COMPLIANCE_REJECTED : Blocked
    COMPLIANCE_PENDING --> AWAITING_CUSTOMER_ACTION : Hosted Bank Page / Deposit
    COMPLIANCE_PENDING --> FUNDS_RESERVED : Direct Debit / Funded Wallet

    AWAITING_CUSTOMER_ACTION --> FUNDS_RESERVED : Pay-in Confirmed
    AWAITING_CUSTOMER_ACTION --> EXPIRED : TTL Elapsed

    FUNDS_RESERVED --> FX_CONVERTING : Cross-Border
    FUNDS_RESERVED --> SUBMITTED_TO_RAIL : Single-Currency

    FX_CONVERTING --> SUBMITTED_TO_RAIL : FX Leg Booked
    FX_CONVERTING --> COMPENSATING : FX Failed

    SUBMITTED_TO_RAIL --> SETTLING : Rail Accepted
    SUBMITTED_TO_RAIL --> COMPENSATING : Rail Rejected (Terminal)

    SETTLING --> COMPLETED : Finality Confirmed
    SETTLING --> COMPENSATING : Rail Returned / Failed
    SETTLING --> MANUAL_REVIEW : Ambiguous / Timeout

    COMPENSATING --> FAILED : Funds Released
    COMPLETED --> REVERSED : Late Return / Chargeback
```

### 5.2 Cross-Border Flow (Example: USD Bank → USDC Bridge → EUR SEPA)

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant API as Payment Orchestrator
    participant FX as FX Quote Engine
    participant Ledger as Double-Entry Ledger
    participant Stable as Stablecoin Rail (USDC)
    participant Bank as EU Bank Rail (SEPA)

    User->>API: POST /v1/quotes (1000 USD -> EUR)
    API->>FX: Lock rate & spread (TTL 60s)
    FX-->>User: quote_id (rate 0.92, fee 5 USD)

    User->>API: POST /v1/payments (Idempotency-Key, quote_id)
    API->>Ledger: Entry 1 (Reserve): Debit user:USD:avail 1000, Credit user:USD:pending 1000
    Ledger-->>API: Committed + Outbox Event

    Note over API,Ledger: Multi-Asset FX Bridge Entry (Balanced per asset)
    API->>Ledger: Entry 2 (FX & Fee):<br/>USD: Debit user:pending 1000 / Credit treasury:USD 995, fees:USD 5<br/>USDC: Debit treasury:USDC 995 / Credit rail:usdc:clearing 995
    API->>Stable: Move 995 USDC to EU Liquidity Partner (externalRef)
    Stable-->>API: Finalized on-chain (tx_hash)

    API->>Ledger: Entry 3 (EUR Payout Reserve):<br/>USDC: Debit rail:usdc:clearing 995 / Credit rail:usdc:settled 995<br/>EUR: Debit treasury:EUR 915.40 / Credit rail:sepa:clearing 915.40
    API->>Bank: initiatePayout(915.40 EUR, IBAN, externalRef)
    Bank-->>API: Webhook: SEPA_SETTLED

    API->>Ledger: Entry 4 (Finality):<br/>EUR: Debit rail:sepa:clearing 915.40 / Credit rail:sepa:settled 915.40
    API-->>User: Webhook: payment.completed
```

### 5.3 Failure & Compensation Policy (Saga)
- **Failure before FX execution:** Release `user:pending` → `user:available` atomically.
- **Failure after FX execution (e.g., destination bank rejects IBAN):**
  - Do **not** blindly reverse FX at a new market rate without policy definition.
  - Configurable per corridor: either (a) hold funds in destination currency / retry with corrected details, or (b) auto-unwind FX back to source currency with explicit slippage/loss posting to `fees:fx_slippage` (platform-absorbed or customer-disclosed).

---

## 6. Payment System Best Practices

### 6.1 End-to-End Idempotency
1. **API Layer:** All mutating endpoints (`POST /v1/accounts`, `POST /v1/payments`, etc.) require an `Idempotency-Key` header.
2. **Defense-in-Depth (Redis + PostgreSQL):**
   - **Redis** `SET NX EX` fast-path lock blocks concurrent stampedes in sub-millisecond latency.
   - **PostgreSQL** `idempotency_keys(tenant_id, endpoint, key)` stores the SHA-256 `request_hash` and cached response durably:
     - Same key + **same hash** + `COMPLETED` → replay original HTTP status & response body.
     - Same key + **same hash** + `IN_PROGRESS` → return `409 Conflict` with `Retry-After`.
     - Same key + **different hash** → return `422 Unprocessable Entity`.
3. **Downstream Rail Idempotency:** Every rail submission passes a deterministic `external_ref` (derived from `payment_id` + `leg_index`).

### 6.2 Transactional Outbox & Inbox
- **Outbox:** Whenever a payment state or journal entry is committed, an event row is inserted into `outbox_events` in the **exact same PostgreSQL transaction**. A relay worker (`SELECT ... FOR UPDATE SKIP LOCKED`) publishes to **Apache Kafka** partitioned by `aggregate_id` (`payment_id`) with exponential backoff retries.
- **Inbox:** All consumers and webhook handlers record processed `(rail_id, provider_id)` in `inbox_events` within the same DB transaction as their side effects, guaranteeing **effectively-once processing**.

### 6.3 3-Way Reconciliation Engine
Runs continuously (streaming for stablecoins/instant rails) and daily (T+1 batch for ACH/SEPA/SWIFT):
1. **Internal Ledger** (`rail:*:settlement` postings)
2. **External Provider / Bank Statement** (`camt.053`, bank API ledger, PSP payout report)
3. **On-Chain State** (RPC balance & transfer logs for stablecoin hot/omnibus wallets)

Breaks are categorized automatically:
- `TIMING_DIFFERENCE` (in-flight < SLA window) → monitor, auto-clears.
- `FEE_MISMATCH` (provider charged unexpected fee) → auto-post to `fees:variance` if below threshold, else alert.
- `UNMATCHED_EXTERNAL_CREDIT` → credit `suspense:{rail}` and open ops ticket.
- `MISSING_EXTERNAL_EXECUTION` / `DUPLICATE` → P0 page to on-call engineering & finance ops.

### 6.4 Security, Compliance & Auditability
- **Compliance Pipeline:** Pluggable pre-flight checks (KYC/KYB status, sanctions/PEP screening, per-user/per-corridor velocity limits, on-chain KYT). Supports synchronous `ALLOW`/`DENY` and asynchronous `REVIEW`.
- **Webhook Security:**
  - Outbound webhooks signed with HMAC-SHA256 (`X-Signature: t=<unix_ts>,v1=<hex_sig>`), exponential backoff with jitter, and Dead Letter Queue (DLQ) with manual replay.
  - Inbound webhooks verified against provider signatures + timestamp window ($\le 5\text{ min}$) + IP allowlist where supported.
- **Data Protection:** PII encrypted at rest via envelope encryption (KMS), masked in logs, and segregated from immutable ledger tables.
- **Audit Trail:** Append-only `payment_status_history` and audit logs capturing actor, action, resource, and trace ID.

### 6.5 Observability & Financial Invariants
- **Continuous Invariant Checks:** Global zero-sum check (`SUM(debits) - SUM(credits) == 0` per `asset_code`), materialized balance drift check, and stuck-state detector.
- **Structured Logging & Tracing:** JSON `slog` logs with `request_id`, `payment_id`, `journal_entry_id`, `rail_id` propagated across API, Outbox, Kafka, and Rail Adapters.

---

## 7. Core API Design (Modular gRPC + Ops/Webhook HTTP)

All core APIs are defined as modular Protobuf v3 contracts under `proto/` (`gen/` is gitignored and generated on demand via `make proto` / `buf generate`). Mutating RPCs require `authorization: Bearer <jwt>` and `idempotency-key` in gRPC metadata.

### gRPC Services (`:9090`)
| Service & Proto | RPC | Purpose | Idempotent |
| :--- | :--- | :--- | :--- |
| `ledger.v1.LedgerService` (`proto/ledger/v1/ledger.proto`) | `CreateAccount` | Create a ledger account for a tenant and asset | `idempotency-key` |
| `ledger.v1.LedgerService` | `Deposit` | Credit account via balanced double-entry journal | `idempotency-key` |
| `ledger.v1.LedgerService` | `GetBalance` | Fetch O(1) materialized account balance | Yes (Read) |
| `payment.v1.PaymentService` (`proto/payment/v1/payment.proto`) | `CreatePayment` | Initiate domestic, stablecoin, or cross-border payment (compliance + locked quotes + fees) | `idempotency-key` |
| `payment.v1.PaymentService` | `CreatePayin` | Initiate inbound Hosted Bank Page redirect or Stablecoin deposit flow | `idempotency-key` |
| `payment.v1.PaymentService` | `RefundPayment` | Reverse settled & reserve journal entries immutably (`COMPLETED → REVERSED`) | `idempotency-key` |
| `payment.v1.PaymentService` | `GetPayment` | Fetch payment state, legs, and rail references | Yes (Read) |
| `quote.v1.QuoteService` (`proto/quote/v1/quote.proto`) | `CreateQuote` | Lock a TTL-bound FX rate & platform fee quote | `idempotency-key` |
| `quote.v1.QuoteService` | `GetQuote` | Fetch a locked FX quote | Yes (Read) |
| `rail.v1.RailService` (`proto/rail/v1/rail.proto`) | `ListRails` | List registered bank & stablecoin rail capabilities | Yes (Read) |
| `grpc.health.v1.Health` | `Check` / `Watch` | Standard Kubernetes gRPC health probe | Yes (Read) |

### Ops & Webhook HTTP Endpoints (`:8080`)
| Method & Path | Owner | Purpose |
| :--- | :--- | :--- |
| `GET /healthz` | `internal/health` | Liveness probe |
| `GET /readyz` | `internal/health` | Readiness probe (pings PostgreSQL & Redis) |
| `GET /metrics` | `internal/health` | Prometheus / Grafana metrics scrape endpoint |
| `POST /v1/webhooks/rails/{rail_id}` | `internal/webhook` | HMAC-SHA256 verified bank/chain webhook ingress (5-min replay window + inbox dedup + async settlement) |

---

## 8. Confirmed Tech Stack & Phased Roadmap

### Tech Stack (v1)
- **Language & Runtime:** **Go 1.23+** (`google.golang.org/grpc`, `buf`, `golang.org/x/sync/errgroup`)
- **Primary Database & ORM:** **PostgreSQL 16+** via **GORM** (`VARCHAR(14)` IDs, `NUMERIC(38,0)` minor units via `pkg/types.BigInt`, `JSONB` via `pkg/types.JSONMap`, deferred zero-sum constraint trigger)
- **Migrations:** **Goose v3** (`pressly/goose/v3`) with modular Go migrations in `migrations/` run via dedicated `cmd/migrate` binary
- **Config, Logging, Validation & Auth:** **Koanf** (layered TOML `base.toml` → `{local,staging,prod}.toml` → `PAYMENTS_*` env), **Zap** (`go.uber.org/zap`), **Ozzo Validation** (`ozzo-validation/v4` + `shopspring/decimal`), **JWT** (`golang-jwt/jwt/v5`)
- **Security & Encryption:** **JWT** (`golang-jwt/jwt/v5`), **HMAC-SHA256** webhook signature verification (5-min replay window), **AES-256-GCM** PII envelope encryption (`pkg/crypto` + `types.EncryptedJSON[T]`), and per-tenant **Redis** rate limiting
- **Observability:** **Prometheus** (`/metrics`) + pre-provisioned **Grafana** dashboard (`payments-overview.json`), continuous ledger invariant reconciler (`internal/reconciler`), `x-trace-id` propagation across gRPC → Zap → Outbox → Kafka, and gRPC/HTTP health probes
- **Cache & Event Streaming:** **Redis 7** (fast-path idempotency locks + rate limiting) + **Apache Kafka** (fed via `cmd/worker` PostgreSQL Outbox `SKIP LOCKED` relay)
- **Deployment, CI & Scaling:** Unified multi-stage **Docker** image with PID-1 `entrypoint.sh` (`server`, `worker`, `migrate`), `cmd/tokengen` (`make token`), `.github/workflows/ci.yml`, `mockgen`, and `.golangci.yml`

### Phased Delivery Plan
1. **Phase 1 (Implemented) — Core Ledger, Modular gRPC & Production Foundation:** Strict SRP vertical-slice entities (`ledger/{account,journal,posting}`, `payment/{payments,legs,history}`, `quote`, `health`, `webhook`, `reconciler`), unified Entity+GORM models with AES-256-GCM PII encryption, hot-account striping + scaling migration `00005`, modular Protobuf/gRPC (`buf`), Goose Go migrations (`cmd/migrate`), Koanf TOML, Zap, Ozzo, JWT + Redis rate limiter + transparent protobuf idempotency replay + `x-trace-id` → Kafka, HMAC webhook verification + async settlement + ambiguous-leg poller (`cmd/worker`), Smart Router + Circuit Breaker, pre-provisioned Prometheus/Grafana, CI workflow, and 11 race-tested test suites.
2. **Phase 2 — Compliance Pipeline & Outbound Merchant Webhooks:** Pluggable KYC/KYT/velocity `CompliancePipeline`, Kafka consumer delivering signed outbound merchant webhooks with DLQ, and `CreatePayin` / `RefundPayment` RPCs.
3. **Phase 3 — Live Rail Integrations & Cold Archival:** Real sandbox bank/stablecoin custody adapters, hot-account shard sweeper job, and automated S3 Parquet (WORM) partition archiver.
