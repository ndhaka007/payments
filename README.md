# Payments & Double-Entry Ledger Engine

An extensible, production-ready Go payments platform supporting **domestic banking rails**, **hosted bank payment pages**, **stablecoin networks**, and **cross-border payments**—backed by an immutable **double-entry bookkeeping ledger**.

---

## What It Does

This platform decouples **core accounting** from **external money movement**:

1. **Tracks every cent/token in an immutable double-entry ledger** where every transaction is balanced ($\sum \text{DEBIT} = \sum \text{CREDIT}$ per asset) and enforced at both the Go and PostgreSQL trigger levels.
2. **Orchestrates multi-step payment lifecycles** using a Finite State Machine and Saga pattern—reserving funds first (two-phase hold), routing to the healthiest payment rail, settling on confirmation, or automatically releasing funds on failure.
3. **Plugs in new banks or blockchains without touching core code** via a standardized `RailAdapter` Strategy + Factory + Singleton Registry, with a Smart Router and per-rail Circuit Breakers to maximize payment success rates.
4. **Bridges cross-border corridors** (e.g., Fiat `USD` → Stablecoin `USDC_BASE` → Fiat `EUR`/`INR`) with locked FX quotes (`QuoteService`) and multi-asset Treasury FX pool postings.

---

## Features Out of the Box

### Financial Integrity & Double-Entry Ledger
- **Strict Zero-Sum Bookkeeping:** Enforced in Go (`posting.ValidateBalanced`) and at PostgreSQL `COMMIT` time via a `DEFERRABLE INITIALLY DEFERRED` constraint trigger.
- **Exact Minor-Unit Math:** Zero floating-point arithmetic anywhere—uses `NUMERIC(38,0)` + `big.Int` (`pkg/types.BigInt`) for balances/postings and `shopspring/decimal` for FX quotes.
- **Append-Only Auditability:** `journal_entries` and `postings` are immutable; corrections and refunds post offsetting reversal entries linked via `reverses_entry_id`.
- **Deadlock-Free Concurrency:** Account rows are locked in ascending lexicographical `account_id` order (`SELECT ... FOR UPDATE`), with overdraft protection and optimistic locking on payments.
- **Compact `VARCHAR(14)` Entity IDs:** Cryptographically random base62 prefixed IDs (`ac_`, `py_`, `lg_`, `je_`, `qt_`) generated application-side for deterministic rail propagation.

### Extensible Rails & Smart Routing
- **Pluggable Rail Architecture:** Implement one `RailAdapter` interface and register a factory to add any bank API, hosted bank redirect page (Open Banking / UPI), or stablecoin chain.
- **Smart Rail Router:** `Filter → Score → Select` using sliding-window EWMA success rate, fee, latency, and priority.
- **Per-Rail Circuit Breakers:** Automatic `CLOSED → OPEN → HALF_OPEN` protection that shifts traffic to backup rails during bank/RPC outages.
- **Double-Payout-Safe Failover:** Auto-fails over immediately on definitive pre-execution errors (`503`/`429`), compensates on business rejections, and escalates ambiguous `504`/network timeouts to `STATUS_UNKNOWN` for safe background polling (`PollUnknownLegs`).
- **Pre-Wired Sandbox Rails:** Primary & backup US Bank ACH rails, EU/IN Hosted Bank Page rail, and `USDC_BASE` / `USDC_SOL` stablecoin rails.

### Cross-Border FX, Compliance & Full Payment Lifecycle
- **Pre-Flight Compliance Pipeline (`internal/compliance/`):** Pluggable Chain of Responsibility (`SanctionsRule`, `AmountLimitRule` with `REVIEW` + `DENY` thresholds, Redis `VelocityRule`) evaluated before locking funds.
- **FX Quote Engine (`QuoteService`):** Locks TTL-bound exchange rates and platform fees (bps) with single-use atomic consumption, enforced in `payment.Core.Execute` with explicit `fees:revenue` double-entry postings.
- **Inbound Pay-Ins & Refunds:** `CreatePayin` (Hosted Bank Page `RedirectURL` & Stablecoin deposit address → `AWAITING_CUSTOMER_ACTION` → settled via `PAYIN_CONFIRMED` webhook) and `RefundPayment` (immutable reversing journal entries → `REVERSED`).
- **Async Webhook Settlement & Outbound Merchant Notifier:** Inbound webhooks are HMAC-verified and inbox-deduplicated; outbound `payment.*` Kafka events are consumed by `internal/notifier/` and delivered as HMAC-SHA256 signed HTTP callbacks with retries + Kafka DLQ (`payments.events.dlq`).
- **Hot-Account Shard Sweeper:** `ledger.Core.SweepShardsToMaster` periodically consolidates striped `shard_00..07` balances into `:master` in one atomic balanced journal entry.

### Production Reliability, Security & Observability
- **Defense-in-Depth Idempotency:** Redis fast-path distributed locks + PostgreSQL durable replay store with SHA-256 payload mismatch detection and **transparent protobuf replay** on gRPC retries.
- **PII Encryption at Rest (`pkg/crypto`):** Sensitive payment destination details (IBAN, account/routing numbers, beneficiary names) are transparently encrypted with **AES-256-GCM** (`types.EncryptedJSON[T]`) before writing to PostgreSQL, with `crypto.Mask()` for safe log redaction.
- **HMAC-SHA256 Webhook Security:** Inbound rail webhooks verify `X-Signature: t=<ts>,v1=<sig>` with constant-time comparison and a 5-minute replay window before inbox deduplication and async settlement.
- **Per-Tenant Redis Rate Limiting & `x-trace-id` Correlation:** Fixed-window Redis rate limiter (`codes.ResourceExhausted`) + end-to-end `x-trace-id` propagated across gRPC → Zap logs → Outbox → Kafka headers.
- **Hot-Account Striping & Continuous Ledger Reconciler:** High-TPS system accounts (`fees:revenue`, `rail:*:settlement`, `treasury:fx_pool`) are striped across 8 shards (`account.StripedCode`), and `cmd/worker` continuously verifies zero-sum & balance-drift invariants into Prometheus (`payments_ledger_invariant_violations`).
- **Transactional Outbox → Kafka:** Events are committed in the same DB transaction as ledger/payment mutations and relayed to Apache Kafka by an independently scalable `cmd/worker` binary (`FOR UPDATE SKIP LOCKED` + exponential backoff).
- **JWT Auth & Ozzo Validation:** `golang-jwt/jwt/v5` unary interceptor (`make token` to mint a local dev JWT) plus co-located `ozzo-validation` rules under every entity.
- **Pre-Provisioned Prometheus & Grafana:** Built-in `GET /healthz`, `GET /readyz`, gRPC `grpc.health.v1.Health`, and `GET /metrics` with a pre-provisioned Grafana `Payments Overview` dashboard in Docker Compose.
- **Clean Deployment, Migrations & CI:** Modular Protobuf/gRPC (`buf`, `gen/` gitignored), 5 Goose v3 Go migrations (`cmd/migrate`), layered Koanf TOML configs, Zap logging, `mockgen`, `.golangci.yml`, GitHub Actions CI (`.github/workflows/ci.yml`), and a PID-1 multi-role `entrypoint.sh` (`server` | `worker` | `migrate`).

---

## Documentation & API Testing
- [docs/TECH_SPEC_V1.md](docs/TECH_SPEC_V1.md) — **Version 1.0 Technical Specification** (architecture, double-entry ledger, schema, rail adapters, smart router, cross-border flows, best practices).
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Strict SRP vertical-slice repo layout, 3-bucket table mental model, and LLD patterns.
- [postman/README.md](postman/README.md) — Postman collection ([HTTP Ops & auto-signed HMAC webhooks](postman/payments_ops_and_webhooks.postman_collection.json)), [local environment](postman/local.postman_environment.json), and gRPC Server Reflection payloads.

---

## Tech Stack
- **Language & API:** Go 1.23+, Modular Protobuf v3 / gRPC (`buf`, `gen/` generated on demand)
- **Database & Migrations:** PostgreSQL 16+, GORM (unified `Entity` models via `pkg/types`), Goose v3 Go migrations (`cmd/migrate`)
- **Config, Logging, Validation & Auth:** Koanf (layered TOML), Zap, Ozzo Validation, `shopspring/decimal`, JWT (`golang-jwt/jwt/v5`)
- **Cache, Streaming & Observability:** Redis 7, Apache Kafka (KRaft), Prometheus, Grafana
- **Containers:** Docker & Docker Compose with multi-role `entrypoint.sh`

---

## Setup & Running Locally

### Prerequisites
- **Go 1.23+**
- **Docker & Docker Compose**

### 1. Generate Protobuf / gRPC Stubs
`gen/` is gitignored and generated on demand via Buf (no local `protoc` required):
```bash
make proto
```

### 2. Run Unit Tests (with Race Detector)
```bash
make test
```

### 3. Boot the Full Stack in Docker
Starts PostgreSQL, Redis, Kafka, runs Goose Go migrations once (`migrate`), and starts `server`, `worker`, `prometheus`, and `grafana`:
```bash
make up
```

### 4. Local Ports & Endpoints

| Service / Endpoint | URL / Port | Purpose |
| :--- | :--- | :--- |
| **gRPC API** (`Ledger`, `Payment`, `Quote`, `Rail`, `Health`) | `localhost:9090` | Primary API (gRPC reflection enabled for `grpcurl` / Postman) |
| **HTTP Liveness / Readiness** | `http://localhost:8080/healthz` & `/readyz` | Process liveness & PostgreSQL/Redis readiness |
| **Prometheus Metrics** | `http://localhost:8080/metrics` | Application & gRPC Prometheus scrape endpoint |
| **Inbound Rail Webhooks** | `POST http://localhost:8080/v1/webhooks/rails/{rail_id}` | External bank/chain webhook ingress |
| **Prometheus UI** | `http://localhost:9091` | Live metric queries |
| **Grafana UI** | `http://localhost:3000` | Dashboards (`admin` / `admin`) |
| **PostgreSQL / Redis / Kafka** | `5432` / `6379` / `9092` | Core infrastructure |

### 5. Useful Commands

```bash
# Mint a local dev JWT for grpcurl / Postman testing
make token

# Inspect or run Goose migrations directly against local Postgres
make migrate-status
make migrate-up
make migrate-down

# Run PostgreSQL integration tests (requires Postgres running via Docker)
docker compose up -d postgres
go test -v -tags=integration ./internal/ledger/...

# Generate gomock mocks & run linter
make mocks
make lint

# Run multi-profile live gRPC performance benchmarks (writes timestamped report to testing/perf/)
make perf

# Simulate horizontal app scaling (3 servers + Envoy L7) + 2 PostgreSQL shards
make scale-up
make perf-scale
make scale-down

# Build all binaries locally (bin/payments-{server,worker,migrate})
make build

# Tear down single-node Docker stack & volumes
make down
```

---

## Measured Performance (Single-Node vs. Horizontally Scaled)

Measured live via `make perf` ([single-node report](testing/perf/2026-12-16-015215-perf-result.md)) and `make perf-scale` ([scaled 3-server + Envoy + 2-shard report](testing/perf/2026-12-16-020409-scale-perf-result.md)):

| Load Profile | 1 Server + 1 Postgres | 3 Servers (Envoy) + 2 Postgres Shards | Notes |
| :--- | :---: | :---: | :--- |
| **`Deposit` (32 clients)** | 1,096 TPS *(p95 84.6ms)* | **2,502.5 TPS** *(p95 **24.1ms**)* | **+128% TPS, 3.5× faster p95** (sharding eliminates lock contention) |
| **`GetBalance` (O(1) Reads)** | **18,313 RPS** *(128w, p95 15.1ms)* | 11,131 RPS *(64w, p95 14.5ms)* | 12 containers sharing 1 local laptop CPU/SSD |
| **`Idempotency Replay Storm`** | **13,440 RPS** *(64w, p95 12.2ms)* | 9,365 RPS *(64w, p95 19.2ms)* | Transparent protobuf replay under 64 concurrent clients |
| **`Mixed Workload` (70/20/10)** | **3,368 RPS** *(64w, p95 67.4ms)* | 2,561 RPS *(64w, p95 96.7ms)* | Real-world mix of reads, domestic & cross-border payments |
| **`CreatePayment` Domestic USD** | **1,481 TPS** *(128w, 8-shard striped)* | 1,287 TPS *(32w, p95 40.5ms)* | Full saga + compliance + AES-256-GCM PII + Kafka outbox |
| **`Cross-Border` (Quote+Payment)** | **939 flows/s** *(1,878 RPC/s)* | 807 flows/s *(1,614 RPC/s)* | Verified ~50/50 row split across `postgres-shard-0` & `shard-1` |
