# Payments & Double-Entry Ledger Architecture

## 1. Repository Layout (Strict SRP Vertical Slices)

Every domain entity owns strictly its own table and follows a consistent file structure:
- **`entity.go`**: Single unified domain + GORM model (`pkg/types` handles `NUMERIC(38,0)` and `JSONB` with zero duplicate `*Row` structs).
- **`validator.go`**: Co-located `ozzo-validation` rules for that entity.
- **`repo.go`**: Persistence strictly for that entity's table (with `//go:generate mockgen`).
- **`core.go`**: Domain business logic (or atomic cross-repo coordinator using `store.TxManager.WithinTx`).
- **`server.go`**: Domain gRPC service implementation (`LedgerService`, `PaymentService`, `RailService`).

```text
payments/
├── cmd/
│   ├── server/main.go                # gRPC (:9090) + Health/Prometheus/Webhook HTTP (:8080) via errgroup
│   ├── worker/main.go                # Kafka Outbox Relay + Ledger Invariant Reconciler + Ambiguous-Leg Poller
│   ├── migrate/main.go               # Dedicated PostgreSQL Goose v3 migration CLI
│   └── tokengen/main.go              # Local dev JWT minter (`make token`)
├── configs/
│   ├── base.toml                     # Shared defaults (DB, Redis, Kafka, JWT, Webhook HMAC, PII AES key, Rate Limit)
│   ├── local.toml / staging.toml / prod.toml
│   ├── prometheus.yml                # Prometheus scrape config
│   ├── envoy.yaml                    # Envoy L7 HTTP/2 gRPC load balancer (3 server replicas)
│   └── grafana/                      # Pre-provisioned Prometheus datasource & Payments Overview dashboard
├── proto/                            # Modular Protobuf v3 contracts (gen/ is gitignored, built via `make proto`)
│   ├── common/v1/money.proto         #   Shared Money & Destination types
│   ├── ledger/v1/ledger.proto        #   LedgerService
│   ├── payment/v1/payment.proto      #   PaymentService
│   ├── quote/v1/quote.proto          #   QuoteService
│   └── rail/v1/rail.proto            #   RailService
├── migrations/                       # Modular Go-based Goose v3 migrations (up + down)
│   ├── 00001_create_ledger_tables.go
│   ├── 00002_create_payment_tables.go
│   ├── 00003_create_journal_and_postings.go
│   ├── 00004_create_reliability_tables.go
│   └── 00005_scaling_indexes_and_snapshots.go
├── pkg/
│   ├── crypto/                       # AES-256-GCM PII encryption + Mask() log redaction
│   ├── id/                           # 14-char base62 ID generator (VARCHAR(14))
│   ├── logger/                       # Process-wide Zap logger (Singleton)
│   ├── money/                        # Exact big.Int minor-unit arithmetic (zero floats)
│   ├── trace/                        # x-trace-id correlation across gRPC -> Zap -> Outbox -> Kafka
│   ├── types/                        # GORM Scanner/Valuer (BigInt, JSONMap, EncryptedJSON[T])
│   └── validate/                     # Shared Ozzo rules (EntityID, AssetCode, PositiveMinorUnits, DecimalRate)
├── internal/
│   ├── config/                       # Koanf layered TOML + env config loader (Singleton)
│   ├── auth/                         # JWT signing & verification (golang-jwt/jwt/v5)
│   ├── compliance/                   # Chain-of-Responsibility pre-flight checks (Sanctions, Limits, Redis Velocity)
│   ├── notifier/                     # Kafka consumer -> HMAC-SHA256 signed outbound merchant webhooks + DLQ
│   ├── store/                        # GORM pool + Unit-of-Work TxManager + Tenant ShardRouter (`shard.go`)
│   ├── grpcserver/                   # Thin gRPC bootstrapper + Recovery/Trace/Zap/JWT/Shard/RateLimit/Idempotency interceptors
│   ├── health/                       # Liveness (/healthz), Readiness (/readyz), gRPC Health, Prometheus (/metrics)
│   ├── webhook/                      # HMAC-SHA256 verified bank/chain webhook ingress + inbox_events repo
│   ├── reconciler/                   # Continuous zero-sum & balance-drift verifier -> Prometheus gauge
│   ├── idempotency/                  # Redis fast distributed lock + PostgreSQL durable replay store
│   ├── outbox/                       # Transactional Outbox poller (FOR UPDATE SKIP LOCKED) -> Kafka (with x-trace-id)
│   ├── quote/                        # entity.go, validator.go, repo.go, core.go (shopspring/decimal), server.go
│   ├── ledger/
│   │   ├── account/                  #   entity.go, validator.go, repo.go, core.go, striping.go
│   │   ├── journal/                  #   entity.go, validator.go, repo.go
│   │   ├── posting/                  #   entity.go, validator.go, repo.go
│   │   ├── core.go                   #   Atomic double-entry coordinator (WithinTx)
│   │   └── server.go                 #   LedgerService gRPC server
│   ├── payment/
│   │   ├── payments/                 #   entity.go (EncryptedJSON PII), state_machine.go, validator.go, repo.go, core.go
│   │   ├── legs/                     #   entity.go, validator.go, repo.go, core.go
│   │   ├── history/                  #   entity.go, repo.go
│   │   ├── core.go                   #   Saga Orchestrator (Quote -> Reserve -> Route -> Failover -> Settle/Compensate)
│   │   └── server.go                 #   PaymentService gRPC server
│   └── rail/
│       ├── adapter.go                #   Strategy interface (RailAdapter) + typed FailureClass
│       ├── registry.go               #   Singleton Registry + Factory for pluggable rails
│       ├── circuit_breaker.go        #   Per-rail Circuit Breaker (CLOSED / OPEN / HALF_OPEN) + EWMA
│       ├── router.go                 #   Smart Router (Filter -> Score -> Select)
│       ├── bank_mock.go              #   Concrete Strategy: Banking API + Hosted Bank Page
│       ├── stablecoin_mock.go        #   Concrete Strategy: Stablecoin (USDC_BASE, USDC_SOL)
│       └── server.go                 #   RailService gRPC server
├── postman/                          # Postman collection (Ops + auto-signed HMAC webhooks), local env & gRPC guide
├── testing/
│   └── perf/                         # Multi-profile gRPC load tester (`make perf`) + timestamped perf reports
├── .github/workflows/ci.yml          # Automated CI (buf lint/gen, go test -race, build, golangci-lint)
├── buf.yaml & buf.gen.yaml           # Buf linting & on-demand code generation
├── .golangci.yml                     # Strict static analysis (errcheck, exhaustive, sqlclosecheck, etc.)
├── entrypoint.sh                     # Multi-role PID-1 entrypoint (`server` | `worker` | `migrate`)
├── Dockerfile                        # Multi-stage build (runs `buf generate` + builds all 3 binaries)
├── docker-compose.yml                # Single-node dev stack (Postgres, Redis, Kafka, migrate, server, worker, Prometheus, Grafana)
├── docker-compose.scale.yml          # Scaled simulation (Envoy L7 + 3 servers + 2 Postgres shards + 2 workers)
└── Makefile                          # Dev & perf targets (up, scale-up, proto, token, perf, perf-scale, test, lint, build)
```

---

## 2. How the Tables Fit Together (3-Bucket Mental Model)

### Bucket A — The Money (Double-Entry Ledger) — *"Who owns how much?"*
1. **`assets`**: Dictionary of currencies/tokens (`USD`, `EUR`, `INR`, `USDC_BASE`, `USDC_SOL`) and decimals.
2. **`accounts`**: Buckets of money (`user:u1:available:USD`, `hold:...:pending:USD`, `rail:bank:settlement:USD`).
3. **`account_balances`**: Materialized O(1) balance rows locked in ascending `account_id` order (`FOR UPDATE`).
4. **`journal_entries`**: One immutable receipt per money movement (`RESERVE`, `SETTLEMENT`, `REVERSAL`, `DEPOSIT`).
5. **`postings`**: Individual `DEBIT` and `CREDIT` lines; PostgreSQL `DEFERRABLE` trigger enforces $\sum \text{DEBIT} = \sum \text{CREDIT}$ per asset at `COMMIT`.

### Bucket B — The Business Workflow (Payments) — *"What is the user doing and what is its status?"*
6. **`quotes`**: Locked FX rate & fee quote for cross-border payments.
7. **`payments`**: Top-level order with optimistic locking and explicit Finite State Machine (`CREATED` → `FUNDS_RESERVED` → `SUBMITTED_TO_RAIL` → `COMPLETED` / `FAILED`).
8. **`payment_legs`**: Individual hops of a payment (or failover attempts across backup rails).
9. **`payment_status_history`**: Immutable audit log of every payment status transition.

### Bucket C — Reliability Glue — *"Never double-charge, never lose an event"*
10. **`idempotency_keys`**: Durable replay store paired with Redis fast-path distributed locks.
11. **`outbox_events`**: Written in the same DB transaction as ledger/payment changes; relayed to **Kafka** by `cmd/worker` via `FOR UPDATE SKIP LOCKED`.
12. **`inbox_events`**: Deduplicates incoming provider webhooks in `internal/webhook/`.

---

## 3. Low-Level Design (LLD) Patterns Used

| Pattern | Where Used | Why It Exists Here |
| :--- | :--- | :--- |
| **Strategy** | `rail.RailAdapter` (`MockBankAdapter`, `MockStablecoinAdapter`) | Plug in any bank API, hosted bank page, or stablecoin chain without changing orchestrator logic. |
| **Factory** | `rail.AdapterFactory` (`RegisterFactory` + `BuildAndRegister`) | Construct configured rail adapters dynamically by `RailType`. |
| **Singleton** | `rail.GlobalRegistry()`, `logger.Default()`, `config.GetConfig()`, `health.DefaultMetrics()` | Thread-safe process-wide singletons for registries, logger, config, and Prometheus collectors. |
| **Unit of Work + SRP Repos** | `store.TxManager` (`WithinTx`) + 1 `repo.go` per table | Every repo owns strictly one table while multi-table mutations commit atomically in one PostgreSQL transaction. |
| **State Machine** | `payments.ValidateTransition` | Enforces legal payment lifecycle transitions and blocks invalid state jumps. |
| **Circuit Breaker** | `rail.CircuitBreaker` | Automatically shifts traffic away from failing banks/chains (`CLOSED -> OPEN -> HALF_OPEN`). |
| **Interceptor Chain** | `grpcserver` (`Recovery -> Trace -> Zap/Prometheus -> JWT -> RateLimit -> Idempotency`) | Clean cross-cutting concerns across all gRPC services, including transparent protobuf replay. |
| **Envelope Encryption** | `pkg/crypto` + `types.EncryptedJSON[T]` | Transparently encrypts PII (`payments.dest_details`) at rest with AES-256-GCM in PostgreSQL JSONB. |
| **Transactional Outbox** | `outbox.Relay` (`cmd/worker` → Kafka) | Guarantees at-least-once event delivery with zero dual-write risk and independent worker scaling. |
| **Hot-Account Striping** | `account.StripedCode` + `GetTotalBalanceByPrefix` | Splits high-TPS system/omnibus accounts across `N` shards to avoid PostgreSQL `FOR UPDATE` row lock contention; supports Sweep-to-Master, Multi-Shard Gather Debit, and Omnibus Netting. |

---

## 4. Database Scaling & S3 Cold Archiving Strategy

- **Hot-Account Striping:** High-contention system accounts (`fees:revenue`, `rail:*:settlement`, `treasury:fx_pool`) are hashed across `N` shards by `payment_id`. Consolidated balance is read via `GetTotalBalanceByPrefix` (or Redis cache); payouts from striped merchant accounts use periodic **Sweep-to-Master** or atomic **Multi-Shard Gather Debit**.
- **Read Replicas & PgBouncer:** Route `GetBalance`, `GetPayment`, `ListRails`, and `internal/reconciler` reads to PostgreSQL read replicas; use PgBouncer in transaction pooling mode.
- **Partitioning + S3 Parquet WORM Archive:** Partition `postings` & `journal_entries` monthly by `created_at`. Archive old partitions with zero downtime via `DETACH PARTITION ... CONCURRENTLY` → export to **S3 Parquet** with **Object Lock (WORM)** + SHA-256 verification → `DROP TABLE` locally (queryable anytime via **AWS Athena / DuckDB**). Operational tables (`outbox_events`, `idempotency_keys`) use daily partitions dropped after 7–30 days.
