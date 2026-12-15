# Payments & Double-Entry Ledger Architecture

## 1. Repository Layout (Clean / Hexagonal Architecture)

```text
payments/
├── cmd/
│   └── server/
│       └── main.go                   # Composition root: wires DB, Redis, Kafka, Rails, Router, HTTP server
├── configs/
│   └── config.go                     # Typed env configuration (PG, Redis, Kafka, HTTP)
├── docs/
│   └── ARCHITECTURE.md               # This file: LLD patterns & table mental model
├── migrations/
│   └── 001_initial_schema.sql        # Heavily commented PostgreSQL schema (VARCHAR(14) IDs)
├── pkg/
│   ├── id/                           # 14-char base62 ID generator (VARCHAR(14))
│   ├── logger/                       # Structured slog logger (singleton/context-aware)
│   └── money/                        # Exact big.Int minor-unit arithmetic (zero floats)
├── internal/
│   ├── store/                        # Unit-of-Work (TxManager) & PostgreSQL/Redis connection singletons
│   ├── ledger/                       # Core Double-Entry Bookkeeping (Accounts, Journals, Postings, Balances)
│   ├── idempotency/                  # Redis fast-lock + PostgreSQL durable idempotency store
│   ├── rail/                         # Extensible Rail Layer:
│   │   ├── adapter.go                #   Strategy interface (RailAdapter)
│   │   ├── registry.go               #   Singleton Registry + Factory for pluggable rails
│   │   ├── circuit_breaker.go        #   Per-rail Circuit Breaker (CLOSED / OPEN / HALF_OPEN)
│   │   ├── router.go                 #   Smart Router (Filter -> Score -> Select -> Safe Failover)
│   │   ├── bank_mock.go              #   Concrete Strategy: Banking Rail + Hosted Bank Page
│   │   └── stablecoin_mock.go        #   Concrete Strategy: Stablecoin Rail (USDC on Base/Solana)
│   ├── payment/                      # Payment Orchestrator:
│   │   ├── state_machine.go          #   Explicit State Machine (valid transitions only)
│   │   ├── service.go                #   Saga Orchestrator (Reserve -> Route -> Execute -> Settle/Compensate)
│   │   └── repo.go                   #   PostgreSQL repository for payments, legs, quotes
│   ├── outbox/                       # Transactional Outbox poller (SKIP LOCKED) -> Kafka publisher
│   └── api/                          # HTTP Transport:
│       ├── server.go                 #   Go 1.23 ServeMux router
│       ├── middleware.go             #   Request ID, structured logging, Idempotency-Key middleware
│       └── handlers.go               #   Accounts, Balances, Quotes, Payments, Rails, Webhooks
├── docker-compose.yml                # PostgreSQL 16, Redis 7, Apache Kafka (KRaft), Payments App
├── Dockerfile                        # Multi-stage Go build
├── Makefile                          # Common dev commands (up, down, migrate, test, run)
└── go.mod
```

---

## 2. How the Tables Fit Together (Simple Mental Model)

If the tables feel overwhelming, group them into **3 simple buckets**:

### Bucket A — The Money (Double-Entry Ledger) — *"Who owns how much?"*
1. **`assets`**: Dictionary of currencies/tokens (`USD`, `EUR`, `USDC_BASE`) and their decimal places.
2. **`accounts`**: Buckets of money (`user:u1:available:USD`, `user:u1:pending:USD`, `rail:bank:clearing:USD`).
3. **`account_balances`**: Current cached balance of each account (so we don't `SUM()` millions of rows on every read).
4. **`journal_entries`**: One immutable receipt per money movement (e.g., *"Reserved $100"*, *"Moved $100 to USDC"*).
5. **`postings`**: The individual `DEBIT` and `CREDIT` lines inside a journal entry. Always sums to zero!

### Bucket B — The Business Workflow (Payments) — *"What is the user trying to do and where is it stuck?"*
6. **`quotes`**: Locked FX rate for cross-border payments (expires after e.g. 60s).
7. **`payments`**: The single top-level order (`CREATED` → `FUNDS_RESERVED` → `SUBMITTED_TO_RAIL` → `COMPLETED` / `FAILED`).
8. **`payment_legs`**: The individual hops of a payment (e.g., Leg 1: Bank → Us, Leg 2: Us → USDC Chain, Leg 3: Chain → Recipient Bank). Each hop creates its own `journal_entry`.
9. **`payment_status_history`**: Audit trail of every status change on a payment.

### Bucket C — Reliability Glue — *"Never double-charge, never lose an event"*
10. **`idempotency_keys`**: Prevents duplicate API retries (paired with Redis lock for instant concurrency control).
11. **`outbox_events`**: Events written in the *same DB transaction* as ledger/payment updates, then relayed reliably to **Kafka**.
12. **`inbox_events`**: Deduplicates incoming webhooks from banks/blockchains.

---

## 3. Low-Level Design (LLD) Patterns Used

| Pattern | Where Used | Why It Exists Here |
| :--- | :--- | :--- |
| **Strategy** | `rail.RailAdapter` (`MockBankAdapter`, `MockStablecoinAdapter`, future ACH/SEPA/Solana) | Swap or add any bank API, hosted bank page, or blockchain rail without touching core orchestrator code. |
| **Factory** | `rail.AdapterFactory` (`RegisterFactory` + `Build`) | Construct configured rail adapters dynamically from config/env by rail type (`BANK_API`, `BANK_HOSTED_PAGE`, `STABLECOIN`). |
| **Singleton** | `rail.GlobalRegistry()` & `logger.Default()` | Single thread-safe registry of active rails and unified structured logger across the process. |
| **Repository + Unit of Work** | `store.TxManager` + `ledger.Repo` + `payment.Repo` | Ensures `payments.status` update + `journal_entries`/`postings` + `outbox_events` commit in **one atomic PostgreSQL transaction**. |
| **State Machine** | `payment.StateMachine` | Enforces legal payment transitions (`CREATED -> FUNDS_RESERVED -> SUBMITTED_TO_RAIL -> COMPLETED`) and rejects invalid jumps. |
| **Circuit Breaker** | `rail.CircuitBreaker` | Automatically stops routing traffic to a failing bank/chain (`CLOSED -> OPEN -> HALF_OPEN`) and probes for recovery. |
| **Chain of Responsibility / Middleware** | `api.Chain` (RequestID → Logger → Recovery → Idempotency) | Clean cross-cutting concerns on every HTTP request. |
| **Transactional Outbox** | `outbox.Relay` (`SKIP LOCKED` → Kafka) | Guarantees **at-least-once** event delivery to Kafka with zero dual-write inconsistency. |
