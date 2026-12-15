# Payments & Double-Entry Ledger Engine

Extensible Go payments platform supporting **domestic banking rails**, **hosted bank pages**, **stablecoin rails**, and **cross-border payments** backed by an immutable **double-entry bookkeeping ledger**.

## Documentation
- [docs/TECH_SPEC_V1.md](docs/TECH_SPEC_V1.md) — **Version 1.0 Technical Specification** (architecture, double-entry ledger, schema, rail adapters, smart router, cross-border flows, best practices).
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Repo layout, 3-bucket table mental model, and LLD patterns (Strategy, Factory, Singleton, Unit-of-Work, State Machine, Circuit Breaker, Transactional Outbox).

## Tech Stack
- **Go 1.23** (Core Ledger, Orchestrator, Smart Router, Pluggable Rail Adapters)
- **PostgreSQL 16** (Double-Entry Ledger with deferred zero-sum trigger, `VARCHAR(14)` IDs, Outbox `SKIP LOCKED`)
- **Redis 7** (Fast-path distributed idempotency locks)
- **Apache Kafka** (Durable event streaming via Transactional Outbox Relay)
- **Docker Compose** (One-command local stack)

## Quick Start

```bash
# Start PostgreSQL (auto-runs migrations), Redis, Kafka, and the Payments API
make up

# Run unit tests with race detector
make test
```

## Example API Flow

```bash
# 1. List registered Bank & Stablecoin rails
curl -s http://localhost:8080/v1/rails | jq

# 2. Create a USD user account
curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Idempotency-Key: acc-u1-usd" \
  -H "Content-Type: application/json" \
  -d '{"code":"user:u1:available:USD","asset_code":"USD","account_type":"LIABILITY"}' | jq

# 3. Deposit $500.00 (50000 minor units) via balanced double-entry journal
curl -s -X POST http://localhost:8080/v1/accounts/<ACCOUNT_ID>/deposit \
  -H "Idempotency-Key: dep-001" \
  -H "Content-Type: application/json" \
  -d '{"amount":"50000","asset":"USD"}' | jq

# 4. Execute a cross-border Fiat (USD) -> Stablecoin (USDC_BASE) payment
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Idempotency-Key: pay-001" \
  -H "Content-Type: application/json" \
  -d '{
    "source_account_id": "<ACCOUNT_ID>",
    "source_asset": "USD",
    "source_amount": "10000",
    "dest_asset": "USDC_BASE",
    "dest_amount": "100000000",
    "destination": {
      "type": "WALLET_EVM",
      "wallet_address": "0x71C7656EC7ab88b098defB751B7401B5f6d8976F"
    }
  }' | jq
```
