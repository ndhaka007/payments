# Payments & Double-Entry Ledger Engine

Extensible Go payments platform supporting **domestic banking rails**, **hosted bank pages**, **stablecoin rails**, and **cross-border payments** backed by an immutable **double-entry bookkeeping ledger**.

## Documentation
- [docs/TECH_SPEC_V1.md](docs/TECH_SPEC_V1.md) — **Version 1.0 Technical Specification** (architecture, double-entry ledger, schema, rail adapters, smart router, cross-border flows, best practices).
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Strict SRP vertical-slice repo layout, 3-bucket table mental model, and LLD patterns.

## Tech Stack
- **Go 1.23** + **Modular Protobuf / gRPC** (`buf`, `gen/` gitignored and generated on demand)
- **PostgreSQL 16** + **GORM** (unified `Entity` models via `pkg/types`) + **Goose v3** Go migrations (`cmd/migrate`)
- **Koanf** (layered TOML configs), **Zap** (structured logging), **Ozzo Validation**, **JWT** (`golang-jwt/jwt/v5`)
- **Prometheus** (`/metrics` for Grafana) + `/healthz` & `/readyz` probes
- **Redis 7** (fast-path idempotency locks) + **Apache Kafka** (fed via `cmd/worker` Outbox `SKIP LOCKED` relay)
- **Docker Compose** + multi-role `entrypoint.sh` (`server` | `worker` | `migrate`)

## Quick Start

```bash
# 1. Generate gRPC/Protobuf Go stubs on demand (gen/ is gitignored)
make proto

# 2. Run unit tests with race detector
make test

# 3. Boot Postgres, Redis, Kafka, run Goose migrations, and start server + worker
make up

# 4. Check health & Prometheus metrics
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/readyz
curl -s http://localhost:8080/metrics | head -n 20
```
