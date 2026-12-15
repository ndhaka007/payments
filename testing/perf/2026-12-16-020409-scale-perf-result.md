# Payments System Performance Test Report (SCALE mode)

- **Timestamp:** 2026-12-16T02:04:09+05:30
- **Target gRPC Endpoint:** `localhost:9090`
- **Host:** `darwin/arm64` (10 CPUs)
- **Topology:** **3 `payments-server` replicas** behind **Envoy L7 HTTP/2 gRPC LB** + **2 Tenant-Sharded PostgreSQL 16 DBs** (8 tenants hashed across shards) + **2 `payments-worker` replicas** + Redis 7 + Kafka KRaft

## Benchmark Results

| Load Profile | Clients | Requests | Errors | Elapsed | Measured TPS | p50 | p95 | p99 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Deposit (Double-Entry, 32w) | 32 | 1500 | 0 | 599ms | **2502.5 req/s** | 11.2ms | 24.1ms | 44.5ms |
| Deposit (Double-Entry, 64w) | 64 | 1500 | 0 | 652ms | **2301.2 req/s** | 24.5ms | 55.8ms | 81.4ms |
| CreatePayment Domestic USD (8-Shard Striped, 32w) | 32 | 1500 | 0 | 1.165s | **1287.3 req/s** | 23.3ms | 40.5ms | 60.6ms |
| CreatePayment Domestic USD (8-Shard Striped, 64w) | 64 | 1500 | 0 | 1.188s | **1262.2 req/s** | 47.3ms | 82.4ms | 101ms |
| CreatePayment Domestic USD (8-Shard Striped, 128w) | 128 | 2500 | 52 | 2.482s | **1007.2 req/s** | 106.9ms | 330ms | 516.6ms |
| Cross-Border Quote+Payment USD->USDC_BASE (32w) | 32 | 800 | 0 | 991ms | **807.3 req/s** | 38.3ms | 61.2ms | 73.2ms |
| Cross-Border Quote+Payment USD->USDC_BASE (64w) | 64 | 800 | 0 | 1.484s | **538.9 req/s** | 100.3ms | 272.2ms | 383.4ms |
| GetBalance O(1) Read (64w) | 64 | 6000 | 0 | 539ms | **11131.4 req/s** | 4.5ms | 14.5ms | 25.6ms |
| GetBalance O(1) Read (128w) | 128 | 6000 | 0 | 686ms | **8743.4 req/s** | 8.5ms | 56.1ms | 92.5ms |
| Mixed Workload 70% Read / 20% Domestic / 10% Cross-Border (64w) | 64 | 3000 | 0 | 1.172s | **2560.6 req/s** | 6.3ms | 96.7ms | 137.7ms |
| Idempotency Replay Storm (64w, Same Key) | 64 | 3000 | 0 | 320ms | **9364.7 req/s** | 4.8ms | 19.2ms | 30.6ms |
