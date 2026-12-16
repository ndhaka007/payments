# Postman Setup & API Payloads

This folder contains ready-to-import Postman assets for testing both the **HTTP Ops/Webhook endpoints (`:8080`)** and the **gRPC APIs (`:9090`)**.

---

## 1. Import HTTP Collection & Environment
1. Start the local Docker stack:
   ```bash
   make up
   ```
2. Mint a local dev JWT:
   ```bash
   make token
   ```
3. In Postman, import:
   - `postman/payments_ops_and_webhooks.postman_collection.json`
   - `postman/local.postman_environment.json`
4. Select **Payments Local (Docker)** as your active environment and paste the output of `make token` into `jwt_token`.

> **Note:** The **Rail Webhooks** folder includes a Pre-request Script that automatically computes `X-Signature: t=<unix_ts>,v1=<hmac_sha256>` using `webhook_secret` so every webhook request passes HMAC + 5-minute replay verification out of the box.

---

## 2. Testing gRPC Services in Postman (`localhost:9090`)

Postman has a built-in gRPC client. Because `payments-server` enables **gRPC Server Reflection**, you don't even need to upload `.proto` files manually:

1. Click **New → gRPC** in Postman.
2. Enter server URL: `localhost:9090` (plaintext, TLS off).
3. Click **Select a method** → **Use Server Reflection** — all 4 modular services (`LedgerService`, `PaymentService`, `QuoteService`, `RailService`) + `grpc.health.v1.Health` appear automatically.
4. Add **Metadata** on every request:
   - `authorization`: `Bearer <paste_make_token_output>`
   - `idempotency-key`: `unique-key-001` *(required for mutating RPCs)*
   - `x-trace-id`: `tr_local_test01` *(optional — echoed in Zap logs & Kafka headers)*

### Sample gRPC Request Payloads

#### `ledger.v1.LedgerService / CreateAccount`
```json
{
  "code": "user:alice:available:USD",
  "asset_code": "USD",
  "account_type": "LIABILITY",
  "allow_overdraft": false
}
```

#### `ledger.v1.LedgerService / Deposit` *(Deposit \$1,000.00 = 100000 minor units)*
```json
{
  "account_id": "<ACCOUNT_ID>",
  "money": {
    "amount": "100000",
    "asset": "USD"
  }
}
```

#### `ledger.v1.LedgerService / GetBalance`
```json
{
  "account_id": "<ACCOUNT_ID>"
}
```

#### `quote.v1.QuoteService / CreateQuote` *(Lock USD → USDC_BASE FX rate + 0.50% fee)*
```json
{
  "source": {
    "amount": "10000",
    "asset": "USD"
  },
  "dest_asset": "USDC_BASE"
}
```

#### `payment.v1.PaymentService / CreatePayment` *(Domestic US ACH)*
```json
{
  "source_account_id": "<ACCOUNT_ID>",
  "source": {
    "amount": "5000",
    "asset": "USD"
  },
  "destination": {
    "type": "ACH",
    "account_number": "123456789",
    "routing_number": "021000021",
    "beneficiary_name": "Acme Corp"
  }
}
```

#### `payment.v1.PaymentService / CreatePayment` *(Cross-Border USD → USDC_BASE with Locked Quote)*
```json
{
  "source_account_id": "<ACCOUNT_ID>",
  "source": {
    "amount": "10000",
    "asset": "USD"
  },
  "quote_id": "<QUOTE_ID>",
  "destination": {
    "type": "WALLET_EVM",
    "wallet_address": "0x71C7656EC7ab88b098defB751B7401B5f6d8976F",
    "beneficiary_name": "Global Partner LLC"
  }
}
```

#### `payment.v1.PaymentService / CreatePayin` *(Hosted Bank Page Redirect)*
```json
{
  "destination_account_id": "<ACCOUNT_ID>",
  "money": {
    "amount": "25000",
    "asset": "EUR"
  },
  "require_hosted_page": true,
  "return_url": "https://app.example.com/payment-return"
}
```

#### `payment.v1.PaymentService / RefundPayment`
```json
{
  "payment_id": "<PAYMENT_ID>",
  "reason": "Customer requested refund"
}
```

#### `rail.v1.RailService / ListRails`
```json
{}
```
