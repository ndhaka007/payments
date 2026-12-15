#!/bin/sh
set -eu

# Multi-role production entrypoint for the unified Payments Docker image.
# Uses `exec` so the Go binary runs as PID 1 and handles SIGTERM for graceful shutdown.
#
# Usage:
#   ./entrypoint.sh server   -> Starts gRPC (:9090) + HTTP (:8080) API server
#   ./entrypoint.sh worker   -> Starts Kafka Transactional Outbox relay worker
#   ./entrypoint.sh migrate  -> Runs Goose DB migrations (pass extra flags e.g. -cmd up|down|status)

ROLE="${1:-server}"
shift || true

APP_ENV="${APP_ENV:-local}"
CONFIG_DIR="${CONFIG_DIR:-/app/configs}"

echo "[entrypoint] starting role=${ROLE} env=${APP_ENV} config_dir=${CONFIG_DIR}"

if [ "${APP_ENV}" = "prod" ] && [ -z "${JWT_SECRET:-}" ] && [ -z "${PAYMENTS_AUTH__JWT_SECRET:-}" ]; then
  echo "[entrypoint] ERROR: JWT_SECRET or PAYMENTS_AUTH__JWT_SECRET must be set in prod" >&2
  exit 1
fi
if [ "${APP_ENV}" = "prod" ] && [ -z "${PII_ENCRYPTION_KEY:-}" ] && [ -z "${PAYMENTS_AUTH__PII_ENCRYPTION_KEY:-}" ]; then
  echo "[entrypoint] ERROR: PII_ENCRYPTION_KEY or PAYMENTS_AUTH__PII_ENCRYPTION_KEY must be set in prod" >&2
  exit 1
fi

case "${ROLE}" in
  server)
    exec /app/payments-server -config-dir "${CONFIG_DIR}" "$@"
    ;;
  worker)
    exec /app/payments-worker -config-dir "${CONFIG_DIR}" "$@"
    ;;
  migrate)
    exec /app/payments-migrate -config-dir "${CONFIG_DIR}" -dir /app/migrations "$@"
    ;;
  *)
    echo "[entrypoint] ERROR: unknown role '${ROLE}'. Expected: server | worker | migrate" >&2
    exit 2
    ;;
esac
