# Multi-stage build producing one unified image with server, worker, and migrate binaries
FROM golang:1.23-alpine AS builder

WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/payments-server  ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/payments-worker  ./cmd/worker && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/payments-migrate ./cmd/migrate

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app

COPY --from=builder /out/payments-server  /app/payments-server
COPY --from=builder /out/payments-worker  /app/payments-worker
COPY --from=builder /out/payments-migrate /app/payments-migrate
COPY configs/ /app/configs/
COPY entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

EXPOSE 8080 9090
ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["server"]
