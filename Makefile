.PHONY: up down scale-up scale-down logs migrate-up migrate-down migrate-status proto mocks lint test build token perf perf-scale tidy

up:
	docker compose up -d --build

down:
	docker compose down -v

scale-up:
	docker compose -f docker-compose.scale.yml up -d --build

scale-down:
	docker compose -f docker-compose.scale.yml down -v

logs:
	docker compose logs -f server worker

migrate-up:
	go run ./cmd/migrate up

migrate-down:
	go run ./cmd/migrate down

migrate-status:
	go run ./cmd/migrate status

proto:
	@if command -v buf >/dev/null 2>&1; then buf generate; else go run github.com/bufbuild/buf/cmd/buf@v1.47.2 generate; fi

mocks:
	go generate ./...

lint:
	golangci-lint run ./...

test:
	go test -v -race ./...

build:
	go build -o bin/payments-server  ./cmd/server
	go build -o bin/payments-worker  ./cmd/worker
	go build -o bin/payments-migrate ./cmd/migrate

token:
	go run ./cmd/tokengen

perf:
	go run ./testing/perf -mode single

perf-scale:
	go run ./testing/perf -mode scale

tidy:
	go mod tidy
