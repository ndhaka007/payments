.PHONY: up down logs migrate-up migrate-down migrate-status proto mocks lint test build tidy

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f server worker

migrate-up:
	go run ./cmd/migrate -cmd up

migrate-down:
	go run ./cmd/migrate -cmd down

migrate-status:
	go run ./cmd/migrate -cmd status

proto:
	buf generate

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

tidy:
	go mod tidy
