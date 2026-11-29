DB_DSN  ?= postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable
BROKERS ?= localhost:9092
TOPIC   ?= ledger.events
# 127.0.0.1, not localhost: on Windows ::1 is often blocked for published ports
OTEL    ?= 127.0.0.1:4317

GOOSE_VERSION   ?= v3.22.1
BUF_VERSION     ?= v1.47.2
PROTOC_GO       ?= v1.36.6
PROTOC_GO_GRPC  ?= v1.5.1
PROTOC_GATEWAY  ?= v2.26.3

GOOSE := go run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION)
BUF   := go run github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
COMPOSE := docker compose -f deploy/docker-compose.yml

.PHONY: up down migrate-up migrate-down migrate-reset migrate-status psql \
        tools generate proto-lint \
        test test-short test-integration test-e2e \
        run run-events run-traced projector topic smoke \n        images load

up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down -v

migrate-up:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" up

migrate-down:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" down

migrate-reset:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" reset

migrate-status:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" status

psql:
	$(COMPOSE) exec -it postgres psql -U ledger -d ledger

tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GO)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GO_GRPC)
	go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@$(PROTOC_GATEWAY)

generate: tools
	$(BUF) generate

proto-lint:
	$(BUF) lint

test:
	go test ./...

test-short:
	go test -short ./...

test-integration:
	go test -count=1 -v -timeout 10m ./internal/postgres

test-e2e:
	go test -count=1 -v -timeout 15m ./test/integration

run:
	go run ./cmd/ledgerd

run-events:
	LEDGER_KAFKA_BROKERS=$(BROKERS) go run ./cmd/ledgerd

run-traced:
	LEDGER_KAFKA_BROKERS=$(BROKERS) LEDGER_OTEL_ENDPOINT=$(OTEL) go run ./cmd/ledgerd

projector:
	LEDGER_KAFKA_BROKERS=$(BROKERS) LEDGER_METRICS_ADDR=:9101 go run ./cmd/ledger-projector

topic:
	$(COMPOSE) exec -T redpanda rpk topic consume $(TOPIC) -o start -n 10

smoke:
	./scripts/smoke.sh

images:
	$(COMPOSE) --profile app build

load:
	./test/load/run.sh
