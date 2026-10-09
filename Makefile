DB_DSN ?= postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable

GOOSE_VERSION   ?= v3.22.1
BUF_VERSION     ?= v1.47.2
PROTOC_GO       ?= v1.36.6
PROTOC_GO_GRPC  ?= v1.5.1
PROTOC_GATEWAY  ?= v2.26.3

GOOSE := go run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION)
BUF   := go run github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)

.PHONY: up down migrate-up migrate-down migrate-reset migrate-status psql \
        tools generate proto-lint test smoke

up:
	docker compose -f deploy/docker-compose.yml up -d --wait

down:
	docker compose -f deploy/docker-compose.yml down -v

migrate-up:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" up

migrate-down:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" down

migrate-reset:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" reset

migrate-status:
	$(GOOSE) -dir migrations postgres "$(DB_DSN)" status

psql:
	docker compose -f deploy/docker-compose.yml exec -it postgres psql -U ledger -d ledger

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

run:
	go run ./cmd/ledgerd

smoke:
	./scripts/smoke.sh
