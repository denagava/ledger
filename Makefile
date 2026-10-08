DB_DSN ?= postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable
GOOSE  ?= go run github.com/pressly/goose/v3/cmd/goose@v3.22.1

.PHONY: up down migrate-up migrate-down migrate-reset migrate-status psql test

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

test:
	go test ./...
