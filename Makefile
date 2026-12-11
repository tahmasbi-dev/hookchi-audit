GO ?= go
GOLANGCI_LINT_VERSION ?= v1.64.8
PGURL ?= postgres://outbox:outbox@localhost:55432/outbox?sslmode=disable
COMPOSE ?= docker compose -f outbox/docker-compose.yaml

.PHONY: all build vet test test-db test-with-docker lint check-deps proto tidy clean

all: build vet test

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

# Postgres-backed tests skip when OUTBOX_TEST_DATABASE_URL is not set,
# unless OUTBOX_TEST_REQUIRE_DB=1 is set.
test:
	$(GO) test ./... -race -count=1

# Run against a Postgres you already started (docker compose up -d).
test-db:
	OUTBOX_TEST_DATABASE_URL='$(PGURL)' OUTBOX_TEST_REQUIRE_DB=1 $(GO) test ./... -race -count=1

test-with-docker:
	$(COMPOSE) up -d --wait
	OUTBOX_TEST_DATABASE_URL='$(PGURL)' OUTBOX_TEST_REQUIRE_DB=1 $(GO) test ./... -race -count=1; \
	status=$$?; $(COMPOSE) down -v; exit $$status

# Build the linter with the local Go toolchain so it always reads the
# current export data format. A prebuilt older binary fails on newer Go.
lint:
	$(GO) run github.com/golangci/golangci-lint/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

check-deps:
	@if grep -rEn 'sarama|kafka-go|franz-go|nats-io|go-redis|riverqueue|temporal' go.mod go.sum; then \
		echo "forbidden broker or workflow dependency found"; exit 1; \
	else \
		echo "no broker or workflow dependency"; \
	fi

proto:
	cd api/v1 && buf generate

tidy:
	$(GO) mod tidy

clean:
	$(GO) clean ./...
