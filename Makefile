GO ?= go
GOLANGCI_LINT_VERSION ?= v1.64.8
PROTOC_GEN_GO_VERSION ?= v1.36.12
PROTOC_GEN_GO_GRPC_VERSION ?= v1.6.2
PGURL ?= postgres://outbox:outbox@localhost:55432/outbox?sslmode=disable
COMPOSE ?= docker compose -f outbox/docker-compose.yaml

.PHONY: all build vet test test-db test-with-docker lint check-deps proto proto-tools proto-check tidy clean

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

# The plugin versions match the ones stamped in the committed *.pb.go files.
proto-tools:
	$(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	$(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

proto:
	cd api/v1 && buf generate

# Regenerate and fail when the result differs from the committed files.
# Compare content against HEAD; a plain stat change is not drift.
proto-check: proto
	@untracked="$$(git ls-files --others --exclude-standard -- api/v1)"; \
	if ! git diff --quiet HEAD -- api/v1 || [ -n "$$untracked" ]; then \
		echo "generated code is stale: audit.proto changed but api/v1 was not regenerated"; \
		echo "run 'make proto' and commit the result"; \
		git diff --stat HEAD -- api/v1; \
		[ -z "$$untracked" ] || echo "$$untracked"; \
		exit 1; \
	fi
	@echo "generated code matches audit.proto"

tidy:
	$(GO) mod tidy

clean:
	$(GO) clean ./...
