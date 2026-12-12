BINARY  := bin/calevents
VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.version=$(VERSION)
COMPOSE ?= docker compose

# Use the Go toolchain pinned in .mise.toml when mise is available, so the
# targets work even if mise is not activated in the current shell.
ifeq ($(shell command -v mise >/dev/null 2>&1 && echo yes),yes)
GO    := mise exec -- go
GOFMT := mise exec -- gofmt
else
GO    := go
GOFMT := gofmt
endif

.DEFAULT_GOAL := help
.PHONY: help toolchain build run demo up down demo-amqp pubsub-up pubsub-down demo-pubsub kafka-up kafka-down demo-kafka test fmt vet clean

help: ## Show available targets
	@echo "Usage: make <target>"
	@echo
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

toolchain: ## Install the Go toolchain pinned in .mise.toml (when mise is available)
	@if command -v mise >/dev/null 2>&1; then \
		mise install --quiet; \
	else \
		echo "mise not found; falling back to $(GO) from PATH"; \
	fi

build: toolchain ## Build the calevents binary
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/calevents

run: build ## Build and run with the local config
	./$(BINARY)

demo: build ## Detect changes against a copy of your real Calendar DB
	./scripts/demo.sh

up: ## Start RabbitMQ in Docker for trying the AMQP bridge
	$(COMPOSE) up -d --wait
	@echo "RabbitMQ is up. Management UI: http://localhost:15672 (guest/guest)"

down: ## Stop and remove the RabbitMQ container (volume is kept)
	$(COMPOSE) down

demo-amqp: build up ## Publish and read back a change via RabbitMQ (self-contained)
	./scripts/demo-amqp.sh

pubsub-up: ## Start the Google Cloud Pub/Sub emulator in Docker
	$(COMPOSE) --profile pubsub up -d pubsub-emulator
	@echo "Pub/Sub emulator listening on localhost:8085"

pubsub-down: ## Stop and remove the Pub/Sub emulator container
	$(COMPOSE) --profile pubsub rm -sf pubsub-emulator

demo-pubsub: build pubsub-up ## Publish and read back a change via Pub/Sub (self-contained)
	./scripts/demo-pubsub.sh

kafka-up: ## Start the Kafka broker (single-node KRaft) in Docker
	$(COMPOSE) --profile kafka up -d --wait kafka
	@echo "Kafka listening on localhost:9092"

kafka-down: ## Stop and remove the Kafka container
	$(COMPOSE) --profile kafka rm -sf kafka

demo-kafka: build kafka-up ## Publish and read back a change via Kafka (self-contained)
	./scripts/demo-kafka.sh

test: toolchain ## Run the test suite
	$(GO) test ./...

fmt: toolchain ## Format Go sources
	$(GOFMT) -w .

vet: toolchain ## Run go vet
	$(GO) vet ./...

clean: ## Remove build artifacts
	rm -rf bin
