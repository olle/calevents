BINARY  := bin/calevents
VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.version=$(VERSION)
COMPOSE ?= docker compose

.DEFAULT_GOAL := help
.PHONY: help build run demo up down demo-amqp pubsub-up pubsub-down demo-pubsub kafka-up kafka-down demo-kafka test fmt vet clean

help: ## Show available targets
	@echo "Usage: make <target>"
	@echo
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

build: ## Build the calevents binary
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/calevents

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

test: ## Run the test suite
	go test ./...

fmt: ## Format Go sources
	gofmt -w .

vet: ## Run go vet
	go vet ./...

clean: ## Remove build artifacts
	rm -rf bin
