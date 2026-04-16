## Configuration
COMPOSE_FILE := compose.yaml
GATEWAY_HOST_PORT ?= 18080
GATEWAY_URL ?= http://localhost:$(GATEWAY_HOST_PORT)
EXAMPLES_MODE ?= basic

# Cross-platform settings
ifeq ($(OS),Windows_NT)
    NULL  := nul
    PYTHON := python
else
    NULL  := /dev/null
    PYTHON := python3
endif

.PHONY: gateway-build gateway-up gateway-down gateway-logs gateway-restart \
        worker-build worker-up worker-down worker-logs worker-restart \
        reverse-gateway-build reverse-gateway-up reverse-gateway-down reverse-gateway-logs reverse-gateway-restart \
        reverse-worker-build reverse-worker-up reverse-worker-down reverse-worker-logs reverse-worker-restart \
        local-up local-down local-logs clean \
        test-stream test-non-stream test-models test-stats health-gateway \
        uv-run-examples uv-run-openai help

help: ## Show available make targets with descriptions
	@$(PYTHON) -c "import re,sys;[sys.stdout.write('  {:<22} {}\n'.format(*m.groups())) \
	    for l in open('Makefile') \
	    for m in [re.match(r'^([\w-]+):.*?## (.+)', l)] if m]" 2>$(NULL) \
	|| awk 'BEGIN{FS=":.*?## "} /^[a-zA-Z_-]+:.*?## /{printf "  %-22s %s\n", $$1, $$2}' Makefile

gateway-build: ## Build Docker image for the gateway service
	docker compose -f $(COMPOSE_FILE) --profile gateway build gateway

gateway-up: ## Start the gateway container in detached mode
	docker compose -f $(COMPOSE_FILE) --profile gateway up -d gateway

gateway-down: ## Stop and remove the gateway container
	docker compose -f $(COMPOSE_FILE) --profile gateway down

gateway-logs: ## Follow logs of the gateway container
	docker compose -f $(COMPOSE_FILE) --profile gateway logs -f gateway

gateway-restart: gateway-down gateway-up ## Restart the gateway container

worker-build: ## Build Docker image for the worker service
	docker compose -f $(COMPOSE_FILE) --profile worker build worker

worker-up: ## Start worker and Redis containers in detached mode
	docker compose -f $(COMPOSE_FILE) --profile worker up -d worker redis

worker-down: ## Stop and remove worker containers
	docker compose -f $(COMPOSE_FILE) --profile worker down

worker-logs: ## Follow logs of the worker container
	docker compose -f $(COMPOSE_FILE) --profile worker logs -f worker

worker-restart: worker-down worker-up ## Restart the worker container

reverse-gateway-build: ## Build Docker image for the reverse-gateway service
	docker compose -f $(COMPOSE_FILE) --profile reverse-gateway build reverse-gateway

reverse-gateway-up: ## Start the reverse-gateway container in detached mode
	docker compose -f $(COMPOSE_FILE) --profile reverse-gateway up -d reverse-gateway

reverse-gateway-down: ## Stop and remove the reverse-gateway container
	docker compose -f $(COMPOSE_FILE) --profile reverse-gateway down

reverse-gateway-logs: ## Follow logs of the reverse-gateway container
	docker compose -f $(COMPOSE_FILE) --profile reverse-gateway logs -f reverse-gateway

reverse-gateway-restart: reverse-gateway-down reverse-gateway-up ## Restart the reverse-gateway container

reverse-worker-build: ## Build Docker image for the reverse-worker service
	docker compose -f $(COMPOSE_FILE) --profile reverse-worker build reverse-worker

reverse-worker-up: ## Start the reverse-worker container in detached mode
	docker compose -f $(COMPOSE_FILE) --profile reverse-worker up -d reverse-worker

reverse-worker-down: ## Stop and remove the reverse-worker container
	docker compose -f $(COMPOSE_FILE) --profile reverse-worker down

reverse-worker-logs: ## Follow logs of the reverse-worker container
	docker compose -f $(COMPOSE_FILE) --profile reverse-worker logs -f reverse-worker

reverse-worker-restart: reverse-worker-down reverse-worker-up ## Restart the reverse-worker container

local-up: ## Start all services (gateway + worker) in detached mode
	docker compose -f $(COMPOSE_FILE) --profile gateway --profile worker up -d

local-down: ## Stop and remove all services
	docker compose -f $(COMPOSE_FILE) --profile gateway --profile worker down

local-logs: ## Follow logs of all services
	docker compose -f $(COMPOSE_FILE) --profile gateway --profile worker logs -f

clean: ## Stop all services, remove volumes and prune unused Docker resources
	docker compose -f $(COMPOSE_FILE) --profile gateway --profile worker down -v
	docker system prune -f

test-stream: ## Send a streaming chat completion request to the gateway
	curl -X POST http://localhost:$(GATEWAY_HOST_PORT)/v1/chat/completions \
		-H "Content-Type: application/json" \
		-d '{"model":"gpt-oss:20b","messages":[{"role":"user","content":"Hello"}],"stream":true}'

test-non-stream: ## Send a non-streaming chat completion request to the gateway
	curl -X POST http://localhost:$(GATEWAY_HOST_PORT)/v1/chat/completions \
		-H "Content-Type: application/json" \
		-d '{"model":"gpt-oss:20b","messages":[{"role":"user","content":"Hello"}],"stream":false}'

test-models: ## List available models via the gateway API
	curl http://localhost:$(GATEWAY_HOST_PORT)/v1/models

test-stats: ## Show gateway request statistics
	curl http://localhost:$(GATEWAY_HOST_PORT)/v1/stats

health-gateway: ## Check the health endpoint of the gateway
	curl http://localhost:$(GATEWAY_HOST_PORT)/health

uv-run-examples: ## Run the Ollama proxy example script via uv
	NO_PROXY=localhost,127.0.0.1,::1 no_proxy=localhost,127.0.0.1,::1 BASE_URL=$(GATEWAY_URL) EXAMPLES_MODE=$(EXAMPLES_MODE) uv run examples/use_ollama_with_proxy.py

uv-run-openai: ## Run the OpenAI-compatible example script via uv
	NO_PROXY=localhost,127.0.0.1,::1 no_proxy=localhost,127.0.0.1,::1 BASE_URL=$(GATEWAY_URL) uv run --extra openai examples/use_ollama_with_proxy.py
