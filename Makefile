.PHONY: build test vet lint docker-build dev-up dev-down dev-status dev-logs dev-reset-volumes

GO ?= go
DOCKER_DIR := deployments/docker

build:
	$(GO) build -o bin/platform ./src

test:
	$(GO) test ./src/...

vet:
	$(GO) vet ./src/...

lint:
	golangci-lint run ./src/...

docker-build:
	docker compose -f $(DOCKER_DIR)/compose.yaml build platform

dev-up:
	bash $(DOCKER_DIR)/scripts/up.sh

dev-down:
	bash $(DOCKER_DIR)/scripts/down.sh

dev-status:
	bash $(DOCKER_DIR)/scripts/status.sh

dev-logs:
	docker compose -f $(DOCKER_DIR)/compose.yaml logs -f --tail=200

dev-reset-volumes:
	PRAVAHA_CONFIRM_DESTROY=yes bash $(DOCKER_DIR)/scripts/reset-volumes.sh