GO ?= go
CONFIG ?= configs/config.yaml
BINARY ?= bin/tickrelay

.PHONY: build build-linux test test-race vet docker-build run

build:
	$(GO) build -trimpath -o $(BINARY) ./cmd/tickrelay

build-linux:
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 $(GO) build -trimpath -o bin/tickrelay-linux-amd64 ./cmd/tickrelay

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

docker-build:
	docker build -t tickrelay:local .

run:
	$(GO) run ./cmd/tickrelay -config "$(CONFIG)"
