GO ?= go
CONFIG ?= configs/config.yaml
BINARY ?= bin/server-a

.PHONY: build build-linux test test-race vet docker-build run

build:
	$(GO) build -trimpath -o $(BINARY) ./cmd/server-a

build-linux:
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 $(GO) build -trimpath -o bin/server-a-linux-amd64 ./cmd/server-a

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

docker-build:
	docker build -t cry-p2p:local .

run:
	$(GO) run ./cmd/server-a -config "$(CONFIG)"
