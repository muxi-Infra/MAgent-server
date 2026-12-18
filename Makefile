GO ?= go
BIN := bin/magent-server
CONFIG ?= configs/config.yaml

.PHONY: fmt vet build test test-race run tidy clean

fmt:
	$(GO) fmt ./...

vet:
	$(GO) vet ./...

build:
	$(GO) build -o $(BIN) ./cmd/server

test:
	$(GO) test ./...

test-race:
	$(GO) test -race -v ./...

run:
	$(GO) run ./cmd/server -config $(CONFIG)

tidy:
	$(GO) mod tidy

clean:
	rm -rf bin/
