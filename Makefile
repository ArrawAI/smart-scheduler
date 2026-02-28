BINARY   := smart-scheduler
BIN_DIR  := _output/bin
VERSION  ?= v0.1.0-alpha.1

GO      := /home/eli/go-dist/go/bin/go
GOPATH  ?= /home/eli/go
GOFLAGS := CGO_ENABLED=0

LDFLAGS := -X 'examar.io/smart-scheduler/pkg/version.Version=$(VERSION)'

.PHONY: all build tidy verify clean

all: build

build:
	mkdir -p $(BIN_DIR)
	$(GOFLAGS) $(GO) build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) ./cmd/smart-scheduler

tidy:
	$(GO) mod tidy

verify:
	$(GO) vet ./...

clean:
	rm -rf _output/
