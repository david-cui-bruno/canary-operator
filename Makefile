# canary-operator build/test
GOPATH_BIN := $(shell go env GOPATH)/bin
export PATH := /opt/homebrew/bin:$(GOPATH_BIN):$(PATH)

.PHONY: all generate build vet test run clean

all: generate build vet

generate:
	controller-gen object paths=./api/...
	controller-gen crd paths=./api/... output:crd:dir=config/crd

build:
	go build ./...

vet:
	go vet ./...

# Integration tests against a real kube-apiserver (envtest).
test: build
	KUBEBUILDER_ASSETS="$$(setup-envtest use -p path)" \
		go test ./... -count=1 -timeout 300s -v

# Run against the current kubeconfig context.
run:
	go run ./cmd/main.go

clean:
	go clean ./...
