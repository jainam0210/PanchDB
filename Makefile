SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

TOOLS := bin/tools
TOOLS_STAMP := $(TOOLS)/.stamp
GO_DIRS := cmd internal pkg tests
# Parallel jobs of make check. Each runs its own go command, so keep it small.
CHECK_JOBS ?= 3
TEST_TIMEOUT ?= 5m

.PHONY: help build tools proto proto-check fmt fmt-check vet lint unit race tidy-check \
	docs-check sim-notice check sim sim-long e2e mutants bench clean

help: ## list the targets
	@grep -hE '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-13s %s\n", $$1, $$2}'
	@echo "  demo-N        run demonstration N, from 1 to 8"

build: ## build the binaries into bin/
	go build -o bin/ ./cmd/panchd ./cmd/panchctl ./cmd/panchbench

# --- code generation and checks ---------------------------------------------

$(TOOLS_STAMP): tools/buf/go.mod tools/buf/go.sum tools/gen/go.mod tools/gen/go.sum
	@mkdir -p $(TOOLS)
	cd tools/buf && GOBIN=$(CURDIR)/$(TOOLS) go install tool
	cd tools/gen && GOBIN=$(CURDIR)/$(TOOLS) go install tool
	@touch $@

tools: $(TOOLS_STAMP) ## build the pinned generators and linter

proto: $(TOOLS_STAMP) ## regenerate internal/pb from proto/
	$(TOOLS)/buf format -w
	$(TOOLS)/buf lint
	rm -f internal/pb/*.pb.go
	$(TOOLS)/buf generate

proto-check: $(TOOLS_STAMP) ## fail if internal/pb differs from proto/
	@$(TOOLS)/buf format -d --exit-code
	@$(TOOLS)/buf lint
	@tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	$(TOOLS)/buf generate -o "$$tmp"; \
	diff -r "$$tmp/internal/pb" internal/pb || { echo "internal/pb is out of date: run make proto" >&2; exit 1; }

fmt: ## format the Go code
	gofmt -w $(GO_DIRS)

fmt-check:
	@out=$$(gofmt -l $(GO_DIRS)); [ -z "$$out" ] || { echo "not formatted, run make fmt:" >&2; echo "$$out" >&2; exit 1; }

vet:
	go vet ./...

lint: $(TOOLS_STAMP) ## run staticcheck
	$(TOOLS)/staticcheck ./...

tidy-check:
	go mod tidy -diff

docs-check:
	@cmp CLAUDE.md AGENTS.md
	@[ $$(wc -l < CLAUDE.md) -lt 150 ] || { echo "CLAUDE.md must stay under 150 lines" >&2; exit 1; }

# --- tests ------------------------------------------------------------------

unit: ## run the tests
	go test -timeout $(TEST_TIMEOUT) ./...

race: ## run the tests with the race detector
	go test -race -timeout $(TEST_TIMEOUT) ./...

# The step that adds the simulator replaces this in CHECKS with sim.
sim-notice:
	@echo "NOTE: make check does not include the short simulation, which is not implemented yet"

CHECKS := fmt-check vet lint tidy-check docs-check proto-check unit race sim-notice

check: $(TOOLS_STAMP) ## everything CI runs; must pass before every commit
	@$(MAKE) --no-print-directory -j$(CHECK_JOBS) --output-sync=target $(CHECKS)
	@echo "check: ok"

# --- later steps ------------------------------------------------------------
# These fail until they exist, so that nobody mistakes them for a pass.

sim sim-long e2e mutants bench demo-1 demo-2 demo-3 demo-4 demo-5 demo-6 demo-7 demo-8:
	@echo "make $@: not implemented yet" >&2; exit 1

.PHONY: demo-1 demo-2 demo-3 demo-4 demo-5 demo-6 demo-7 demo-8

clean: ## remove build and coverage output; never touches node data
	rm -rf bin coverage
