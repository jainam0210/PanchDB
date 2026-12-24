SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

TOOLS := bin/tools
TOOLS_STAMP := $(TOOLS)/.stamp
GO_DIRS := cmd internal pkg tests
# Parallel jobs of make check. Each runs its own go command, so keep it small.
CHECK_JOBS ?= 3
TEST_TIMEOUT ?= 10m

.PHONY: help build tools proto proto-check fmt fmt-check vet lint unit race tidy-check \
	docs-check check sim sim-long e2e mutants bench clean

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

# --- simulation -------------------------------------------------------------

SIM_TEST := go test -count=1 -v ./tests/sim -run '^(TestSeeds|TestFaults)$$'
SIM_FILTER := grep -Ev '^(=== |    --- PASS|    sim_test.go:.* hash=)'
SEED ?=
SEEDS ?= 1-100000
BUDGET ?= 30m
SIM_RESULTS := tests/sim/results
MUTANT_SEEDS ?= 1000

sim: ## run the short simulation, or replay one seed with SEED=n
ifeq ($(SEED),)
	@SIM_SEEDS=1-1000 $(SIM_TEST) -timeout $(TEST_TIMEOUT) | $(SIM_FILTER)
else
	SEED=$(SEED) $(SIM_TEST) -timeout $(TEST_TIMEOUT)
endif

# The source hash names the code even before it is committed.
sim-long: ## run SEEDS=first-last for at most BUDGET, and record the result
	@mkdir -p $(SIM_RESULTS)
	@{ date -u +'date: %Y-%m-%dT%H:%M:%SZ'; \
	echo "commit: $$(git describe --always --dirty --abbrev=12)"; \
	echo "sources: $$(git ls-files -co --exclude-standard -- '*.go' go.mod go.sum | sort | xargs sha256sum | sha256sum | cut -c1-64)"; \
	echo "host: $$(go version | cut -d' ' -f3-), $$(nproc) CPUs"; \
	echo "seeds: $(SEEDS), at most $(BUDGET)"; \
	SIM_SEEDS=$(SEEDS) SIM_BUDGET=$(BUDGET) $(SIM_TEST) -timeout 24h | $(SIM_FILTER); } | tee $(SIM_RESULTS)/long.txt

mutants: ## break each rule in a copy and check that its test notices
	@mkdir -p $(SIM_RESULTS)
	@go run ./tests/mutations -seeds $(MUTANT_SEEDS) | tee $(SIM_RESULTS)/mutants.txt

E2E_SEED ?= 1

e2e: ## test real processes; E2E_SEED=n sets the first seed, E2E_RACE=1 builds them with -race
	@mkdir -p bin/e2e
	@PANCHDB_E2E=1 E2E_DIR=$(CURDIR)/bin/e2e E2E_SEED=$(E2E_SEED) \
	go test -count=1 -v -parallel 4 -timeout $(TEST_TIMEOUT) ./tests/integration | grep -v '^=== '

CHECKS := fmt-check vet lint tidy-check docs-check proto-check unit race sim

check: $(TOOLS_STAMP) ## everything CI runs; must pass before every commit
	@$(MAKE) --no-print-directory -j$(CHECK_JOBS) --output-sync=target $(CHECKS)
	@echo "check: ok"

# --- later steps ------------------------------------------------------------
# These fail until they exist, so that nobody mistakes them for a pass.

bench demo-1 demo-2 demo-3 demo-4 demo-5 demo-6 demo-7 demo-8:
	@echo "make $@: not implemented yet" >&2; exit 1

.PHONY: demo-1 demo-2 demo-3 demo-4 demo-5 demo-6 demo-7 demo-8

clean: ## remove build and coverage output; never touches node data
	rm -rf bin coverage
