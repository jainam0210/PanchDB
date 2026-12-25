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
	docs-check check sim sim-long e2e soak mutants bench clean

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
SOURCES := git ls-files -co --exclude-standard -- '*.go' go.mod go.sum | sort | xargs sha256sum | sha256sum | cut -c1-64

sim-long: ## run SEEDS=first-last for at most BUDGET, and record the result
	@mkdir -p $(SIM_RESULTS)
	@{ date -u +'date: %Y-%m-%dT%H:%M:%SZ'; \
	echo "commit: $$(git describe --always --dirty --abbrev=12)"; \
	echo "sources: $$($(SOURCES))"; \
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

SOAK_RESULTS ?= $(CURDIR)/tests/integration/results

soak: ## mixed load and faults on real processes for BUDGET, recorded in tests/integration/results
	@mkdir -p bin/e2e
	@PANCHDB_E2E=1 E2E_DIR=$(CURDIR)/bin/e2e E2E_SEED=$(E2E_SEED) SOAK=$(BUDGET) SOAK_RESULTS=$(SOAK_RESULTS) \
	SOURCES=$$($(SOURCES)) go test -count=1 -v -timeout 24h ./tests/integration -run '^TestSoak$$' | grep -v '^=== '

CHECKS := fmt-check vet lint tidy-check docs-check proto-check unit race sim

check: $(TOOLS_STAMP) ## format, lint, tests, race, short simulation; must pass before every commit
	@$(MAKE) --no-print-directory -j$(CHECK_JOBS) --output-sync=target $(CHECKS)
	@echo "check: ok"

# --- demos and benchmarks ---------------------------------------------------

DEMOS := demo-1 demo-2 demo-3 demo-4 demo-5 demo-6 demo-7 demo-8
.PHONY: $(DEMOS) bench-etcd bench-smoke plots ops-test
$(DEMOS):
	@python3 scripts/build.py demo $(IMAGE_IF_USED)
	@python3 scripts/demo/$(patsubst demo-%,%,$@).py --mode $(MODE) --nodes $(NODES)

EXPERIMENT ?= matrix
bench: build $(if $(filter all etcd,$(EXPERIMENT)),bench-etcd) ## run a native SPEC 15 suite, set EXPERIMENT=all for all suites
	python3 benchmarks/run.py $(EXPERIMENT)

bench-smoke: build bench-etcd ## check that every suite works; its numbers mean nothing and stay in .cache
	python3 benchmarks/run.py --smoke all
	for d in .cache/bench-smoke/*/; do python3 benchmarks/plot.py "$$d" "$$d/plots"; done

bench-etcd: ## build the comparison adapter in its own module
	cd benchmarks/etcd && go build -o ../../bin/etcdbench .

plots: ## plot a raw run with RUN=benchmarks/results/<directory>
	@test -n "$(RUN)" || { echo 'set RUN to a raw run directory' >&2; exit 1; }
	python3 benchmarks/plot.py "$(RUN)" "$(RUN)/plots"

ops-test: ## test scripts and the nested comparison module
	python3 -m unittest discover scripts
	python3 -m unittest discover benchmarks
	cd benchmarks/etcd && go test -race ./... && go vet ./... && go mod tidy -diff

clean: ## remove build and coverage output; never touches node data
	rm -rf bin coverage

MODE ?= native
NODES ?= 3
IMAGE_IF_USED = $(if $(filter compose,$(MODE)),image)
.PHONY: image up down reset monitoring
image: ## build the local non-root server image, unless it is up to date
	@python3 scripts/build.py image

up monitoring: ## start the local cluster (MODE=native or compose, NODES=3 or 5)
	@python3 scripts/build.py binaries $(IMAGE_IF_USED)
	@python3 scripts/cluster.py up --mode $(MODE) --nodes $(NODES) $(if $(filter monitoring,$@),--monitoring)

down reset: ## stop the cluster, reset also prompts before deleting data
	@python3 scripts/cluster.py $@ --mode $(MODE) --nodes $(NODES)
