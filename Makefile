# Developer tasks for the blood_websocket workspace. Run `make` or `make help`.
.DEFAULT_GOAL := help
SHELL := /bin/sh

BLOOD   ?= blood
ENTRY   ?= blood_ws_echo.main
BIN     ?= echo
PYTHON  ?= python3
ARGS    ?=

.PHONY: help all check lint fmt fmt-check test test-release build e2e run bench bench-e2e bench-rust clean

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_.-]+:.*## / {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

all: check lint fmt-check test build e2e ## Run the full verification suite

check: ## Typecheck the workspace
	$(BLOOD) check

lint: ## Lint Blood sources and syntax-check Python tests
	$(BLOOD) lint
	@if [ -f tests/e2e.py ]; then $(PYTHON) -m py_compile tests/e2e.py; fi

fmt: ## Apply Blood's automatic lint fixes (no separate formatter)
	$(BLOOD) lint --fix

fmt-check: ## Verify no automatic lint fixes are pending
	$(BLOOD) lint --fix --dry-run

test: ## Run unit tests (dev build)
	$(BLOOD) test

test-release: ## Run unit tests (release build)
	$(BLOOD) test --release

build: ## Build the HTTP-server echo example into ./$(BIN)
	$(BLOOD) build $(ENTRY) -o ./$(BIN)

e2e: build ## Run live WebSocket checks against the built echo server
	@ECHO_BIN=./$(BIN) $(PYTHON) tests/e2e.py

run: build ## Run the echo server; override ARGS="8080"
	./$(BIN) $(ARGS)

bench: ## Run in-language microbenchmarks (blood bench)
	$(BLOOD) bench bench/src/benches.blood

bench-rust: ## Build the Rust tungstenite comparison binaries
	cd bench/rust && cargo build --release --offline

bench-e2e: build bench-rust ## Run end-to-end echo benchmarks (Blood vs Rust tungstenite)
	./scripts/bench_e2e.sh

clean: ## Remove build artifacts
	rm -f ./$(BIN)
	rm -rf tests/__pycache__
	rm -rf bench/rust/target
