CC ?= cc
PKG_CONFIG ?= pkg-config
CPPFLAGS += -D_POSIX_C_SOURCE=200809L -D_DEFAULT_SOURCE -D_DARWIN_C_SOURCE
CFLAGS ?= -O2 -g
STRICT = -std=c17 -Wall -Wextra -Wpedantic -Werror -pthread
CRYPTO = $(shell $(PKG_CONFIG) --cflags --libs libcrypto)
SOURCES = $(wildcard c/*.c)
HEADERS = $(wildcard c/*.h)
PYTHON ?= python3
TEST = $(PYTHON) -B -m unittest discover -s tests -v
SANITIZERS ?= undefined
.PHONY: all clean c test test-c sanitize
all: c
c: build/c-server

build:
	mkdir -p $@

build/c-server: $(SOURCES) $(HEADERS) Makefile | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(STRICT) $(SOURCES) $(LDFLAGS) $(CRYPTO) -o $@

.PHONY: c-ha
c-ha: build/c-server-ha

build/c-server-ha: $(SOURCES) $(HEADERS) Makefile | build
	$(CC) $(CPPFLAGS) -DWITH_POSTGRES $(CFLAGS) $(STRICT) $(SOURCES) $(LDFLAGS) \
		$(CRYPTO) $(shell $(PKG_CONFIG) --cflags --libs libpq) -o $@

build/sanitize: $(SOURCES) $(HEADERS) Makefile FORCE | build
	$(CC) $(CPPFLAGS) $(STRICT) -O1 -g -fno-omit-frame-pointer -fsanitize=$(SANITIZERS) \
		-fno-sanitize-recover=all $(SOURCES) $(LDFLAGS) $(CRYPTO) -o $@

.PHONY: FORCE
FORCE:

test: test-c
build/accept: tests/accept.c c/accept.h Makefile | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(STRICT) $< $(LDFLAGS) -o $@

test-c: c build/accept
	./build/accept
	SERVER=build/c-server $(TEST)

sanitize: build/sanitize
	SERVER=build/sanitize $(TEST)

clean:
	rm -rf build

.PHONY: go test-go race
go: build/go-server
build/go-server: $(wildcard go/*.go) go/go.mod Makefile | build
	cd go && go build -trimpath -o ../$@ .

test-go: go
	cd go && test -z "$$(gofmt -l .)"
	cd go && go vet ./... && go test ./...
	SERVER=build/go-server $(TEST)

race: | build
	cd go && go test -race ./... && go build -race -o ../build/race .
	GORACE=atexit_sleep_ms=0 SERVER=build/race $(TEST)

.PHONY: rust test-rust
rust: build/rust-server
build/rust-server: $(wildcard rust/src/*.rs) rust/Cargo.toml rust/Cargo.lock Makefile | build
	cd rust && cargo build --release --locked --target-dir target
	cp rust/target/release/server $@.tmp && mv -f $@.tmp $@

test-rust: rust
	cd rust && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings
	cd rust && cargo test --locked
	SERVER=build/rust-server $(TEST)

.PHONY: ports compare edge bench verify mutations
ports: c go rust
test: test-go test-rust

compare: ports
	$(PYTHON) -B tests/compare.py

mutations:
	$(PYTHON) -B tests/mutations.py

edge: ports
	@set -e; for lang in c go rust; do \
		SERVER=build/$$lang-server $(PYTHON) -B tests/edge.py; \
	done

BENCH_ARGS ?=
bench: ports
	@set -e; for lang in c go rust; do \
		SERVER=build/$$lang-server $(PYTHON) -B bench/scale.py $(BENCH_ARGS); \
	done

verify: test compare mutations sanitize race

.PHONY: disk-faults sync-study
verify: disk-faults
disk-faults:
	$(PYTHON) -B tests/disk_faults.py

sync-study:
	$(PYTHON) -B bench/sync.py

# Cluster binaries have no local storage fallback.
.PHONY: ha go-ha rust-ha verify-ha
ha: c-ha go-ha rust-ha

go-ha: build/go-server-ha
build/go-server-ha: $(wildcard go/*.go) go/go.mod go/go.sum Makefile | build
	cd go && go build -mod=readonly -tags postgres -trimpath -o ../$@ .

rust-ha: build/rust-server-ha
build/rust-server-ha: $(wildcard rust/src/*.rs) rust/Cargo.toml rust/Cargo.lock Makefile | build
	cd rust && cargo build --release --locked --features postgres --target-dir ../build/ha-target
	cp build/ha-target/release/server $@.tmp && mv -f $@.tmp $@

HA_ARGS ?= --seconds 5 --rate 30
verify-ha: ha
	cd go && go vet -tags postgres ./... && go test -race -tags postgres ./...
	cd rust && cargo clippy --locked --features postgres --all-targets -- -D warnings
	cd rust && cargo test --locked --features postgres
	$(PYTHON) -B -m unittest discover -s ops -v
	$(PYTHON) -B -m unittest discover -s bench -v
	promtool check rules ops/alerts.yml
	cd ops && promtool test rules alerts.test.yml
	$(PYTHON) -B tests/postgres_contract.py
	$(PYTHON) -B cluster/exercise.py $(HA_ARGS)

.PHONY: instrument-ha
instrument-ha: | build
	$(CC) $(CPPFLAGS) -DWITH_POSTGRES $(STRICT) -O1 -g -fno-omit-frame-pointer \
		-fsanitize=$(SANITIZERS) -fno-sanitize-recover=all $(SOURCES) $(LDFLAGS) \
		$(CRYPTO) $(shell $(PKG_CONFIG) --cflags --libs libpq) -o build/c-ha-sanitize
	cd go && go build -mod=readonly -race -tags postgres -o ../build/go-ha-race .
	$(PYTHON) -B tests/postgres_contract.py build/c-ha-sanitize build/go-ha-race

.PHONY: verify-recovery
verify-recovery: ha verify-ingress verify-site verify-ingress-load
	$(PYTHON) -B -m unittest discover -s cluster -v
	$(PYTHON) -B bench/fleet_tests.py
	$(PYTHON) -B cluster/restore.py
	$(PYTHON) -B bench/fleet.py local --tenants 50 --seconds 10 --rate 5

.PHONY: verify-ingress-load
verify-ingress-load: ha
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
		$(PYTHON) -B cluster/ingress_load.py --evidence "$$tmp/run" \
		--seconds 20 --tenants 100 --rate 10

.PHONY: verify-ingress verify-site
verify-ingress: ha
	$(PYTHON) -B cluster/ingress.py

verify-site: ha
	$(PYTHON) -B cluster/site_recovery.py
