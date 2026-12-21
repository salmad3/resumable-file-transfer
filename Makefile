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

build/sanitize: $(SOURCES) $(HEADERS) Makefile FORCE | build
	$(CC) $(CPPFLAGS) $(STRICT) -O1 -g -fno-omit-frame-pointer -fsanitize=$(SANITIZERS) \
		-fno-sanitize-recover=all $(SOURCES) $(LDFLAGS) $(CRYPTO) -o $@

.PHONY: FORCE
FORCE:

test: test-c
test-c: c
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
	cd go && go vet ./... && go test ./...
	SERVER=build/go-server $(TEST)

race: | build
	cd go && go test -race ./... && go build -race -o ../build/race .
	GORACE=atexit_sleep_ms=0 SERVER=build/race $(TEST)

.PHONY: rust test-rust
rust: build/rust-server
build/rust-server: $(wildcard rust/src/*.rs) rust/Cargo.toml rust/Cargo.lock Makefile | build
	cd rust && cargo build --release --locked
	cp rust/target/release/server $@

test-rust: rust
	cd rust && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings
	cd rust && cargo test --locked
	SERVER=build/rust-server $(TEST)
