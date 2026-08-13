GO     ?= go
BINDIR ?= bin
PKGS   := ./...

.PHONY: all build test race cover vet fmt bench bench-sync clean

all: vet race build

build:
	@mkdir -p $(BINDIR)
	$(GO) build -o $(BINDIR)/lsmbench ./cmd/lsmbench

test:
	$(GO) test $(PKGS) -count=1

# The engine is concurrent by design — lock-free memtable reads alongside a
# writer, background compaction rewriting files under live readers — so the
# race detector is the meaningful test target, not an optional extra.
race:
	$(GO) test $(PKGS) -race -count=1 -timeout 600s

cover:
	$(GO) test $(PKGS) -coverprofile=coverage.out -count=1
	$(GO) tool cover -func=coverage.out | tail -1

vet:
	$(GO) vet $(PKGS)

fmt:
	$(GO) fmt $(PKGS)

bench: build
	./$(BINDIR)/lsmbench -n 200000 -value-size 100

# Durable mode: one fsync per write unless writes are batched.
bench-sync: build
	./$(BINDIR)/lsmbench -n 20000 -value-size 100 -sync=true

clean:
	rm -rf $(BINDIR) benchdata coverage.out
