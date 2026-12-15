TREEDB ?= ../treedb
JEPSEN_DRIVER ?= etcd-multiraft
JEPSEN_FSYNC ?= false
JEPSEN_EDN ?=
JEPSEN_NEG_CONTROL ?= true
JEPSEN_WORKLOADS ?= register append
JEPSEN_NEMESIS ?= partition-majorities-ring
JEPSEN_TIME_LIMIT ?= 15
JEPSEN_CONCURRENCY ?= 4
JEPSEN_STORE_DIR ?= $(CURDIR)/jepsen/store

.PHONY: work-local work-clean build unified-bench benchprof cluster-bench collection-canonical-bench-bin collection-load-fixture treemap-bin jepsen-verify-edn jepsen-docker-smoke

work-local:
	rm -f go.work go.work.sum
	go work init . "$(TREEDB)"

work-clean:
	rm -f go.work go.work.sum

build: unified-bench benchprof cluster-bench

unified-bench:
	mkdir -p bin
	go build -o bin/unified-bench ./cmd/unified_bench

benchprof:
	mkdir -p bin
	go build -o bin/benchprof ./cmd/benchprof

cluster-bench:
	mkdir -p bin
	go build -o bin/treedb-cluster-bench ./cmd/treedb_cluster_bench

collection-canonical-bench-bin:
	mkdir -p bin
	go build -o bin/collection-canonical-bench ./cmd/collection_canonical_bench

collection-load-fixture:
	mkdir -p bin
	go build -o bin/collection-load-fixture ./cmd/collection_load_fixture

treemap-bin:
	mkdir -p bin
	go build -o bin/treemap treedb.dev/cmd/treedb

# Opt-in official Knossos offline EDN cross-verifier (requires Docker or Leiningen).
# Pass JEPSEN_EDN=/path/to/history.edn to verify an existing file, or omit to
# generate a fresh B6 smoke history and verify it alongside negative controls.
jepsen-verify-edn:
	@set -eu; \
	NEG_FLAG=""; \
	if [ "$(JEPSEN_NEG_CONTROL)" = "true" ] || [ "$(JEPSEN_NEG_CONTROL)" = "1" ]; then \
		NEG_FLAG="--negative-control"; \
	fi; \
	if [ -n "$(JEPSEN_EDN)" ]; then \
		./jepsen/scripts/verify_edn.sh $$NEG_FLAG "$(JEPSEN_EDN)"; \
	else \
		$(MAKE) cluster-bench; \
		TMP_DIR=$$(mktemp -d "$${TMPDIR:-/tmp}/treedb-jepsen-edn-XXXXXX"); \
		trap 'rm -rf "$$TMP_DIR"' EXIT; \
		EDN_FILE="$$TMP_DIR/$(JEPSEN_DRIVER).b6.edn"; \
		./bin/treedb-cluster-bench -scale=smoke -cells=B6 -drivers="$(JEPSEN_DRIVER)" -fsync="$(JEPSEN_FSYNC)" -jepsen-edn="$$EDN_FILE"; \
		./jepsen/scripts/verify_edn.sh $$NEG_FLAG "$$EDN_FILE"; \
	fi

# Opt-in end-to-end official jepsen-io/jepsen smoke suite (Knossos register +
# Elle list-append with partition-majorities-ring over serve-jepsen).
jepsen-docker-smoke: cluster-bench
	JEPSEN_DRIVER="$(JEPSEN_DRIVER)" \
	JEPSEN_FSYNC="$(JEPSEN_FSYNC)" \
	JEPSEN_WORKLOADS="$(JEPSEN_WORKLOADS)" \
	JEPSEN_NEMESIS="$(JEPSEN_NEMESIS)" \
	JEPSEN_TIME_LIMIT="$(JEPSEN_TIME_LIMIT)" \
	JEPSEN_CONCURRENCY="$(JEPSEN_CONCURRENCY)" \
	JEPSEN_STORE_DIR="$(JEPSEN_STORE_DIR)" \
	./jepsen/scripts/run_jepsen.sh
