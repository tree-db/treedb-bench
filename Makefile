TREEDB ?= ../treedb

.PHONY: work-local work-clean build unified-bench benchprof collection-canonical-bench-bin collection-load-fixture treemap-bin

work-local:
	rm -f go.work go.work.sum
	go work init . "$(TREEDB)"

work-clean:
	rm -f go.work go.work.sum

build: unified-bench benchprof

unified-bench:
	mkdir -p bin
	go build -o bin/unified-bench ./cmd/unified_bench

benchprof:
	mkdir -p bin
	go build -o bin/benchprof ./cmd/benchprof

collection-canonical-bench-bin:
	mkdir -p bin
	go build -o bin/collection-canonical-bench ./cmd/collection_canonical_bench

collection-load-fixture:
	mkdir -p bin
	go build -o bin/collection-load-fixture ./cmd/collection_load_fixture

treemap-bin:
	mkdir -p bin
	go build -o bin/treemap treedb.dev/cmd/treedb
