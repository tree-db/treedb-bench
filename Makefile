TREEDB ?= ../treedb

.PHONY: work-local work-clean build

work-local:
	rm -f go.work go.work.sum
	go work init . "$(TREEDB)"

work-clean:
	rm -f go.work go.work.sum

build:
	go build -o bin/unified-bench ./cmd/unified_bench
	go build -o bin/benchprof ./cmd/benchprof
