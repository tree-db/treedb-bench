#!/usr/bin/env bash
set -euo pipefail
umask 0022
export GOWORK=off GOFLAGS="" LC_ALL=C
root=$PWD
out="$RUNNER_TEMP/guard"
mkdir "$out"
[[ "$MODE" == candidate || "$MODE" == released ]]
[[ "$ENGINE_SHA" =~ ^[a-f0-9]{40}$ ]]
[[ "$(git -C candidate rev-parse HEAD)" == "$ENGINE_SHA" ]]
[[ "$(git -C baseline rev-parse HEAD)" == "$(python3 -B -c 'import sys;sys.path.insert(0,".github/release/g");import guard;print(guard.BASE)')" ]]
git -C candidate merge-base --is-ancestor HEAD refs/remotes/origin/main
python3 -B -m unittest discover -s scripts/pg17 -p test_scorecard.py
python3 -B -m unittest discover -s .github/release/g
lscpu > "$out/cpu.txt"
for side in baseline candidate; do
  sha="$(git -C "$side" rev-parse HEAD)"
  (
    cd "$side"
    CGO_ENABLED=0 go build -buildvcs=true -trimpath -o "$out/$side-pgwire" ./cmd/treedb-pgwire
  )
  ENGINE_SHA="$sha" PGWIRE_BIN="$out/$side-pgwire" SCORECARD_JSON_OUT="$out/$side.json" bash scripts/pg17/scorecard.sh
  if [[ "$1" == release ]]; then
    (
      cd "$side"
      go test -trimpath -c -o "$out/$side-iter.test" ./engine/kv
      go test -trimpath -c -o "$out/$side-dict.test" ./internal/valuelog
    )
    mkdir "$out/$side-bench"
    git archive HEAD | tar -x -C "$out/$side-bench"
    (
      cd "$out/$side-bench"
      mod_mode="-mod=readonly"
      if [[ "$side" == candidate && "$MODE" == released ]]; then
        version="$(jq -er .module_versions.engine "$RUNNER_TEMP/request.json")"
        go mod download -json "treedb.dev@$version" | jq -e --arg sha "$sha" '.Origin.Hash == $sha'
        go list -mod=readonly -m -json treedb.dev | jq -e --arg v "$version" '.Version == $v and .Replace == null'
      else
        mod_mode="-mod=mod"
        go mod edit -replace="treedb.dev=$root/$side"
        go list "$mod_mode" -m -json treedb.dev | jq -e --arg dir "$root/$side" '.Replace.Dir == $dir'
      fi
      go test "$mod_mode" -trimpath -count=1 -timeout=5m -json -run '^TestRunBenchmark_ReadSnapshotAppendOnlyGuardrail$' ./cmd/unified_bench > "$out/$side-read.jsonl"
      jq -es 'any(.[]; .Action=="pass" and .Test=="TestRunBenchmark_ReadSnapshotAppendOnlyGuardrail")' "$out/$side-read.jsonl"
    )
  fi
done
python3 -B .github/release/g/guard.py "$out" "$1"
