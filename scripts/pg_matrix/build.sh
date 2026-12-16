#!/usr/bin/env bash
# Run only on the assigned Linux host, with a private PG17 prefix.
set -euo pipefail
: "${ENGINE_DIR:?}" "${FDW_DIR:?}" "${PG_PRIVATE_PREFIX:?}" "${GO_P:?}"
bench=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
check_clean() {
  local repo=$1 status
  status=$(git -C "$repo" status --porcelain)
  [[ -z "$status" ]] || { echo "dirty checkout $repo" >&2; exit 1; }
}
ENGINE_DIR=$(cd -- "$ENGINE_DIR" && pwd -P)
PG_PRIVATE_PREFIX=$(cd -- "$PG_PRIVATE_PREFIX" && pwd -P)
[[ "$PG_PRIVATE_PREFIX" != / && -O "$PG_PRIVATE_PREFIX" && -w "$PG_PRIVATE_PREFIX" ]] ||
  { echo "use a private PostgreSQL tree" >&2; exit 1; }
export ENGINE_DIR
sha=$(git -C "$ENGINE_DIR" rev-parse HEAD)
bench_sha=$(git -C "$bench" rev-parse HEAD)
fdw_sha=$(git -C "$FDW_DIR" rev-parse HEAD)
for repo in "$ENGINE_DIR" "$FDW_DIR" "$bench"; do
  check_clean "$repo"
done
mkdir "${1:?fresh binary directory required}"
bin=$(cd "$1"; pwd -P)
export GOFLAGS="-p=$GO_P" GOMAXPROCS="$GO_P"
export GOWORK=off
# A different build can install a different extension in its own copy.
# Keep this copy private through hashing and every subsequent replay.
[[ "$bin/" != "$PG_PRIVATE_PREFIX/"* ]] || { echo "output inside source prefix" >&2; exit 1; }
cp -a -- "$PG_PRIVATE_PREFIX" "$bin/pg17"
export PG_PRIVATE_PREFIX="$bin/pg17"
FOUR_WAY=1 bash "$FDW_DIR/build.sh" "$PG_PRIVATE_PREFIX" "$bin"
test "$(cat "$bin/engine.sha")" = "$sha"
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
(cd "$temp"; go work init "$bench" "$ENGINE_DIR")
export GOWORK="$temp/go.work"
(cd "$bench"; resolved=$(go list -m -f '{{.Dir}}' treedb.dev)
 test "$resolved" -ef "$ENGINE_DIR"
 go build -trimpath -ldflags "-X main.engineBuildSHA=$sha -buildid=treedb-engine-$sha/pg_ycsb" -o "$bin/pg_ycsb" ./cmd/pg_ycsb)
(cd "$ENGINE_DIR"; go build -trimpath -ldflags "-buildid=treedb-engine-$sha/treedb-native-server" -o "$bin/treedb-native-server" ./cmd/treedb-native-server)
for repo in "$ENGINE_DIR" "$FDW_DIR" "$bench"; do
  check_clean "$repo"
done
test "$(git -C "$ENGINE_DIR" rev-parse HEAD)" = "$sha"
test "$(git -C "$bench" rev-parse HEAD)" = "$bench_sha"
test "$(git -C "$FDW_DIR" rev-parse HEAD)" = "$fdw_sha"
printf '%s\n' "$bench_sha" >"$bin/bench.sha"
printf '%s\n' "$fdw_sha" >"$bin/fdw.sha"
(cd "$bin"; sha256sum pg_ycsb treedb-native-server treedb-pgwire native-sql-bench owner > binaries.sha256)
(cd "$PG_PRIVATE_PREFIX"; sha256sum usr/lib/postgresql/17/lib/treedb_ipc.so \
 usr/share/postgresql/17/extension/treedb_ipc{.control,--0.1.sql}) > "$bin/extension.sha256"
