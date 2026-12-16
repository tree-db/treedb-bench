#!/usr/bin/env bash
# Run only on the assigned Linux host, with a private PG17 prefix.
set -euo pipefail
: "${ENGINE_DIR:?}" "${FDW_DIR:?}" "${PG_PRIVATE_PREFIX:?}" "${GO_P:?}"
bench=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
for repo in "$ENGINE_DIR" "$FDW_DIR" "$bench"; do
  [[ -z $(git -C "$repo" status --porcelain) ]] || { echo "dirty checkout $repo" >&2; exit 1; }
done
mkdir "${1:?fresh binary directory required}"
bin=$(cd "$1"; pwd -P)
export GOFLAGS="-p=$GO_P" GOMAXPROCS="$GO_P"
export GOWORK=off
sha=$(git -C "$ENGINE_DIR" rev-parse HEAD)
FOUR_WAY=1 bash "$FDW_DIR/build.sh" "$PG_PRIVATE_PREFIX" "$bin"
[[ $(cat "$bin/engine.sha") == "$sha" ]]
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
(cd "$temp"; go work init "$bench" "$ENGINE_DIR")
export GOWORK="$temp/go.work"
(cd "$bench"; test "$(go list -m -f '{{.Dir}}' treedb.dev)" = "$ENGINE_DIR"
 go build -trimpath -ldflags "-X main.engineBuildSHA=$sha -buildid=treedb-engine-$sha/pg_ycsb" -o "$bin/pg_ycsb" ./cmd/pg_ycsb)
(cd "$ENGINE_DIR"; go build -trimpath -ldflags "-buildid=treedb-engine-$sha/treedb-native-server" -o "$bin/treedb-native-server" ./cmd/treedb-native-server)
[[ $(git -C "$ENGINE_DIR" rev-parse HEAD) == "$sha" && -z $(git -C "$ENGINE_DIR" status --porcelain) ]]
git -C "$bench" rev-parse HEAD >"$bin/bench.sha"
git -C "$FDW_DIR" rev-parse HEAD >"$bin/fdw.sha"
(cd "$bin"; sha256sum pg_ycsb treedb-native-server treedb-pgwire native-sql-bench owner > binaries.sha256)
(cd "$PG_PRIVATE_PREFIX"; sha256sum usr/lib/postgresql/17/lib/treedb_ipc.so \
 usr/share/postgresql/17/extension/treedb_ipc{.control,--0.1.sql}) > "$bin/extension.sha256"
