#!/usr/bin/env bash
set -euo pipefail

# Runs official jepsen-io/jepsen Knossos (`register`) and/or Elle (`append`)
# suites against `treedb-cluster-bench serve-jepsen` (Phase 0 http-bridge) or an
# existing HTTP bridge URL.
#
# Environment overrides:
#   JEPSEN_DRIVER          (default: etcd-multiraft)
#   JEPSEN_NODES           (default: 3)
#   JEPSEN_PARTITIONS      (default: 4)
#   JEPSEN_FSYNC           (default: false)
#   JEPSEN_WORKLOADS       (default: "register append")
#   JEPSEN_NEMESIS         (default: partition-majorities-ring)
#   JEPSEN_NEMESIS_MODE    (default: http-bridge)
#   JEPSEN_CONCURRENCY     (default: 4)
#   JEPSEN_TIME_LIMIT      (default: 15)
#   JEPSEN_RATE            (default: 20)
#   JEPSEN_STORE_DIR       (default: <repo>/jepsen/store)
#   JEPSEN_BRIDGE_URL      (optional; if empty, launches local serve-jepsen)
#   JEPSEN_DOCKER_IMAGE    (default: treedb-jepsen-control:local)
#   JEPSEN_M2_VOLUME       (default: treedb-jepsen-m2)
#   JEPSEN_USE_DOCKER      (default: auto)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JEPSEN_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_DIR="$(cd "$JEPSEN_DIR/.." && pwd)"

DRIVER="${JEPSEN_DRIVER:-etcd-multiraft}"
NODES="${JEPSEN_NODES:-3}"
PARTITIONS="${JEPSEN_PARTITIONS:-4}"
FSYNC="${JEPSEN_FSYNC:-false}"
WORKLOADS="${JEPSEN_WORKLOADS:-register append}"
NEMESIS="${JEPSEN_NEMESIS:-partition-majorities-ring}"
NEMESIS_MODE="${JEPSEN_NEMESIS_MODE:-http-bridge}"
NEMESIS_INTERVAL="${JEPSEN_NEMESIS_INTERVAL:-3}"
CONCURRENCY="${JEPSEN_CONCURRENCY:-4}"
TIME_LIMIT="${JEPSEN_TIME_LIMIT:-15}"
RATE="${JEPSEN_RATE:-20}"
STORE_DIR="${JEPSEN_STORE_DIR:-$JEPSEN_DIR/store}"
BRIDGE_URL="${JEPSEN_BRIDGE_URL:-}"
DOCKER_IMAGE="${JEPSEN_DOCKER_IMAGE:-treedb-jepsen-control:local}"
M2_VOLUME="${JEPSEN_M2_VOLUME:-treedb-jepsen-m2}"
USE_DOCKER="${JEPSEN_USE_DOCKER:-auto}"
BIN_PATH="${JEPSEN_CLUSTER_BENCH_BIN:-$REPO_DIR/bin/treedb-cluster-bench}"

ensure_docker_image() {
  if [[ "$DOCKER_IMAGE" == "treedb-jepsen-control:local" ]]; then
    if ! docker image inspect "$DOCKER_IMAGE" >/dev/null 2>&1; then
      echo "==> Building $DOCKER_IMAGE from jepsen/docker/Dockerfile (target=control)"
      docker build --target control -f "$JEPSEN_DIR/docker/Dockerfile" -t "$DOCKER_IMAGE" "$JEPSEN_DIR"
    fi
  fi
}

build_nodes_csv() {
  local n="$1"
  local out=""
  for i in $(seq 1 "$n"); do
    if [[ -n "$out" ]]; then
      out="${out},n${i}"
    else
      out="n${i}"
    fi
  done
  printf '%s' "$out"
}

should_use_docker() {
  if [[ "$USE_DOCKER" == "1" || "$USE_DOCKER" == "true" ]]; then
    return 0
  fi
  if [[ "$USE_DOCKER" == "0" || "$USE_DOCKER" == "false" ]]; then
    return 1
  fi
  if command -v lein >/dev/null 2>&1; then
    return 1
  fi
  return 0
}

BRIDGE_PID=""
TMP_DIR=""

cleanup() {
  if [[ -n "$BRIDGE_PID" ]]; then
    kill -TERM "$BRIDGE_PID" >/dev/null 2>&1 || true
    wait "$BRIDGE_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$TMP_DIR" && -d "$TMP_DIR" ]]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT

mkdir -p "$STORE_DIR"
ABS_STORE_DIR="$(cd "$STORE_DIR" && pwd)"

HOST_OS="$(uname -s)"
CONTAINER_BRIDGE_URL="$BRIDGE_URL"

if [[ -z "$BRIDGE_URL" ]]; then
  if [[ ! -x "$BIN_PATH" ]]; then
    echo "==> Building $BIN_PATH"
    (cd "$REPO_DIR" && mkdir -p "$(dirname "$BIN_PATH")" && go build -trimpath -o "$BIN_PATH" ./cmd/treedb_cluster_bench)
  fi
  TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/treedb-jepsen-bridge-XXXXXX")"
  READY_FILE="$TMP_DIR/ready.url"
  LISTEN_BIND="127.0.0.1:0"
  if should_use_docker && [[ "$HOST_OS" == "Darwin" ]]; then
    LISTEN_BIND="0.0.0.0:18080"
  fi

  echo "==> Starting serve-jepsen (driver=$DRIVER nodes=$NODES partitions=$PARTITIONS fsync=$FSYNC)"
  "$BIN_PATH" serve-jepsen \
    -listen="$LISTEN_BIND" \
    -driver="$DRIVER" \
    -nodes="$NODES" \
    -partitions="$PARTITIONS" \
    -fsync="$FSYNC" \
    -data-dir="$TMP_DIR/data" \
    -ready-file="$READY_FILE" \
    >"$TMP_DIR/bridge.log" 2>&1 &
  BRIDGE_PID=$!

  for _ in $(seq 1 150); do
    if [[ -s "$READY_FILE" ]]; then
      break
    fi
    if ! kill -0 "$BRIDGE_PID" >/dev/null 2>&1; then
      echo "error: serve-jepsen exited prematurely:" >&2
      cat "$TMP_DIR/bridge.log" >&2
      exit 1
    fi
    sleep 0.2
  done
  if [[ ! -s "$READY_FILE" ]]; then
    echo "error: timed out waiting for serve-jepsen ready-file" >&2
    cat "$TMP_DIR/bridge.log" >&2
    exit 1
  fi
  BRIDGE_URL="$(tr -d '\r\n' < "$READY_FILE")"
  echo "==> serve-jepsen ready at $BRIDGE_URL"
  curl -fsS "$BRIDGE_URL/v1/health" | head -c 400
  echo ""

  CONTAINER_BRIDGE_URL="$BRIDGE_URL"
  if should_use_docker && [[ "$HOST_OS" == "Darwin" ]]; then
    PORT="${BRIDGE_URL##*:}"
    CONTAINER_BRIDGE_URL="http://host.docker.internal:$PORT"
  fi
fi

run_workload() {
  local workload="$1"
  echo ""
  echo "=================================================================="
  echo "==> Running official Jepsen workload=$workload nemesis=$NEMESIS ($NEMESIS_MODE)"
  echo "=================================================================="

  local nodes_csv
  nodes_csv="$(build_nodes_csv "$NODES")"
  local args=(
    test
    --nodes "$nodes_csv"
    --bridge-url "$CONTAINER_BRIDGE_URL"
    --workload "$workload"
    --nemesis-mode "$NEMESIS_MODE"
    --nemesis "$NEMESIS"
    --nemesis-interval "$NEMESIS_INTERVAL"
    --partitions "$PARTITIONS"
    --concurrency "$CONCURRENCY"
    --time-limit "$TIME_LIMIT"
    --rate "$RATE"
  )

  if should_use_docker; then
    if ! command -v docker >/dev/null 2>&1; then
      echo "error: neither 'lein' nor 'docker' is installed" >&2
      exit 2
    fi
    ensure_docker_image
    local net_args=()
    if [[ "$HOST_OS" == "Linux" ]]; then
      net_args+=(--network host)
    fi
    local host_uid host_gid
    host_uid="$(id -u)"
    host_gid="$(id -g)"
    docker run --rm \
      "${net_args[@]}" \
      --entrypoint /bin/bash \
      -v "$JEPSEN_DIR/project.clj:/jepsen/project.clj:ro" \
      -v "$JEPSEN_DIR/src:/jepsen/src:ro" \
      -v "$JEPSEN_DIR/resources:/jepsen/resources:ro" \
      -v "$JEPSEN_DIR/fixtures:/jepsen/fixtures:ro" \
      -v "$ABS_STORE_DIR:/jepsen/store" \
      -v "$M2_VOLUME:/root/.m2" \
      -w /jepsen \
      "$DOCKER_IMAGE" \
      -c 'set -e; marker=/tmp/.jepsen_start; touch "$marker"; rc=0; lein run "$@" || rc=$?; find /jepsen/store -mindepth 1 \( -newer "$marker" -o -cnewer "$marker" \) -exec chown -h "'"$host_uid:$host_gid"'" {} + >/dev/null 2>&1 || true; exit $rc' \
      -- "${args[@]}"
  else
    (
      cd "$JEPSEN_DIR"
      JEPSEN_STORE_DIR="$ABS_STORE_DIR" lein run "${args[@]}" --store-dir "$ABS_STORE_DIR"
    )
  fi
}

for w in $WORKLOADS; do
  run_workload "$w"
done

echo ""
echo "==> Jepsen runs complete. Reports stored under: $ABS_STORE_DIR"
ls -la "$ABS_STORE_DIR"
