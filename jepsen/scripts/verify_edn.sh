#!/usr/bin/env bash
set -euo pipefail

# Offline Knossos EDN cross-verifier wrapper.
# Uses native `lein` when available, otherwise runs inside official
# `clojure:temurin-21-lein` Docker container with a cached Maven/Clojars volume.
#
# Usage:
#   jepsen/scripts/verify_edn.sh [--format json|edn] [--negative-control] <history.edn> [...]

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JEPSEN_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
DOCKER_IMAGE="${JEPSEN_DOCKER_IMAGE:-treedb-jepsen-control:local}"
M2_VOLUME="${JEPSEN_M2_VOLUME:-treedb-jepsen-m2}"
USE_DOCKER="${JEPSEN_USE_DOCKER:-auto}"

ensure_docker_image() {
  if [[ "$DOCKER_IMAGE" == "treedb-jepsen-control:local" ]]; then
    if ! docker image inspect "$DOCKER_IMAGE" >/dev/null 2>&1; then
      echo "==> Building $DOCKER_IMAGE from jepsen/docker/Dockerfile (target=control)" >&2
      docker build --target control -f "$JEPSEN_DIR/docker/Dockerfile" -t "$DOCKER_IMAGE" "$JEPSEN_DIR" >&2
    fi
  fi
}

FORMAT="json"
RUN_NEG_CONTROL=false
FILES=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --format)
      FORMAT="$2"
      shift 2
      ;;
    --format=*)
      FORMAT="${1#*=}"
      shift
      ;;
    --negative-control)
      RUN_NEG_CONTROL=true
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [--format json|edn] [--negative-control] <history.edn> [more.edn ...]"
      exit 0
      ;;
    *)
      FILES+=("$1")
      shift
      ;;
  esac
done

if [[ ${#FILES[@]} -eq 0 ]]; then
  echo "error: provide at least one .edn history path" >&2
  exit 2
fi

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

run_knossos_file() {
  local edn_path="$1"
  local abs_path
  abs_path="$(cd "$(dirname "$edn_path")" && pwd)/$(basename "$edn_path")"
  if [[ ! -f "$abs_path" ]]; then
    echo "error: EDN file not found: $abs_path" >&2
    return 2
  fi

  if should_use_docker; then
    if ! command -v docker >/dev/null 2>&1; then
      echo "error: neither 'lein' nor 'docker' is installed" >&2
      return 2
    fi
    ensure_docker_image
    local dir_path file_name
    dir_path="$(dirname "$abs_path")"
    file_name="$(basename "$abs_path")"
    docker run --rm \
      --entrypoint lein \
      -v "$JEPSEN_DIR/project.clj:/jepsen/project.clj:ro" \
      -v "$JEPSEN_DIR/src:/jepsen/src:ro" \
      -v "$JEPSEN_DIR/resources:/jepsen/resources:ro" \
      -v "$JEPSEN_DIR/fixtures:/jepsen/fixtures:ro" \
      -v "$dir_path:/input:ro" \
      -v "$M2_VOLUME:/root/.m2" \
      -w /jepsen \
      "$DOCKER_IMAGE" \
      run -m jepsen.verify-edn --format "$FORMAT" "/input/$file_name"
  else
    (
      cd "$JEPSEN_DIR"
      lein run -m jepsen.verify-edn --format "$FORMAT" "$abs_path"
    )
  fi
}

for f in "${FILES[@]}"; do
  echo "==> Verifying EDN history with official Knossos: $f"
  run_knossos_file "$f"
done

if [[ "$RUN_NEG_CONTROL" == "true" ]]; then
  for neg in "$JEPSEN_DIR/fixtures/stale_read_invalid.edn" "$JEPSEN_DIR/fixtures/lost_write_invalid.edn"; do
    echo "==> Negative control (expecting Knossos valid? false / non-zero exit): $neg"
    set +e
    run_knossos_file "$neg"
    rc=$?
    set -e
    if [[ $rc -eq 0 ]]; then
      echo "ERROR: negative control unexpectedly passed (exit 0): $neg" >&2
      exit 1
    fi
    echo "OK: negative control rejected with exit code $rc"
  done
fi
