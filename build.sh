#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

TARGETS_LIST=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    --targets)
      shift
      if [ "$#" -eq 0 ]; then
        echo "Missing value for --targets" >&2
        exit 1
      fi
      TARGETS_LIST+=("$1")
      shift
      ;;
    --targets=*)
      TARGETS_LIST+=("${1#*=}")
      shift
      ;;
    *)
      TARGETS_LIST+=("$1")
      shift
      ;;
  esac
done

if [ "${#TARGETS_LIST[@]}" -gt 0 ]; then
  TARGETS="$(IFS=,; echo "${TARGETS_LIST[*]}")"
else
  TARGETS="${TARGETS:-windows/amd64,linux/amd64,linux/arm64}"
fi

HOST_OS="$(go env GOHOSTOS)"
HOST_ARCH="$(go env GOHOSTARCH)"

DIST_DIR="$SCRIPT_DIR/dist"
STAGING_DIR="$DIST_DIR/staging"
mkdir -p "$STAGING_DIR"

export CGO_ENABLED=0

go test -mod=vendor -count=1 ./internal/... ./cmd/...

go run -mod=vendor ./cmd/pack \
  -mode stage \
  -manifest ./manifest.json \
  -dist "$DIST_DIR" \
  -staging "$STAGING_DIR" \
  -targets "$TARGETS"

PLUGIN_ID="$(go list -f '{{.Name}}' . >/dev/null && awk -F'"' '/"id"[[:space:]]*:/ {print $4; exit}' ./manifest.json)"
PLUGIN_VERSION="$(awk -F'"' '/"version"[[:space:]]*:/ {print $4; exit}' ./manifest.json)"
BASE_CMD="$(awk -F'"' '/"command"[[:space:]]*:/ {print $4; exit}' ./manifest.json)"
BASE_CMD="${BASE_CMD%.exe}"
EXPECTED_CHECK="ok plugin=${PLUGIN_ID} version=${PLUGIN_VERSION} storage_protocol=1 transport=grpc/1/mtls config_schema_version=1"

IFS=',' read -r -a TARGET_ARRAY <<< "$TARGETS"
for raw_target in "${TARGET_ARRAY[@]}"; do
  target="$(echo "$raw_target" | tr -d '[:space:]')"
  [ -n "$target" ] || continue
  target_os="${target%%/*}"
  target_arch="${target#*/}"
  if [ "$target_os" = "$target" ] || [ -z "$target_os" ] || [ -z "$target_arch" ]; then
    echo "Invalid target '$target': expected <os>/<arch>" >&2
    exit 1
  fi

  stage_dir="$STAGING_DIR/${target_os}-${target_arch}"
  if [ "$target_os" = "windows" ]; then
    bin_name="${BASE_CMD}.exe"
  else
    bin_name="${BASE_CMD}"
  fi
  bin_path="$stage_dir/$bin_name"

  CGO_ENABLED=0 GOOS="$target_os" GOARCH="$target_arch" \
    go build -mod=vendor -trimpath -ldflags '-s -w' -o "$bin_path" .

  if [ "$target_os" != "windows" ]; then
    chmod 0755 "$bin_path"
  fi

  if [ "$target_os" = "$HOST_OS" ] && [ "$target_arch" = "$HOST_ARCH" ]; then
    check_out="$("$bin_path" --check)"
    if [ "$check_out" != "$EXPECTED_CHECK" ]; then
      echo "Executable --check mismatch for ${target_os}/${target_arch}: got '$check_out', want '$EXPECTED_CHECK'" >&2
      exit 1
    fi
    go test -mod=vendor -count=1 . -args -binary-dir "$stage_dir"
  fi
done

go run -mod=vendor ./cmd/pack \
  -mode package \
  -manifest ./manifest.json \
  -dist "$DIST_DIR" \
  -staging "$STAGING_DIR" \
  -targets "$TARGETS"
