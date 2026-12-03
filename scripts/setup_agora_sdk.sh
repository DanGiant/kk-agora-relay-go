#!/usr/bin/env bash
set -euo pipefail

# 下载并修补声网官方 Agora-Golang-Server-SDK (修复 CLocalUserObserver 漏绑 on_intra_request_received 缺陷)
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SDK_DIR="${ROOT_DIR}/third_party/Agora-Golang-Server-SDK"
SDK_TAG="${AGORA_GO_SDK_TAG:-v2.4.22}"

mkdir -p "${ROOT_DIR}/third_party"

if [ ! -d "${SDK_DIR}/.git" ]; then
  echo "[1/3] Cloning Agora-Golang-Server-SDK (${SDK_TAG})..."
  rm -rf "${SDK_DIR}"
  git clone --branch "${SDK_TAG}" --depth 1 https://github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK.git "${SDK_DIR}"
fi

TARGET_FILE="${SDK_DIR}/go_sdk/rtc/type_convert.go"
if [ -f "${TARGET_FILE}" ]; then
  if ! grep -q "ret.on_intra_request_received = C.on_intra_request_received" "${TARGET_FILE}"; then
    echo "[2/3] Applying mandatory OnIntraRequestReceived Cgo callback patch to ${TARGET_FILE}..."
    python3 - "${TARGET_FILE}" <<'PY'
import sys
path = sys.argv[1]
with open(path, "r", encoding="utf-8") as f:
    src = f.read()

needle = "ret.on_local_video_track_statistics = C.on_local_video_track_statistics(C.cgo_on_local_video_track_statistics)"
patch = needle + "\n\tret.on_intra_request_received = C.on_intra_request_received(C.cgo_on_intra_request_received)"
if needle not in src:
    raise SystemExit("ERROR: expected anchor line not found in type_convert.go")

src = src.replace(needle, patch, 1)
with open(path, "w", encoding="utf-8") as f:
    f.write(src)
print("Patch applied successfully.")
PY
  else
    echo "[2/3] Patch already applied."
  fi
fi

echo "[3/3] Building Agora native SDK deps..."
echo "Run 'cd ${SDK_DIR} && make deps' on Linux x86-64 build host, then add replace directive in go.mod:"
echo "  go mod edit -replace github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/v2=./third_party/Agora-Golang-Server-SDK"
echo "  go build -tags 'agora_sdk opus_cgo' ./cmd/kk-relay-worker"
