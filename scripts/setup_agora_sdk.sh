#!/usr/bin/env bash
# 拉取声网官方 Agora-Golang-Server-SDK，打入 OnIntraRequestReceived 关键帧回调补丁，
# 并在 Linux x86-64 上执行 make deps 下载原生动态库。
#
# 真实 SDK 落在 third_party/Agora-Golang-Server-SDK-real/（不入库）。
# 仓库内 third_party/Agora-Golang-Server-SDK/ 仍保留 stub，供默认纯 Go 构建。
# 本脚本不修改 go.mod；build-poc 在构建时临时切换 replace。
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STUB_DIR="${ROOT_DIR}/third_party/Agora-Golang-Server-SDK"
REAL_DIR="${ROOT_DIR}/third_party/Agora-Golang-Server-SDK-real"
SDK_TAG="${AGORA_GO_SDK_TAG:-v2.4.22}"
# 使用 GitHub tag 源码包，避免嵌套 .git（不入库、也无 hooks 权限问题）
SDK_TARBALL_URL="${AGORA_GO_SDK_TARBALL_URL:-https://github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/archive/refs/tags/${SDK_TAG}.tar.gz}"
MARKER_FILE="${REAL_DIR}/.kk-agora-relay-sdk-tag"

OS="$(uname -s)"
ARCH="$(uname -m)"
IS_LINUX_AMD64=0
if [[ "${OS}" == "Linux" && "${ARCH}" == "x86_64" ]]; then
  IS_LINUX_AMD64=1
fi

mkdir -p "${ROOT_DIR}/third_party"

echo "==> host: ${OS}/${ARCH}  tag: ${SDK_TAG}"
echo "==> real SDK dir: ${REAL_DIR}"

need_fetch=0
if [[ ! -f "${REAL_DIR}/go_sdk/rtc/type_convert.go" ]]; then
  need_fetch=1
elif [[ ! -f "${MARKER_FILE}" ]] || [[ "$(cat "${MARKER_FILE}")" != "${SDK_TAG}" ]]; then
  echo "==> [1/3] existing checkout tag mismatch or missing marker, re-fetching ${SDK_TAG}..."
  need_fetch=1
else
  echo "==> [1/3] real SDK already present at ${SDK_TAG}"
fi

if [[ "${need_fetch}" -eq 1 ]]; then
  echo "==> [1/3] downloading ${SDK_TARBALL_URL}..."
  tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/agora-go-sdk.XXXXXX")"
  cleanup_tmp() { rm -rf "${tmp_dir}"; }
  trap cleanup_tmp EXIT
  archive="${tmp_dir}/sdk.tgz"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL -o "${archive}" "${SDK_TARBALL_URL}"
  else
    wget -q -O "${archive}" "${SDK_TARBALL_URL}"
  fi
  mkdir -p "${tmp_dir}/extract"
  # 排除 IDE 目录：部分环境禁止写入 .vscode，且对编译无用
  tar -xzf "${archive}" -C "${tmp_dir}/extract" \
    --exclude='.vscode' \
    --exclude='*/.vscode' \
    --exclude='*/.vscode/*'
  extracted="$(find "${tmp_dir}/extract" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
  if [[ -z "${extracted}" || ! -f "${extracted}/go_sdk/rtc/type_convert.go" ]]; then
    echo "ERROR: unexpected archive layout from ${SDK_TARBALL_URL}" >&2
    exit 1
  fi
  rm -rf "${REAL_DIR}"
  mkdir -p "$(dirname "${REAL_DIR}")"
  mv "${extracted}" "${REAL_DIR}"
  printf '%s\n' "${SDK_TAG}" > "${MARKER_FILE}"
  trap - EXIT
  cleanup_tmp
fi

TARGET_FILE="${REAL_DIR}/go_sdk/rtc/type_convert.go"
if [[ ! -f "${TARGET_FILE}" ]]; then
  echo "ERROR: missing ${TARGET_FILE} after clone" >&2
  exit 1
fi

echo "==> [2/3] ensuring OnIntraRequestReceived Cgo binding in type_convert.go..."
python3 - "${TARGET_FILE}" <<'PY'
import sys

path = sys.argv[1]
with open(path, "r", encoding="utf-8") as f:
    src = f.read()

marker = "ret.on_intra_request_received ="
if marker in src:
    print("Patch already applied.")
    raise SystemExit(0)

# v2.4.22 使用 (*[0]byte)(C.cgo_...) 风格；锚在 CLocalUserObserver 末尾视频轨回调之后。
anchors = [
    "\tret.on_video_track_unpublished = (*[0]byte)(C.cgo_on_video_track_unpublished)",
    "\tret.on_remote_video_track_statistics = (*[0]byte)(C.cgo_on_remote_video_track_statistics)",
]
patch_line = "\tret.on_intra_request_received = (*[0]byte)(C.cgo_on_intra_request_received)"

chosen = None
for needle in anchors:
    if needle in src:
        chosen = needle
        break

if chosen is None:
    raise SystemExit(
        "ERROR: no patch anchor found in type_convert.go; "
        "upstream CLocalUserObserver layout may have changed"
    )

src = src.replace(chosen, chosen + "\n" + patch_line, 1)
with open(path, "w", encoding="utf-8") as f:
    f.write(src)
print(f"Patch applied after anchor: {chosen.strip()}")
PY

echo "==> [3/3] fetching native Agora C++ SDK (make deps)..."
if [[ "${IS_LINUX_AMD64}" -eq 1 ]]; then
  (
    cd "${REAL_DIR}"
    make deps
  )
  if [[ ! -d "${REAL_DIR}/agora_sdk" ]]; then
    echo "ERROR: make deps finished but ${REAL_DIR}/agora_sdk is missing" >&2
    exit 1
  fi
  echo "Native SDK ready at ${REAL_DIR}/agora_sdk"
else
  echo "SKIP make deps: host is ${OS}/${ARCH}, native Server SDK deps require Linux x86_64."
  echo "Download + patch are done; run this script again on a Linux x86_64 build host before make build-poc."
fi

if [[ ! -f "${STUB_DIR}/go_sdk/rtc/agoraservice_stub.go" ]]; then
  echo "WARN: stub at ${STUB_DIR} is missing; default (non-agora_sdk) builds may fail typecheck."
fi

cat <<EOF

Setup finished.
  real SDK : ${REAL_DIR}
  stub SDK : ${STUB_DIR}  (kept for default builds; go.mod replace unchanged)

Next on Linux x86_64:
  make build-poc
EOF
