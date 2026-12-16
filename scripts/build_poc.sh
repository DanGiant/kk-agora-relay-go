#!/usr/bin/env bash
# POC 构建：在 Linux x86-64 上链接真实声网 Server SDK。
# 构建期间临时把 go.mod replace 切到 Agora-Golang-Server-SDK-real，结束后恢复。
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

OS="$(uname -s)"
ARCH="$(uname -m)"
if [[ "${OS}" != "Linux" || "${ARCH}" != "x86_64" ]]; then
  echo "ERROR: make build-poc requires Linux x86_64 (current: ${OS}/${ARCH})" >&2
  echo "On this host use: make build  (mock driver) or make setup-agora-sdk (clone+patch only)" >&2
  exit 1
fi

REAL_DIR="${ROOT_DIR}/third_party/Agora-Golang-Server-SDK-real"
REPLACE_PATH="github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/v2"
REAL_REPLACE="./third_party/Agora-Golang-Server-SDK-real"
BIN_DIR="${ROOT_DIR}/bin"
POC_TAGS="${POC_TAGS:-agora_sdk}"

bash "${ROOT_DIR}/scripts/setup_agora_sdk.sh"

if [[ ! -d "${REAL_DIR}/agora_sdk" ]]; then
  echo "ERROR: ${REAL_DIR}/agora_sdk missing; setup did not download native libs" >&2
  exit 1
fi

mkdir -p "${BIN_DIR}"

GOMOD_BAK="$(mktemp "${ROOT_DIR}/go.mod.pocbak.XXXXXX")"
GOSUM_BAK=""
cp go.mod "${GOMOD_BAK}"
if [[ -f go.sum ]]; then
  GOSUM_BAK="$(mktemp "${ROOT_DIR}/go.sum.pocbak.XXXXXX")"
  cp go.sum "${GOSUM_BAK}"
fi

restore_gomod() {
  if [[ -f "${GOMOD_BAK}" ]]; then
    mv -f "${GOMOD_BAK}" go.mod
  fi
  if [[ -n "${GOSUM_BAK}" && -f "${GOSUM_BAK}" ]]; then
    mv -f "${GOSUM_BAK}" go.sum
  fi
}
trap restore_gomod EXIT

go mod edit -replace "${REPLACE_PATH}=${REAL_REPLACE}"

export CGO_ENABLED=1
export LD_LIBRARY_PATH="${REAL_DIR}/agora_sdk${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"

echo "==> building dispatcher (no agora tags)..."
go build -o "${BIN_DIR}/kk-relay-dispatcher" ./cmd/kk-relay-dispatcher

echo "==> building kk-poc-token (no agora tags)..."
go build -o "${BIN_DIR}/kk-poc-token" ./cmd/kk-poc-token

echo "==> building worker with -tags '${POC_TAGS}'..."
go build -tags "${POC_TAGS}" -o "${BIN_DIR}/kk-relay-worker" ./cmd/kk-relay-worker

echo "==> building join-smoke with -tags '${POC_TAGS}'..."
go build -tags "${POC_TAGS}" -o "${BIN_DIR}/kk-poc-join-smoke" ./cmd/kk-poc-join-smoke

echo "==> building agora-probe with -tags '${POC_TAGS}'..."
go build -tags "${POC_TAGS}" -o "${BIN_DIR}/kk-poc-agora-probe" ./cmd/kk-poc-agora-probe

echo "==> build-poc ok"
echo "    ${BIN_DIR}/kk-relay-dispatcher"
echo "    ${BIN_DIR}/kk-relay-worker"
echo "    ${BIN_DIR}/kk-poc-token"
echo "    ${BIN_DIR}/kk-poc-join-smoke"
echo "    ${BIN_DIR}/kk-poc-agora-probe"
echo "    LD_LIBRARY_PATH must include ${REAL_DIR}/agora_sdk at runtime"
# trap EXIT 会把 go.mod / go.sum 恢复为 stub replace
