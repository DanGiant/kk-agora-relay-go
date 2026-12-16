#!/usr/bin/env bash
# POC 第 2 步：单连接加密入会冒烟（Linux x86-64 + make build-poc 产物）
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="${ROOT_DIR}/bin/kk-poc-join-smoke"
REAL_SDK="${ROOT_DIR}/third_party/Agora-Golang-Server-SDK-real/agora_sdk"

if [[ ! -x "${BIN}" ]]; then
  echo "ERROR: ${BIN} missing; run: make build-poc" >&2
  exit 1
fi
if [[ ! -d "${REAL_SDK}" ]]; then
  echo "ERROR: ${REAL_SDK} missing; run: make setup-agora-sdk" >&2
  exit 1
fi

export LD_LIBRARY_PATH="${REAL_SDK}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"

if [[ -z "${AGORA_APP_ID:-}" ]]; then
  echo "ERROR: set AGORA_APP_ID" >&2
  exit 1
fi
if [[ -z "${AGORA_RTC_TOKEN:-}" ]]; then
  echo "ERROR: set AGORA_RTC_TOKEN (console or later kk-poc-token)" >&2
  exit 1
fi

exec "${BIN}" "$@"
