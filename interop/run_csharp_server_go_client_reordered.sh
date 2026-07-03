#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROXY_PORT="${PROXY_PORT:-9532}"
SERVER_PORT="${SERVER_PORT:-9533}"
KEY="${KEY:-test_server}"
LAYER="${LAYER:-none}"
SERVER_LAYER="${SERVER_LAYER:-${LAYER}}"
CLIENT_LAYER="${CLIENT_LAYER:-${LAYER}}"
SERVER_MODE="${SERVER_MODE:-normal}"
CLIENT_MODE="${CLIENT_MODE:-normal}"
REORDER_DIRECTION="${REORDER_DIRECTION:-client-to-server}"
REORDER_EVERY="${REORDER_EVERY:-3}"
REORDER_LIMIT="${REORDER_LIMIT:-160}"
REORDER_SKIP="${REORDER_SKIP:-4}"
REORDER_DELAY="${REORDER_DELAY:-25ms}"
LOG_DIR="${ROOT}/interop/.logs"
SERVER_LOG="${LOG_DIR}/csharp-server-reorder.log"
PROXY_LOG="${LOG_DIR}/udp-proxy-csharp-server.log"
CLIENT_LOG="${LOG_DIR}/go-client-reorder.log"

mkdir -p "${LOG_DIR}"
rm -f "${SERVER_LOG}" "${PROXY_LOG}" "${CLIENT_LOG}"

cleanup() {
  for pid in "${CLIENT_PID:-}" "${PROXY_PID:-}" "${SERVER_PID:-}"; do
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      kill "${pid}" 2>/dev/null || true
      wait "${pid}" 2>/dev/null || true
    fi
  done
}
trap cleanup EXIT

(cd "${ROOT}/interop/csharp/CSharpServer" && dotnet run --no-restore -- "${SERVER_PORT}" "${KEY}" "${SERVER_LAYER}" "${SERVER_MODE}") >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 160); do
  if grep -q '^READY ' "${SERVER_LOG}" 2>/dev/null; then
    break
  fi
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    cat "${SERVER_LOG}" >&2
    exit 1
  fi
  sleep 0.05
done

if ! grep -q '^READY ' "${SERVER_LOG}" 2>/dev/null; then
  cat "${SERVER_LOG}" >&2
  echo "C# server did not become ready" >&2
  exit 1
fi

(cd "${ROOT}" && go run ./cmd/interop-udp-proxy -listen "127.0.0.1:${PROXY_PORT}" -target "127.0.0.1:${SERVER_PORT}" -direction "${REORDER_DIRECTION}" -every "${REORDER_EVERY}" -limit "${REORDER_LIMIT}" -skip "${REORDER_SKIP}" -delay "${REORDER_DELAY}") >"${PROXY_LOG}" 2>&1 &
PROXY_PID=$!

for _ in $(seq 1 100); do
  if grep -q '^READY ' "${PROXY_LOG}" 2>/dev/null; then
    break
  fi
  if ! kill -0 "${PROXY_PID}" 2>/dev/null; then
    cat "${PROXY_LOG}" >&2
    exit 1
  fi
  sleep 0.05
done

if ! grep -q '^READY ' "${PROXY_LOG}" 2>/dev/null; then
  cat "${PROXY_LOG}" >&2
  echo "UDP proxy did not become ready" >&2
  exit 1
fi

(cd "${ROOT}" && go run ./cmd/interop-go-client -addr "127.0.0.1:${PROXY_PORT}" -key "${KEY}" -layer "${CLIENT_LAYER}" -mode "${CLIENT_MODE}") >"${CLIENT_LOG}" 2>&1

wait "${SERVER_PID}"
trap - EXIT
cleanup

cat "${SERVER_LOG}"
cat "${PROXY_LOG}"
cat "${CLIENT_LOG}"
