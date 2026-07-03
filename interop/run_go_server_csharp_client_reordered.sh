#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROXY_PORT="${PROXY_PORT:-9530}"
SERVER_PORT="${SERVER_PORT:-9531}"
KEY="${KEY:-test_server}"
LAYER="${LAYER:-none}"
SERVER_LAYER="${SERVER_LAYER:-${LAYER}}"
CLIENT_LAYER="${CLIENT_LAYER:-${LAYER}}"
REORDER_DIRECTION="${REORDER_DIRECTION:-client-to-server}"
REORDER_EVERY="${REORDER_EVERY:-3}"
REORDER_LIMIT="${REORDER_LIMIT:-160}"
REORDER_SKIP="${REORDER_SKIP:-4}"
REORDER_DELAY="${REORDER_DELAY:-25ms}"
LOG_DIR="${ROOT}/interop/.logs"
SERVER_LOG="${LOG_DIR}/go-server-reorder.log"
PROXY_LOG="${LOG_DIR}/udp-proxy-go-server.log"
CLIENT_LOG="${LOG_DIR}/csharp-client-reorder.log"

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

(cd "${ROOT}" && go run ./cmd/interop-go-server -addr "127.0.0.1:${SERVER_PORT}" -key "${KEY}" -layer "${SERVER_LAYER}") >"${SERVER_LOG}" 2>&1 &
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
  echo "Go server did not become ready" >&2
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

(cd "${ROOT}/interop/csharp/GoServerClient" && dotnet run --no-restore -- "127.0.0.1" "${PROXY_PORT}" "${KEY}" "${CLIENT_LAYER}") >"${CLIENT_LOG}" 2>&1

wait "${SERVER_PID}"
trap - EXIT
cleanup

cat "${SERVER_LOG}"
cat "${PROXY_LOG}"
cat "${CLIENT_LOG}"
