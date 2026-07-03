#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${PORT:-9050}"
KEY="${KEY:-test_server}"
LAYER="${LAYER:-none}"
SERVER_LAYER="${SERVER_LAYER:-${LAYER}}"
CLIENT_LAYER="${CLIENT_LAYER:-${LAYER}}"
SERVER_MODE="${SERVER_MODE:-normal}"
CLIENT_MODE="${CLIENT_MODE:-normal}"
LOG_DIR="${ROOT}/interop/.logs"
SERVER_LOG="${LOG_DIR}/go-server.log"
CLIENT_LOG="${LOG_DIR}/csharp-client.log"

mkdir -p "${LOG_DIR}"
rm -f "${SERVER_LOG}" "${CLIENT_LOG}"

cleanup() {
  if [[ -n "${SERVER_PID:-}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

(cd "${ROOT}" && go run ./cmd/interop-go-server -addr "127.0.0.1:${PORT}" -key "${KEY}" -layer "${SERVER_LAYER}" -mode "${SERVER_MODE}") >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 100); do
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

(cd "${ROOT}/interop/csharp/GoServerClient" && dotnet run --no-restore -- "127.0.0.1" "${PORT}" "${KEY}" "${CLIENT_LAYER}" "${CLIENT_MODE}") >"${CLIENT_LOG}" 2>&1

wait "${SERVER_PID}"
trap - EXIT

cat "${SERVER_LOG}"
cat "${CLIENT_LOG}"
