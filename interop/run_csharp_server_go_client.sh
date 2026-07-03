#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${PORT:-9051}"
KEY="${KEY:-test_server}"
LAYER="${LAYER:-none}"
SERVER_LAYER="${SERVER_LAYER:-${LAYER}}"
CLIENT_LAYER="${CLIENT_LAYER:-${LAYER}}"
SERVER_MODE="${SERVER_MODE:-normal}"
CLIENT_MODE="${CLIENT_MODE:-normal}"
EXPECT_ERROR="${EXPECT_ERROR:-}"
LOG_DIR="${ROOT}/interop/.logs"
SERVER_LOG="${LOG_DIR}/csharp-server.log"
CLIENT_LOG="${LOG_DIR}/go-client.log"

mkdir -p "${LOG_DIR}"
rm -f "${SERVER_LOG}" "${CLIENT_LOG}"

cleanup() {
  if [[ -n "${SERVER_PID:-}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

(cd "${ROOT}/interop/csharp/CSharpServer" && dotnet run --no-restore -- "${PORT}" "${KEY}" "${SERVER_LAYER}" "${SERVER_MODE}") >"${SERVER_LOG}" 2>&1 &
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

client_args=(-addr "127.0.0.1:${PORT}" -key "${KEY}" -layer "${CLIENT_LAYER}" -mode "${CLIENT_MODE}")
if [[ -n "${EXPECT_ERROR}" ]]; then
  client_args+=(-expect-error "${EXPECT_ERROR}")
fi
(cd "${ROOT}" && go run ./cmd/interop-go-client "${client_args[@]}") >"${CLIENT_LOG}" 2>&1

wait "${SERVER_PID}"
trap - EXIT

cat "${SERVER_LOG}"
cat "${CLIENT_LOG}"
