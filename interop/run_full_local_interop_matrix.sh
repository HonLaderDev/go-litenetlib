#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${ROOT}/interop/.logs"
MATRIX_LOG="${LOG_DIR}/full-local-interop-matrix.log"
BASE_PORT="${BASE_PORT:-9700}"
RUN_COMBINED_LOSS_REORDER="${RUN_COMBINED_LOSS_REORDER:-1}"
FULL_LOCAL_MATRIX_STEP_PAUSE="${FULL_LOCAL_MATRIX_STEP_PAUSE:-0.25}"

mkdir -p "${LOG_DIR}"
: >"${MATRIX_LOG}"

next_port="${BASE_PORT}"
RESERVED_PORT=""

reserve_port() {
  RESERVED_PORT="${next_port}"
  next_port="$((next_port + 1))"
}

run_step() {
  local name="$1"
  shift

  {
    printf '\n== %s ==\n' "${name}"
    printf 'command='
    printf '%q ' "$@"
    printf '\n'
  } | tee -a "${MATRIX_LOG}"

  "$@" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_with_port() {
  local name="$1"
  local port="$2"
  shift 2

  {
    printf '\n== %s ==\n' "${name}"
    printf 'PORT=%s command=' "${port}"
    printf '%q ' "$@"
    printf '\n'
  } | tee -a "${MATRIX_LOG}"

  PORT="${port}" "$@" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_go_server_csharp_client_layer() {
  local layer="$1"
  local port
  reserve_port
  port="${RESERVED_PORT}"
  {
    printf '\n== go-server/csharp-client layer=%s ==\n' "${layer}"
    printf 'PORT=%s LAYER=%s script=interop/run_go_server_csharp_client.sh\n' "${port}" "${layer}"
  } | tee -a "${MATRIX_LOG}"

  PORT="${port}" LAYER="${layer}" "${ROOT}/interop/run_go_server_csharp_client.sh" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_csharp_server_go_client_layer() {
  local layer="$1"
  local port
  reserve_port
  port="${RESERVED_PORT}"
  {
    printf '\n== csharp-server/go-client layer=%s ==\n' "${layer}"
    printf 'PORT=%s LAYER=%s script=interop/run_csharp_server_go_client.sh\n' "${port}" "${layer}"
  } | tee -a "${MATRIX_LOG}"

  PORT="${port}" LAYER="${layer}" "${ROOT}/interop/run_csharp_server_go_client.sh" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_csharp_server_expected_error() {
  local mode="$1"
  local expected="$2"
  local port
  reserve_port
  port="${RESERVED_PORT}"
  {
    printf '\n== csharp-server/go-client expected-error=%s ==\n' "${expected}"
    printf 'PORT=%s SERVER_MODE=%s EXPECT_ERROR=%s script=interop/run_csharp_server_go_client.sh\n' \
      "${port}" "${mode}" "${expected}"
  } | tee -a "${MATRIX_LOG}"

  PORT="${port}" SERVER_MODE="${mode}" EXPECT_ERROR="${expected}" "${ROOT}/interop/run_csharp_server_go_client.sh" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_reconnect_pair() {
  local mode="$1"
  local layer="$2"
  local server_layer="$3"
  local client_layer="$4"
  local port

  reserve_port
  port="${RESERVED_PORT}"
  {
    printf '\n== csharp-server/go-client reconnect mode=%s layer=%s server_layer=%s client_layer=%s ==\n' \
      "${mode}" "${layer}" "${server_layer}" "${client_layer}"
    printf 'PORT=%s SERVER_MODE=%s CLIENT_MODE=%s LAYER=%s SERVER_LAYER=%s CLIENT_LAYER=%s script=interop/run_csharp_server_go_client.sh\n' \
      "${port}" "${mode}" "${mode}" "${layer}" "${server_layer}" "${client_layer}"
  } | tee -a "${MATRIX_LOG}"
  PORT="${port}" SERVER_MODE="${mode}" CLIENT_MODE="${mode}" LAYER="${layer}" SERVER_LAYER="${server_layer}" CLIENT_LAYER="${client_layer}" \
    "${ROOT}/interop/run_csharp_server_go_client.sh" 2>&1 | tee -a "${MATRIX_LOG}"

  reserve_port
  port="${RESERVED_PORT}"
  {
    printf '\n== go-server/csharp-client reconnect mode=%s layer=%s server_layer=%s client_layer=%s ==\n' \
      "${mode}" "${layer}" "${server_layer}" "${client_layer}"
    printf 'PORT=%s SERVER_MODE=%s CLIENT_MODE=%s LAYER=%s SERVER_LAYER=%s CLIENT_LAYER=%s script=interop/run_go_server_csharp_client.sh\n' \
      "${port}" "${mode}" "${mode}" "${layer}" "${server_layer}" "${client_layer}"
  } | tee -a "${MATRIX_LOG}"
  PORT="${port}" SERVER_MODE="${mode}" CLIENT_MODE="${mode}" LAYER="${layer}" SERVER_LAYER="${server_layer}" CLIENT_LAYER="${client_layer}" \
    "${ROOT}/interop/run_go_server_csharp_client.sh" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_csharp_server_go_client_reconnect() {
  local mode="$1"
  local layer="$2"
  local server_layer="$3"
  local client_layer="$4"
  local port
  reserve_port
  port="${RESERVED_PORT}"

  {
    printf '\n== csharp-server/go-client reconnect mode=%s layer=%s server_layer=%s client_layer=%s ==\n' \
      "${mode}" "${layer}" "${server_layer}" "${client_layer}"
    printf 'PORT=%s SERVER_MODE=%s CLIENT_MODE=%s LAYER=%s SERVER_LAYER=%s CLIENT_LAYER=%s script=interop/run_csharp_server_go_client.sh\n' \
      "${port}" "${mode}" "${mode}" "${layer}" "${server_layer}" "${client_layer}"
  } | tee -a "${MATRIX_LOG}"
  PORT="${port}" SERVER_MODE="${mode}" CLIENT_MODE="${mode}" LAYER="${layer}" SERVER_LAYER="${server_layer}" CLIENT_LAYER="${client_layer}" \
    "${ROOT}/interop/run_csharp_server_go_client.sh" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_go_server_csharp_client_reconnect() {
  local mode="$1"
  local layer="$2"
  local server_layer="$3"
  local client_layer="$4"
  local port
  reserve_port
  port="${RESERVED_PORT}"

  {
    printf '\n== go-server/csharp-client reconnect mode=%s layer=%s server_layer=%s client_layer=%s ==\n' \
      "${mode}" "${layer}" "${server_layer}" "${client_layer}"
    printf 'PORT=%s SERVER_MODE=%s CLIENT_MODE=%s LAYER=%s SERVER_LAYER=%s CLIENT_LAYER=%s script=interop/run_go_server_csharp_client.sh\n' \
      "${port}" "${mode}" "${mode}" "${layer}" "${server_layer}" "${client_layer}"
  } | tee -a "${MATRIX_LOG}"
  PORT="${port}" SERVER_MODE="${mode}" CLIENT_MODE="${mode}" LAYER="${layer}" SERVER_LAYER="${server_layer}" CLIENT_LAYER="${client_layer}" \
    "${ROOT}/interop/run_go_server_csharp_client.sh" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_reorder_pair() {
  local direction="$1"
  local proxy_port
  local server_port

  reserve_port
  proxy_port="${RESERVED_PORT}"
  reserve_port
  server_port="${RESERVED_PORT}"
  {
    printf '\n== go-server/csharp-client reorder direction=%s ==\n' "${direction}"
    printf 'PROXY_PORT=%s SERVER_PORT=%s REORDER_DIRECTION=%s script=interop/run_go_server_csharp_client_reordered.sh\n' \
      "${proxy_port}" "${server_port}" "${direction}"
  } | tee -a "${MATRIX_LOG}"
  PROXY_PORT="${proxy_port}" SERVER_PORT="${server_port}" REORDER_DIRECTION="${direction}" \
    "${ROOT}/interop/run_go_server_csharp_client_reordered.sh" 2>&1 | tee -a "${MATRIX_LOG}"

  reserve_port
  proxy_port="${RESERVED_PORT}"
  reserve_port
  server_port="${RESERVED_PORT}"
  {
    printf '\n== csharp-server/go-client reorder direction=%s ==\n' "${direction}"
    printf 'PROXY_PORT=%s SERVER_PORT=%s REORDER_DIRECTION=%s script=interop/run_csharp_server_go_client_reordered.sh\n' \
      "${proxy_port}" "${server_port}" "${direction}"
  } | tee -a "${MATRIX_LOG}"
  PROXY_PORT="${proxy_port}" SERVER_PORT="${server_port}" REORDER_DIRECTION="${direction}" \
    "${ROOT}/interop/run_csharp_server_go_client_reordered.sh" 2>&1 | tee -a "${MATRIX_LOG}"
}

for layer in none crc32c xor; do
  run_go_server_csharp_client_layer "${layer}"
  sleep "${FULL_LOCAL_MATRIX_STEP_PAUSE}"
  run_csharp_server_go_client_layer "${layer}"
  sleep "${FULL_LOCAL_MATRIX_STEP_PAUSE}"
done

run_csharp_server_expected_error "reject" "rejected"
run_csharp_server_expected_error "peer-not-found" "peer-not-found"

run_reconnect_pair "reconnect" "crc32c" "crc32c" "crc32c"
run_csharp_server_go_client_reconnect "reconnect" "none" "drop-reliable-ordered-inbound:2" "none"
run_csharp_server_go_client_reconnect "reconnect-unordered" "none" "drop-reliable-unordered-inbound:2" "none"
run_csharp_server_go_client_reconnect "reconnect-reliable-sequenced" "none" "drop-reliable-sequenced-inbound:2" "none"
run_go_server_csharp_client_reconnect "reconnect" "none" "none" "drop-every-reliable-ordered-outbound:1:1"
run_go_server_csharp_client_reconnect "reconnect-unordered" "none" "none" "drop-every-reliable-unordered-outbound:1:1"
run_go_server_csharp_client_reconnect "reconnect-reliable-sequenced" "none" "none" "drop-every-reliable-sequenced-outbound:1:1"

for direction in client-to-server server-to-client both; do
  run_reorder_pair "${direction}"
done

if [[ "${RUN_COMBINED_LOSS_REORDER}" != "0" ]]; then
  BASE_PORT="${next_port}" "${ROOT}/interop/run_combined_loss_reorder_matrix.sh" 2>&1 | tee -a "${MATRIX_LOG}"
  next_port="$((next_port + 32))"
fi

run_step "packet-processor-csharp-probe" \
  dotnet run --project "${ROOT}/interop/csharp/PacketProcessorProbe/PacketProcessorProbe.csproj" --no-restore

reserve_port
run_with_port "go-ntp-server/csharp-client" "${RESERVED_PORT}" \
  "${ROOT}/interop/run_go_ntp_server_csharp_client.sh"

reserve_port
run_with_port "go-ntp-server/go-client" "${RESERVED_PORT}" \
  "${ROOT}/interop/run_go_ntp_server_go_client.sh"

reserve_port
run_with_port "go-nat-mediator/csharp-peers" "${RESERVED_PORT}" \
  "${ROOT}/interop/run_go_nat_mediator_csharp_peers.sh"

echo "full local interop matrix complete; log=${MATRIX_LOG}" | tee -a "${MATRIX_LOG}"
