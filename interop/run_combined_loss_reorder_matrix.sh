#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${ROOT}/interop/.logs"
MATRIX_LOG="${LOG_DIR}/combined-loss-reorder-matrix.log"
BASE_PORT="${BASE_PORT:-9590}"
REORDER_EVERY="${REORDER_EVERY:-4}"
REORDER_LIMIT="${REORDER_LIMIT:-140}"
REORDER_SKIP="${REORDER_SKIP:-8}"
REORDER_DELAY="${REORDER_DELAY:-35ms}"

mkdir -p "${LOG_DIR}"
: >"${MATRIX_LOG}"

next_port="${BASE_PORT}"

run_case() {
  local name="$1"
  local script="$2"
  local server_layer="$3"
  local client_layer="$4"
  local direction="$5"

  local proxy_port="${next_port}"
  local server_port="$((next_port + 1))"
  next_port="$((next_port + 2))"

  {
    printf '\n== %s ==\n' "${name}"
    printf 'script=%s proxy=%s server=%s server_layer=%s client_layer=%s direction=%s every=%s limit=%s skip=%s delay=%s\n' \
      "${script}" "${proxy_port}" "${server_port}" "${server_layer}" "${client_layer}" "${direction}" \
      "${REORDER_EVERY}" "${REORDER_LIMIT}" "${REORDER_SKIP}" "${REORDER_DELAY}"
  } | tee -a "${MATRIX_LOG}"

  PROXY_PORT="${proxy_port}" \
  SERVER_PORT="${server_port}" \
  SERVER_LAYER="${server_layer}" \
  CLIENT_LAYER="${client_layer}" \
  REORDER_DIRECTION="${direction}" \
  REORDER_EVERY="${REORDER_EVERY}" \
  REORDER_LIMIT="${REORDER_LIMIT}" \
  REORDER_SKIP="${REORDER_SKIP}" \
  REORDER_DELAY="${REORDER_DELAY}" \
    "${ROOT}/${script}" 2>&1 | tee -a "${MATRIX_LOG}"
}

run_case "csharp-server ordered inbound loss with both-way reorder" \
  "interop/run_csharp_server_go_client_reordered.sh" \
  "drop-every-reliable-ordered-inbound:3:96" "none" "both"
run_case "csharp-server unordered inbound loss with both-way reorder" \
  "interop/run_csharp_server_go_client_reordered.sh" \
  "drop-every-reliable-unordered-inbound:3:96" "none" "both"
run_case "csharp-server reliable-sequenced inbound loss with both-way reorder" \
  "interop/run_csharp_server_go_client_reordered.sh" \
  "drop-every-reliable-sequenced-inbound:3:96" "none" "both"

run_case "csharp-server ordered inbound loss with server-to-client reorder" \
  "interop/run_csharp_server_go_client_reordered.sh" \
  "drop-every-reliable-ordered-inbound:3:96" "none" "server-to-client"
run_case "csharp-server unordered inbound loss with server-to-client reorder" \
  "interop/run_csharp_server_go_client_reordered.sh" \
  "drop-every-reliable-unordered-inbound:3:96" "none" "server-to-client"
run_case "csharp-server reliable-sequenced inbound loss with server-to-client reorder" \
  "interop/run_csharp_server_go_client_reordered.sh" \
  "drop-every-reliable-sequenced-inbound:3:96" "none" "server-to-client"

run_case "go-server ordered csharp-outbound loss with both-way reorder" \
  "interop/run_go_server_csharp_client_reordered.sh" \
  "none" "drop-every-reliable-ordered-outbound:5:96" "both"
run_case "go-server unordered csharp-outbound loss with both-way reorder" \
  "interop/run_go_server_csharp_client_reordered.sh" \
  "none" "drop-every-reliable-unordered-outbound:3:96" "both"
run_case "go-server reliable-sequenced csharp-outbound loss with both-way reorder" \
  "interop/run_go_server_csharp_client_reordered.sh" \
  "none" "drop-every-reliable-sequenced-outbound:3:96" "both"

run_case "go-server ordered csharp-outbound loss with server-to-client reorder" \
  "interop/run_go_server_csharp_client_reordered.sh" \
  "none" "drop-every-reliable-ordered-outbound:5:96" "server-to-client"
run_case "go-server unordered csharp-outbound loss with server-to-client reorder" \
  "interop/run_go_server_csharp_client_reordered.sh" \
  "none" "drop-every-reliable-unordered-outbound:3:96" "server-to-client"
run_case "go-server reliable-sequenced csharp-outbound loss with server-to-client reorder" \
  "interop/run_go_server_csharp_client_reordered.sh" \
  "none" "drop-every-reliable-sequenced-outbound:3:96" "server-to-client"

echo "combined loss+reorder matrix complete; log=${MATRIX_LOG}" | tee -a "${MATRIX_LOG}"
