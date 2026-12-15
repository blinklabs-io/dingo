#!/usr/bin/env bash

# Copyright 2026 Blink Labs Software
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Run the experimental post-quantum devnet as local processes: three block
# producers and one relay, all Dingo, in a run-owned directory.
#
# Usage:
#   ./run.sh [-d DIR] [-p BASE_PORT] [-t SECONDS]
#
# The dingo binary must be built with the post-quantum libraries available.
# The script runs until interrupted or until the -t duration passes (default
# 120), then stops the nodes it started. Logs are DIR/logs/*.log.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"
RUN_DIR=""
BASE_PORT=4100
DURATION=120

while getopts "d:p:t:" opt; do
	case "${opt}" in
	d) RUN_DIR="${OPTARG}" ;;
	p) BASE_PORT="${OPTARG}" ;;
	t) DURATION="${OPTARG}" ;;
	*) exit 2 ;;
	esac
done
if [[ -z "${RUN_DIR}" ]]; then
	RUN_DIR="$(mktemp -d -t dingo-pqnet.XXXXXX)"
fi
mkdir -p "${RUN_DIR}/logs" "${RUN_DIR}/bin"
# Dingo refuses a socket whose parent directory others can write.
mkdir -m 700 -p "${RUN_DIR}/sock"

pids=()
cleanup() {
	for pid in "${pids[@]}"; do
		kill "${pid}" 2>/dev/null || true
	done
	wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

(cd "${REPO_ROOT}" &&
	go build -tags dingo_extra_plugins -o "${RUN_DIR}/bin/dingo" ./cmd/dingo &&
	go run ./internal/test/devnet/pqnet \
		-out "${RUN_DIR}/net" -base-port "${BASE_PORT}")

start_node() {
	local name="$1" index="$2" topology="$3" producer="$4"
	local port=$((BASE_PORT + index))
	local env_args=(
		CARDANO_NETWORK=devnet
		CARDANO_CONFIG="${RUN_DIR}/net/config/config.json"
		CARDANO_TOPOLOGY="${RUN_DIR}/net/topology/${topology}.json"
		CARDANO_DATABASE_PATH="${RUN_DIR}/db/${name}"
		CARDANO_BLOCK_PRODUCER="${producer}"
		DINGO_GENESIS_BOOTSTRAP_CORROBORATION_PEERS=0
		DINGO_DEBUG=1
		DINGO_UTXORPC_PORT="$((BASE_PORT + 80 + index))"
	)
	if [[ "${producer}" == "true" ]]; then
		local keys="${RUN_DIR}/net/keys/${name}"
		env_args+=(
			CARDANO_SHELLEY_VRF_KEY="${keys}/vrf.skey"
			CARDANO_SHELLEY_KES_KEY="${keys}/kes.skey"
			CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE="${keys}/opcert.cert"
		)
	fi
	mkdir -p "${RUN_DIR}/db/${name}"
	env "${env_args[@]}" "${RUN_DIR}/bin/dingo" serve \
		--bind-addr 127.0.0.1 \
		--port "${port}" \
		--private-port "$((BASE_PORT + 20 + index))" \
		--metrics-port "$((BASE_PORT + 40 + index))" \
		--health-port "$((BASE_PORT + 60 + index))" \
		--socket-path "${RUN_DIR}/sock/${name}.socket" \
		>"${RUN_DIR}/logs/${name}.log" 2>&1 &
	pids+=("$!")
}

start_node pool1 1 pool1 true
start_node pool2 2 pool2 true
start_node pool3 3 pool3 true
start_node relay 0 relay false

echo "run directory: ${RUN_DIR}"
sleep "${DURATION}"
