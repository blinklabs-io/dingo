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

# Run DevNet end-to-end tests.
#
# This script:
#   1. Starts the DevNet (configurator + all nodes)
#   2. Waits for all nodes to become healthy
#   3. Runs the Go integration tests tagged with //go:build linux && devnet
#   4. Tears down the DevNet and reports results
#
# Usage:
#   ./run-tests.sh --runtime container --accelerated
#   ./run-tests.sh                    # Run all devnet tests (default: all-dingo network)
#   ./run-tests.sh --conformance      # Run against the dingo + cardano-node reference network
#   ./run-tests.sh --accelerated      # Run accelerated timeline and governance scenarios
#   ./run-tests.sh --tachys           # Run the Tachys multi-node timeline
#   ./run-tests.sh -run TestBasic     # Run specific test pattern
#   ./run-tests.sh --keep-up          # Don't tear down on success (for debugging)
#
# --accelerated brings the network up on the accelerated spec (shorter
# slots, epochs and security parameter) and runs the event-driven scenario
# timeline plus the Conway SPO governance ratification scenario in dingo
# mode. It composes with --conformance to run the timeline against the
# dingo + cardano-node topology. Without it the canonical
# timing network and the full suite run as before, which is what soak and
# canary runs use.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Dispatch before probing Docker or allocating Linux-only topology paths.
RUNTIME="${DEVNET_RUNTIME:-docker}"
RUNTIME_ARGS=()
while (( $# > 0 )); do
  case "$1" in
    --runtime)
      if (( $# < 2 )); then
        echo "--runtime requires docker or container" >&2
        exit 2
      fi
      RUNTIME="$2"
      shift 2
      ;;
    --runtime=*) RUNTIME="${1#*=}"; shift ;;
    *) RUNTIME_ARGS+=("$1"); shift ;;
  esac
done
set -- "${RUNTIME_ARGS[@]+"${RUNTIME_ARGS[@]}"}"
case "${RUNTIME}" in
  docker) ;;
  container) exec bash "${SCRIPT_DIR}/run-tests-container.sh" "$@" ;;
  *) echo "Unsupported runtime: ${RUNTIME} (use docker or container)" >&2; exit 2 ;;
esac

PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"
# shellcheck source=compose-project.sh
source "${SCRIPT_DIR}/compose-project.sh"
devnet_compose_project
devnet_render_topology
devnet_ports

# Parse arguments
KEEP_UP=false
ACCELERATED=false
LEIOS=false
TACHYS=false
# Mode selection: default dingo (all-dingo network), --conformance for the
# dingo + cardano-node reference network.
MODE="${MODE:-dingo}"
TEST_ARGS=()
USER_RUN_FILTER=false
for arg in "$@"; do
  case "${arg}" in
    --keep-up)     KEEP_UP=true ;;
    --conformance) MODE="conformance" ;;
    --accelerated) ACCELERATED=true ;;
    --leios)       LEIOS=true ;;
    --tachys)      TACHYS=true ;;
    -run|-run=*|-test.run|-test.run=*)
                   USER_RUN_FILTER=true; TEST_ARGS+=("${arg}") ;;
    *)             TEST_ARGS+=("${arg}") ;;
  esac
done

if [[ "${TACHYS}" == "true" && "${MODE}" != "dingo" ]]; then
  echo "[run-tests] ERROR: --tachys requires the all-Dingo profile" >&2
  exit 1
fi
if [[ "${TACHYS}" == "true" && "${LEIOS}" == "true" ]]; then
  echo "[run-tests] ERROR: --tachys selects its own network spec" >&2
  exit 1
fi

# --leios --conformance keeps the all-Dingo Leios network and adds a stock
# cardano-node 11.3.0 follower to it; the conformance profile itself has no
# Leios-capable reference service.
LEIOS_REFERENCE=false
if [[ "${LEIOS}" == "true" && "${MODE}" == "conformance" ]]; then
  LEIOS_REFERENCE=true
  MODE="dingo"
fi
if [[ "${LEIOS}" == "true" && "${MODE}" != "dingo" ]]; then
  echo "[run-tests] ERROR: --leios requires the all-Dingo profile" >&2
  exit 1
fi
if [[ "${LEIOS}" == "true" && "${ACCELERATED}" == "true" ]]; then
  echo "[run-tests] ERROR: --leios selects its own accelerated Dijkstra spec; do not combine it with --accelerated" >&2
  exit 1
fi
if [[ "${LEIOS}" == "true" && "${USER_RUN_FILTER}" == "true" ]]; then
  echo "[run-tests] ERROR: --leios selects its own scenarios; do not combine it with -run" >&2
  exit 1
fi
if [[ "${LEIOS_REFERENCE}" != "true" ]]; then
  unset DEVNET_LEIOS_REFERENCE_ENABLED DEVNET_LEIOS_REFERENCE_ADDR
  unset DEVNET_LEIOS_REFERENCE_NTC_ADDR
fi
if [[ "${LEIOS}" != "true" ]]; then
  unset DEVNET_LEIOS_ENABLED DEVNET_LEIOS_VOTE_SIGNING_KEY_FILE
  unset DEVNET_DINGO_RUN_MODE
  unset DEVNET_DINGO_START_ERA
  unset DEVNET_TXPUMP_TRANSACTION_ERA
  unset DEVNET_TXPUMP_START_DELAY_SECONDS
  unset DEVNET_TXPUMP_TX_COUNT
fi
if [[ "${TACHYS}" != "true" ]]; then
  unset DEVNET_CONSENSUS_PROVIDER DEVNET_GENESIS_BOOTSTRAP_ENABLED
fi

# Derive mode-specific variables. COMPOSE_PROFILES is exported unconditionally
# (not defaulted) so the --conformance flag always wins over any pre-existing
# environment or .env value.
if [[ "${MODE}" == "conformance" ]]; then
  export COMPOSE_PROFILES="conformance"
  # Epoch-zero bootstrap stake snapshots follow the current reference rules.
  # The 11.2 genesis schema also requires its Dijkstra defaults.
  if [[ -z "${DEVNET_CARDANO_NODE_IMAGE:-}" ]]; then
    export DEVNET_CARDANO_NODE_IMAGE="ghcr.io/intersectmbo/cardano-node@sha256:086caa65be8bd06703d1ceb18b7159982d5302fc6484af1848864a9d4878015d"
    export DEVNET_NODE_DIJKSTRA_GENESIS="${DEVNET_NODE_DIJKSTRA_GENESIS:-1}"
  fi
  GO_TAGS="devnet devnet_conformance"
  HEALTH_SERVICES=(dingo-producer cardano-producer cardano-relay)
  TXPUMP_SERVICE="txpump"
  SPEC_VAR="DEVNET_CONFORMANCE_SPEC"
  CANONICAL_SPEC="./testnet.yaml"
  ACCELERATED_SPEC="./testnet-accelerated.yaml"
else
  export COMPOSE_PROFILES="dingo"
  GO_TAGS="devnet"
  HEALTH_SERVICES=(dingo-1 dingo-2 dingo-3 dingo-relay)
  if [[ "${LEIOS_REFERENCE}" == "true" ]]; then
    export COMPOSE_PROFILES="dingo,leios-reference"
    HEALTH_SERVICES+=(cardano-leios-reference)
  fi
  TXPUMP_SERVICE="txpump-dingo"
  SPEC_VAR="DEVNET_DINGO_SPEC"
  CANONICAL_SPEC="./testnet-dingo.yaml"
  ACCELERATED_SPEC="./testnet-dingo-accelerated.yaml"
fi

# Select the network spec the configurator generates genesis from, and
# point the Go harness at the same file so its derived timings match the
# network that is actually running.
if [[ "${TACHYS}" == "true" ]]; then
  ACTIVE_SPEC="./testnet-dingo-tachys.yaml"
	export DEVNET_CONSENSUS_PROVIDER=tachys
	export DEVNET_GENESIS_BOOTSTRAP_ENABLED=false
	export DEVNET_TXPUMP_TRANSACTION_ERA=conway
	export DEVNET_TXPUMP_CONFIRMATION_SLOTS=100
	export DEVNET_ACCELERATED=1
	unset DEVNET_TXPUMP_START_DELAY_SECONDS
elif [[ "${LEIOS}" == "true" ]]; then
  ACTIVE_SPEC="./testnet-dingo-leios.yaml"
  export DEVNET_LEIOS_ENABLED=1
  export DEVNET_LEIOS_VOTE_SIGNING_KEY_FILE="/configs/keys/leios-vote.skey"
  export DEVNET_DINGO_RUN_MODE=leios
  unset DEVNET_DINGO_START_ERA
  export DEVNET_TXPUMP_TRANSACTION_ERA=dijkstra
  # Keep EB outputs in the tx pump's wallet quarantine until the scenario
  # queries the relay ledger; this delay is not proof of on-chain confirmation.
  # An endorser block is certified at least 24 slots, and typically about
  # 55, after it is announced, and the scenario checks its outputs as soon as
  # the certifying block is adopted. 60 slots lets txpump reuse its few
  # genesis outputs often enough to overflow ranking blocks repeatedly.
  export DEVNET_TXPUMP_CONFIRMATION_SLOTS=60
  # Voting registration becomes usable at epoch 2. Delay fresh EB work until
  # after the Conway-to-Dijkstra transition and the genesis-start offset.
  export DEVNET_TXPUMP_START_DELAY_SECONDS=330
  # The forger fills the ranking block before the endorser block, so a burst
  # must overflow the spec's 2048-byte ranking-block body for any endorser
  # block to exist.
  export DEVNET_TXPUMP_TX_COUNT=20
  export DEVNET_DINGO_SPEC="${ACTIVE_SPEC}"
  unset DEVNET_ACCELERATED
elif [[ "${ACCELERATED}" == "true" ]]; then
  ACTIVE_SPEC="${ACCELERATED_SPEC}"
  export DEVNET_ACCELERATED=1
  # 100 slots is 50s on the accelerated specs, leaving time for another round.
  # This delays dependency reuse; it is not proof of on-chain confirmation.
  export DEVNET_TXPUMP_CONFIRMATION_SLOTS=100
else
  ACTIVE_SPEC="${CANONICAL_SPEC}"
  # Only --accelerated enables the accelerated scenario. Inheriting a stale
  # DEVNET_ACCELERATED=1 would run it against the canonical-timing network,
  # whose budget it is designed not to meet, failing the whole suite.
  unset DEVNET_ACCELERATED
  export DEVNET_TXPUMP_CONFIRMATION_SLOTS=600
fi
# DEVNET_SPEC_OVERRIDE selects another spec file in this directory, for
# scenarios that need a network the stock specs do not describe (for
# example a different starting protocol version).
if [[ -n "${DEVNET_SPEC_OVERRIDE:-}" ]]; then
  # The spec is mounted from this directory by a ./-relative name, so a
  # path elsewhere would reach the configurator as a file it cannot read.
  # Every network spec here is named testnet*.yaml; any other file in the
  # directory would reach the spec loader as a document it cannot parse.
  spec_name="${DEVNET_SPEC_OVERRIDE#./}"
  if [[ -z "${spec_name}" || "${spec_name}" == */* || "${spec_name}" != testnet*.yaml ||
    ! -f "${SCRIPT_DIR}/${spec_name}" ]]; then
    echo "[run-tests] ERROR: DEVNET_SPEC_OVERRIDE=${DEVNET_SPEC_OVERRIDE} is not a spec file in ${SCRIPT_DIR}" >&2
    exit 1
  fi
  ACTIVE_SPEC="./${spec_name}"
fi
# A spec that starts in Dijkstra (fork at epoch 0) runs dingo as a follower by
# default, and sends transactions in the Dijkstra era. Set
# DEVNET_FORCE_DINGO_BLOCK_PRODUCER=true to make dingo forge as well.
if [[ "${MODE}" == "conformance" ]] &&
  grep -qE '^TestDijkstraHardForkAtEpoch:[[:space:]]*0([[:space:]]|$)' "${SCRIPT_DIR}/${ACTIVE_SPEC#./}"; then
  export DEVNET_DINGO_BLOCK_PRODUCER="${DEVNET_FORCE_DINGO_BLOCK_PRODUCER:-false}"
  export DEVNET_TXPUMP_TRANSACTION_ERA=dijkstra
else
  unset DEVNET_DINGO_BLOCK_PRODUCER
fi
export "${SPEC_VAR}=${ACTIVE_SPEC}"
export DEVNET_TESTNET_YAML="${SCRIPT_DIR}/${ACTIVE_SPEC#./}"
# The spec is the single source of the network magic: the configurator and
# the Go harness read it there, and txpump receives it from here.
DEVNET_NETWORK_MAGIC="$(sed -n 's/^networkMagic:[[:space:]]*\([0-9][0-9]*\)[[:space:]]*$/\1/p' "${DEVNET_TESTNET_YAML}")"
if [[ -z "${DEVNET_NETWORK_MAGIC}" ]]; then
  echo "[run-tests] ERROR: ${DEVNET_TESTNET_YAML} sets no numeric networkMagic" >&2
  exit 1
fi
export DEVNET_NETWORK_MAGIC
# The accelerated all-Dingo governance scenario funds deposits from a genesis
# key that txpump never spends, so the timeline scenario's payments cannot
# exhaust it first.
unset DEVNET_TXPUMP_USERS DEVNET_GOVERNANCE_PAYMENT_KEY
if [[ "${MODE}" != "conformance" && "${ACCELERATED}" == "true" &&
  "${TACHYS}" != "true" && "${LEIOS}" != "true" ]]; then
  DEVNET_TXPUMP_USERS="$(devnet_txpump_users "${DEVNET_TESTNET_YAML}")" || exit 1
  export DEVNET_TXPUMP_USERS
  export DEVNET_GOVERNANCE_PAYMENT_KEY="genesis.1"
fi
# The scenario stops and starts containers, and captures compose logs and
# status on failure.
export DEVNET_COMPOSE_FILE="${COMPOSE_FILE}"
export DEVNET_COMPOSE_PROJECT="${COMPOSE_PROJECT_NAME}"

# Failure evidence goes here and is preserved when the run fails. A
# caller-supplied directory is used as-is and never deleted; only one this
# script created is cleaned up on success, so a passing run cannot destroy
# a shared or pre-existing path.
ARTIFACT_DIR_IS_OURS=false
STAKE_KEYS_HOST_DIR_IS_OURS=false
if [[ -z "${DEVNET_ARTIFACT_DIR:-}" ]]; then
  DEVNET_ARTIFACT_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dingo-devnet-artifacts.XXXXXX")"
  ARTIFACT_DIR_IS_OURS=true
fi
export DEVNET_ARTIFACT_DIR

# --------------------------------------------------------------------------- #
# Logging
# --------------------------------------------------------------------------- #

log()  { echo "[run-tests] $*"; }
warn() { echo "[run-tests] WARNING: $*" >&2; }
die()  { echo "[run-tests] ERROR: $*" >&2; exit 1; }

# --------------------------------------------------------------------------- #
# Cleanup on exit
# --------------------------------------------------------------------------- #

# collect_failure_artifacts preserves everything a post-mortem needs
# before the network (and its volumes) are removed: container status, full
# node logs, and the genesis/configuration the configurator generated.
collect_failure_artifacts() {
  local dest="${DEVNET_ARTIFACT_DIR}/network"
  mkdir -p "${dest}" 2>/dev/null || return 0
  docker compose -f "${COMPOSE_FILE}" ps --all \
    >"${dest}/container-status.txt" 2>&1 || true
  docker compose -f "${COMPOSE_FILE}" logs --no-color \
    >"${dest}/compose.log" 2>&1 || true
  cp "${SCRIPT_DIR}/${ACTIVE_SPEC#./}" "${dest}/" 2>/dev/null || true
  # The generated genesis and node config live on the pool-1 config
  # volume; copy them out while the volume still exists.
  local configs_volume
  configs_volume="$(docker volume ls \
    --filter label=com.docker.compose.project="${COMPOSE_PROJECT_NAME}" \
    --filter label=com.docker.compose.volume=p1-configs \
    --format '{{.Name}}' | head -n1)"
  if [[ -n "${configs_volume}" ]]; then
    docker run --rm \
      -v "${configs_volume}:/c:ro" \
      -v "${dest}:/out" \
      alpine sh -c 'cp -r /c/configs /out/generated-configs' \
      2>/dev/null || true
  fi
  log "Failure artifacts preserved in ${DEVNET_ARTIFACT_DIR}"
}

cleanup() {
  local exit_code=$?
  # Cleanup is best-effort and must never replace the test result. Disable the
  # trap before the explicit exit below, and disable errexit so one failed
  # cleanup step cannot skip the rest of the teardown.
  trap - EXIT
  set +e
  if [[ "${KEEP_UP}" == "true" ]] && [[ ${exit_code} -eq 0 ]]; then
    log "Tests passed. DevNet left running (--keep-up)."
    log "To stop:  COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME} docker compose -f ${COMPOSE_FILE} down -v"
    exit "${exit_code}"
  fi
  if [[ ${exit_code} -ne 0 ]]; then
    log "Collecting logs before teardown..."
    docker compose -f "${COMPOSE_FILE}" logs --tail=100 2>/dev/null || true
    collect_failure_artifacts
  elif [[ "${ARTIFACT_DIR_IS_OURS}" == "true" ]]; then
    rm -rf "${DEVNET_ARTIFACT_DIR}"
  fi
  log "Tearing down DevNet..."
  docker compose -f "${COMPOSE_FILE}" down -v 2>/dev/null || true
  rm -rf "${DEVNET_TOPOLOGY_DIR}"
  if [[ "${STAKE_KEYS_HOST_DIR_IS_OURS}" == "true" ]] &&
    [[ -n "${STAKE_KEYS_HOST_DIR:-}" ]]; then
    rm -rf "${STAKE_KEYS_HOST_DIR}"
  fi
  exit "${exit_code}"
}
trap cleanup EXIT

# --------------------------------------------------------------------------- #
# Pre-flight checks
# --------------------------------------------------------------------------- #

if ! command -v docker &>/dev/null; then
  die "docker is not installed"
fi

if ! docker compose version &>/dev/null; then
  die "docker compose plugin is not installed"
fi

# --------------------------------------------------------------------------- #
# Start DevNet
# --------------------------------------------------------------------------- #

log "Mode: ${MODE}$([[ "${ACCELERATED}" == "true" || "${TACHYS}" == "true" ]] && echo ' (accelerated)')$([[ "${TACHYS}" == "true" ]] && echo ' (tachys)')"
log "Compose project: ${COMPOSE_PROJECT_NAME}"
log "Compose network: ${DEVNET_NET_BASE}.0/24"
log "Network spec: ${ACTIVE_SPEC}"

log "Building DevNet Docker images..."
# No service names: compose only builds services in the active
# COMPOSE_PROFILES, so this is scoped correctly for either mode.
docker compose -f "${COMPOSE_FILE}" build

# Bootstrap conformance must observe epochs 1 and 2. A cold host-side Go
# build after genesis can consume that entire window, especially with the
# accelerated spec, so populate the test build cache before starting nodes.
log "Compiling DevNet integration tests before genesis..."
(
  cd "${PROJECT_ROOT}"
  go test -tags "${GO_TAGS}" -run '^$' ./internal/test/devnet/...
)

log "Starting DevNet containers..."
devnet_compose_up "${COMPOSE_FILE}"
log "Compose network (final): ${DEVNET_NET_BASE}.0/24"

# --------------------------------------------------------------------------- #
# Wait for all nodes to become healthy
# --------------------------------------------------------------------------- #

log "Waiting for nodes to become healthy..."

MAX_WAIT=120
ELAPSED=0
while [[ ${ELAPSED} -lt ${MAX_WAIT} ]]; do
  HEALTHY=0
  for svc in "${HEALTH_SERVICES[@]}"; do
    container_id=$(docker compose -f "${COMPOSE_FILE}" ps --quiet "${svc}" 2>/dev/null || true)
    status=$(docker inspect --format='{{.State.Health.Status}}' "${container_id}" 2>/dev/null || echo "missing")
    if [[ "${status}" == "healthy" ]]; then
      HEALTHY=$((HEALTHY + 1))
    fi
  done
  if [[ ${HEALTHY} -ge ${#HEALTH_SERVICES[@]} ]]; then
    log "All ${#HEALTH_SERVICES[@]} nodes are healthy"
    break
  fi
  sleep 2
  ELAPSED=$((ELAPSED + 2))
  log "  Waiting... (${ELAPSED}s, ${HEALTHY}/${#HEALTH_SERVICES[@]} healthy)"
done

if [[ ${ELAPSED} -ge ${MAX_WAIT} ]]; then
  warn "Not all nodes became healthy within ${MAX_WAIT}s"
  log "Dumping container status:"
  docker compose -f "${COMPOSE_FILE}" ps
  log "Dumping recent logs:"
  docker compose -f "${COMPOSE_FILE}" logs --tail=100
  die "Node health check timeout"
fi

# --------------------------------------------------------------------------- #
# Verify txpump is running
# --------------------------------------------------------------------------- #

log "Checking txpump is running..."
TXPUMP_RUNNING=$(docker compose -f "${COMPOSE_FILE}" ps --status running --quiet "${TXPUMP_SERVICE}" 2>/dev/null || true)
if [[ -z "${TXPUMP_RUNNING}" ]]; then
  log "txpump container status:"
  docker compose -f "${COMPOSE_FILE}" ps "${TXPUMP_SERVICE}"
  log "txpump logs:"
  docker compose -f "${COMPOSE_FILE}" logs "${TXPUMP_SERVICE}"
  die "txpump is not running — mempool traffic will be absent; aborting"
fi
log "txpump is running"

# --------------------------------------------------------------------------- #
# Copy genesis stake keys to the host
# --------------------------------------------------------------------------- #

# Both modes copy the keys: dingo mode uses the stake and pool keys, and
# conformance mode uses the genesis payment keys to sign the Plutus script
# transactions it submits to both implementations.
if true; then
  log "Copying genesis stake keys from the utxo-keys volume..."
  UTXO_KEYS_VOLUME="${COMPOSE_PROJECT_NAME}_utxo-keys"
  if ! docker volume inspect "${UTXO_KEYS_VOLUME}" &>/dev/null; then
    warn "Docker volume ${UTXO_KEYS_VOLUME} not found; discovering by compose label"
    UTXO_KEYS_VOLUME=$(docker volume ls \
      --filter label=com.docker.compose.project="${COMPOSE_PROJECT_NAME}" \
      --filter label=com.docker.compose.volume=utxo-keys \
      --format '{{.Name}}' | head -n1)
  fi
  STAKE_KEYS_HOST_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dingo-devnet-stake-keys.XXXXXX")"
  STAKE_KEYS_HOST_DIR_IS_OURS=true
  if [[ -z "${UTXO_KEYS_VOLUME}" ]]; then
    warn "Unable to locate the utxo-keys Docker volume; skipping stake-keys copy"
  else
    # Never let a copy failure abort the run. Missing stake keys are handled
    # below by disabling the opt-in CIP-50 scenario for this invocation.
    # Copy root-only pool cold keys into the host user's private temporary
    # directory, then return ownership and restrict all copied signing keys.
    docker run --rm \
      --user 0:0 \
      -e HOST_UID="$(id -u)" \
      -e HOST_GID="$(id -g)" \
      -v "${UTXO_KEYS_VOLUME}:/k:ro" \
      -v "${STAKE_KEYS_HOST_DIR}:/out" \
      alpine sh -c 'cp -r /k/stake /out/stake; \
        cp -r /k/pool-keys /out/pool-keys; \
        cp /k/genesis.*.skey /k/genesis.*.vkey /k/genesis.*.addr.info /out/; \
        chown -R "${HOST_UID}:${HOST_GID}" /out; \
        find /out -type f -name "*.skey" -exec chmod 0600 {} +' \
      2>/dev/null || true
  fi
  if [[ -d "${STAKE_KEYS_HOST_DIR}/stake" ]]; then
    export DEVNET_STAKE_KEYS_DIR="${STAKE_KEYS_HOST_DIR}/stake"
    log "DEVNET_STAKE_KEYS_DIR=${DEVNET_STAKE_KEYS_DIR}"
  else
    unset DEVNET_STAKE_KEYS_DIR
    if [[ "${DEVNET_CIP50_TEST:-}" == "1" ]]; then
      warn "Genesis stake keys were not copied; skipping the CIP-50 scenario"
      unset DEVNET_CIP50_TEST
    fi
  fi
  if [[ "${ACCELERATED}" == "true" ]] &&
    [[ -d "${STAKE_KEYS_HOST_DIR}/pool-keys" ]] &&
    compgen -G "${STAKE_KEYS_HOST_DIR}/genesis.*.skey" >/dev/null; then
    export DEVNET_GOVERNANCE_KEYS_DIR="${STAKE_KEYS_HOST_DIR}"
    log "DEVNET_GOVERNANCE_KEYS_DIR=${DEVNET_GOVERNANCE_KEYS_DIR}"
  else
    unset DEVNET_GOVERNANCE_KEYS_DIR
  fi
  if [[ "${MODE}" == "conformance" ]] &&
    compgen -G "${STAKE_KEYS_HOST_DIR}/genesis.*.skey" >/dev/null; then
    export DEVNET_GENESIS_KEYS_DIR="${STAKE_KEYS_HOST_DIR}"
    log "DEVNET_GENESIS_KEYS_DIR=${DEVNET_GENESIS_KEYS_DIR}"
  else
    unset DEVNET_GENESIS_KEYS_DIR
  fi
fi

# --------------------------------------------------------------------------- #
# Run tests
# --------------------------------------------------------------------------- #

log "Running DevNet integration tests..."

cd "${PROJECT_ROOT}"

# Propagate host port overrides to the Go test harness so the test
# endpoints match the docker-compose port mappings.  Honour pre-set
# port env vars, then fall back to DEVNET_* variants, then hardcoded
# defaults, per mode.
if [[ "${MODE}" == "conformance" ]]; then
  DINGO_PORT="${DINGO_PORT:-${DEVNET_DINGO_PORT:-3010}}"
  CARDANO_PORT="${CARDANO_PORT:-${DEVNET_CARDANO_PORT:-3011}}"
  RELAY_PORT="${RELAY_PORT:-${DEVNET_RELAY_PORT:-3012}}"
  export DEVNET_DINGO_ADDR="localhost:${DINGO_PORT}"
  export DEVNET_CARDANO_ADDR="localhost:${CARDANO_PORT}"
  export DEVNET_RELAY_ADDR="localhost:${RELAY_PORT}"
  export DEVNET_DINGO_NTC_ADDR="${DEVNET_DINGO_NTC_ADDR:-localhost:${DEVNET_DINGO_NTC_PORT:-3030}}"
  export DEVNET_CARDANO_NTC_ADDR="${DEVNET_CARDANO_NTC_ADDR:-localhost:${DEVNET_CARDANO_NTC_PORT:-3031}}"
else
  export DEVNET_DINGO1_ADDR="localhost:${DEVNET_DINGO1_PORT:-3010}"
  export DEVNET_DINGO2_ADDR="localhost:${DEVNET_DINGO2_PORT:-3013}"
  export DEVNET_DINGO3_ADDR="localhost:${DEVNET_DINGO3_PORT:-3014}"
  export DEVNET_DINGO_RELAY_ADDR="localhost:${DEVNET_DINGO_RELAY_PORT:-3015}"
  export DEVNET_DINGO1_NTC_ADDR="${DEVNET_DINGO1_NTC_ADDR:-localhost:${DEVNET_DINGO1_NTC_PORT:-3020}}"
  export DEVNET_DINGO2_NTC_ADDR="${DEVNET_DINGO2_NTC_ADDR:-localhost:${DEVNET_DINGO2_NTC_PORT:-3021}}"
  export DEVNET_DINGO3_NTC_ADDR="${DEVNET_DINGO3_NTC_ADDR:-localhost:${DEVNET_DINGO3_NTC_PORT:-3022}}"
  export DEVNET_DINGO_RELAY_NTC_ADDR="${DEVNET_DINGO_RELAY_NTC_ADDR:-localhost:${DEVNET_DINGO_RELAY_NTC_PORT:-3023}}"
  if [[ "${LEIOS_REFERENCE}" == "true" ]]; then
    export DEVNET_LEIOS_REFERENCE_ENABLED=1
    export DEVNET_LEIOS_REFERENCE_ADDR="localhost:${DEVNET_LEIOS_REFERENCE_PORT:-3016}"
    export DEVNET_LEIOS_REFERENCE_NTC_ADDR="localhost:${DEVNET_LEIOS_REFERENCE_NTC_PORT:-3032}"
  fi
fi

# Run tests with the mode's build tags.
# The -count=1 flag disables test caching.
#
# The accelerated governance scenario crosses four epoch boundaries after
# the timeline, so the outer timeout covers both tests.
if [[ "${TACHYS}" == "true" ]]; then
	TEST_TIMEOUT="${TEST_TIMEOUT:-12m}"
	if [[ "${USER_RUN_FILTER}" == "false" ]]; then
		TEST_ARGS+=(-run 'TestAcceleratedScenarioTimeline')
	fi
elif [[ "${ACCELERATED}" == "true" ]]; then
  TEST_TIMEOUT="${TEST_TIMEOUT:-12m}"
  if [[ "${USER_RUN_FILTER}" == "false" ]]; then
    if [[ "${MODE}" == "dingo" ]]; then
      TEST_ARGS+=(-run 'TestAcceleratedScenarioTimeline|TestConwaySPORatificationUsesBoundaryMarkAndEnactsNextEpoch')
    else
      TEST_ARGS+=(-run 'TestAcceleratedScenarioTimeline')
    fi
  fi
else
  if [[ "${LEIOS}" == "true" ]]; then
    # The producer-to-peer scenario's own deadline is 20 minutes and the
    # combined-fork scenario adds up to 15 minutes plus its soak window. The
    # reference scenario runs after the combined-fork one and syncs from
    # origin, so on a healthy run it adds only the wait for one agreed block.
    TEST_TIMEOUT="${TEST_TIMEOUT:-40m}"
    LEIOS_TESTS='TestLeiosEndorserBlockProducerToPeer|TestDijkstraLeiosCombinedFork'
    if [[ "${LEIOS_REFERENCE}" == "true" ]]; then
      LEIOS_TESTS+='|TestDijkstraLeiosCombinedForkReference'
    fi
    TEST_ARGS+=(-run "^(${LEIOS_TESTS})\$")
  else
    TEST_TIMEOUT="${TEST_TIMEOUT:-20m}"
  fi
fi
set +e
go test \
  -tags "${GO_TAGS}" \
  -count=1 \
  -v \
  -timeout "${TEST_TIMEOUT}" \
  ${TEST_ARGS[@]+"${TEST_ARGS[@]}"} \
  ./internal/test/devnet/...
TEST_EXIT=$?
set -e

if [[ ${TEST_EXIT} -eq 0 ]]; then
  log "All DevNet tests PASSED"
else
  log "DevNet tests FAILED (exit code: ${TEST_EXIT})"
fi

log "Checking txpump accepted submissions..."
set +e
TXPUMP_COUNTS=$(
  docker compose -f "${COMPOSE_FILE}" exec -T "${TXPUMP_SERVICE}" sh -c '
    if [ ! -f /logs/txpump.log ]; then
      echo "0 0 0"
      exit 0
    fi
    submitted=$(grep -c "\"status\":\"submitted\"" /logs/txpump.log 2>/dev/null || true)
    rejected=$(grep -c "\"status\":\"rejected\"" /logs/txpump.log 2>/dev/null || true)
    errors=$(grep -c "\"status\":\"error\"" /logs/txpump.log 2>/dev/null || true)
    printf "%s %s %s\n" "${submitted}" "${rejected}" "${errors}"
  ' 2>/dev/null
)
COUNTS_EXIT=$?
set -e

if [[ ${COUNTS_EXIT} -ne 0 || -z "${TXPUMP_COUNTS}" ]]; then
  warn "Unable to inspect txpump transaction log"
  TEST_EXIT=1
else
  read -r TXPUMP_SUBMITTED TXPUMP_REJECTED TXPUMP_ERRORS <<<"${TXPUMP_COUNTS}"
  log "txpump submitted=${TXPUMP_SUBMITTED} rejected=${TXPUMP_REJECTED} error=${TXPUMP_ERRORS}"
  if [[ "${TXPUMP_SUBMITTED}" -eq 0 ]]; then
    warn "txpump produced zero accepted submissions"
    TEST_EXIT=1
  fi
fi

exit ${TEST_EXIT}
