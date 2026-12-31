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
#   ./run.sh [-d DIR] [-p BASE_PORT] [-t SECONDS] [-q 0|1] [-l 0|1] [-V 0|1]
#            [-r RATE] [-f COEFF] [-k K] [-e SLOTS] [-b BYTES] [-m BYTES]
#            [-B BINDIR] [-K SLOTS] [-R PERIOD] [-C 0|1] [-o 0|1] [-T 0|1|2]
#            [-X BYTES] [-W WORKERS] [-N LANES] [-Z 0|1] [-A LEAF]
#            [-u 0|1]
#
#   -q 1|0  post-quantum (default 1) or classical VRF, KES and OpCert
#   -l 0|1  Leios off (default 0) or on
#   -V 0|1  Leios votes: BLS votes aggregated into one signature (default 0)
#           or FN-DSA-512 votes certified by the list of votes. 1 needs -q 1
#           -l 1, and registers FN-DSA keys derived from the devnet mnemonic
#           in place of the test-only BLS keys, so it is not limited to three
#           pools.
#   -T 0|1|2 consensus: Praos (default 0), Tachys (1), or Tachys with no VRF
#           certificate in headers (2). Tachys leads every slot from the public
#           stake distribution, so -f is 1 (the default under -T) and one block
#           is forged per second. 1 keeps the VRF for the epoch nonce as
#           CIP-0177 specifies. 2 drops it and derives the nonce from block
#           slots, which is not CIP-0177 and has weaker randomness. Not with -l 1.
#   -r RATE transactions per second submitted by pqpump (default 0: none)
#   -f COEFF active slot coefficient (default 0.3; 0.05 with -l 1; 1 with -T). Leios
#           certifies an endorser block only if the next ranking block comes
#           14 or more slots after the announcing one, which f=0.3 rarely allows.
#   -k K    security parameter (default 10; 3 with -l 1)
#   -e SLOTS epoch length (default 200; 300 with -l 1). It must exceed 4k/f.
#           The -l 1 defaults are the Docker Leios devnet's.
#   -b BYTES maxEndorserBlockTxsSize with -l 1 (default 2500000; 0 keeps the
#           genesis template's 260000)
#   -m BYTES maxEndorserBlockReferencesSize with -l 1 (default 524288; 0 keeps
#           the template's 40000). Each transaction takes about 34 bytes of it,
#           so 40000 caps an endorser block at about 1,170 transactions.
#   -X BYTES maxBlockBodySize (default 0: 262144 with -q 1, the template's
#           65536 with -q 0). At most 2467168 with -q 1 and 2498836 with
#           -q 0, so a full block fits one 2500000-byte block-fetch message.
#   -W WORKERS concurrent pqpump submitters per node (default 1). One
#           submitter waits for each answer, so rates above a few hundred tx/s
#           need more.
#   -N LANES UTxO chains pqpump splits the faucet into (default 32). Deep
#           chains of unconfirmed spends slow a high-rate run.
#   -Z 0|1  write each node's stdout to logs/NAME.out (default 0) or through
#           zstd to logs/NAME.out.zst (1). Complete tracing writes several
#           kilobytes of spans per transaction, about 11 MB/s per node at
#           1,000 tx/s; zstd shrinks that about 35-fold for about 1.5% of a core.
#   -M BYTES mempool capacity of every node (default 0: Dingo's default, 1 MiB
#           or 25 MiB with -l 1). Set it to at least twice -X when overloading
#           large blocks, or the mempool holds less than the next two blocks.
#   -L RATE per-peer inbound tx-submission limit in transactions per second
#           (default: Dingo's default of 100; 0 disables it). A producer fed
#           only through a relay takes in no more than this from it.
#   -E ADDR serve each node's node-to-client protocol on ADDR at its private
#           port (BASE_PORT+20+index) and start no pump here, so pqpump can
#           load the nodes from another machine with -nodes NAME=ADDR:PORT;
#           -r, -W and -N are then only recorded. Without it the private port
#           listens on loopback.
#   -H MAP  NAME=ADDR pairs, comma-separated, for a network split across
#           machines: each node's peers dial it at ADDR and it listens for them
#           there. Nodes not in MAP stay on loopback.
#   -O NODES comma-separated nodes this machine runs (default all four:
#           pool1,pool2,pool3,relay). The pump, when -r starts one here, loads
#           only these nodes and runs at nice 10, so a node sharing its machine
#           keeps priority.
#   -P      prepare only: generate the network into DIR/net, print the
#           genesis start time and exit, so one network can be copied to
#           every machine. -S sets how far ahead the genesis starts (default
#           30 seconds).
#   -G NETDIR run the network generated into NETDIR by -P instead of
#           generating one. The run then ends DURATION-30 seconds after the
#           genesis start on every machine, the same chain time a local run
#           gets.
#   -B BINDIR use prebuilt dingo, pqpump and pqnet binaries from BINDIR instead
#           of building them, for a host without Go. BINDIR/build.env sets
#           COMMIT, DIRTY and GO_VERSION for run.json. The generator still
#           reads its templates relative to the repository root.
#   -K SLOTS slots per KES period (default 100)
#   -R PERIOD rotate every pool's KES key and operational certificate when
#           this KES period begins (default 0: never). The generator writes a
#           second KES key and an issue-1 certificate starting at PERIOD; the
#           script swaps them in over the live files and sends the pools
#           SIGHUP, which makes Dingo reload its credentials. PERIOD must be
#           below the genesis maxKESEvolutions (62), when the first
#           certificate expires.
#   -C 0|1  KES signature scheme: Sum6KES-FN-DSA-512 (default 0, 2780-byte
#           signature) or the hashed compact variant (1, 1755 bytes), which
#           the genesis selects for every pool, the forged headers and the
#           rotation keys. 1 needs -q 1.
#   -A LEAF KES leaf signature scheme: fn-dsa-512 (default) or ml-dsa-44. With
#           -C 0 the KES is Sum6KES over that leaf (ml-dsa-44: 5364-byte
#           signature); with -C 1 it is the hashed compact variant (ml-dsa-44:
#           3924 bytes). The choice is recorded as kes_scheme and kes_leaf in
#           run.json. ml-dsa-44 needs -q 1.
#   -o 0|1  operational certificate reuse: off (default 0) or on. On sets the
#           genesis pqCrypto.opcertReuse flag, so the header issuer is the pool
#           key hash and a header carries the cold key and signature only when
#           it introduces its operational certificate on the chain. Needs -q 1.
#   -u 0|1  CIP-0206 prototype Plutus builtins verifyMlDsaSignature and
#           verifySlhDsaSignature: closed (default 0) or open to PlutusV3 and
#           PlutusV4 scripts. On sets the genesis pqCrypto.plutusBuiltins flag.
#           Needs -q 1. Check them against a running devnet with
#           DIR/bin/pqpump -dir DIR -plutus-check.
#
# The script exits non-zero, stopping the rest, as soon as a node exits.
#
# The dingo binary must be built with the post-quantum libraries available.
# The script runs until interrupted or until the -t duration passes (default
# 120), then stops the nodes it started with SIGTERM and waits for them, so
# complete tracing writes its final records. Per run it records:
#   DIR/run.json            configuration, commit, host, load average
#   DIR/logs/NODE.out       stdout: JSON log lines and stdout trace spans
#   DIR/logs/NODE.err       stderr
#   DIR/metrics/NODE.prom   Prometheus scrapes, each led by "# scrape UNIXTIME"
#   DIR/resources.csv       per-process CPU ticks and RSS samples
#   DIR/pump.csv            cumulative pump tallies, once per second (-r)
#   DIR/pump-txs.csv        one row per submitted transaction (-r)
#   DIR/logs/pump.log       pump output (-r)
#   DIR/rotation.log        when each pool's credentials were swapped (-R)
#   DIR/db-sizes.csv        each node's database size in bytes after shutdown
# Compare runs with: go run ./internal/test/devnet/pqnet/cmd/pqcompare DIR...

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"
RUN_DIR=""
BASE_PORT=4100
DURATION=120
PQ=1
LEIOS=0
LEIOS_VOTES=0
RATE=0
COEFF=""
SECURITY_PARAM=""
EPOCH_LENGTH=""
EB_TXS_SIZE=""
EB_REFERENCES_SIZE=""
BIN_DIR=""
SLOTS_PER_KES_PERIOD=100
ROTATE_KES_PERIOD=0
COMPACT_KES=0
KES_LEAF=fn-dsa-512
OPCERT_REUSE=0
PLUTUS_BUILTINS=0
TACHYS=0
MAX_BLOCK_BODY_SIZE=0
PUMP_WORKERS=1
PUMP_LANES=32
MEMPOOL_CAPACITY=0
TX_PEER_RATE=""
NTC_BIND_ADDR=""
HOST_MAP=""
LOCAL_NODES="pool1,pool2,pool3,relay"
PREPARE_ONLY=0
START_DELAY=30
NET_DIR=""
COMPRESS_LOGS=0
SCRAPE_INTERVAL=10
SAMPLE_INTERVAL=5

while getopts "d:p:t:q:l:V:r:f:k:e:b:m:B:K:R:C:A:o:u:T:X:W:N:Z:M:L:E:H:O:PS:G:" opt; do
	case "${opt}" in
	d) RUN_DIR="${OPTARG}" ;;
	p) BASE_PORT="${OPTARG}" ;;
	t) DURATION="${OPTARG}" ;;
	q) PQ="${OPTARG}" ;;
	l) LEIOS="${OPTARG}" ;;
	V) LEIOS_VOTES="${OPTARG}" ;;
	r) RATE="${OPTARG}" ;;
	f) COEFF="${OPTARG}" ;;
	k) SECURITY_PARAM="${OPTARG}" ;;
	e) EPOCH_LENGTH="${OPTARG}" ;;
	b) EB_TXS_SIZE="${OPTARG}" ;;
	m) EB_REFERENCES_SIZE="${OPTARG}" ;;
	B) BIN_DIR="${OPTARG}" ;;
	K) SLOTS_PER_KES_PERIOD="${OPTARG}" ;;
	R) ROTATE_KES_PERIOD="${OPTARG}" ;;
	C) COMPACT_KES="${OPTARG}" ;;
	A) KES_LEAF="${OPTARG}" ;;
	o) OPCERT_REUSE="${OPTARG}" ;;
	u) PLUTUS_BUILTINS="${OPTARG}" ;;
	T) TACHYS="${OPTARG}" ;;
	X) MAX_BLOCK_BODY_SIZE="${OPTARG}" ;;
	W) PUMP_WORKERS="${OPTARG}" ;;
	N) PUMP_LANES="${OPTARG}" ;;
	Z) COMPRESS_LOGS="${OPTARG}" ;;
	M) MEMPOOL_CAPACITY="${OPTARG}" ;;
	L) TX_PEER_RATE="${OPTARG}" ;;
	E) NTC_BIND_ADDR="${OPTARG}" ;;
	H) HOST_MAP="${OPTARG}" ;;
	O) LOCAL_NODES="${OPTARG}" ;;
	P) PREPARE_ONLY=1 ;;
	S) START_DELAY="${OPTARG}" ;;
	G) NET_DIR="${OPTARG}" ;;
	*) exit 2 ;;
	esac
done
if [[ "${TACHYS}" != 0 && "${TACHYS}" != 1 && "${TACHYS}" != 2 ]]; then
	echo "run.sh: -T takes 0, 1 or 2" >&2
	exit 2
fi
if [[ "${TACHYS}" != 0 && "${LEIOS}" == 1 ]]; then
	echo "run.sh: -T does not support -l 1" >&2
	exit 2
fi
if [[ "${LEIOS}" == 1 ]]; then
	: "${COEFF:=0.05}" "${SECURITY_PARAM:=3}" "${EPOCH_LENGTH:=300}"
	: "${EB_TXS_SIZE:=2500000}" "${EB_REFERENCES_SIZE:=524288}"
elif [[ "${TACHYS}" != 0 ]]; then
	: "${COEFF:=1}" "${SECURITY_PARAM:=10}" "${EPOCH_LENGTH:=200}"
	: "${EB_TXS_SIZE:=0}" "${EB_REFERENCES_SIZE:=0}"
else
	: "${COEFF:=0.3}" "${SECURITY_PARAM:=10}" "${EPOCH_LENGTH:=200}"
	: "${EB_TXS_SIZE:=0}" "${EB_REFERENCES_SIZE:=0}"
fi
if [[ "${PQ}" != 0 && "${PQ}" != 1 ]] || [[ "${LEIOS}" != 0 && "${LEIOS}" != 1 ]]; then
	echo "run.sh: -q and -l take 0 or 1" >&2
	exit 2
fi
if [[ "${LEIOS_VOTES}" != 0 && "${LEIOS_VOTES}" != 1 ]]; then
	echo "run.sh: -V takes 0 or 1" >&2
	exit 2
fi
if [[ "${LEIOS_VOTES}" == 1 && ( "${PQ}" != 1 || "${LEIOS}" != 1 ) ]]; then
	echo "run.sh: -V 1 needs -q 1 and -l 1" >&2
	exit 2
fi
if [[ "${COMPACT_KES}" != 0 && "${COMPACT_KES}" != 1 ]]; then
	echo "run.sh: -C takes 0 or 1" >&2
	exit 2
fi
if [[ "${COMPACT_KES}" == 1 && "${PQ}" != 1 ]]; then
	echo "run.sh: -C 1 needs -q 1" >&2
	exit 2
fi
if [[ "${KES_LEAF}" != fn-dsa-512 && "${KES_LEAF}" != ml-dsa-44 ]]; then
	echo "run.sh: -A takes fn-dsa-512 or ml-dsa-44" >&2
	exit 2
fi
if [[ "${KES_LEAF}" == ml-dsa-44 && "${PQ}" != 1 ]]; then
	echo "run.sh: -A ml-dsa-44 needs -q 1" >&2
	exit 2
fi
KES_SCHEME_NAME="sum6-${KES_LEAF}"
if [[ "${COMPACT_KES}" == 1 ]]; then
	KES_SCHEME_NAME="hashed-compact-${KES_SCHEME_NAME}"
fi
# The default scheme is the generator's empty -kes value, which leaves
# pqCrypto.kes out of the genesis.
KES_SCHEME_FLAG="${KES_SCHEME_NAME}"
if [[ "${KES_SCHEME_NAME}" == sum6-fn-dsa-512 ]]; then
	KES_SCHEME_FLAG=""
fi
if [[ "${OPCERT_REUSE}" != 0 && "${OPCERT_REUSE}" != 1 ]]; then
	echo "run.sh: -o takes 0 or 1" >&2
	exit 2
fi
if [[ "${OPCERT_REUSE}" == 1 && "${PQ}" != 1 ]]; then
	echo "run.sh: -o 1 needs -q 1" >&2
	exit 2
fi
if [[ "${PLUTUS_BUILTINS}" != 0 && "${PLUTUS_BUILTINS}" != 1 ]]; then
	echo "run.sh: -u takes 0 or 1" >&2
	exit 2
fi
if [[ "${PLUTUS_BUILTINS}" == 1 && "${PQ}" != 1 ]]; then
	echo "run.sh: -u 1 needs -q 1" >&2
	exit 2
fi
LEIOS_VOTES_NAME=bls
LEIOS_VOTES_FLAG=""
if [[ "${LEIOS_VOTES}" == 1 ]]; then
	LEIOS_VOTES_NAME=fn-dsa-512
	LEIOS_VOTES_FLAG=fn-dsa-512
fi
if [[ "${COMPRESS_LOGS}" != 0 && "${COMPRESS_LOGS}" != 1 ]]; then
	echo "run.sh: -Z takes 0 or 1" >&2
	exit 2
fi
if [[ "${COMPRESS_LOGS}" == 1 ]] && ! command -v zstd >/dev/null; then
	echo "run.sh: -Z 1 needs zstd" >&2
	exit 2
fi
if ! [[ "${MAX_BLOCK_BODY_SIZE}" =~ ^[0-9]+$ ]]; then
	echo "run.sh: -X takes a size in bytes" >&2
	exit 2
fi
# A block travels in one block-fetch message, which the Haskell node and Dingo
# cap at 2,500,000 bytes. A full body plus the largest header the genesis
# allows (32768 bytes post-quantum, the template's 1100 classical) and the
# message's CBOR envelope must fit, or full blocks are never adopted.
if ((PQ == 1)); then
	max_header=32768
else
	max_header=1100
fi
max_body=$((2500000 - max_header - 64))
if ((MAX_BLOCK_BODY_SIZE > max_body)); then
	echo "run.sh: -X ${MAX_BLOCK_BODY_SIZE} leaves no room for the header in a 2500000-byte block-fetch message; use at most ${max_body}" >&2
	exit 2
fi
if ! [[ "${MEMPOOL_CAPACITY}" =~ ^[0-9]+$ ]]; then
	echo "run.sh: -M takes a byte count" >&2
	exit 2
fi
if [[ -n "${TX_PEER_RATE}" && ! "${TX_PEER_RATE}" =~ ^[0-9]+$ ]]; then
	echo "run.sh: -L takes a transaction count" >&2
	exit 2
fi
if [[ -n "${NTC_BIND_ADDR}" && ! "${NTC_BIND_ADDR}" =~ ^[0-9A-Fa-f.:]+$ ]]; then
	echo "run.sh: -E takes an IP address" >&2
	exit 2
fi
declare -A NODE_ADDR=()
if [[ -n "${HOST_MAP}" ]]; then
	IFS=, read -ra pairs <<<"${HOST_MAP}"
	for pair in "${pairs[@]}"; do
		if ! [[ "${pair}" =~ ^(relay|pool[1-3])=([0-9A-Fa-f.:]+)$ ]]; then
			echo "run.sh: -H entry ${pair} is not NODE=ADDR" >&2
			exit 2
		fi
		NODE_ADDR["${BASH_REMATCH[1]}"]="${BASH_REMATCH[2]}"
	done
fi
IFS=, read -ra LOCAL <<<"${LOCAL_NODES}"
for name in "${LOCAL[@]}"; do
	if ! [[ "${name}" =~ ^(relay|pool[1-3])$ ]]; then
		echo "run.sh: -O takes nodes from pool1,pool2,pool3,relay" >&2
		exit 2
	fi
done
if ! [[ "${START_DELAY}" =~ ^[1-9][0-9]*$ ]]; then
	echo "run.sh: -S takes a positive number of seconds" >&2
	exit 2
fi
if [[ -n "${NET_DIR}" && ! -r "${NET_DIR}/config/byron-genesis.json" ]]; then
	echo "run.sh: -G ${NET_DIR} holds no generated network" >&2
	exit 2
fi
if ! [[ "${PUMP_WORKERS}" =~ ^[1-9][0-9]*$ && "${PUMP_LANES}" =~ ^[1-9][0-9]*$ ]]; then
	echo "run.sh: -W and -N take a positive count" >&2
	exit 2
fi
if ! [[ "${EB_TXS_SIZE}" =~ ^[0-9]+$ && "${EB_REFERENCES_SIZE}" =~ ^[0-9]+$ ]]; then
	echo "run.sh: -b and -m take a size in bytes" >&2
	exit 2
fi
if ! [[ "${SLOTS_PER_KES_PERIOD}" =~ ^[1-9][0-9]*$ && "${ROTATE_KES_PERIOD}" =~ ^[0-9]+$ ]] ||
	((ROTATE_KES_PERIOD >= 62)); then
	echo "run.sh: -K takes a positive slot count and -R a KES period below 62" >&2
	exit 2
fi
if ! [[ "${RATE}" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
	echo "run.sh: -r takes a rate in transactions per second" >&2
	exit 2
fi
if [[ -z "${RUN_DIR}" ]]; then
	RUN_DIR="$(mktemp -d -t dingo-pqnet.XXXXXX)"
fi
mkdir -p "${RUN_DIR}/logs" "${RUN_DIR}/bin" "${RUN_DIR}/metrics"
# Dingo refuses a socket whose parent directory others can write.
mkdir -m 700 -p "${RUN_DIR}/sock"
# The generator runs from the repository root, so a relative path would move.
RUN_DIR="$(cd "${RUN_DIR}" && pwd)"

TACHYS_NAME=off
TACHYS_FLAG=""
CONSENSUS_PROVIDER=""
case "${TACHYS}" in
1)
	TACHYS_NAME=vrf
	TACHYS_FLAG=vrf
	CONSENSUS_PROVIDER=tachys
	;;
2)
	TACHYS_NAME=vrf-free
	TACHYS_FLAG=vrf-free
	CONSENSUS_PROVIDER=tachys-vrffree
	;;
esac

as_bool() { if [[ "$1" == 1 ]]; then echo true; else echo false; fi; }

pids=()
names=()
helpers=()
# zpids are the zstd processes compressing node stdout with -Z 1. Each ends
# when its node closes stdout.
zpids=()
cleanup() {
	for pid in "${helpers[@]}"; do
		kill "${pid}" 2>/dev/null || true
	done
	for pid in "${pids[@]}"; do
		kill -TERM "${pid}" 2>/dev/null || true
	done
	wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

if [[ -n "${BIN_DIR}" ]]; then
	cp "${BIN_DIR}/dingo" "${BIN_DIR}/pqpump" "${BIN_DIR}/pqnet" "${RUN_DIR}/bin/"
	# shellcheck source=/dev/null
	. "${BIN_DIR}/build.env"
else
	(cd "${REPO_ROOT}" &&
		go build -tags dingo_extra_plugins -o "${RUN_DIR}/bin/dingo" ./cmd/dingo &&
		go build -tags dingo_extra_plugins -o "${RUN_DIR}/bin/pqpump" ./internal/test/devnet/pqnet/cmd/pqpump &&
		go build -o "${RUN_DIR}/bin/pqnet" ./internal/test/devnet/pqnet)
	COMMIT="$(git -C "${REPO_ROOT}" rev-parse HEAD)"
	DIRTY=false
	if [[ -n "$(git -C "${REPO_ROOT}" status --porcelain --untracked-files=no)" ]]; then
		DIRTY=true
	fi
	GO_VERSION="$(go env GOVERSION)"
fi
if [[ -n "${NET_DIR}" ]]; then
	cp -a "${NET_DIR}" "${RUN_DIR}/net"
else
	(cd "${REPO_ROOT}" &&
		"${RUN_DIR}/bin/pqnet" \
			-out "${RUN_DIR}/net" -base-port "${BASE_PORT}" \
			-start-delay "${START_DELAY}" -hosts "${HOST_MAP}" \
			-pq="$(as_bool "${PQ}")" -leios="$(as_bool "${LEIOS}")" \
			-leios-votes="${LEIOS_VOTES_FLAG}" -kes="${KES_SCHEME_FLAG}" \
			-opcert-reuse="$(as_bool "${OPCERT_REUSE}")" \
			-plutus-builtins="$(as_bool "${PLUTUS_BUILTINS}")" \
			-tachys="${TACHYS_FLAG}" \
			-active-slots-coeff "${COEFF}" -security-param "${SECURITY_PARAM}" \
			-epoch-length "${EPOCH_LENGTH}" \
			-eb-txs-size "${EB_TXS_SIZE}" -eb-references-size "${EB_REFERENCES_SIZE}" \
			-max-block-body-size "${MAX_BLOCK_BODY_SIZE}" \
			-slots-per-kes-period "${SLOTS_PER_KES_PERIOD}" \
			-rotate-kes-period "${ROTATE_KES_PERIOD}")
fi
# Slots are one second, so a KES period begins SLOTS_PER_KES_PERIOD seconds
# after the previous one, counted from the genesis start.
SYSTEM_START="$(sed -n 's/^ *"startTime": *\([0-9]*\).*/\1/p' "${RUN_DIR}/net/config/byron-genesis.json")"
if ! [[ "${SYSTEM_START}" =~ ^[0-9]+$ ]]; then
	echo "run.sh: no startTime in the generated Byron genesis" >&2
	exit 1
fi
if [[ "${PREPARE_ONLY}" == 1 ]]; then
	echo "${SYSTEM_START}"
	exit 0
fi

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
		# Stdout carries both the log lines and the trace spans; JSON logs
		# let the comparison tool tell the two apart.
		DINGO_LOGGING_FORMAT=json
		DINGO_TRACING_ENABLED=true
		DINGO_TRACING_COMPLETE=true
		DINGO_TRACING_STDOUT=true
		# The span export queue defaults to 2048 and drops spans when a burst
		# outruns the stdout exporter, which leaves the trace incomplete.
		OTEL_BSP_MAX_QUEUE_SIZE=262144
		# Per-transaction admission spans are about nine in ten of all spans
		# at load and pqcompare reads none of them; recording them made the
		# exporter fall behind and drop spans on classical networks.
		"DINGO_TRACING_DROP_SPANS=tx.admission.,tx.mempool_add,tx.reply"
	)
	if [[ "${LEIOS}" == 1 ]]; then
		env_args+=(DINGO_RUN_MODE=leios)
	fi
	if [[ -n "${CONSENSUS_PROVIDER}" ]]; then
		# Tachys refuses Genesis bootstrap.
		env_args+=(DINGO_GENESIS_BOOTSTRAP_ENABLED=false)
	fi
	if [[ "${producer}" == "true" ]]; then
		local keys="${RUN_DIR}/net/keys/${name}"
		env_args+=(
			CARDANO_SHELLEY_VRF_KEY="${keys}/vrf.skey"
			CARDANO_SHELLEY_KES_KEY="${keys}/kes.skey"
			CARDANO_SHELLEY_OPERATIONAL_CERTIFICATE="${keys}/opcert.cert"
		)
		if [[ "${LEIOS}" == 1 ]]; then
			env_args+=(DINGO_LEIOS_VOTE_SIGNING_KEY_FILE="${keys}/leios-vote.skey")
		fi
	fi
	local consensus_args=()
	if [[ -n "${CONSENSUS_PROVIDER}" ]]; then
		consensus_args=(--consensus "${CONSENSUS_PROVIDER}")
	fi
	mkdir -p "${RUN_DIR}/db/${name}"
	local stdout="${RUN_DIR}/logs/${name}.out"
	if [[ "${COMPRESS_LOGS}" == 1 ]]; then
		# A FIFO rather than a pipeline, so $! below is still the node's PID,
		# which rotation signals and the watch loop checks.
		stdout="${RUN_DIR}/logs/${name}.fifo"
		mkfifo "${stdout}"
		zstd -q -1 -T1 <"${stdout}" >"${RUN_DIR}/logs/${name}.out.zst" &
		zpids+=("$!")
	fi
	local config_args=()
	if [[ -f "${RUN_DIR}/dingo.yaml" ]]; then
		config_args=(--config "${RUN_DIR}/dingo.yaml")
	fi
	env "${env_args[@]}" "${RUN_DIR}/bin/dingo" "${config_args[@]}" serve "${consensus_args[@]}" \
		--bind-addr "${NODE_ADDR[${name}]:-127.0.0.1}" \
		--private-bind-addr "${NTC_BIND_ADDR:-127.0.0.1}" \
		--port "${port}" \
		--private-port "$((BASE_PORT + 20 + index))" \
		--metrics-port "$((BASE_PORT + 40 + index))" \
		--health-port "$((BASE_PORT + 60 + index))" \
		--socket-path "${RUN_DIR}/sock/${name}.socket" \
		>"${stdout}" 2>"${RUN_DIR}/logs/${name}.err" &
	pids+=("$!")
	names+=("${name}:${index}")
}

write_run_json() {
	local end_load="$1"
	cat >"${RUN_DIR}/run.json" <<EOF
{
  "pq": $(as_bool "${PQ}"),
  "leios": $(as_bool "${LEIOS}"),
  "leios_votes": "${LEIOS_VOTES_NAME}",
  "kes_scheme": "${KES_SCHEME_NAME}",
  "kes_leaf": "${KES_LEAF}",
  "opcert_reuse": $(as_bool "${OPCERT_REUSE}"),
  "plutus_builtins": $(as_bool "${PLUTUS_BUILTINS}"),
  "tachys": "${TACHYS_NAME}",
  "tx_rate": ${RATE},
  "active_slots_coeff": ${COEFF},
  "security_param": ${SECURITY_PARAM},
  "epoch_length": ${EPOCH_LENGTH},
  "eb_txs_size": ${EB_TXS_SIZE},
  "eb_references_size": ${EB_REFERENCES_SIZE},
  "max_block_body_size": ${MAX_BLOCK_BODY_SIZE},
  "pump_workers": ${PUMP_WORKERS},
  "pump_lanes": ${PUMP_LANES},
  "pump_remote": $(if [[ -n "${NTC_BIND_ADDR}" ]]; then echo true; else echo false; fi),
  "mempool_capacity": ${MEMPOOL_CAPACITY},
  "tx_peer_rate": "${TX_PEER_RATE}",
  "host_map": "${HOST_MAP}",
  "local_nodes": "${LOCAL_NODES}",
  "compressed_logs": $(as_bool "${COMPRESS_LOGS}"),
  "slots_per_kes_period": ${SLOTS_PER_KES_PERIOD},
  "rotate_kes_period": ${ROTATE_KES_PERIOD},
  "system_start": ${SYSTEM_START},
  "base_port": ${BASE_PORT},
  "duration_seconds": ${DURATION},
  "scrape_interval_seconds": ${SCRAPE_INTERVAL},
  "sample_interval_seconds": ${SAMPLE_INTERVAL},
  "dingo_commit": "${COMMIT}",
  "dingo_tree_dirty": ${DIRTY},
  "go_version": "${GO_VERSION}",
  "nproc": $(nproc),
  "clock_ticks_per_second": $(getconf CLK_TCK),
  "loadavg_start": "${START_LOAD}",
  "loadavg_end": "${end_load}"
}
EOF
}

# Appends "unix_time,node,cpu_ticks,rss_kb" every SAMPLE_INTERVAL seconds and
# scrapes each node's metrics every SCRAPE_INTERVAL seconds.
sampler() {
	local tick=0 entry name index pid now stat rss
	echo "unix_time,node,cpu_ticks,rss_kb" >"${RUN_DIR}/resources.csv"
	while true; do
		now="$(date +%s)"
		for i in "${!pids[@]}"; do
			name="${names[$i]%%:*}"
			pid="${pids[$i]}"
			if [[ -r "/proc/${pid}/stat" ]]; then
				# Strip through the parenthesised command name; utime and stime
				# are then the 12th and 13th fields.
				stat="$(sed 's/^.*) //' "/proc/${pid}/stat" 2>/dev/null || true)"
				rss="$(awk '/^VmRSS:/ {print $2}' "/proc/${pid}/status" 2>/dev/null || true)"
				if [[ -n "${stat}" ]]; then
					echo "${now},${name},$(awk '{print $12 + $13}' <<<"${stat}"),${rss:-0}" \
						>>"${RUN_DIR}/resources.csv"
				fi
			fi
		done
		if ((tick % (SCRAPE_INTERVAL / SAMPLE_INTERVAL) == 0)); then
			for entry in "${names[@]}"; do
				name="${entry%%:*}"
				index="${entry##*:}"
				{
					echo "# scrape ${now}"
					curl -s --max-time 3 "http://127.0.0.1:$((BASE_PORT + 40 + index))/metrics" || true
				} >>"${RUN_DIR}/metrics/${name}.prom"
			done
		fi
		tick=$((tick + 1))
		sleep "${SAMPLE_INTERVAL}"
	done
}

START_LOAD="$(cut -d' ' -f1-3 /proc/loadavg)"
write_run_json ""

if ((MEMPOOL_CAPACITY > 0)); then
	printf 'plugins:\n  mempool:\n    config:\n      capacity: %s\n' \
		"${MEMPOOL_CAPACITY}" >"${RUN_DIR}/dingo.yaml"
fi
if [[ -n "${TX_PEER_RATE}" ]]; then
	printf 'txSubmissionMaxPerSecond: %s\n' "${TX_PEER_RATE}" >>"${RUN_DIR}/dingo.yaml"
fi
for name in "${LOCAL[@]}"; do
	case "${name}" in
	relay) start_node relay 0 relay false ;;
	*) start_node "${name}" "${name#pool}" "${name}" true ;;
	esac
done

echo "run directory: ${RUN_DIR}"
sampler &
helpers+=("$!")
PUMP_PID=""
if [[ -z "${NTC_BIND_ADDR}" && "${RATE}" != 0 && "${RATE}" != 0.0 ]]; then
	# The pump waits for the first block itself, so start it with the nodes;
	# its wait counts from the genesis start, which -G can put minutes away.
	nice -n "$([[ "${LOCAL_NODES}" == pool1,pool2,pool3,relay ]] && echo 0 || echo 10)" \
		"${RUN_DIR}/bin/pqpump" -dir "${RUN_DIR}" -rate "${RATE}" \
		-workers "${PUMP_WORKERS}" -lanes "${PUMP_LANES}" -nodes "${LOCAL_NODES}" \
		-wait "$((SYSTEM_START - $(date +%s) + 150))s" \
		>"${RUN_DIR}/logs/pump.log" 2>&1 &
	PUMP_PID="$!"
	helpers+=("${PUMP_PID}")
fi
# A node that exits early (a refused genesis, a crash) invalidates the run,
# so watch them for the whole duration rather than sleeping through it.
FAILED=""
deadline=$(($(date +%s) + DURATION))
if [[ -n "${NET_DIR}" ]]; then
	deadline=$((SYSTEM_START + DURATION - 30))
fi
ROTATE_AT=0
if ((ROTATE_KES_PERIOD > 0)); then
	# A couple of seconds into the period, so no node still sees the last one.
	ROTATE_AT=$((SYSTEM_START + ROTATE_KES_PERIOD * SLOTS_PER_KES_PERIOD + 2))
fi
while (($(date +%s) < deadline)); do
	if ((ROTATE_AT > 0 && $(date +%s) >= ROTATE_AT)); then
		for i in "${!pids[@]}"; do
			name="${names[$i]%%:*}"
			keys="${RUN_DIR}/net/keys/${name}"
			[[ -d "${keys}/rotate" ]] || continue
			# Rename over the live files so Dingo never reads half a file.
			cp "${keys}/rotate/kes.skey" "${keys}/kes.skey.new"
			cp "${keys}/rotate/opcert.cert" "${keys}/opcert.cert.new"
			mv "${keys}/kes.skey.new" "${keys}/kes.skey"
			mv "${keys}/opcert.cert.new" "${keys}/opcert.cert"
			kill -HUP "${pids[$i]}"
			echo "$(date +%s) ${name} rotated to KES period ${ROTATE_KES_PERIOD}, issue 1" \
				>>"${RUN_DIR}/rotation.log"
		done
		ROTATE_AT=0
	fi
	for i in "${!pids[@]}"; do
		if ! kill -0 "${pids[$i]}" 2>/dev/null; then
			FAILED="${names[$i]%%:*}"
			break 2
		fi
	done
	sleep 1
done
if [[ -n "${FAILED}" ]]; then
	echo "node ${FAILED} exited early; see ${RUN_DIR}/logs/${FAILED}.err and .out" >&2
fi

# Stop the pump first so the nodes shut down with an empty submission queue.
if [[ -n "${PUMP_PID}" ]]; then
	kill -TERM "${PUMP_PID}" 2>/dev/null || true
	wait "${PUMP_PID}" 2>/dev/null || true
fi
kill "${helpers[@]}" 2>/dev/null || true
# Complete tracing writes its final records during a graceful shutdown, so
# stop the nodes with SIGTERM and wait for each to exit.
for pid in "${pids[@]}"; do
	kill -TERM "${pid}" 2>/dev/null || true
done
for pid in "${pids[@]}"; do
	wait "${pid}" 2>/dev/null || true
done
pids=()
for pid in "${zpids[@]}"; do
	wait "${pid}" 2>/dev/null || true
done
rm -f "${RUN_DIR}"/logs/*.fifo
for entry in "${names[@]}"; do
	name="${entry%%:*}"
	echo "${name},$(du -sb "${RUN_DIR}/db/${name}" | cut -f1)"
done >"${RUN_DIR}/db-sizes.csv"
write_run_json "$(cut -d' ' -f1-3 /proc/loadavg)"
if [[ -n "${FAILED}" ]]; then
	exit 1
fi
