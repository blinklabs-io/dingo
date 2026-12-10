#!/usr/bin/env bash
#
# Generate the CBOR (Conway and Dijkstra), ledger-rules, UPLC conformance and
# UPLC turbo reports for a release tag.
#
# Each report is written by a go test in the package that builds it, selected
# with -run and configured through DINGO_CONFORMANCE_* variables.
#
# Reporting never stops a release. A generator exits non-zero when it records
# failures, and that is fine: the report file is what counts. When a generator
# crashes or its inputs cannot be prepared, an error report naming the scenario
# and the cause is written in its place so every report kind is still
# published.
#
# The UPLC turbo run is Linux-only and measures every program in the corpus.
#
# Inputs:
#   RELEASE_TAG           required, for example v0.71.0
#   DIST_DIR              optional, defaults to dist
#   CONFORMANCE_DIR       optional, defaults to .conformance; holds the
#                         Amaru checkout
#   AMARU_LEDGER_DIR      optional, defaults to $CONFORMANCE_DIR/amaru; the
#                         checked out pragma-org/amaru repository
#   AMARU_LEDGER_REVISION required, the pinned Amaru commit that last changed
#                         the ledger-rules scenario corpus; the report names it
#                         as its dataset_commit
#   CBOR_DATASET_DIR      required, the checked out cardano-cbor-dataset; its
#                         dataset/conway and dataset/dijkstra corpora are run
#   CBOR_DATASET_REVISION required, the pinned dataset commit
#   UPLC_CORPUS_SHA256     required, digest of the NDC UPLC corpus archive
#   TURBO_CORPUS_SHA256    required, digest of the NDC Turbo corpus archive
#   TURBO_SAMPLES         optional, timed samples per program, defaults to 50
#   TURBO_MAX_PROGRAMS    optional, programs measured; 0 (the default) means all

set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG must be set}"
: "${CBOR_DATASET_DIR:?CBOR_DATASET_DIR must be set}"
: "${CBOR_DATASET_REVISION:?CBOR_DATASET_REVISION must be set}"
: "${AMARU_LEDGER_REVISION:?AMARU_LEDGER_REVISION must be set}"
: "${UPLC_CORPUS_SHA256:?UPLC_CORPUS_SHA256 must be set}"
: "${TURBO_CORPUS_SHA256:?TURBO_CORPUS_SHA256 must be set}"

DIST_DIR="${DIST_DIR:-dist}"
CONFORMANCE_DIR="${CONFORMANCE_DIR:-.conformance}"
AMARU_LEDGER_DIR="${AMARU_LEDGER_DIR:-${CONFORMANCE_DIR}/amaru}"
TURBO_SAMPLES="${TURBO_SAMPLES:-50}"
TURBO_MAX_PROGRAMS="${TURBO_MAX_PROGRAMS:-0}"

# go test runs each test binary in its package directory, so every path handed
# to a generator must be absolute.
absolute_path() {
  case "$1" in
  /*) printf '%s\n' "$1" ;;
  *) printf '%s/%s\n' "$PWD" "$1" ;;
  esac
}
DIST_DIR="$(absolute_path "$DIST_DIR")"
CONFORMANCE_DIR="$(absolute_path "$CONFORMANCE_DIR")"
CBOR_DATASET_DIR="$(absolute_path "$CBOR_DATASET_DIR")"
AMARU_LEDGER_DIR="$(absolute_path "$AMARU_LEDGER_DIR")"

# The report step has a 60-minute limit. Generator budgets total 45 minutes;
# corpus preparation is capped at six minutes, leaving nine minutes for gzip.
CBOR_GENERATOR_TIMEOUT_SECONDS=120
LEDGER_GENERATOR_TIMEOUT_SECONDS=120
UPLC_GENERATOR_TIMEOUT_SECONDS=240
TURBO_GENERATOR_TIMEOUT_SECONDS=2100
UPLC_CORPUS_TIMEOUT_SECONDS=180
TURBO_CORPUS_TIMEOUT_SECONDS=180

version="${RELEASE_TAG#v}"
report_date="$(date -u +%Y%m%d)"
prefix="${DIST_DIR}/dingo-${version}-${report_date}"

# write_error_report REPORT SCENARIO MESSAGE
# Writes a report that carries no results, only the reason there are none.
write_error_report() {
  local report="$1" scenario="$2" message="$3"
  jq -n \
    --arg scenario "$scenario" \
    --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg error "$message" \
    '{version: "1", scenario: $scenario, generated_at: $generated_at,
      implementation: {name: "dingo"}, error: $error}' \
    >"$report"
  echo "::warning::${scenario} report could not be generated: ${message}" >&2
}

# redact_log
# Removes workspace and temporary paths from public report diagnostics.
redact_log() {
  sed "s|$PWD|<workspace>|g; s|${TMPDIR:-/tmp}/[^[:space:]]*|<temporary>|g; s|/tmp/[^[:space:]]*|<temporary>|g"
}

# log_excerpt FILE
# Prints a log on one line, keeping the start, where a panic message is, and
# the end of a long one.
log_excerpt() {
  if [ "$(wc -l <"$1")" -gt 8 ]; then
    { head -n 3 "$1"; echo ...; tail -n 5 "$1"; } | redact_log | tr '\n' ' '
  else
    redact_log <"$1" | tr '\n' ' '
  fi
}

# valid_report REPORT SCENARIO
# Rejects incomplete generator output before it can replace a report error.
# A cbor-decoding report follows version 2 of the node diversity conformance
# format; an error report of any scenario is the version 1 object that
# write_error_report writes.
valid_report() {
  local report="$1" scenario="$2"
  jq -e -s --arg scenario "$scenario" '
    def common:
      .version == "1" and
      .scenario == $scenario and
      (.generated_at | type == "string" and length > 0);
    def commit: type == "string" and test("^[0-9a-f]{40}$");
    def sample_result: . == true or (type == "string" and test("^(decode|encode): "));
    def nullable_number: type == "number" or . == null;
    length == 1 and
    (.[0] as $report |
      if ($report.error | type) == "string" then
        ($report | common) and
        ($report.error | length > 0) and
        ($report.implementation.name | type == "string" and length > 0) and
        (["benchmarks", "scenarios", "failures", "totals"] |
          all(. as $key | $report | has($key) | not))
      elif $scenario == "cbor-decoding" then
        ($report | keys) == ["dataset_commit", "generated_at", "implementation_commit",
          "protocol_version", "results", "version"] and
        $report.version == "2" and
        ($report.generated_at | type == "number") and
        ($report.protocol_version | type == "string" and test("^[0-9]+\\.[0-9]+$")) and
        ($report.dataset_commit | commit) and
        ($report.implementation_commit | commit) and
        ($report.results | type == "object" and length > 0) and
        all($report.results[]; sample_result)
      else
        ($report | common) and
        ($report | if $scenario == "ledger-rules" then
          (.implementation.name | type == "string" and length > 0) and
          (.dataset_commit | type == "string" and length > 0) and
          (.scenarios | type == "array") and
          all(.scenarios[]; (.id | type == "string") and (.result | type == "string"))
        elif $scenario == "uplc-conformance" then
          (.implementation.name | type == "string" and length > 0) and
          (.scenarios | type == "array") and
          all(.scenarios[];
            (.id | type == "string") and
            (.title | type == "string") and
            (.group | type == "string") and
            (.plutus_version | type == "string") and
            (.protocol_version | type == "string") and
            (.evaluation | type == "string") and
            ((.budget == null) or
              ((.budget | type == "object") and
                (.budget.cpu | type == "number") and
                (.budget.mem | type == "number")))
          )
        elif $scenario == "uplc-turbo" then
          (.implementation.name | type == "string" and length > 0) and
          (.machine | type == "object") and
          (.benchmarks | type == "array") and
          all(.benchmarks[];
            (.bench | type == "string") and
            (.plutus_version | type == "string") and
            (.protocol_version | type == "string") and
            (.budget_cpu | nullable_number) and
            (.budget_mem | nullable_number) and
            (.cpu_us | type == "number") and
            (.mem_bytes | nullable_number)
          )
        else false end)
      end)
  ' "$report" >/dev/null 2>&1
}

# run_generator REPORT SCENARIO TIMEOUT_SECONDS COMMAND...
# Runs a generator that writes REPORT. A non-zero exit with the report written
# is a report of failures and is kept. Without a report, an error report is
# written instead. Timed-out generators always get an error report, even if
# they left behind a syntactically valid partial report.
run_generator() {
  local report="$1" scenario="$2"
  local timeout_seconds="$3"
  shift 3
  rm -f "$report"
  local log status=0
  log="$(mktemp)"
  # go test reports a failing test on stdout, so the log keeps both streams.
  timeout --signal=TERM --kill-after=5s "${timeout_seconds}s" "$@" >"$log" 2>&1 || status=$?
  redact_log <"$log" >&2
  if [ "$status" -eq 124 ]; then
    write_error_report "$report" "$scenario" \
      "generator exceeded its ${timeout_seconds}s time limit (exit ${status}): $(log_excerpt "$log")"
  elif [ "$status" -eq 137 ]; then
    write_error_report "$report" "$scenario" \
      "generator ended with exit 137 (SIGKILL) before completing: $(log_excerpt "$log")"
  elif [ ! -s "$report" ]; then
    write_error_report "$report" "$scenario" \
      "generator exited ${status} without writing a report: $(log_excerpt "$log")"
  elif ! valid_report "$report" "$scenario"; then
    write_error_report "$report" "$scenario" \
      "generator exited ${status} with an invalid report: $(log_excerpt "$log")"
  elif [ "$status" -ne 0 ]; then
    echo "generator reported failures (exit ${status}); keeping ${report}" >&2
  fi
  rm -f "$log"
}

# prepare_ndc_corpus DIR ARCHIVE SHA256 TIMEOUT_SECONDS
# Downloads, verifies and unpacks an NDC corpus archive into DIR/corpus.
prepare_ndc_corpus() {
  local dir="$1"
  local archive="$2"
  local sha256="$3"
  local timeout_seconds="$4"
  timeout --signal=TERM --kill-after=5s "${timeout_seconds}s" \
    bash -s -- "$dir" "$archive" "$sha256" <<'PREPARE_NDC_CORPUS'
set -euo pipefail
dir="$1"
archive="$2"
sha256="$3"
base_url="https://pub-2239d82d9a074482b2eb2c886191cb4e.r2.dev"
curl --fail --silent --show-error --location --retry 3 \
  -o "${dir}/${archive}" "${base_url}/${archive}"
echo "${sha256}  ${dir}/${archive}" | sha256sum --check --strict
mkdir -p "${dir}/corpus"
zstd -dc "${dir}/${archive}" | tar -xf - -C "${dir}/corpus"
PREPARE_NDC_CORPUS
}

mkdir -p "$DIST_DIR"

# generate_cbor_report ERA REPORT TEST
# Runs the test that reports one era of the CBOR dataset against its corpus.
generate_cbor_report() {
  local era="$1" report="$2" test_name="$3"
  if [ ! -d "${CBOR_DATASET_DIR}/dataset/${era}" ]; then
    write_error_report "$report" cbor-decoding \
      "the CBOR dataset has no ${era} corpus"
    return
  fi
  run_generator "$report" cbor-decoding "$CBOR_GENERATOR_TIMEOUT_SECONDS" \
    env DINGO_CONFORMANCE_INPUT="${CBOR_DATASET_DIR}/dataset/${era}" \
    DINGO_CONFORMANCE_ERA="$era" \
    DINGO_CONFORMANCE_REVISION="$dataset_revision" \
    DINGO_CONFORMANCE_IMPLEMENTATION_COMMIT="$implementation_revision" \
    DINGO_CONFORMANCE_OUTPUT="$report" \
    go test -count=1 -run "^${test_name}\$" ./internal/cborconformance
}

cbor_conway_report="${prefix}-cbor-conformance.json"
cbor_dijkstra_report="${prefix}-cbor-dijkstra-conformance.json"
dataset_log="$(mktemp)"
if ! dataset_revision="$(git -C "$CBOR_DATASET_DIR" rev-parse HEAD 2>"$dataset_log")"; then
  for report in "$cbor_conway_report" "$cbor_dijkstra_report"; do
    write_error_report "$report" cbor-decoding \
      "cannot read the CBOR dataset revision: $(log_excerpt "$dataset_log")"
  done
elif ! implementation_revision="$(git rev-parse HEAD 2>"$dataset_log")"; then
  for report in "$cbor_conway_report" "$cbor_dijkstra_report"; do
    write_error_report "$report" cbor-decoding \
      "cannot read the Dingo revision: $(log_excerpt "$dataset_log")"
  done
elif [ "$dataset_revision" = "$CBOR_DATASET_REVISION" ]; then
  generate_cbor_report conway "$cbor_conway_report" TestWriteConformanceReport
  generate_cbor_report dijkstra "$cbor_dijkstra_report" TestWriteDijkstraConformanceReport
else
  for report in "$cbor_conway_report" "$cbor_dijkstra_report"; do
    write_error_report "$report" cbor-decoding \
      "CBOR dataset checkout does not match the pinned revision ${CBOR_DATASET_REVISION}"
  done
fi
rm -f "$dataset_log"

ledger_log="$(mktemp)"
if ! ledger_revision="$(git -C "$AMARU_LEDGER_DIR" rev-parse HEAD 2>"$ledger_log")"; then
  write_error_report "${prefix}-ledger-rules.json" ledger-rules \
    "cannot read the Amaru checkout revision: $(log_excerpt "$ledger_log")"
elif [ "$ledger_revision" = "$AMARU_LEDGER_REVISION" ]; then
  run_generator "${prefix}-ledger-rules.json" ledger-rules "$LEDGER_GENERATOR_TIMEOUT_SECONDS" \
    env DINGO_CONFORMANCE_INPUT="${AMARU_LEDGER_DIR}/crates/amaru-ledger/tests/data/transaction" \
    DINGO_CONFORMANCE_REVISION="$ledger_revision" \
    DINGO_CONFORMANCE_OUTPUT="${prefix}-ledger-rules.json" \
    go test -count=1 -run '^TestWriteConformanceReport$' ./internal/ledgerrulesconformance
else
  write_error_report "${prefix}-ledger-rules.json" ledger-rules \
    "Amaru checkout does not match the pinned revision ${AMARU_LEDGER_REVISION}"
fi
rm -f "$ledger_log"

uplc_dir="$(mktemp -d)"
turbo_dir="$(mktemp -d)"
trap 'rm -rf "$uplc_dir" "$turbo_dir"' EXIT
if prepare_ndc_corpus "$uplc_dir" uplc-conformance.tar.zst "$UPLC_CORPUS_SHA256" \
  "$UPLC_CORPUS_TIMEOUT_SECONDS" \
  2>"${uplc_dir}/prepare.log"; then
  run_generator "${prefix}-uplc-conformance.json" uplc-conformance "$UPLC_GENERATOR_TIMEOUT_SECONDS" \
    env DINGO_CONFORMANCE_INPUT="${uplc_dir}/corpus" \
    DINGO_CONFORMANCE_OUTPUT="${prefix}-uplc-conformance.json" \
    go test -count=1 -run '^TestWriteConformanceReport$' ./internal/uplcconformance
else
  prepare_status=$?
  if [ "$prepare_status" -eq 124 ] || [ "$prepare_status" -eq 137 ]; then
    prepare_error="UPLC corpus preparation exceeded its ${UPLC_CORPUS_TIMEOUT_SECONDS}s time limit (exit ${prepare_status})"
  else
    prepare_error="UPLC corpus could not be downloaded, verified or unpacked (exit ${prepare_status})"
  fi
  write_error_report "${prefix}-uplc-conformance.json" uplc-conformance \
    "${prepare_error}: $(log_excerpt "${uplc_dir}/prepare.log")"
fi

if prepare_ndc_corpus "$turbo_dir" turbo.tar.zst "$TURBO_CORPUS_SHA256" \
  "$TURBO_CORPUS_TIMEOUT_SECONDS" \
  2>"${turbo_dir}/prepare.log"; then
  run_generator "${prefix}-uplc-turbo.json" uplc-turbo "$TURBO_GENERATOR_TIMEOUT_SECONDS" \
    env DINGO_CONFORMANCE_INPUT="${turbo_dir}/corpus" \
    DINGO_CONFORMANCE_SAMPLES="$TURBO_SAMPLES" \
    DINGO_CONFORMANCE_MAX_PROGRAMS="$TURBO_MAX_PROGRAMS" \
    DINGO_CONFORMANCE_OUTPUT="${prefix}-uplc-turbo.json" \
    go test -count=1 -timeout "${TURBO_GENERATOR_TIMEOUT_SECONDS}s" \
    -run '^TestWriteTurboReport$' ./internal/uplcconformance
else
  prepare_status=$?
  if [ "$prepare_status" -eq 124 ] || [ "$prepare_status" -eq 137 ]; then
    prepare_error="turbo corpus preparation exceeded its ${TURBO_CORPUS_TIMEOUT_SECONDS}s time limit (exit ${prepare_status})"
  else
    prepare_error="turbo corpus could not be downloaded, verified or unpacked (exit ${prepare_status})"
  fi
  write_error_report "${prefix}-uplc-turbo.json" uplc-turbo \
    "${prepare_error}: $(log_excerpt "${turbo_dir}/prepare.log")"
fi

shopt -s nullglob
for report in "${DIST_DIR}"/dingo-*.json; do
  gzip -n -9 -f "$report"
done
shopt -u nullglob

ls -l "${DIST_DIR}"/dingo-*.json.gz
