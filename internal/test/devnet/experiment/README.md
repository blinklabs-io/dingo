# Controlled network benchmarks

The Linux `devnet` benchmark adapters run ordinary, checksummed Dingo and
reference-node binaries. They reuse the devnet readiness and agreement helpers
through `testing.TB`. No node runtime API or package manager is added.

A benchmark operation is one declared trial. Run with `-benchtime=1x -count=1`;
Go's calibration, repetitions and multiple `-cpu` values are rejected. Start each
independent trial with a new artifact directory and fresh managed state. Host page
caches are explicitly uncontrolled; fresh databases do not imply cold host caches.

## Live network

`cmd/dingo` contains `BenchmarkLiveDevnet`. Set
`DEVNET_LIVE_BENCHMARK_PLAN` to a JSON file containing:

- `producer`: `dingo` or `reference`.
- `directory`: a new absolute directory owned by this trial.
- `dingo`, `reference`, `generator`, `cli`: objects with absolute executable
  `path` and its hexadecimal `sha256`.
- Positive `measurement_ns`, `readiness_ns`, `drain_ns`, and `stability_blocks`.
- `stuffed_utxo`: the reference CLI's explicit additional genesis UTxO count.
  Zero produces the small network; larger values create real additional ledger
  state. Both nodes must expose the generated cardinality at the same point
  before measurement. Cardinality is recorded rather than inferred from a label.
- `minimum_epoch_transitions`: zero for an ordinary trial, a positive count
  for an epoch trial. Size the window for the unchanged Shelley timing input.
- `require_utc` and `clock_uncertainty_ns`: qualification for UTC comparisons.

The reference CLI generates a new network from the embedded Shelley timing
specification. Generated genesis files remain immutable. The selected producer
receives the generated pool credentials; the other implementation is a relay.
The actual Haskell transaction generator submits one funded transaction through
NtN. The trial requires chain growth and stable successful confirmation at both
nodes, then compares protocol parameters, stake distribution and the whole UTxO
set at an explicit common point. A requested epoch trial additionally requires
every node to advance the declared epoch count at pinned query points.

On Linux, run:

```sh
go test -tags devnet ./cmd/dingo -run '^$' -bench '^BenchmarkLiveDevnet$' -benchtime=1x -count=1 -timeout=60m
```

## Explicit network or deterministic corpus

`internal/test/devnet` contains `BenchmarkControlledNetwork`. Set
`DEVNET_BENCHMARK_PLAN` to a `NetworkExperiment` JSON definition, then run:

```sh
go test -tags devnet ./internal/test/devnet -run '^$' -bench '^BenchmarkControlledNetwork$' -benchtime=1x -count=1 -timeout=60m
```

The typed plan declares each process, full executable and input checksums,
literal arguments/environment, isolated state, NtN/NtC endpoints, ownership,
producer/relay role and eligibility. Managed processes are reaped on every exit.
Attachments must match the declared live image, PID generation, network namespace,
state and socket owner; they are left running. Lifecycle actions require managed
Dingo nodes and reject attachments.

`workload` explicitly selects `idle`, `reference` or `corpus`. Reference work
uses the real generator executable and records its actual announced IDs, pulls,
worker summaries and exit. Its `endpoint` must match the declared target node
and every Benchmark submission destination in the checksummed generator script;
pulls require announcements on the same submission session. Corpus work uses a
separately built `ouroboros-mock` executable and a checksummed manifest. The runner does not link that executable's
evaluator or corpus implementation into Dingo. Declare the actual terminal full
header as `required_point` on each eligible corpus node, including parent, slot
and block number; merely advertising or applying a prefix cannot pass. Its full
post-state is also compared with the reference, independently of the earlier
point used for finality. Peer duration is the explicit offer window and may end
before the measurement window. Early failure still invalidates the recording.

Every eligible node has `expected_outcomes`: exact `confirmed`,
`confirmed_valid`, `rejected` and `outstanding` distinct transaction counts.
All nodes reconcile the global offered cohort. A relay's confirmation does not
invent direct offers or pulls. Confirmation requires canonical body membership,
ledger application and the declared descendant depth. Losing inclusions remain
recorded, and a collateral-only inclusion does not count as a valid confirmation.

An optional `body_archive` lists checksummed full CBOR blocks retained by the
corpus, with explicit path, SHA256, full header hash and block type. If a measured
node no longer serves a losing block, the collector records that failed request,
reads its declared archive artifact, and continues collecting the winning branch.
Archive reads retain their distinct provenance and timing; they cannot establish
that the measured node served a body. Missing bodies and archived replacements
for final canonical bodies invalidate the trial.

Optional `plutus` checks use exact signed Conway transactions and frozen full
ledger points. The independent reference CLI resolves actual inputs, reference
inputs, collateral, protocol parameters and era history. Its offline evaluator's
per-redeemer and total budgets must match the existing Dingo EvalTx RPC. Declare
the network's exact system start; both nodes must report the same instant.
The pinned reference CLI accepts whole-second UTC timestamps. Equivalent offsets
are normalized, while nonzero fractional seconds are rejected before startup.
Declare `cache_policy: retained-process-ordered` and a positive `iterations` count;
each recorded RPC duration includes transport. Pre/post ledger state must be
unchanged, and every iteration must match the independent verdict and budgets.
These are component operations against the real runtime, not controller-memory
benchmarks. Full block validation and application are checked by corpus replay
and post-state comparison. Existing storage-only benchmarks are not validation
measurements. Separate trials restore mutable state through fresh managed
processes; retained-process iteration does not claim cold compilation or I/O.

## Lifecycle and snapshot measurements

`actions` schedule the existing Bark APIs during measurement. Each declares
`id`, `node`, `kind`, `at_ns`, `timeout_ns`, `maximum_lateness_ns`, `bark_url`
and `minimum_mempool`. A positive minimum requires an actual NtC mempool snapshot
with that many queued transactions before the operation. Action scheduling,
actual invocation, asynchronous progress and completion are retained.
The node must expose the requested existing Bark services: configure
`databaseLifecycle.snapshotDir` for snapshots and restores, and
`barkLifecycleEnabled: true` for remote restart.

- `snapshot` additionally declares an isolated `snapshot_directory` matching
  the node's configured snapshot root. Creation and integrity verification must
  complete. The manifest's full ledger point and state must match the independent
  reference. Accepted RPCs alone never establish completion.
- `restart` requires a new native tracing lifetime, the same owned kernel process
  identity and a running Bark status. The process resource counters remain kernel
  counters; an in-place re-exec is not reported as a new PID.
- `restore` names an earlier verified snapshot with `snapshot_from`. The existing
  asynchronous restore must complete and its state must match the reference at
  the manifest point before body collection resumes.

The corpus peer requires uninterrupted sessions during its declared offer
window. Disruptive actions must follow successful peer finalization; a queued
transaction can provide verified loaded lifecycle work after offers stop.
Snapshot can run during offers. Before a disruption, separate body-fetch clients
finish active requests within the action's original deadline, gate queued work,
and resume with new connection generations. Quiescence is recorded separately. No
unplanned connection failure is retried as a successful result.

## Recording and measurement quality

The journal is canonical, globally and per-source sequenced, digested and
explicitly finalized. Full hashes, parent hashes, losing branches, source
sessions, reconnects, occurrence times and collection times survive the scenario
helper's bounded in-memory history. Complete raw stdout/stderr and length-prefixed
CBOR bodies are gzip artifacts with checksums. JSON framing accepts pretty SDK
exports, arrays, adjacent values and large records; malformed or lost tails fail.
Parser failures retain the remaining raw stream when its artifact writer is still
usable. Filesystem consumers must use `ReadCompletedTrial`, which requires the
durable `execution.complete.json` receipt and verifies the journal's full digest;
a logical journal footer alone does not certify successful filesystem recording.

Header followers and separate body fetchers are declared collector clients and
do not enter the eligible node denominator. Their traffic is real interference.
Selected process I/O, CPU, resident memory and current OS thread counts come from
the actual daemon PID. Samples use a fixed 1000 ms grid with a 10 percent bound;
late, failed or generation-mismatched samples remain recorded and invalidate the
trial. Each counter observation has a monotonic read bracket: every possible
interval between adjacent brackets must meet the cadence bound. A journal anchor
aligns sampler time with the controller. Measurement end precedes worker joins;
worker completion and process exit/capture times remain separate boundaries.
Controller allocations are never substituted for node memory.

Local intervals use Go's monotonic clock. Cross-host and slot-relative results
require a synchronized kernel clock within the declared uncertainty. A run with
`require_utc: false` may establish correctness and local intervals while its raw
clock evidence prevents unsupported UTC latency claims. Native completeness
requires all SDK and transport finalizers, positive identity, complete sequence
populations and zero loss counters. A still-running attached source cannot
certify a shutdown-finalized native recording.

Successful trials remove owned databases and snapshot payloads after recording
and verification. Failures retain raw evidence and state for diagnosis. Copy only
needed raw files when collecting failure evidence: sparse database files can
expand when copied. After diagnosis and process reaping, remove only the trial's
regenerable state. Execution and raw artifacts require no statistical reducer.
