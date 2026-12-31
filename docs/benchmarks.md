# Benchmarks and profiling

Run benchmark commands from the repository root. The Makefile targets include
the default `dingo_extra_plugins` build tag. Go test benchmark targets report
memory allocations; `make bench-leios-db` also prints latency percentiles.


## Controlled network trials

The [controlled benchmark guide](../internal/test/devnet/experiment/README.md)
covers fixed Go benchmark trials against real managed or attached daemons,
external corpus and reference-generator workloads, independent state and Plutus
checks, and loaded lifecycle, snapshot and epoch measurements. It defines the
raw artifacts and quality gates separately from statistical analysis.

## Complete lifecycle observations

Set `tracingComplete: true`, `DINGO_TRACING_COMPLETE=true` or
`--tracing-complete` to record every lifecycle observation during catch-up and
near the tip. This enables the existing OpenTelemetry tracing destination and
records all spans regardless of the configured sample ratio. `tracingStdout`
selects the existing JSON stdout exporter; otherwise use the configured OTLP
HTTP collector. Keep observations
from every participating process, including its graceful shutdown result.
No additional service or package manager is required by the node.
Tracing uses the process-wide OpenTelemetry provider. Run each benchmark node
in its own process so its provider lifetime has one owner.

Every span carries a random `observation.source` identifying this provider
lifetime and a decimal `observation.sequence`. Full block hashes identify
blocks; the hash-derived trace ID is only their first 16 bytes. Join on the
full hash. Unsigned observation identities and generations are decimal strings
so their entire uint64 domain survives OpenTelemetry's signed integer types.
An empty point hash denotes origin.
Complete mode preserves full string values regardless of SDK string-length
limits; overflowing attribute, event or link counts still invalidates recording.
It requires an output exporter and rejects `OTEL_TRACES_EXPORTER=none`.

| Observation | Native boundary and interpretation |
| --- | --- |
| `block.header.decode` | Raw ChainSync callback entry through decoding or decode failure. `header.raw_received` records entry time; `decode.executed` distinguishes a fresh decode from cached or shared work. |
| `block.header.decoded` | Decoded header before downstream ingress eligibility, header validation or admission. Includes full ancestry and the callback owner session. |
| `block.body.decode` | Dingo raw callback entry through its own decoding or failure, including cache reuse. `consumer.entered` records callback entry; `body.raw_received` uses the earlier library receipt time. `receive.id` joins the native receive record. |
| `block.body.decoded` | Successfully decoded body before downstream processing. Includes full ancestry, byte size, connection, transport session and request ID. |
| `block.forge.attempt` | Every production forge invocation, including refusal, non-leadership, recovered leader-checker panic, errors and signed blocks that lose adoption. `forge.attempt` identifies it; slot, pool and credential generation are attached when resolved. |
| `block.forge.signed` | Signed header result before generation checks or adoption, including results whose block assembly or subsequent validation fails. Full hash, parent, slot, block number, header/body sizes and candidate ordinal are retained. Complete block byte size is attached when assembly succeeds. |
| `block.forge.self_adopted` | Successful local adoption, distinct from signing, ledger application and diffusion. |
| `block.header.send_call`, `block.rollback.send_call` | Actual ChainSync server call and its result. `point.*` names the point sent; `server.tip.*` separately names the advertised tip. `send.after_await` distinguishes deferred replies. These are not peer receipt timestamps. |
| `blockfetch.range.served` | One incoming range, its actual successful block-call count, end-point completion, BatchDone result and terminal outcome. Slot distance is never a block count. |
| `block.body.send_call` | One BlockFetch server Block call and result, identified by full block ancestry and range ID. No body dump or additional block decode is needed. |
| `blockfetch.body.transport`, `blockfetch.frame.transport` | Native receipt after outer protocol decoding and before the receive queue, library wrapper/decode, range correlation, callback and handler-completion events. Rejections before a Dingo callback remain visible. Full requested/observed points and encoded-message SHA-256 identify undecodable input without retaining payloads. |
| `blockfetch.request.transport` | One outgoing range-request attempt, keyed by source and `write.attempt`, including failures before admission. Admitted requests join native receipt by source, `peer.session` and nonzero `request.id`. Retains requested points and the native enqueue, dequeue, connection-write and failure timestamps. |
| `ledger.fork.candidate` | Candidate body validation through rejection, staleness, failed rollback/install or successful installation. `fork.validated` and `fork.installed` are separate events. Old tip and common ancestor remain attached. |
| `block.fork_validated` | One candidate block passed the speculative ledger validation transaction, which is rolled back. This does not mean the block was applied. |
| `block.selected` | A validated peer candidate was installed, or a local sibling was installed after native preference and rollback. `selection.validation` distinguishes ledger validation from the local method's caller-owned validation contract. |
| `ledger.local_sibling` | Local sibling preference and installation outcome, including losing candidates and errors, with old tip and common ancestor. |
| `ledger.rollback.attempt` | Requested and resolved rollback target, old tip, rollback generation, error and whether the truncation committed. A later reload error cannot erase a committed truncation. |
| `block.rolled_back` | Actual removed block membership after the ledger truncation commits. |
| `ledger.view.published` | Atomic ledger-view publication with old/new applied tips, snapshot/context generations, rollback/chain generations, epoch, qualified UTxO cardinality and density window. Same-tip publications remain distinguishable from tip changes. |
| `block.apply.leios.validate_announcement` | Live endorser-block announcement check during apply preparation. A certifying successor can wait for the body or a pending verdict. Other successors read a cached verdict and leave semantic validation to background work. The block hash and slot identify the announcing ranking block at the applied tip. |
| `block.apply.leios.endorser_block` | One certified endorser-block application, a child of the certifying ranking block's `block.apply` span. A closure applied before an epoch boundary has no `block.apply` span and joins the certifying block's trace directly. Starts after the closure is fetched, so fetch and wait time are excluded. `block.hash`/`block.slot` identify the certifying block; `leios.endorser_block.hash`, `.slot`, `.transactions`, `.validation_ran` and `.outcome` (`applied`, `invalid` or `error`) describe the endorser block. `.validation_duration_ns` and `.apply_duration_ns` sum the per-transaction validator and ledger-effect intervals; `.storage_duration_ns` covers writing the closure backing and transaction offsets. `applied` precedes the outer commit, so the ranking block can still be rejected or rolled back. |
| `block.applied` | Actual committed chunk membership, full ancestry, common publication timestamp, snapshot generation and batch index/size. Validation-enabled and imported-snapshot coverage are explicit. |
| `tx.reply` | An NtN body-request procedure and its terminal transport or reply-validation outcome. Requested, returned and validated counts are separate. A failed procedure does not establish ledger invalidity. |
| `tx.admission.group` | Work handed to admission, identified independently from the reply group. NtN membership is the validated returned subset. Terminal totals account for every member, including cancellation before its first call. NtC and direct groups contain one submission. |
| `tx.admission.submission` | One logical submission across retry calls, with full transaction ID when decoded, terminal outcome, call count and retry count. A prior insertion remains an insertion if a retry later finds a duplicate; `admission.terminal_status` separately retains the final processing status. |
| `tx.admission.call` | One actual runtime `AddTx` call, including service failures before the pool is reached. |
| `tx.admission.attempt` | One pool `AddTransaction` call with its actual insertion/duplicate effect and result. Successful error-only returns are not interpreted as insertions. |
| `tx.admission.validation_attempt` | Each pool validation/commit attempt, including internal reconciliation retries. An outer call may execute several of these. |
| `mempool.mutation` | Immutable mutation time, pool identity and sequence, affected IDs, cause, resident count, common transaction-CBOR bytes and retained bytes. Captured under the pool lock and serialized after pool, consumer, mutation, rebuild and validation locks are released. |
| `snapshot.local` | Actual local snapshot write through durable manifest/root finalization, with trigger, known tip, outcome and monotonic duration. Existing-directory no-ops emit no local write; catalog/cloud work follows local completion. |

Admission identities are source-local decimal strings: `protocol.session`,
`tx.reply_group`, `admission.group`, `admission.submission`, `admission.call`,
`admission.attempt` and `admission.validation_attempt`. Protocol/session and
reply identities are zero where that boundary is inapplicable, such as a
direct API call. Invalid undecodable input has no transaction hash. Group
membership is the returned, validated subset, rather than every offered ID.
Reply observations retain full requested IDs and era tags, including omitted
or failed replies.
New, duplicate, already-applied, invalid, capacity, transient, infrastructure
and cancelled outcomes remain separate. A service returning success without
an authoritative pool verdict records `unclassified` and invalidates native
completeness. Native `already_applied` follows the peer path’s existing
applied-index decision; local submission retains its ledger rejection semantics.
The ledger supplies its semantic-rule/storage-error distinction through the
existing validation context. An error from a custom validator without that
disposition remains unclassified; it is never assumed to prove invalidity.
Group disposition counts describe actual effects; parallel
`admission.group.terminal.*` totals retain final processing results. Each set
sums to group membership, so a committed insertion followed by a duplicate
retry or a processing failure remains distinguishable in aggregate.

`mempool.transaction_cbor_bytes` sums resident standalone transaction encodings;
it excludes decoded output storage, relay caches and indexes.
`mempool.retained_bytes` preserves the existing capacity/admission accounting.
Join insertion effects to mutations by source, `mempool.id` and
`mempool.mutation.sequence`; sort mutations by that sequence to reconstruct
history when observers finish out of order. Manual removal, included
transactions, invalidated descendants, expiry, capacity eviction and rebuild
remain different causes. Revalidation classifies included/invalidated IDs using
the same pinned ledger session; missing classification is explicit and
invalidates completeness.

Ledger diagnostics read the maintained UTxO count and point from one immutable
live-set view, without enumerating outputs. A count from a different point is
unavailable, rather than attached to the published tip. During a durable state
transition, unrelated publications retain the prior cardinality only for its
matching tip, epoch and era; the committing writer refreshes it when publishing
the corresponding state. This includes epoch commits that leave the tip
unchanged. Availability and provenance are explicit. Density reuses the metrics
path's selected fragment, carrying its requested window and full start/end
points. Total-chain fallback sources identify the failed or unavailable window
lookup. `ledger.diagnostics.capture_ns` measures diagnostic capture inside the
existing publication boundary. Benchmark measurements include native tracing
cost; compare disabled and native modes separately.

Count completed local snapshots only when `snapshot.finalized=true` and
`snapshot.outcome=completed`. Local failures and cancellations retain their
paired interval. Later catalog or upload failure cannot turn a durably completed
local write into a failed local snapshot. Scheduler, retry delay, upload and
pruning spans are separate operations.

Reference nodes also have an independent node-to-client ChainSync follower.
It records full blocks with their original CBOR, full-hash intersections and
rollbacks, every observed protocol incarnation, and the final canonical path.
Its first `AwaitReply` must precede the measurement window so initial catch-up
cannot masquerade as a new adoption. Callback receipt is an external upper
bound on selection; it is not the node's internal selection timestamp.
A follower can coalesce transient internal selections. Keep its observed path
separate from native adoption traces, and retain disconnects and censored
intervals rather than inferring that an unobserved block was never selected.
The collector is excluded from the declared node population.

`protocol.session` identifies the actual protocol callback owner within the
source lifetime. Reusing connection addresses cannot merge sessions.
`peer.session` on BlockFetch bodies is the released transport recorder's
client-lifetime session, which also appears on request write records. Request
IDs distinguish retries of an identical range. The serving range uses
`range.id` for its own source-local identity. Connection IDs alone are
insufficient for these joins. Missing callback or transport identity invalidates
the recording.

The recorded-source reducer preserves every header notice and body receive.
It joins application decode to the exact BlockFetch connection, client session,
request and receive identity; protocol wrapper decoding remains a separate
phase. Notice-to-write and write-to-decode durations use native monotonic
offsets from the same exporter lifetime. Missing clocks and ambiguous matches
remain unavailable, and repeated fetches remain separate observations. Native
selection, commit, applied publication and rollback remain distinct stages.
Applied batches retain every declared index and join their immutable published
generation and full tip. Per-block commit spans cover one whole transaction;
they must not be summed as separate transaction times. Verified corpus bodies
check full hashes, positions and recorded ancestry; absent bodies stay explicit.

Forge phases record native leader checks, context resolution, mempool
snapshotting, ledger-view sessions, selection, body/header assembly, signing,
validation and adoption. `block.forge.build_pass` identifies individual build
passes, including retries and an empty-body fallback. Interrupted phases are
marked. Leios precomputation and cache consumption retain their native outcome
or cache-result reason. These phases do not manufacture reference-node stages
or acquire another ledger view to imitate them. For externally supplied block
builders the node can observe only callback completion, so signed results
explicitly report `forge.signing_time_known=false`.

Reference header callback entry is bounded between the serving peer's header
send call and the reference `DownloadedHeader` trace, after matching the entire
full-point FIFO for a unique protocol incarnation. The trace follows decoder
delivery and idle bookkeeping, so its timestamp is retained separately.
Reference request writes are bounded by dispatch and serving-peer receipt.
Successful protocol decode lies after that request receipt and before the
reference typed-block handler; the handler's native delay and the later
post-storage completion trace supply independent upper bounds. Native-delay
availability remains explicit. These intervals propagate endpoint uncertainty;
they do not assert reference-runtime monotonic phase measurements.

Transport timestamps describe a `net.Conn.Write` boundary. They do not prove
physical NIC departure or peer receipt. Server send-call completion likewise
does not prove transport completion. Use receiver observations or external
packet measurements when the measurement requires those boundaries.

Request-write and receive records are retained until connection shutdown.
The receive recorder has the same independent capacity, counting compressed
frames and expanded bodies separately. Configure each recorder's bound
with `tracingTransportCapacity`, `DINGO_TRACING_TRANSPORT_CAPACITY` or
`--tracing-transport-capacity` (default 65536, allowed 1 through 1000000).
Exhaustion records loss rather than blocking protocol operations. The node
exports the records after producers stop, followed by
`blockfetch.transport.finalize` and `blockfetch.receive.finalize` with retained,
rejected, lost and incomplete counts. Receive finalization also counts frames,
native failures and bodies abandoned before handling. A live recorder snapshot
can itself cause observation loss and is not a measurement export mechanism.
Shutdown replay uses bounded synchronous batches independently of the live
nonblocking queue size, so exporter backpressure cannot reach protocol callbacks.

A body callback joins its native record by source, `peer.session` and
`receive.id`; the native request join additionally uses nonzero `request.id`.
`write.attempt` distinguishes attempts that fail before receiving a request ID.
Fork candidate `validation_error` denotes a failed validation procedure, which
may include storage errors; it does not by itself establish block invalidity.
`deferred` denotes a candidate left unvalidated because the ledger had not yet
applied its ancestor.
`request.block_index` is an ordinal, not a slot difference. Compressed-body
records share their frame's receipt time and carry `receive.frame_id` and
`receive.frame_index`. Frame `handling_started` isolates queue waiting;
expanded-body delay also includes decompression and preceding body handlers.
A raw-layout fallback can fail typed decoding but succeed in the raw consumer.
A configured processing pipeline leaves library typed-decode times absent.
Neither library nor Dingo decoder completion proves ledger validation.

After writers stop, a receipt with no handler entry or completion is exported
as `abandoned_before_handler`. Its container span describes the receipt point;
no handling completion or decoder duration is invented. Native failures and
interrupted handlers retain their outcome and actual reached stages. Known
failures do not mean recording loss; expected workload outcomes are checked
separately. Missing timestamps in a started handler, recorder loss and rejected
recording invalidate measurement completeness.

`observation.finalize` closes the provider lifetime. A consumer must require
successful node shutdown, exactly one complete finalization record per source,
contiguous unique sequence numbers through that final record, equal started,
ended and exported counts, no truncation or recording/export failures, and
complete request-write and receive finalizations. The finalization record's
sequence is one above the number of ordinary spans. Export order can differ
from sequence order because spans end on different goroutines. Missing final
records, a torn output tail, queue saturation, unfinished spans, writer errors and forced
termination invalidate certification. The final counts cover the provider
lifetime; select the measurement window only after reconciling that lifetime.

Exporter clock and completion metadata are added after the SDK enforces its
user-attribute limit. They do not consume that limit; the SDK's original
dropped-attribute counts remain intact and invalidate a complete capture.

Complete exports retain a per-source `observation.clock_origin` and signed
nanosecond `observation.start_ns` / `observation.end_ns` offsets. The offsets
are present when `observation.monotonic=true`; event attributes carry their
own `observation.monotonic` flag and `observation.elapsed_ns` offset. The
exporter computes them before serialization strips Go's monotonic component.
Wall-only timestamps have a false flag and absent offsets. These offsets qualify
intervals within one observation source. Cross-source and slot-relative joins
still require measured clock qualification. Original UTC timestamps remain
available for that separate assessment.

## Benchmarks

```sh
make bench
make bench-leios-db
make bench-leios-db-cached
make bench-mempool
make bench-mempool-normal
make bench-mempool-degenerate
make bench-mempool-revalidation
```

`make bench` runs Go benchmarks across the repository. To focus on one
benchmark, package, or subsystem, use `go test` directly:

```sh
go test -run='^$' -bench='^BenchmarkName$' -benchmem -count=5 ./ledger
```

`make bench-leios-db` measures the latency of Dingo's LeiosDB storage steps,
mirroring the [upstream LeiosDB latency
benchmark](https://github.com/IntersectMBO/ouroboros-consensus/pull/2424). It
tracks 100 measured EBs, one at a time, over a database of 1000 EBs of 2857
transactions of 350 bytes each. Each EB is fetched from 20 upstream peers, read
once for voting, read by 100 downstream peers, and read once more for block
application. It runs `BenchmarkLeiosDBLatency` in `./database` once
(`-benchtime=1x`) and prints the p50, p99, maximum, and count for each step.
The workload flags are test binary flags with a `leiosdb.` prefix, passed after
`-args`. `-leiosdb.burst` adds background bursts of 10 EBs every 5 seconds that
are fetched, voted on, and served alongside the measured EBs; `go test
./database -args -h` lists the flags that change the workload. Set `GOMAXPROCS`
and `TMPDIR` to compare against the reference's `-N` setting and storage
device.

`make bench-leios-db-cached` (or `-leiosdb.cached-reads`) shares the
first persisted manifest and transaction-closure read for each EB across its
readers. Transaction requests copy only their selected transactions out of the
shared closure, using the same packed response-copy routine as the Leios-fetch
responder, and vote and apply reads copy the full closure. The first load and
concurrent waiters remain timed. Measured EB caches are released after apply;
background caches live with their in-flight work. This models good
read-through-cache conditions without using the generated input as the read
result. It does not exercise the network protocol's cache admission, TTL,
eviction or wire encoding. Report it separately from the default cache-bypassing
database workload, including with `-leiosdb.burst`. Both Make targets set
`DINGO_BENCH_LEIOS_DB=1`, without which the benchmark skips so `make bench` stays
fast, and forward `LEIOS_DB_BENCH_ARGS` after `-args`, for example `make bench-leios-db-cached
LEIOS_DB_BENCH_ARGS=-leiosdb.burst`.

Use `-leiosdb.cpuprofile=<file>` for a diagnostic run to profile the workload
after database prepopulation. Keep profile runs separate from comparison
timings. Use `-leiosdb.heapprofile=<file>` to sample runtime memory through prepopulation and
the workload and write a final heap profile without forcing a collection.
Its runtime memory counters exclude Badger's mmap-backed files and other
non-Go allocations; compare them with process RSS in a diagnostic run.

Dingo persists Leios EBs in its Badger blob store, whereas the reference uses
SQLite, so the steps map as follows:

- Fetch: the reference writes each transaction chunk as it arrives. Dingo
  assembles the chunks in memory (`Chunks`) and commits the EB once with
  `SetLeiosEB` (`Commit`).
- Serve: each downstream peer reads the manifest (`Body`), then issues the
  transaction requests (`Txs request`). Dingo's transaction read loads the
  stored list before selecting the requested offsets. Dingo normally serves
  cached EBs from memory, so this measures the database reload path.
- Vote and apply reads load the transaction list.
- The benchmark calls LeiosDB `GarbageCollect` every 10 fetched EBs and targets
  a window of 1,000 EBs. The window can grow by nine between collections and
  stay larger when an older EB still has active readers.

Dingo manifest references contain the Blake2b-256 hash and serialized size of
each CBOR transaction, as required by Dingo's Leios fetch validation, so the
transaction fixtures differ from the reference's synthetic ones.

`make bench-ci` runs the curated benchmark set ten times and a separate
lock-contention sweep across several `GOMAXPROCS` values. It is intended for
benchmark comparisons and can take much longer than the regular suite.

## Pull-request benchmark gate

`.github/workflows/benchmark-gate.yml` runs on every pull request that changes
a Go file, `go.mod`, `go.sum`, the Makefile, or the gate's own workflow and
script. It guards the default stack (Badger blob, SQLite metadata, built-in
ledger) with five benchmarks, listed in `benchci.GateBenchmarks`:

| Dimension | Benchmark | Package |
|---|---|---|
| Sync throughput over a fixed 100-block range | `BenchmarkChainSyncFromGenesis` | `ledger` |
| Sync of real blocks | `BenchmarkRealBlockProcessing` | `ledger` |
| Block-apply latency | `BenchmarkBlockProcessingThroughput`, `BenchmarkBlockProcessingThroughputPredecoded` | `ledger` |
| utxorpc request latency (`ReadParams` over HTTP) | `BenchmarkReadParamsRequest` | `api/utxorpc` |

Method:

- The job builds the base commit and the pull request's merged result on one
  `ubuntu-latest` runner and runs both for 8 rounds, alternating which goes
  first in each round (`.github/scripts/bench-gate.sh`). Drift on the shared
  machine lands on both sides, so the gate needs no stored baseline and a slow
  runner slows base and head equally.
- `benchstat` (the version pinned in `benchci.BenchstatVersion`) compares the
  two result files. A benchmark fails the gate only when benchstat reports the
  `sec/op` change as significant (p < 0.05) and the slowdown exceeds
  `benchci.GateRegressionThresholdPercent` (10%). A large but non-significant
  delta, a significant delta under 10%, and any improvement pass.
- The threshold is 10% rather than the weekly run's 5% because 8 samples on a
  shared runner cannot resolve a smaller shift in the end-to-end benchmarks
  without producing false failures. Allocation metrics (`B/op`, `allocs/op`)
  are recorded in the result artifact but are not gated.
- The script and comparator are taken from the base commit, so a change to
  them takes effect only after it merges; a base that predates the gate falls
  back to the head's copies. This is a guard against accidental changes, not
  a security boundary: the head's benchmarks run in the same job.
- A benchmark missing from the base (a newly added one) is reported as not
  found and is not compared. A gate benchmark the base reports and the head
  does not (deleted, renamed, or skipped) fails the gate, as does a run in
  which no gate benchmark appears on both sides.
- The workflow is not a required check; it does not report on documentation-only
  pull requests.

The report and both result files are in the job summary and the
`benchmark-gate` artifact. To reproduce locally, run
`.github/scripts/bench-gate.sh <base-checkout> <head-checkout> <out-dir> 8`
and `BENCHCI_BASE_FILE=<out-dir>/base.txt BENCHCI_HEAD_FILE=<out-dir>/head.txt
BENCHCI_REPORT=$PWD/report.md go test ./internal/benchci -run '^TestGateFiles$' -count=1`
with an absolute `<out-dir>`: `go test` runs in the package directory, so the
test rejects relative paths.

The same job ends with a report-only `external-storage-smoke` step for storage
plugins that live outside this repository. It never gates and currently prints
a placeholder.

### Baseline

`.github/workflows/benchmark-baseline.yml` runs daily at 02:30 UTC, skipping a
`main` commit that already has a recording, and on manual dispatch (Actions,
"benchmark-baseline", "Run workflow"), which always records. It runs
`make bench-gate` (10 rounds) and commits the result to `gate-runs/` on the
`benchmark-data` branch, with `gate-runs/latest.txt` naming the newest file. The weekly `make bench-ci` run keeps its own history in
`runs/` and also covers the gate benchmarks. Compare two baseline files with
`benchstat` to locate when a slowdown entered `main`.

## CPU and memory profiles

`make test-load-profile` builds Dingo, loads the checked-in immutable test data,
and writes `cpu.prof` and `mem.prof` in the repository root. It removes the
contents of `.dingo/` before loading; preserve any database data there before
running it.

Inspect the profiles with:

```sh
go tool pprof cpu.prof
go tool pprof mem.prof
```

## Recorded results

These reports describe specific runs and hardware; use them as historical
measurements, not as current performance guarantees.

- [Ledger and database results](benchmarks/benchmark_results.md)
- [Targeted comparison](benchmarks/benchmark_results_targeted.md)
- [Block producer sizing](benchmarks/benchmark_results_bp_pi.md)
- [Mithril Core sync](benchmarks/benchmark_results_mithril_core.md)
- [Mithril API backfill](benchmarks/benchmark_results_api_backfill.md)

`./generate_benchmarks.sh --write` updates the ledger and database report.
`./generate_bp_pi_report.sh` updates the block producer sizing report.
