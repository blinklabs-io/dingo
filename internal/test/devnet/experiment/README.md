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

- `producer`: `dingo`, `reference` or `both`. The `both` profile generates
  two distinct pools and delegators, assigns one pool's credentials to each
  implementation and connects the producers bidirectionally.
- Optional `measured_cluster`: an object with `implementation` (`dingo` or
  `reference`) and a positive `nodes` count. It declares a solo or homogeneous
  measured cluster. The first node is the selected implementation's sole block
  producer and later nodes are relays, so `producer` must select that same sole
  implementation. Dingo clusters also run a `reference-verifier` relay for
  independent ledger checks; it is deliberately ineligible for measurements
  and has no expected workload outcome. The verifier follows the measured
  producer, but measured nodes do not list the verifier as a peer, keeping it
  outside the measured propagation topology. Omission preserves the mixed
  Dingo and reference topology selected by `producer`.
- Positive `workers`: the Dingo `GOMAXPROCS` and reference RTS capability count.
- `generator_target`: the exact measured node used for local protocol queries
  and funding submission (`dingo`, `dingo-2`, ... or `reference`,
  `reference-2`, ...); positive `transaction_count` and
  `transactions_per_second` declare the actual NtN workload. An independent
  verifier cannot be a generator target. For a resolved IO profile this must
  be its `node-0` producer; benchmark submission targets every producer in the
  pinned Workbench target order and excludes verifier processes.
- Optional `transaction_fee_lovelace`: the exact fee passed to the generator;
  omission preserves 2000000 lovelace, while explicit zero stays zero.
- Positive `minimum_utxo_lovelace`: the compiler input used to value every
  independent benchmark output produced by the preparation phase. The ordinary
  value compiler derives each benchmark input as
  `(minimum_utxo_lovelace * outputs_per_tx + transaction_fee_lovelace) /
  inputs_per_tx + 1`, matching the pinned generator's integer arithmetic.
- Optional positive `inputs_per_tx` and `outputs_per_tx`: the exact `NtoM`
  input and output counts. Omission preserves one input and one output. The
  preparer reproduces the upstream compiler's recursive splitting phase. It
  seeds intermediate wallets with `Split`, expands them with bounded 30-output
  `SplitN` batches and supplies `transaction_count * inputs_per_tx` independent
  inputs to the benchmark wallet. The final generated population records the
  compiler's 30-output rounding separately from the required population.
- Optional `add_tx_size`: the exact additional metadata payload in bytes.
  Omission or zero preserves the existing generator with no metadata payload.
- Optional `transaction_ttl`: the exact generator TTL. Omission preserves
  1000000; explicit zero stays zero.
- Optional non-negative finite `init_cooldown_seconds`: a generator `Delay`
  after every preparation transaction. Omission or zero preserves no delay
  action.
- Optional `expected_outcomes`: complete per-measured-node partitions of the
  distinct workload IDs into confirmed, rejected and outstanding, with
  confirmed-valid no greater than confirmed. Omission normally requires every
  configured workload ID to be confirmed valid at every measured node. A
  block-target IO profile instead selects `actual-generator-offers`: the
  sorted, unique IDs announced before the owned generator is interrupted form
  the runtime cohort, and its classified counts are retained in
  `actual_partition`. A rejection workload declares per-node results explicitly;
  a relay that never receives the invalid transaction remains outstanding
  rather than acquiring an invented refusal.
- Optional `dingo_native_observation`: omission or true enables complete Dingo
  native tracing. False disables the existing Dingo tracing/export switches and
  its native-capture requirement for matched observation-cost trials. Independent
  NtC canonical-chain and whole-ledger checks remain required. This control
  accepts only uninterrupted workloads with every transaction confirmed valid
  at every measured node, because native refusals and lifecycle lifetimes
  cannot be checked with that source disabled. Reference tracing and resource
  sampling stay enabled, while an ineligible verifier receives no declared
  measurement samplers.
- `directory`: a new absolute directory owned by this trial.
- `dingo`, `reference`, `cli`: objects with absolute executable `path` and its
  hexadecimal `sha256`. A fixed-loaded profile also requires `generator`; an
  idle profile leaves that binary declaration empty because it starts no
  generator process.
- Positive `measurement_ns`, `readiness_ns`, `drain_ns`, and `stability_blocks`.
- `stuffed_utxo`: the reference CLI's explicit additional genesis UTxO count.
  Zero produces the small network; larger values create real additional ledger
  state. Both nodes must expose the generated cardinality at the same point
  before measurement. Cardinality is recorded rather than inferred from a label.
- Optional positive `stake_delegators`: the exact generated stake-delegator
  credential population, independent of the producer pool count. Omission
  preserves one generated delegator per pool. The preparer parses the generated
  Shelley genesis, materializes its initial pools and delegations through the
  node's bootstrap representation, and rejects a pool or delegator cardinality
  mismatch before launch. The verified count is retained in `experiment.json`.
- `minimum_epoch_transitions`: zero for an ordinary trial, a positive count
  for an epoch trial. Size the window for the unchanged Shelley timing input.
- `require_utc` and `clock_uncertainty_ns`: qualification for UTC comparisons.

An optional `io_profile` binds the trial to one named profile from the pinned
reference registry. It records the registry revision, registered family,
resolved duration, exact node/pool composition and artifact revisions. Every
resolved profile, genesis, protocol-parameter, topology, dataset, generator,
filter, snapshot-policy and node-configuration input is either a checksummed
process input or has an explicit non-applicability reason. A live preparer
resolves and hashes the complete external input set before it creates its output
tree or starts the reference CLI. Canonical input paths must remain outside
that tree, and the retained digest map is bound unchanged to every managed
node, applicable generator and tracer process independently; a union across
owners is not sufficient. Cloud profiles also retain
the checksummed resolved deployment selection: keep-running behavior,
nullable per-role minimum storage, AWS instance types and public routing,
Nomad class, namespace and SSH log selection, ordered nullable per-role host
volumes and per-role core, memory and maximum-memory limits. Omitted deployment
fields are rejected rather than interpreted as explicit nulls. Per-process
transaction-submission startup, storage providers, runtime options, tracing
and snapshot policy remain implementation-specific declarations. For an
eligible reference process, the declared transaction-submission startup must
be zero and the selected, checksummed node configuration must contain numeric
`TxSubmissionInitDelay: 0`. The Dingo declaration is null because that setting
does not apply. The resolved reference-node contract separately retains LSMT
selection, SSD placement,
trace forwarding and backend, GHC RTS overrides and heap limit without
relabeling them as shared Dingo settings. These fields and
`node.verbatim.EnableP2P` must be present and are bound to the checksummed
resolved-profile artifact; `EnableP2P` must be true. The separate tracer
service contract retains the resolved `ekg`, `withresources` and `timeseries`
booleans exactly. All three fields are required. The forwarding-enabled
`fixed-loaded` and `idle` live compositions additionally require checksummed
`cardano-tracer`, metrics-help and rendered configuration inputs. The controller
starts that tracer before any node, binds each reference node to its exact Unix
socket, and stops and seals it only after the nodes stop. The resolved resource
and timeseries toggles control the tracer RTS/configuration fields; the EKG
toggle remains recorded independently while the pinned Workbench service
endpoint is present. A fixed-loaded generator also binds the socket. Its
forwarding is additive to the detailed stdout stream, so setup, offer and
summary evidence continues to be captured live. Idle profiles have no generator
process or owner. Both compositions retain the forwarded log tree with only the
exact process owners that connected to it.
The ordered standalone workload contract likewise retains each
workload name, normalized parameter object, nullable pre-generator entrypoint,
producer entrypoint and the `before_nodes` and `wait_pools` lifecycle toggles.
This binding records the resolved contract; it does not provide the managed
workload process or runtime implementation needed to execute it. A profile
identity with
missing inputs, changed bytes, settings for an unmeasured node or a duration
different from the measurement window is rejected before process launch.

The catalog retains the registry's distinct constructor families, including
`profilesDense`, `profilesDish`, `profilesScalingLocal` and
`profilesScalingCloud`. Applicability and `IOProfileResolution` input-contract
coverage are pinned separately per profile. Represented inputs mean only that
the resolution can faithfully bind the required inputs. The live preparer
executes homogeneous loopback line and unidirectional-circle profiles. It
verifies the checksummed topology
artifact's exact identities, roles, regions, pool densities and links after
normalizing region-grouped nodes by node ID. It assigns each pool host distinct
generated credentials and projects each artifact producer as its own P2P
local-root group. The independent reference verifier remains outside that
measured graph. The pinned registry contains no BFT or proxy profile. Its sole
multi-pool-host profile, `ci-test-dense10`, remains in scope: topology
validation retains all ten pool identities on its one host, and Dingo binds
their generated credentials through its multi-pool producer configuration. The
pinned reference service path still accepts one credential triplet and rejects
this dense shape before launch. Dingo reproduces the resolved genesis economics,
owns generator interruption at the profile's block target and verifies the
exact announced transaction cohort after drain. Its nine-observer
minimum-adoption filter is unsatisfiable for the pinned one-process topology.
Preparation rejects impossible adoption thresholds, and runtime analysis
retains the same fail-closed rule.
Explorer, remote-region and torus artifacts are validated without being claimed
as locally executable.
`profilesChainsync`, `profilesIdle`, `profilesCloud` and
`profilesScalingCloud`, including latency, voting and cgroup scenarios, remain
in scope. The two idle profiles run their pinned fixed measurement window with
the managed reference-node and tracer composition and no transaction generator.
The 32 deployment-only applicable cloud
profiles have represented pinned deployment inputs, but remote-region, torus
and explorer execution remain unsupported and resolution does not claim live
execution. The nine latency, voting and cgroup profiles have represented
workload contracts, but the live preparer rejects them before launch until it
owns the required managed workload processes. The four chainsync profiles bind
the registry's only ChainDB role through their dedicated lifecycle, along with
their exact mainnet ChainDB server and explorer chunk/snapshot coordinates and
slot shutdown target. Each semantic role also pins the same official Mithril
artifact hash, certificate and verified digest-list root, plus its exact closed
immutable-prefix upper chunk and digest-verified full terminal point. The
Workbench ledger snapshot slots remain reference-node restore coordinates; they
are not substituted for Dingo's full selected points. In particular, the Byron
explorer's chunk-zero prefix terminates at a non-origin full point even though
its Workbench ledger snapshot slot is zero. These identities can be produced by
`mithril.ResolveCertifiedImmutablePrefix`. The two `-notracer` profiles also
bind their complete generic declarations: P2P is enabled; workloads are present
and empty; the common genesis, topology, lifecycle shutdown slot and time,
all-false tracer settings, disabled reference-node execution and exact source
input dispositions are retained. Their declared duration remains the watchdog,
not the observed sync duration. The ordinary profile path still rejects
chainsync before live preparation because execution belongs to the dedicated
lifecycle.
An explicit `chainsync_prepared` plan admits the two `-notracer` profiles to a
narrow Dingo-only certified-prefix sync lifecycle. The explorer is the sole
measured-node binding; the ChainDB server is an ineligible support process. The
measured-node declaration names the actual core-store providers
(`blob=badger;metadata=sqlite`) and disabled tracing; it does not describe the
unexecuted reference-node store or tracing format. The
dedicated path rejects every unsupported sampler,
native-capture, reference-node and generic-workload declaration. It requires
attested Dingo configuration and exact loopback topology bytes, with no server
upstream and only the declared server as the explorer's configured source. It
registers and prepares both state directories, resolves the exact certified
prefixes, materializes the server prefix and explorer subview, replays and
attests both persisted full points, and closes the materialization before
launch. It starts the server first and requires process, NtN, NtC and
exact-point readiness. The explorer then exists behind a controller-owned
pre-configuration gate. Collector and process samplers establish baselines
before the typed measurement boundary; only after that boundary succeeds may
the explorer read configuration, open state, or use networking. While the
explorer syncs, the controller waits for every profile slot in the 4,230-slot
schedule with offset 1,000, creates and verifies each snapshot through the
existing loopback Bark lifecycle, and deletes older snapshots to retain exactly
two. A completed snapshot requires its durable manifest and a ledger point at
or beyond the scheduled slot; an accepted RPC is not completion. Every
scheduled verification and retention deletion must finish before the exact
target point is observed, so snapshot finalization cannot extend the measured
sync duration. Completion
records the actual NtN and NtC full points and independently verifies both
against the exact shutdown slot and hash, with a positive duration within the
declared watchdog. Artifact reduction also binds the prepared and ready prefix
identities to the resolved roles and rejects any generic lifecycle declaration
that the runner excludes. Samplers are joined before process shutdown, the
final collector clock follows its resource sampler, and the sealed journal
precedes artifact reduction. The inventory records the two `-notracer` input
contracts as represented. The tracer adapter owns the checksummed Workbench
service configuration and executable, proves the exact `tracer.socket`
listener, monitors it while its managed reference-node callback runs, stops it
after that callback joins, and seals stdout, stderr and the rotating per-node
log tree against the exact process identities. The callback validates each
already-prepared ChainDB against its exact role contract, derives the Workbench
`node-0` and `explorer` command lines, and binds the executable, semantic
configuration, exact topology and five genesis inputs. It starts the ChainDB
server before the explorer and requires live process identity, an open prepared
state tree, the owned loopback listener and the owned node socket for each role.
Independent node-to-client evidence must match the exact target slot and hash
before the explorer exits naturally. The selected-chain follower starts its
retry loop before explorer launch, stops reconnecting when either the exact
target or the owned process exit is observed, and accepts an exit race only
when the same session already recorded the exact point and all observer
callbacks have joined. The actual Unix session supplies kernel peer
credentials and resolves that peer's full process generation before following
ChainSync; exact evidence requires it to match the managed explorer. It retains
boot, network and time namespaces together with the controller identity,
monotonic occurrence, paired host clock and synchronized kernel clock
qualification. Owner shutdown then seals runtime gcstats,
new ledger snapshots and unchanged prepared snapshots before the tracer is
sealed. Its production caller rejects symlink-substituted artifact ancestors,
then acquires a cooperative lease for the two node ports and the tracer's EKG
and Prometheus endpoints before rendering port-bearing configuration and
topology, and retains it through both node teardowns. The child processes
perform the only network bind;
an unrelated host occupant therefore causes a safe startup failure rather than
false endpoint ownership, which is still checked against the exact process.
The caller copies the checksummed node, db-analyser, tracer, metrics-help and
five genesis sources into the common trial root, renders the pinned tracer,
role configuration and leased topology there, and composes the upstream tracer
-> explorer database preparation -> server database preparation -> server ->
explorer sequence. Receipt-backed reduction reopens and rehashes
tracer logs, stdout/stderr, gcstats and prepared/runtime ledger snapshots,
checks their exact tree and lifecycle identities, and retains source clocks and
namespaces from valid tracer records. The reference ChainSync evidence adapter
declares the tracer outside the eligible node population, records resource
baselines for the collector, tracer, server and explorer, and binds the exact
selected-chain target to a positive bounded measurement window. Reduction
requires the explorer's actual selected-chain session and final target boundary,
all four sampler lifecycles, the certified role prefixes and the exact
measurement completion before it retains the tracer separately. `Prepare`
precedes every launch; each process is tracked immediately after start; exact
role readiness precedes `Start`; and the explorer remains behind the composition
gate until then. Only the explorer receives the internal slot-synced shutdown
option. On its exact-target exit, a pidfd `WNOWAIT` boundary retains the terminal
generation so `End` can capture its terminal cumulative counters while the
collector, tracer and ChainDB server remain alive. `End` durably appends every
sampler final and records the measurement boundary before permitting `cmd.Wait`
to reap the explorer and record `reference.target.final`; the terminal sample
explicitly carries its last live RSS and thread gauges because Linux zeros them
after exit. `Finish` joins the
complete lifecycle before receipt publication. No future one-second sampler
tick is required after target exit. A tracer-backed profile requires its
explicit reference plan so the production runner can materialize and compose
those inputs before executing this lifecycle.
Profiles selecting
GHC runtime options, a GHC heap limit,
cardano-node LSMT UTxO storage or reference-node SSD placement do not apply to
Dingo. The tracing backend must be `trace-dispatcher`. A forwarding-enabled
profile cannot start until the live preparer owns a managed forwarding process.
In particular,
`utxoscale-solo-12M16G-nomadperfssd` is separately not applicable because its
pinned definition adds the GHC RTS and heap limits; it is not part of the
generic cloud-contract exclusion. `profilesTracerOnly` does not apply because
it has no measured node process. Every profile remains individually named in
the inventory; an unsupported shape is never treated as an equivalent local
profile.

The managed live preparer uses the resolved profile as its execution input. It
applies the exact slot duration, epoch length, active-slot coefficient and
security parameter to the generated Shelley specification; supplies the
resolved genesis-key, UTxO-key, stuffed UTxO, stake-delegator and DRep
populations together with the exact total and delegated supplies to the
reference genesis command; and uses the resolved future offset, generator
duration and initial cooldown. The generated Shelley state must reproduce the
total supply, nondelegated funds balance and equal per-pool delegated balance.
The generator cooldown controls generator start only; it is
not a transaction-submission startup setting. The preparer also binds the
resolved transaction count, offered rate, input/output counts, fee and padding
together with the pinned service's minimum UTxO and generator TTL. Duplicate
live-plan values must agree with the profile.
Both generated Dingo and reference node configurations use the bound
`EnableP2P` value and verify that field before their bytes become process
inputs.
Profiles that select one of the pinned loop-calibration shapes execute their
exact checksummed Workbench `json_highlevel` semantics and redeemer input. The
checked source retains Workbench's relative paths and ports; the preparer
renders a separate checksummed live config with the trial's absolute socket,
node configuration, signing key, redeemer and ordered producer endpoints. The
profile records the redeemer as `plutus-redeemer`. Script, rate, count,
input/output counts, fee, minimum UTxO, padding and cooldown remain unchanged.
Unsupported calibration shapes, endpoint submission, custom execution limits
and divergent source or derived artifacts fail closed.
The live value generator reproduces Workbench's complete producer destination
list. The pinned generator shares one rate throttle and transaction stream
across those destinations, so the resolved TPS and transaction count remain
cluster totals rather than being multiplied per producer. Its detailed events
identify a session thread but not that thread's endpoint, so multi-producer
outcomes retain the exact destination candidate set without inventing direct
per-node offers or pulls. Profiles with slot-triggered node shutdown execute
only when their selected-chain target and derived shutdown time agree. When the
shutdown time equals the full generator duration, the runner starts the one
generator process after verified node sockets but before the generated
`systemStart`. Before generator launch, the runner follows every managed
daemon's attested command and effective configuration chain through
`ShelleyGenesisFile`, rejects ambiguous or different selections, and materializes
the selected generated genesis's declared UTxO population. It requires both its
configured `systemStart` and every node's local-state-query result to equal the
prelaunch boundary. That generated-genesis
attestation is the initial baseline; the runner does not issue a live initial
ledger query after setup can change the measured state. Every configured mempool
and Go runtime sampler acknowledges startup before the boundary. The value script
emits one exact setup-complete record after its final splitting cooldown and
before `Benchmark`; both its source timestamp and controller receipt must precede
`systemStart`. The measurement boundary is recorded at that exact instant before
the runner waits for the first real block. Its single monotonic instant also
drives the generator deadline, window end and selected-chain watchdog. The
process is not restarted, and its normal offer, pull, summary and outcome
reconciliation remains required. Block-triggered profiles use the same
prelaunch boundary. After every eligible node reaches the selected-chain
target, the controller stops its generator process, verifies the complete
captured prefix, and reconciles outcomes for the exact announced transaction
cohort.

The reference CLI generates a new network from the embedded Shelley timing
specification. Generated genesis files remain immutable. Resolved IO profiles
create the declared pool population and assign consecutive, distinct pool
credentials to their singular producer hosts. Their measured connections come
from the checksummed upstream topology artifact. Non-profile live trials retain
the preparer's bidirectional peer graph. The mixed two-producer trial uses
separate pool credentials and the reference CLI's actual genesis stake layout;
it does not duplicate one pool's identity across daemons.
The common-point NtC comparison verifies the resulting pool stake distribution,
but that query surface does not expose a total stake-credential cardinality.
Consequently, the exact delegator count is certified from generated bootstrap
materialization and is not mislabeled as a measured live-tip count. Before
launch, the preparer also requires the generated genesis to contain exactly the
declared stuffed UTxOs plus one entry per stake delegator and the single faucet;
exactly the declared initial DReps; and, when DReps are present, one vote-only
delegation from every generated stake credential to a generated key DRep.
Missing, extra or cross-population credentials stop the trial.
The actual Haskell transaction generator imports the generated faucet UTxO,
prepares an independent input population and spends it into a separate
destination wallet using the upstream `Take`/`Cycle`/`NtoM` script operations,
submitting the declared cluster-total count and rate through NtN to the ordered
producer destinations. The primary target remains the node used for local
protocol queries and funding submission.
`experiment.json` retains the resolved
count, rate, input/output counts, fee, minimum UTxO value, padding, TTL,
cooldown, concrete funding input and value, required and generated funding
populations, funding/benchmark/destination wallets and generator-script digest.
The preparer and runner both decode the checksummed script and reject a mismatch.
The trial requires chain growth and the declared exact outcome partition at
every measured node,
then compares protocol parameters, stake distribution and the whole UTxO set at
an explicit common point. A requested epoch trial additionally requires every
node to advance the declared epoch count at pinned query points.

On Linux, run:

```sh
go test -tags devnet ./cmd/dingo -run '^$' -bench '^BenchmarkLiveDevnet$' -benchtime=1x -count=1 -timeout=60m
```

## Explicit network or deterministic corpus

The managed live preparer accepts an explicit `active_slots_coefficient` in
`(0,1]` to exercise leader and non-leader iterations. It changes only the
generated Shelley specification; the embedded configuration remains intact.
Omitting it preserves the original specification bytes. The actual generated
genesis and its hashes remain part of each trial's inputs.
Before launch, both generated configurations pass the node's existing genesis
validation, including the epoch length and randomness stability window.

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

One or more eligible nodes define the measured cluster. They may be a solo node
or a homogeneous Dingo or reference-node cluster. A reference daemon remains
required for ledger correctness checks. For an all-Dingo measured cluster,
declare that verifier ineligible: it remains available to correctness queries
and follows the measured producer, while measured nodes do not list it as a
peer. It is excluded from the measured header/body observers and their
propagation denominators.

`workload` explicitly selects `idle`, `reference` or `corpus`. Reference work
uses the real generator executable and records its actual announced IDs, pulls,
worker summaries and exit. Its primary `target` and `endpoint` identify the
measured node used for local protocol queries and funding submission. Non-IO
plans that omit `destinations` retain that endpoint as their sole Benchmark
destination. IO plans explicitly bind the complete producer list by target,
endpoint and profile identity in pinned Workbench order; the checksummed script
must contain the same ordered endpoint list. The runner requires the observed
thread and summary populations to match that destination count. Upstream
detailed events identify a session thread but not its remote endpoint, so a
multi-producer announcement retains the exact producer candidate set without
inventing per-node offers or pulls. Pulls require announcements on the same
submission session. Corpus work uses a
separately built `ouroboros-mock` executable and a checksummed manifest. The runner does not link that executable's
evaluator or corpus implementation into Dingo. Declare the actual terminal full
header as `required_point` on each eligible corpus node, including parent, slot
and block number; merely advertising or applying a prefix cannot pass. Its full
post-state is also compared with the reference, independently of the earlier
point used for finality. Peer duration is the explicit offer window and may end
before the measurement window. Early failure still invalidates the recording.

A reference generator may additionally declare `plutus_workload`. Its pinned
source revision and profile name must match the resolved `io_profile`, and its
source config, derived live config and redeemer must be exact checksummed
inputs. Before launch, the runner derives the required budget strategy and
block, transaction and per-input targets from the resolved profile and its
checksummed protocol parameters. The runtime then
requires the real generator's complete `TraceBenchPlutusBudgetSummary` and
validates its script, calibrated redeemer, fitting strategy,
block/transaction execution budgets, fitted per-input use, limiting factors,
projected block population, transaction size and fee against the resolved
profile and mandatory prelaunch budget.
Preparation also applies that checked contract to the generated network:
Shelley carries the exact protocol version, and Alonzo carries the exact block
and transaction execution ceilings plus the profile's complete relevant
Plutus cost model. The plan checksums both generated genesis files into every
node and generator process, then reopens them before launch and compares the
protocol version and deterministic cost-model identity with the independently
resolved profile.
The budget remainders must reconcile exactly. That source does not identify
collateral inputs or refill events, so it does not certify those populations;
they require separate signed-transaction evidence.

Every eligible node has an outcome contract. Ordinary workloads declare exact
`confirmed`, `confirmed_valid`, `rejected` and `outstanding` distinct transaction
counts. Block-target IO workloads declare the `actual-generator-offers` runtime
population and record the classified counts in `actual_partition`. All nodes
reconcile the global offered cohort. A relay's confirmation does not invent
direct offers or pulls. Confirmation requires canonical body membership, ledger
application and the declared descendant depth. Losing inclusions remain recorded,
and a collateral-only inclusion does not count as a valid confirmation.

An optional `body_archive` lists checksummed full CBOR blocks retained by the
corpus, with explicit path, SHA256, full header hash and block type. If a measured
node no longer serves a losing block, the collector records that failed request,
reads its declared archive artifact, and continues collecting the winning branch.
Archive reads retain their distinct provenance and timing; they cannot establish
that the measured node served a body. Missing bodies and archived replacements
for final canonical bodies invalidate the trial.

`experiment.ReadCompletedBodies` independently replays the sealed body artifacts.
It checks each eight-byte length prefix, contiguous CBOR extent, per-body and
stored digest, gzip completion and final population. The recorded block type
supplies era context to the decoder; protocol major numbers are not used to
guess an era. Full decoded header identity and ordered transaction IDs/validity
must match the journal. Original CBOR remains available to the visitor. An
archive body retains archive provenance, and the external collector's timings
do not become native node fetch or application timings.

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

`actions` schedule the existing Bark APIs during measurement. Fixed actions
declare `id`, `node`, `kind`, `at_ns`, `timeout_ns`,
`maximum_lateness_ns`, `bark_url` and `minimum_mempool`. A positive minimum
requires an actual NtC mempool snapshot with that many queued transactions
before the operation. Action scheduling, actual invocation, asynchronous
progress and completion are retained.

A resolved IO snapshot policy uses a periodic snapshot action instead of a
wall-clock offset. It declares the policy's `at_slot` and `every_slots`, leaves
`maximum_lateness_ns` zero, and is armed before its first slot. The target
node's connected selected chain must reach the scheduled slot before the Bark
request is sent. A target already reached before arming is an error; it is not
replayed late. The reference configuration receives the same interval and
offset. The action remains required when its first slot lies beyond the
measurement; ending before that slot performs no write. Dingo completion is
the completed operation plus verified durable
manifest; reference completion remains the distinct closed-file event. The
reducer pairs those different completion boundaries at every due profile slot
and rejects a trial when either side is missing or cannot be assigned to the
same slot. Dingo also deletes scheduled snapshots beyond the profile's
two-snapshot retention so both implementations exercise the resolved storage
policy.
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

Go runtime scrapes retain a separate runtime lifetime across a planned restart.
A successful action must bind the same attested kernel process to a new, fully
finalized native SDK source and a running daemon. Reads entirely before and
after the controller's restart interval belong to successive runtime lifetimes;
reads overlapping it keep their original values with unknown lifetime membership.
Go cumulative counters are checked within each qualified runtime lifetime.
An unplanned decrease remains an error. Procfs CPU and I/O counters stay bound
to the unchanged kernel process and are not reset at the runtime boundary.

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
`ReadCompletedStreams` additionally verifies every recorded stdout/stderr file,
its compressed and uncompressed digests, contiguous frame coverage and terminal
lengths. It replays the original JSON bytes alongside journal records without
retaining the entire run in memory. Reducer effects remain provisional until
the reader succeeds. The reference-node artifact reducer starts only after that
receipt check, binds final records to exact process generations, reopens every
declared output, rejects tree drift and reads tracer JSON in deterministic
directory, rotation and physical-line order. Native source finalizers and body
artifacts require their own checks before benchmark results can be accepted.

For a resolved IO profile, `resources.json` binds the declared filter artifact
and its digest to the recorded slot and block populations. The reader accepts
the pinned `CSlot`/`CBlock` tagged JSON schema, retains accepted and excluded
rows with each predicate decision, and keeps the eligible observer denominator
separate from the block-filter population. Missing clock geometry, an
unavailable chain-delta field, an unsupported predicate mapping or an empty
required population rejects the recording. A profile with no filters must
declare that input not applicable with a reason; no implicit empty filter set
is supplied.

Header followers and separate body fetchers are declared collector clients and
do not enter the eligible node denominator. Their traffic is real interference.
Reference nodes also have an independent NtC selected-chain follower. Before
measurement, every such follower must reach its initial `AwaitReply` barrier.
The journal retains full original block CBOR, full-hash rollbacks and all
connection attempts, including failed startup attempts. `resources.json` retains
the observed path, original-body digests and final canonical points. Follower
receipt bounds internal selection from above; the protocol may coalesce
transient selections, so missing internal history remains censored. Reconnects
and initial backlog are explicit rather than counted as new adoptions.
Selected process I/O, CPU, resident memory and current OS thread counts come from
the actual daemon PID. Samples use a fixed 1000 ms grid with a 10 percent bound;
late, failed or generation-mismatched samples remain recorded and invalidate the
trial. Each counter observation has a monotonic read bracket: every possible
interval between adjacent brackets must meet the cadence bound. A journal anchor
aligns sampler time with the controller. Measurement end precedes worker joins;
worker completion and process exit/capture times remain separate boundaries.
Controller allocations are never substituted for node memory.
Measurement boundary records retain both planned offsets in the journal's
monotonic clock and actual wakeup offsets. The planned start and end define a
half-open window; collector latency and late wakeups cannot extend it.
`benchci.ReadResourceRecording` checks source ownership, stream finalization,
native completeness and every sampler observation before returning resource
results. CPU and I/O rates retain the possible read-time interval, exact byte
deltas and the original memory/thread gauges. Intervals touching window
boundaries remain explicitly classified instead of being prorated. The
whole-window CPU totals use the nearest cumulative observations bracketing each
planned boundary. Lower and upper CPU-second bounds retain work uncertainty at
both edges; each retains the exact source counters used. Collector CPU remains
in its own population. A CPU-per-processed index additionally requires a
qualified processed population over the same window.
Local snapshot attempts retain their source lifetime and actual durable-write
outcome; choosing them by benchmark window requires separate clock qualification.
The reader also reconciles native admission groups, logical submissions, runtime
calls, pool attempts and validation attempts. Retry counts cannot inflate the
submitted population. An insertion must match its atomic pool mutation, and a
duplicate cannot claim that insertion again. Submitted minus admitted counts all
non-insertion dispositions; invalid, duplicate, capacity, transient,
infrastructure and cancelled results remain separate. Pool validation rejection
counts exclude service failures and duplicate handling. An empty submitted
population has no rejection ratio. Atomic pool sequences order occupancy samples
independently of exporter order, preserving common transaction-CBOR bytes
separately from retained capacity bytes. These are source-lifetime populations;
measurement-window selection and CPU alignment require the corresponding clock
qualification.

`forge_tardiness` retains every native attempt and reference loop entry,
including non-leaders, refusals and incomplete attempts. It uses the queried
slot calendar at the recorded acquired points, preserving every covering clock
record and refusing contradictory boundaries. Dingo's boundary is its native
attempt start; the reference boundary is `StartLeadershipCheck`, before context
acquisition. These are explicit correspondences rather than claims that the
internal loops have identical stages. Measured absolute UTC uncertainty bounds
the event once; calendar rounding supplies its separate nanosecond enclosure.
Negative offsets and ambiguous window boundaries remain visible. Missing native
slots, calendar horizons or UTC qualification produce retained unavailable rows,
never zero tardiness. These UTC-derived offsets are not native monotonic phase
durations.

`forge_tardiness_distributions` keeps the raw interval samples and the IO
standard CDF centiles for each distinct native boundary. The centiles are p0,
p1, p5, p10, p20, p30, p40, p50, p60, p70, p75, p80, p85, p87.5, p90, p92.5,
p95, p97, p98, p99, p99.5, p99.7, p99.8, p99.9, p99.95, p99.97, p99.98,
p99.99 and p100. Known
inside-window attempts remain mandatory even if their slot or value is missing.
Boundary and unqualified memberships remain optional, with an explicit minimum
and maximum population. Before/after samples retain their identities and counts.
For every possible optional-member count, the calculation bounds the rank using
the smallest possible lower endpoints and largest possible upper endpoints.
Binary rank selection avoids enumerating subsets. Unbounded values remain
infinite endpoints; a possibly empty window has no quantile. The result retains
signed values, full membership accounting and unavailable provenance. It fits no
latency distribution and does not substitute an uncensored-only percentile.

The recorded reader also reconciles the native forge graph. Attempt outcomes,
leader checks, numbered build passes, every signed candidate and actual
self-adoption remain distinct. Nested phases retain their own intervals and
attributes; overlapping intervals are not summed or reordered into reference
phases. Background precomputation remains outside the attempt population, with
its own requested slot, parent and outcome. Candidate timing names its actual
source boundaries; a custom builder without a signing instant cannot supply a
signing-completion duration. Repeated signing of an identical header retains
multiple candidates. A self-adoption naming only that hash retains all matching
candidate numbers instead of assigning an unproven signing instance.

Reference stdout is decoded separately by `benchci.DecodeReferenceObservation`.
All 25 observable namespaces retain their actual fields, optional-field absence,
attested process generation and source timestamp. Native formatter spellings
for a server rollback to origin and a forge genesis parent remain in the raw
payload, with field-specific point/hash decoders. An abbreviated transaction ID
is never treated as a full ID. Detailed transaction CBOR can establish the full
ID and standalone byte length, including Byron's canonical ID rule. A shortened
ID without CBOR stays unavailable for identity joins. Reference mempool capacity
bytes remain distinct from standalone transaction-CBOR bytes.
The normalized native reader also retains the SDK status. An absent status is
unknown, and `Unset` does not establish successful decoding or completion.

Local intervals use Go's monotonic clock. Cross-host and slot-relative results
require a synchronized kernel clock within the declared uncertainty. A run with
`require_utc: false` may establish correctness and local intervals while its raw
clock evidence prevents unsupported UTC latency claims. Native completeness
requires all SDK and transport finalizers, positive identity, complete sequence
populations and zero loss counters. A still-running attached source cannot
certify a shutdown-finalized native recording.
The native reader retains source-local span and event offsets independently of
diagnostic UTC. Clock origins must remain constant within a source lifetime.
Missing or explicitly wall-only offsets cannot establish monotonic intervals;
valid native offsets remain usable when a UTC adjustment reverses the serialized
wall timestamps. Events retain their own timing evidence, including receipt
events that precede their containing decode span.

Successful trials remove owned databases and snapshot payloads after recording
and verification. Failures retain raw evidence and state for diagnosis. Copy only
needed raw files when collecting failure evidence: sparse database files can
expand when copied. After diagnosis and process reaping, remove only the trial's
regenerable state. Execution and raw artifacts require no statistical reducer.

### External mempool and runtime samples

A node can declare `mempool_sampling` with positive `period_ns` and
`read_timeout_ns` no larger than the period. The collector verifies the daemon's
NtC endpoint ownership, acquires once, reads GetSizes and every NextTx through
end of snapshot, and releases before closing. Raw standalone transaction CBOR,
native size/capacity/count and controller acquisition/read brackets are retained.
An unknown acquired slot remains null because the current client API does not
expose it. The common byte total comes from the actual complete transaction
membership; it is independent of the native capacity accounting. Periodic
snapshots do not establish native mutation times.

A Dingo node can also declare `go_runtime_sampling` with a numeric `address`,
positive `period_ns`, `read_timeout_ns` within the period and `maximum_bytes`.
Enable the existing metrics endpoint at that address. The collector verifies
its daemon ownership and retains the original Prometheus exposition and read
bracket. It rejects redirects, non-200 replies and responses exceeding the
declared budget. It introduces no node runtime instrumentation. The live-devnet
plan accepts both sampling declarations and configures the existing Go metrics
endpoint when requested. A single sampler address can identify exactly one
Dingo process, so a homogeneous multi-Dingo plan must omit this declaration
until per-node sampler addresses are supported. Mempool sampling applies to
every measured node of either implementation, never an ineligible verifier.

The recorded analysis retains Go heap allocation/in-use/system gauges at scrape
time, cumulative allocations, GC count/duration and last-GC time under separate
names. Heap gauges are not GHC Live-after-major-GC measurements. Reference
resource records retain optional Live/Heap/Alloc and major/minor-GC counters.
Live reflects the most recent collection, major or minor. Major/minor deltas
retain that distinction. A major-count increase can coincide with a later minor
collection, so it does not establish that the latest Live gauge describes the
major collection. The first observation's prior refresh remains unknown.
Missing values stay null.

Managed reference nodes can declare `reference_eventlog` with a `path` inside
the trial's artifact directory. The existing live preparer enables stock GHC
9.6.7 moving-collector events with explicit `-T`, `-lg` and `-ol` RTS arguments
and an empty `GHCRTS`. After the process exits, the collector seals the complete
binary file and records its process identity, byte length and SHA-256. Replay
checks every event buffer and terminator, binds the native PID, and separates
initiating-capability collection statistics from parallel worker participation.
Major-GC live memory comes from that collection's own `HEAP_LIVE` event;
periodic Resources gauges cannot substitute for it. Native collection durations
remain independent of UTC qualification.

GHC wall anchors use separate wall/native clock reads. Their full conservative
read-skew bounds and same-boot collector clock coverage accompany any qualified
window membership. Contradictory anchors fail reduction. Unqualified and
boundary rows remain visible. Reference snapshot completion durations preserve
their original fractional seconds and enclosing nanosecond bounds. Their
boundary covers writing and closing the state, table and metadata files;
Dingo's durable local completion remains a separately named boundary. Actual
major-GC live observations are split into during, outside, boundary or
unqualified snapshot-write observations without extending those windows. The
separate IO report projection follows pinned `locli`: an accepted slot whose
sampled `rGcsMajor` delta is positive contributes that slot's sampled `rLive`,
and its snapshot window extends through five seconds after the final completion
attributed to an accepted slot. Only the already-qualified snapshot start and
completion bounds enter the half-open overlap test; touching endpoints do not
overlap. Missing clock qualification, counter fields or an ambiguous window
boundary make that projection unavailable. These sampled values do not replace
eventlog `HEAP_LIVE`, and Go heap and GC diagnostics do not supply the
GHC-specific IO report fields.

The IO slot projection also counts each winning leadership verdict retained by
the source forge reducer in its accepted slot. Reference `NodeIsLeader` events
and native attempts with a completed positive leader check have the same
per-slot count semantics; repeated attempts remain repeated verdicts and slots
without a win retain zero. Missing or mixed forge populations make
`cdfLeads` unavailable. Reference sequential fields replay the complete ordered
observation timeline before applying the accepted-slot projection. Each slot
retains the final start, block-context, ledger-state, ledger-view and leadership
decision timestamps, matching locli's overwrite-before-deltification behavior;
missing boundary pairs are omitted from that field's population. Leadership
duration uses the final ledger view when present and otherwise falls back to the
final start. Reversed UTC boundaries make the affected projection unavailable.
`cdfStarts` counts every leadership-loop entry assigned to each accepted slot,
including repeated entries and zero-count slots. Reference starts come from
`StartLeadershipCheck`; native starts come from forge attempts that acquired a
slot, while attempts that fail before slot acquisition cannot be assigned to a
slot. `cdfStarted` is reference-only: it subtracts the exact scheduled slot
boundary from the final `StartLeadershipCheck` timestamp, preserving a negative
lateness when the logged start precedes that boundary. Dingo's broader attempt
entry precedes slot acquisition and native forge gates, so it is not relabeled
as the reference lateness boundary.
The same replay carries `aLastBlockSlot` through unfiltered slots and resets the
block gap only when a `BlockContext` changes the block number. Dingo records
separately named native spans and precomputation but not those locli slot-state
boundaries, so Dingo-only and mixed-runtime reports keep all five reference
fields explicitly unavailable rather than relabeling native diagnostics.

Reference `CentiMut` and `CentiGC` Resources counters are cumulative
centisecond ticks. Their IO projection subtracts consecutive observations,
divides by the qualified positive elapsed interval, rounds the resulting core
percentage upward as locli does, and carries that tick share through accepted
gap slots. `mpResourceCDFs/CentiMut` and `mpResourceCDFs/CentiGC` use those
accepted-slot populations. The corresponding per-transaction fields use the
mean accepted-slot share, the full analysed slot duration, and the collected
transaction total from the identical filtered slots. Missing counter endpoints,
uncertain elapsed bounds, changed generations, mismatched slot populations, or
a zero collected denominator leave the affected projection unavailable. These
GHC counters have no Go-runtime substitute: a report containing a Dingo node
keeps all four GHC-specific fields explicitly unavailable rather than deriving
them from Go GC or heap diagnostics.

The Linux collector also brackets `CLOCK_REALTIME` reads with
`CLOCK_MONOTONIC` reads before daemon startup, at every collector sample and
after daemon exit. A common-host model requires all paired bounds to admit the
same offset, complete window coverage and matching process boot and time
namespace identities. Clock steps, failed reads or changed domains cannot
qualify these joins. This establishes a local clock relationship independently
of absolute UTC accuracy; it does not qualify cross-host latency. Older
recordings without these paired sources retain an explicit unavailable reason.
GHC host-clock rows retain the runtime anchor's separate wall/native read skew.

Admission windows count completed native pool attempts, including retries and
non-insertion outcomes. Reference V1 windows count actual submitted verdict
members at the corresponding `Processed` completion, including buffered bodies
from earlier wire batches. Every before/inside/after/boundary occurrence remains
in the result, and incomplete reference batches remain explicit. Logical
submissions, service calls, validation attempts and wire receipts remain separate
source-lifetime populations. The native non-insertion ratio and reference
not-accepted ratio retain their source meanings; capacity and cancellation are
not relabeled as validation rejection.

The whole-node CPU index uses cumulative-counter bounds around both edges of
that same declared window. It retains CPU seconds per processed transaction as
bounds when edge membership is uncertain, and includes other node work. It is
not a marginal validation cost. A zero or incomplete population cannot produce
a ratio; a possible zero denominator cannot produce a finite upper CPU index.

Epoch baseline and stable-candidate records also retain system-start and
era-history replies from one explicitly acquired NtC point, alongside its era
and epoch. Their CBOR encodings preserve the decoded reply values, including
large picosecond integers; they do not claim to reproduce original packet
framing. Slot calendars use each queried era's actual begin time and millisecond
slot length, retain empty bootstrap eras and finite forecast horizons, and
bound subnanosecond remainders instead of truncating them. Acquired point,
epoch/era, source generation and geometry contradictions fail reduction.
Calendar geometry does not establish host UTC accuracy or qualify slot-relative
latency. Older recordings without those replies retain an unavailable reason.

The live preparer accepts an explicit `reference_snapshots` policy with
`interval_slots`, `offset_slots`, `keep`, `rate_limit_seconds`,
`min_delay_seconds` and `max_delay_seconds`. These populate the reference
node's ordinary `LedgerDB.Snapshots` configuration. Its optional `actions`
use the existing fixed-trial lifecycle declarations. They require one numeric
loopback Bark endpoint for the owned Dingo node, and snapshot payloads live in
the trial's `run/snapshots` directory. The preparer configures the existing
Bark and database lifecycle settings; no node runtime API is added.

Resolved IO profiles may end a managed live measurement at an absolute
`shutdown_on_slot_synced` target. The controller uses persistent node-to-client
selected-chain observers for every eligible node and ends the window only after
all of them are connected and have reached the target. The declared generator
duration remains the benchmark offer duration. Profiles without a selected-chain
target retain their exact fixed measurement window. Selected-chain termination
uses the pinned Workbench watchdog tolerance of 40 seconds after the resolved
shutdown time; readiness, drain and ordinary fixed windows do not inherit that
tolerance. Equal-duration managed generator workloads use the generator prelaunch contract
above and fail closed when `systemStart` has elapsed, the future offset is not
positive, a managed daemon selects another genesis, generated genesis or live
node system-start evidence disagrees, a
configured sampler is not active, the setup marker is missing, duplicated or
late, or the process does not finish cleanly before actual selected-chain
termination. Block-triggered prelaunch additionally requires a positive future
offset, controller-owned generator interruption, a bounded positive captured
prefix, and an exact outcome row for every announced identity. Prelaunch also
rejects an epoch-query baseline because it cannot be captured before setup
without crossing `systemStart`. Targeted profiles also fail closed when the
target is already reached at readiness, their slot-derived shutdown time is
inconsistent, or they are combined with fixed-offset actions or an external
peer.

The catalog-pinned scenario and the checksummed resolved scenario must match
before the scenario determines which lifecycle fields apply.
`fixed-loaded` requires the generator artifact and binds its workload, Plutus
configuration, epochs, cooldown and duration. `chainsync` and `idle` require an
explicitly non-applicable generator input and zero declared generator state;
generator defaults present in the resolved document do not become workload or
measurement settings. `chainsync` retains exactly one positive selected-chain
shutdown target. `idle` has no selected-chain or wall-clock shutdown target.

Both fixed-trial benchmark entrypoints write `resources.json` only after durable
recording verification. When the plan declares an `io_analysis` reference
report alongside its resolved `io_profile`, they also write `io-analysis.json`.
The report must be an absolute, SHA-256-attested process input from the pinned
IO source revision. The additional artifact records that input's basename and
digest, the normalized reference report, the Dingo projection, every explicit
unavailable metric and the differential comparison. The `projected_report`
member exports every available projected CDF at its pinned locli JSON path in
the stock CDF object shape. Unavailable paths remain absent from that member
and retain their reason in the projection field ledger; the artifact does not
claim that a partial projection is a complete stock report.
The artifact discriminates stock ClusterPerf (`mpVersion`) and BlockProp
(`bpVersion`) reports and records that report kind. The BlockProp interface pins
the complete stock CDF manifest. It exports `cdfBlockSize` only when every
eligible node records the same complete final selected chain, after removing
the final point to match locli's one-block rewind. Each remaining point must
join to exactly one native forge estimate (`8 + header bytes + body bytes`) or
reference `AdoptedBlock.blockSize`, and the declared size and fullness filters
are reapplied to those whole-block estimates. Missing, duplicate, conflicting,
custom-builder-only or overflowing size evidence leaves the field explicitly
unavailable. The per-host forge population counts every valid signed candidate,
including the rewound tip and losing forks, while an eligible relay contributes
zero. Every eligible Dingo producer must retain complete native diffusion and
transport graphs, including the full request population. Duplicate forges of
one hash on one host and request-only or completed-fetch collisions remove that
hash from that host, as locli does, regardless of request order; a header notice
removes it only when source-local order proves the notice preceded the forge.
Incomparable source lifetimes or incomplete request identities fail closed.
Rewound canonical hashes split each host's valid population into accepted,
rejected and unchained blocks. The exporter derives
`cdfBlocksPerHost`, `cdfBlocksFilteredRatio` and `cdfBlocksChainedRatio` from
those exact populations, drops only zero-denominator ratios and preserves
locli's separate binary64 numerator and denominator conversions. It exports
`cdfSlotBattle` and `cdfHeightBattle` from every signed
candidate recorded by each eligible producer. For each rewound canonical block,
same-slot candidates are counted first; same-height candidates from other slots
are counted separately, matching locli's slot-first partition. Repeated hashes
with identical slot and height metadata are deduplicated, while conflicting
metadata, missing producer forge graphs or forging by an ineligible producer
leave both battle fields unavailable. Only slot predicates select the battle
population; block predicates do not. Eligible relays need no forge graph.
Recorded notice, request, fetch and propagation observations are censored
populations and remain unavailable rather than being exported as stock
BlockProp intervals.
The stock `mpDomainCDFSlots` object carries scalar cross-node CDFs for the
first accepted slot, last accepted slot and last-minus-first width of each
host's already-filtered slot domain. The raw and filtered intervals are
identical at this stage, so the exporter emits both pinned two-element arrays
from the ordered accepted slots. Empty, unordered or duplicate domains and
widths that exceed locli's `Int` range fail closed.

`resources.json` includes daemon resource intervals, native forge,
admission and local snapshot facts, reference observations, common mempool
snapshots and runtime diagnostics. Missing configured sampler finalizers, lost
samples, substituted generations and counter resets invalidate this component
result. Acquisition/read brackets crossing a measurement edge remain boundary
observations. This result describes one recording; complete-suite acceptance
separately checks the required observables, derived families and catalogue.

Suite acceptance describes the declared Go experiment suite. Its namespace
coverage counts eligible reference observations, and cannot replace a complete
native observation capture from a homogeneous eligible Dingo population. Every
eligible Dingo node in that credited trial must require native capture.
Derived-family coverage combines qualified native and reference measurements.
Results retain source stage identities, capture provenance, measurement
populations and uncertainty.
Generator trials also retain a compact replayed lifecycle. The suite reader
reconstructs the generator completion from its sealed stdout, binds the sorted
offer population by count and digest, and recomputes every eligible node's
`actual-generator-offers` partition from its outcome rows. Prelaunch results
retain the declared system start, measurement start, and setup occurrence and
collection boundaries. Realized cohorts and partitions remain trial evidence;
they do not change the declared comparison-profile identity.
Comparison with stock IO workbench reports additionally requires a matching
profile, analysis population and metric mapping.
The pinned analysis inventory records each profile's actual Workbench mode.
Standard analysis requires both ClusterPerf and BlockProp reports, performance
analysis requires ClusterPerf, and an explicitly disabled or out-of-scope
analysis retains its reason instead of inventing a report requirement.
Suite replay accepts `io-analysis.json` only when the sealed trial declares the
same pinned report as a process input and the relocated bytes, normalized
projection and complete comparison rebuild exactly. A verified incompatibility
remains evidence and fails suite acceptance; an undeclared artifact contributes
nothing, while a missing or altered declared artifact invalidates its source.
`benchci.DecodeIOAnalysisReport` consumes the pinned locli analysis JSON CDF
shape, including nested cross-host CDFs. It rejects duplicate keys, partial CDF
objects, invalid centile order and trailing values, and normalizes every JSON
number to an exact rational. `CompareIOAnalysisReports` compares complete JSON
pointer metric sets; a missing or extra Dingo projection is an incompatibility,
not an implicit zero or a reduced comparison population. This adapter does not
make `resources.json` a stock locli report: a Dingo projection must still map
each supported native population and unit into the corresponding locli field.

Per-node `first_receptions` retain the earliest peer notice and completed body
decode for each block. Locally forged blocks are explicitly excluded from peer
reception populations; missing or uncertain receptions remain visible in
`first_reception_distributions` with their bounds and denominator membership.
The per-node distributions identify their observer lifetime explicitly.
Top-level `cluster_first_receptions` then retain every eligible observer for
each block and select the fastest interval without dropping missing or
unbounded observers. Their distributions contain one fastest-observer sample
per block; the forging observer is recorded separately and excluded from that
peer denominator.
Per-node `resource_distributions` retain scalar units, observation windows,
snapshot context and censored or unavailable samples. Runtime-specific metrics
keep their own names and meanings. Genesis, zero-height and whole-chain density
fallbacks retain separate source-qualified distributions; their publications
remain unknown members of the selected-fragment density population. Top-level
`cluster_publication_distributions` retain the declared eligible node population
for each block, including nodes with missing or censored publication times;
collectors never enter that population.

Reference admission accounting additionally retains the exact configuration
bytes in `reference_tx_configuration`, bound by SHA-256 to the daemon's
`--config` input. The live preparer explicitly selects `TxSubmissionLogicV1`,
detailed unthrottled machine tracing for the complete `TxSubmission.TxInbound`
namespace, and zero initial transaction-request delay. The reducer counts
actual accepted/rejected verdict membership separately from received batches.
It preserves a negative native received-minus-accepted residual as diagnostic
data. It does not count that residual as a validation rejection or silently
apply V1 ordering to V2. Missing pairs remain incomplete, and a zero actual
submission population has no rejection ratio. These are source-lifetime facts;
qualified window joins and complete catalogue acceptance remain separate.
Recorded node resources may additionally carry an
`io_transaction_projection` for the accepted IO slot-filter population. Its
collected, accepted and projected-rejection totals follow the pinned locli
`MachPerf` equations and retain their exact denominator. Its sampled CPU per
collected transaction uses the mean of qualified per-slot `CentiCpu` shares
over the full analysed slot duration. Missing samples remain counted and do
not contribute zero; as in pinned `locli`, the qualified-sample mean is applied
to the complete analysed duration. Slots without a baseline-to-sample interval
or timing bound remain missing. The projection is unavailable when no qualified
CPU sample exists or the collected-transaction population is zero. These
IO-named projections do not replace actual admission
verdict populations or the cumulative whole-window CPU-per-processed result.
When source evidence cannot construct the projection,
`io_transaction_projection_unavailable` retains the reason instead of a
numeric substitute.
Per-node `io_slot_cadence` projects the pinned timeline onto that same accepted
slot population. Reference `Resources` CPU shares and `Mempool.AddedTx` or
`Mempool.RemoveTxs` transaction counts carry forward until their next source
event; a rejected transaction does not change the mempool count. Dingo density
is present only when one immutable `ledger.view.published` observation carries
a `selected_fragment` window whose full end point equals that publication's
tip. Reference `LedgerMetrics` lacks the fragment endpoints, while Dingo's
process counters and external atomic mempool acquisitions have different
cadences, so those fields remain explicitly unavailable instead of borrowing
the separately named native results. `io_slot_cadence_unavailable` records a
missing filter or clock population for the whole projection.
After managed daemons stop and their streams seal, the controller replays these
same V1 verdicts into per-node transaction outcomes. Verdict identities retain
the source generation, native thread, original frame offset and member ordinal.
A native refusal without a published reason remains `rejected`, rather than
claiming invalidity or capacity exhaustion. An accepted attempt or stable
canonical inclusion takes precedence over an earlier refusal. Received bodies
and processed residuals alone leave the transaction outstanding. Incomplete
batches or torn streams invalidate the replay; parsing runs outside measurement.

The controller uses the same procfs sampler under its own `benchmark-collector`
identity. `resources.json.collector` retains its CPU, RSS and I/O samples and
intervals separately from `nodes`; it never changes eligible cluster counts.
These costs cover the live controller and in-process collectors, not later
offline analysis or the incremental node cost of enabling observation. Every
resource sampler seals its sample count and stop boundary. The reader requires
a baseline before the measurement window and a closing sample after it, in
addition to checking each interval and preserving uncertain boundary intervals.

Reference block-fetch completion retains the native `delay` as a rounded
binary64 value. Its interval encloses the formatter conversion, rather than
assuming that the shortest printed decimal is the exact native duration.
The pinned receiver reads this time after typed-message decoding and before
header/body matching and block storage. The later completion log timestamp
therefore remains a separate boundary. Calendar reconstruction requires the
full block identity and an acquired descendant on independently verified
body ancestry. A clock queried on another fork cannot supply that geometry.
Shared-host membership uses the paired kernel clock model; this does not
certify absolute UTC or turn the collector's own fetch into a node receipt.
The benchmark reference configuration enables Debug only for the required
namespaces, including `ChainSync.ServerHeader.Update`. Its native rising trace
precedes protocol-driver handoff; its falling trace follows that handoff and
omits the `risingEdge` field. The reducer pairs both edges by process generation,
thread, both peer endpoints, full point and direction. Their common-host
enclosure bounds handoff rather than certifying a socket write or peer receipt.
An absent edge remains unavailable; Info-only captures cannot supply a complete
handoff interval. Block-fetch server dispatch traces likewise indicate the
start of sending, not completion.
Per-block reference results bind full hashes to their daemon generation and
retain every send and publication separately. A blocking rising forward update
is an announcement; catch-up sends retain a separate name. The result names
post-publication traces explicitly and preserves reverse or overlapping timing
intervals. An unqualified receive prevents a fabricated first decode boundary,
and repeated signing of the same hash leaves the forging instance ambiguous.
Detailed ChainDB publication records retain the entire newly selected suffix,
including each member's full hash, slot and block number. The reducer checks
those members and their ancestry against independently decoded original CBOR.
One post-publication trace bounds a native chunk from above; it cannot assign
each member an internal application timestamp. Empty or omitted native suffixes
and unavailable bodies remain explicit. The reference node limits empty-event
extension traces, so adjacent recorded tips cannot establish every intervening
selection or a rollback path. The independent NtC canonical path remains a
separate source, and native fork switches retain their own publication records.
The mandatory final ledger checkpoint captures these clock replies even when
a trial does not require an epoch transition.

Native signing records the genesis parent as an empty signing input, while
the decoded origin header exposes a fixed-size zero parent hash. The reducer
retains both raw encodings and records this correspondence only for block
number zero. Other parent mismatches fail reconciliation.

The Dingo reply omits eras with no stored epoch rows, whereas the reference
retains empty bootstrap eras. The native summary position is kept separately
from the acquired era ID. Every recorded Dingo clock requires an independent
reference acquisition at the same full point with equal epoch, era and
calendar geometry. The result retains the reference source and journal
sequence. The native reply stays intact; the reader does not fabricate
missing eras or select a reference query merely because its slot matches.

Native request attempts can fail admission before the protocol assigns a
request ID. These retain the source, connection/session and write-attempt
identity with request ID zero, their terminal cancellation or enqueue failure,
and their original timing evidence. They cannot claim enqueue or write activity
or join to a received body. They remain in the attempt population while
unobserved queue/write phases remain unavailable.

The reference request trace precedes the actual transport write. In a
controlled shared-host trial, the reader bounds that write between the
reference dispatch and the owned Dingo peer's typed request callback. It
requires a unique complete FIFO mapping of sender threads and peer protocol
incarnations, full endpoint tuples, and matching attested boot, time and
network namespaces. Retries and ambiguous reused tuples remain explicit.
Requested membership follows verified full-hash parent links; the reference
formatter's block-number span remains separate because Byron epoch-boundary
blocks can share their predecessor's number. Server send counts and serving
outcomes remain separate from requested membership and peer receipt.

Handler entry also has an independent causal interval: it follows the
serving-peer request callback and precedes the reference completion log.
Only a unique full-hash request membership can supply that interval. A
single-point range retains its exact named hash even when the external
collector has no body artifact. The result keeps this causal interval
separate from the calendar-derived native delay and intersects them when
both exist. Missing calendar or body data stays explicit; an independent
causal interval can still prove that a closing receipt lies after the
measurement window. Contradictory clock and protocol evidence fails reduction.

Cluster publication results retain every captured full body, signed candidate
and final canonical member independently. Canonical membership, exclusion and
missing canonical histories have separate populations. The declared eligible node list fixes
all propagation denominators; collectors are excluded. Dingo application batches
must match their immutable publication, while reference witnesses retain the
selected suffix and native generation. These post-publication timestamps provide
upper bounds on first adoption, rather than its atomic instant. The earliest
qualified witness supplies each member's upper bound; all reapplications remain
in the evidence. Missing witnesses remain unknown, never inferred nonadoptions
at the observation horizon. Native selection and external follower receipts do
not substitute for applied publications. Full-body ancestry must bind each
acquired slot calendar, and contradictory calendars invalidate the result.
Slot-start window membership is retained separately from witness membership,
including ambiguous edges, missing bodies, losing candidates and later rollbacks.
Calendar rounding and measured UTC error remain separate; negative offsets are
preserved. Each IO adoption fraction (p50, p80, p90, p92, p94, p96, p98 and
p100) retains the entire member population and unbounded lower or upper
endpoints.

Admission window results also bound the not-accepted/processed ratio when native
batch completions touch a window edge. Each complete boundary batch is optional
as a whole; accepted and nonaccepted verdicts cannot be selected independently.
Bounds retain exact integer numerator/denominator witnesses and selected batch
identities, using all attainable batch memberships. Possible empty windows and
incomplete sources have no finite ratio. Native non-insertion dispositions remain
separate from validation rejections; these ratio bounds do not relabel duplicate,
capacity, cancellation or infrastructure outcomes as failed validation.

Forge phase distributions group source-native spans, independent precomputation,
reference trace edges and native candidate intervals separately. Phase windows
select completion occurrences; an operation starting earlier retains its whole
native duration when its completion belongs to the window. Candidate intervals
select their endpoint observation and retain unknown signing times as unknown
values. Shared preparation appears once, with its own scope. Failed attempts,
losing signed candidates and native outcomes retain their source/parent IDs.
Open reference iterations contribute optional unbounded samples to every possible
next native edge, rather than disappearing from a completed-phase distribution.
Raw intervals and IO standard CDF centiles preserve uncertain membership and
missing clocks. These populations remain distinct from slot-start tardiness and
slot-start cluster-propagation populations.

Diffusion distributions retain separate native block-lifetime, body-receive,
request-attempt and compressed-frame populations, alongside the corresponding
reference trace and causal-bound populations. Each timing retains its source
sequence and full block hash when known. Window membership selects the actual
destination observation; sends before adoption and signed reverse ordering stay
visible. Unknown pairs remain unbounded samples and uncertain window members
remain optional in IO CDF centile bounds. For a population of size `N` and
locli binary64 fraction `p`, the selected zero-based index is
`min(floor(N*p), N-1)`, matching the IO analysis. Raw per-item timings remain
attached, including retries and failed transport phases. These relative timings
do not replace slot-start-to-first-notice or slot-start-to-first-fetch metrics.

During an explicitly managed restart or restore, a refused or absent owned
endpoint remains a recorded read attempt with its original error, sequence and
read bracket. The reader accepts that absence only inside the successfully
completed declared operation with complete native sources; restart also requires
the verified new SDK lifetime. Unavailable reads have their own exported list
and supply no fabricated heap, counter or empty-mempool value. Timeouts,
permission or ownership errors, malformed replies, partial snapshots and
unexpected endpoint absence still invalidate the trial. Read budgets and the
scheduled attempt population remain unchanged.

A complete recorded source suite is checked with
`BENCHCI_SUITE_FILE=/absolute/suite.json BENCHCI_SUITE_RESULT=/absolute/new-result.json go test -count=1 -timeout=60m ./internal/benchci -run '^TestSuiteFiles$'`.
The declaration contains `coverage` recording directories, `comparisons` with
named `configurations` and their independent recording `directories`, and
`controls` with `kind` and `directory` for rejected loss/overload sources. Each
compared configuration supplies `input_directories`, mapping its recording paths
to relocated original input roots; their original input checksums must match.
The check requires a trial whose complete eligible population is Dingo and has
native capture required for every eligible node, every reference observable,
derived family, scalar distribution and catalogue case, ten independent trials
per compared configuration, and measured collector overhead. It writes the
evidence result exclusively and fails on any missing coverage. Workload families
remain separate comparison populations; matching era context does not claim an
era transition.
