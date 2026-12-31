# Architecture

Dingo is a Cardano node implemented in Go. Its design separates network
transport, chain choice, ledger execution and persistence so that each has a
clear authority and can evolve without giving another subsystem control over
consensus state.

This document describes those responsibilities, their interactions and the
constraints behind them. Package and symbol reference lives with the code;
[the documentation index](docs/README.md) links implementation, configuration
and operational references.

## Design constraints

Dingo must compute the same ledger results and protocol verdicts as the
Cardano reference implementation for the network and era it joins. Sharing
results does not require copying the reference node's implementation strategy.
The node uses Go interfaces, explicit composition and storage suited to its
own execution model.

Several constraints shape the design:

- Network observations, selected chain state and applied ledger state are
  different stages. A peer's advertised tip is not proof of a valid block,
  and a stored block is not proof that its ledger effects have committed.
- Consensus reads authoritative ledger state. API indexes and off-chain
  metadata must not become validation dependencies.
- Blocks and state must remain recoverable after interruption. A persisted
  progress marker must not claim effects that cannot be reconstructed.
- Rollback is a normal operation. Derived state and event consumers must be
  able to undo a discarded branch before accepting its replacement.
- The application owns composition and resource lifetimes. Domain packages
  do not select their own providers or hide process-wide registration.

## Components and ownership

The node composition layer connects independently owned components. Solid
arrows below show synchronous dependencies or data access; dotted arrows show
notifications. They do not imply that every interaction uses the EventBus.

```mermaid
flowchart TB
    Node[Node composition]
    Network[Connections and Ouroboros]
    Choice[Chain sync and selection]
    Chain[Primary and candidate chains]
    Ledger[Ledger execution]
    Pool[Mempool]
    Forge[Block production]
    Stores[Block stores and LedgerDB]
    Indexer[Indexer writer]
    IndexDB[IndexerDB]
    API[Client APIs]

    Node --> Network
    Node --> Choice
    Node --> Ledger
    Node --> Pool
    Node --> Forge
    Node --> API
    Network --> Choice
    Network --> Chain
    Choice -. selection changes .-> Node
    Chain --> Ledger
    Ledger --> Stores
    Pool --> Ledger
    Forge --> Ledger
    Forge --> Pool
    Forge --> Chain
    Ledger -. committed progress .-> Indexer
    Indexer --> Stores
    Indexer --> IndexDB
    API --> IndexDB
    API --> Ledger
    API --> Pool
```

| Component | Authority |
| --- | --- |
| Node composition | Configuration adaptation, dependency wiring, provider selection and component lifetimes |
| Connection management | Sockets, connection ownership and transport lifecycle |
| Ouroboros handlers | Translation between mini-protocol messages and node interfaces |
| Chain sync and selection | Peer observations, candidate comparison and the choice of which peer to follow |
| Chain management | Primary/candidate block sequences, retained blocks and chain iterators |
| Ledger | Validation, applied state, epoch transitions, nonces, rollback repair and ledger queries |
| Mempool | Pending transaction admission, ordering, eviction and relay state |
| Block production | Leader scheduling, candidate construction, signing and diffusion |
| Storage | Durable block data, ledger-state transactions and independent API indexes |
| API servers | Protocol-compatible queries and transaction submission through injected services |

### Dependency boundaries

Composition belongs in the root package, `cmd/dingo` and `internal/node`.
Concrete adapters live at integration boundaries, where the application can
translate between the small interfaces domain packages expose.

The storage layer does not import ledger, mempool, networking, API or node
packages. Connection management does not know ledger rules or mini-protocol
semantics. Chain selection does not apply blocks. Ledger does not import the
IndexerDB or directly control peer governance and network connections.

Mempool validation is supplied through an interface rather than a concrete
ledger dependency. Forging receives validation, stake, clock and broadcast
interfaces. API servers expose local service interfaces; composition supplies
adapters for the ledger, indexer and mempool they need.

Ouroboros handlers depend on the ledger role they need for protocol handling,
not the built-in ledger state implementation. Node composition supplies that
role when it constructs the network protocols. The exported `LedgerState`
accessor retains its concrete return type for source compatibility; the import
boundary permits that type only inside the accessor.

`event` owns the communication primitive. Event semantics and payload types
belong to the component that owns the underlying behavior. A consumer does
not gain authority to mutate the producer's state merely by subscribing.

These dependency directions are enforced by the existing
[import-boundary checks](internal/architecture/tests_test.go). The checks
protect ownership rather than prescribe the inventory of packages.

### Shared implementation boundaries

Gouroboros supplies Cardano wire protocols, CBOR and era-specific ledger
types. Dingo owns node composition, stateful validation and execution around
those types. Plutigo supplies Plutus evaluation. Producer key handling uses
Bursa. A reusable protocol or serialization change belongs at its declaring
library boundary, while Dingo retains responsibility for how it uses it.

## Block ingestion and ledger execution

The network pipeline separates discovering a possible chain from committing
its effects. Header admission, block retrieval and ledger application can
advance at different rates, so each stage validates against the state it
actually has and passes an explicit result to the next stage.

```mermaid
sequenceDiagram
    participant Peer
    participant Net as Ouroboros
    participant Chain as Chain management
    participant Ledger
    participant Store as Durable stores
    participant Consumers as Indexer and event consumers

    Peer->>Net: Announce headers and serve requested blocks
    Net->>Net: Check protocol and header admission rules
    Net->>Chain: Admit candidate data
    Chain->>Ledger: Ordered blocks from the applied point
    Ledger->>Ledger: Validate and compute state transition
    Ledger->>Store: Commit block availability and state progress
    Store-->>Ledger: Commit result
    Ledger-->>Consumers: Publish committed effects/progress
```

Serving a downstream peer follows the chain but waits for the ledger, with one
exception for node-to-node peers: block diffusion pipelining. The header of the
block that directly extends the applied tip is announced, and its body served,
once its header and body hash have been verified and before ledger validation.
There is at most one such tentative header. If the block is then rejected,
removing it from the chain rolls peers back, and only a higher block, or a
different producer at that height, is announced early again. Local clients are
sent applied blocks only: node-to-client ChainSync and the UTxO RPC sync and
watch services hold a block until the ledger applies it, and never serve one
it rejected.

A test network that explicitly starts Shelley at epoch zero in Conway or later
seeds its initial Set/Go snapshots from genesis staking. The first reward rounds
read them, and the stake-snapshot query reports the stored genesis Mark for
those positions until normal snapshot rotation replaces them. This applies
independently of the runtime mode. Version-triggered networks and those that
start before Conway keep empty bootstrap Set/Go snapshots, so their first reward
rounds pay nothing.

Header validation uses the network's consensus provider and ledger view,
including the applicable nonce, stake distribution and protocol parameters.
A header beyond the available forecast horizon is deferred rather than
classified as an invalid peer header. A change to any of those inputs
invalidates a cached verdict, so retained candidates must be checked against
the current verification context before they are relied on again; a tip that
only moves, including by rollback, leaves the context and its verdicts intact.

A header on a competing fork takes its chain-dependent state, the epoch nonce
and operational certificate counters, from the fork's own headers, and its
ledger view from the selected chain as of the fork's intersection: the stake
snapshot, registered VRF keys, genesis delegates and block size limits that
the selected chain recorded after the intersection are not the fork's. That
view is exact only within the forecast horizon of the intersection, one
stability window past it, so a fork header beyond the horizon is deferred
until its intersection advances. Fork candidate validation checks again, at
the intersection, every non-Byron header whose admission verdict the switch
keeps, and checks a Byron suffix against the PBFT state at the intersection,
including the parameters its update state adopted and the Byron-to-Shelley
transition gate. Both run before the selected chain is rolled back. A peer's
rollback to an ancestor on the selected chain moves only the peer's cursor: the
selected chain and the applied ledger change when a fork candidate has
validated, never on the rollback alone, unless the rollback is deeper than fork resolution can follow
before the header mismatch limit resyncs the connection, counting the
mismatches the connection already holds.

The ledger has one serialized block-apply authority. Decode and prefetch work
may run ahead, but stateful execution observes block order and the effects of
preceding transactions. Parallel work must be discarded or restarted when a
rollback or external ingest changes the state generation it was based on.
Performance switches may change scheduling without weakening validation.

### Validation and epoch transitions

Transaction validation resolves inputs against the ledger's current view,
including earlier transactions in the same block. Phase-2 execution must
agree with the transaction's declared validity; accepting a declaration
without checking it would change the ledger result.

Epoch transitions are ledger state transitions. Protocol parameters,
certificates, rewards, stake snapshots and governance must be evaluated at
the correct era-specific boundary, in the reference rule order. An
unavailable reward basis or inconsistent boundary state stops application;
API history and a current-state approximation cannot replace it.

Epoch rollover checks its applied predecessor before committing and publishes
the resulting ledger snapshot under the same rollback lock. The boundary
reserves the write phase through publication so background reward
precompute and ratification cannot commit alongside it.

Stake snapshots retain the distinction between the distribution being
captured, the distribution used for leadership and the distribution used for
delayed rewards. Their epoch labels describe capture boundaries, so a reader
must use the ledger's epoch conversions rather than infer an offset from a
name. Era-specific rules and storage representations are documented with the
[ledger](ledger/doc.go) and in [database design](DATABASE.md).

Optional consensus features that change the ledger result are network-wide
choices. They cannot be inferred from a local cache or enabled only on one
peer without a compatibility mechanism. A bootstrap format that lacks
required state cannot safely initialize that feature.

### Ouroboros Genesis trust model

The Genesis selection mode supports synchronization from origin without
turning a single peer's longest-chain claim into a trust anchor. Candidate
fragments, their common intersection and observed density provide evidence
for selection while ordinary header and block validation still applies.

The Limit on Eagerness constrains progress beyond corroborated history;
density comparison and the Density Disconnector evaluate competing
candidates, while the Limit on Patience prevents a selected peer from holding
synchronization indefinitely without progress. Candidate evidence must retain
the required history window and identify the actual fork intersection.

Near the tip, selection uses the consensus provider's Praos comparison.
Genesis/Praos mode changes follow synchronization state; they are not a
permission to bypass validation. Details of candidate retention and
corroboration belong in [chain selection](chainselection/doc.go); operator
configuration belongs in [Genesis synchronization](GENESIS_SYNC.md).

## State authority and persistence

Storage is divided by responsibility, not by which component finds a backend
convenient. The ledger's live state is authoritative for validation. API
history is a derived view that may lag without changing consensus results.

| Store | Role |
| --- | --- |
| ImmutableDB | Stable ranking-block history in chunk files |
| VolatileDB | Recent ranking blocks and branches needed for rollback |
| LeiosDB | Endorser-block bodies and manifests, with volatile and immutable retention |
| LedgerDB | Current consensus state and the journal needed to restore earlier states |
| IndexerDB | Independently maintained history and indexes for API queries |

The application injects stores through domain contracts. The ledger's
LedgerDB roles cover UTxOs, accounts, pools, rewards, snapshots, governance,
epochs and chain state. API-specific query requirements do not widen that
contract into a general historical database API.

The ledger database opens without an SQL metadata store. Its live state is
held in the journaled Badger set. The API-mode IndexerDB has its own metadata
store and progress point. The indexer derives its ledger facts by replaying
canonical blocks through the same epoch engine the ledger uses; it reads only
the blocks and the tip from the ledger, and the ledger retains nothing on its
behalf.

### Commit and recovery guarantees

Block availability and applied-state progress have different durability
roles. Recoverable ordering permits block storage to be ahead of the applied
point, because the ledger can replay those blocks. It must not leave the
applied point ahead of the durable blocks needed to reconstruct its effects.

Coordinated commits make block writes durable before advancing their
committed progress. A retreat records the lower point before removing state
and retains recovery intent until the retreat is complete. A crash at an
intermediate step must leave enough information to replay or repeat the
operation rather than mistake partial work for completion.

Startup reconciles the selected chain, durable applied point and LedgerDB
journal before serving state or applying new blocks. A LedgerDB ahead of its
recorded point is brought back through the journal. A point no longer on the
selected chain is reconciled to an actual common ancestor, not merely a
numerically lower slot on another branch.

The journal is retained through the rollback window and cannot be pruned past
the immutable anchor needed for recovery. If it cannot reach the required
state, recovery uses a matching checkpoint or an authenticated ledger import
and replays retained blocks. Missing recovery material is an error; current
state cannot be relabeled as an older snapshot.

Commit ordering, recovery markers, encodings and backend-specific behavior
are specified in [DATABASE.md](DATABASE.md). They are not duplicated here.

### Indexer isolation and retention

The indexer follows committed ledger progress and commits its rows and its
own tip together. A notification wakes it; the durable ledger tip and block
history determine what to index. Startup and catch-up therefore do not depend
on receiving every historical wake notification. While a batch commits, the
indexer reads and prepares the next one (decoding, and the rows that depend
only on a block's content), so its write transaction mostly resolves ids and
stored state and executes statements. Only one
batch is prepared ahead, and it is discarded unless the batch it follows
commits.

Rollback brings the indexer's view back to the surviving lineage. Historical
API reads use the IndexerDB, while consensus reads continue to use the
LedgerDB. Query readiness and a pinned point must reflect the store that
actually serves the query; a lagging indexer cannot claim a newer ledger view.

Core mode keeps the data needed to validate, forge and serve the chain. API
mode additionally maintains the IndexerDB. Archive retention and history
expiry govern stored payload availability independently of ledger validity;
pruning payloads must preserve live outputs, rollback requirements and the
trust boundary from which the node can recover.

While the IndexerDB is far behind the ledger, as on a replay from genesis, its
writer drops the deferred secondary indexes the replay does not read and
rebuilds them once the lag is small. A durable marker spans the cycle so a
restart resumes it, and the API stays unready until the rebuild finishes. The
indexes the epoch engine and the row writer read during replay stay resident,
except the transaction and block hash indexes before Dijkstra: the writer
replaces those with an in-memory map of live outputs.

The IndexerDB keeps no copy of the payloads its blocks carry: datum, script,
metadata and similar columns hold offsets that readers resolve through the
block stores. Block retention therefore follows the indexer. No block expires
before the indexer has indexed it, a block stays while an active payload
(one a live output, a pending parameter update or current Midnight state
uses) names its bytes, and the ledger keeps the bodies a rollback abandoned
until the indexer has rolled back past them. An active output whose block has
expired still resolves through the ledger's live UTxO set; inactive history
reports that it has expired.

The operator selects the storage mode; consumers do not promote it. Every
storage consumer, whether a plugin provider or a built-in service, declares the
minimum ordered tier (`core` or `api`) and the named storage features it needs.
Node composition aggregates the enabled declarations and refuses startup before
opening storage when the selected mode does not include a consumer's tier,
naming each incompatible consumer. UTxO RPC, MCP and Bark run in core mode.
The built-in UTxO RPC plugin always declares `tx_history_backfill` and declares
`datum_index` only when its `datumIndex` option is enabled. Transaction history
is not opt-in because a core node would otherwise refuse `ReadTx` for
transactions older than its anchor, and client APIs work by default; the cost is
one background scan of retained history, not work per query. On a core node the
optional datum feature opens an IndexerDB profile whose writer populates datum
rows only, while transaction-history fill writes the
LedgerDB transaction index from retained canonical blocks. Both workers
persist an independent cursor and chain lineage, resume after a restart, and
report the earliest retained slot they cover. `ReadData` and `ReadTx` have
separate readiness gates and answer `Unavailable` until their own feature is
complete. Disabling the plugin disables its writers and read paths; disabling
only the datum option leaves datum reads on the live UTxO set, and rows left
by an earlier run are never served. API mode continues to answer
both methods from its full IndexerDB.

## Rollback and event consistency

A rollback changes a chain lineage, not just a height. The ledger identifies
the surviving point, serializes against in-flight application, restores state
and invalidates work derived from the discarded branch. A fresh iterator must
resume from the surviving applied point rather than continue a stale read.
The ledger publishes the restored tip and its evolving nonce together,
reconstructing a pruned target nonce from a checkpoint before publication.
Block application advances and publishes the ledger tip before it releases
that serialization, and the peer, reconciliation and iterator rollbacks hold it
while truncating, so none observes a committed block whose tip is unpublished.

A peer's rollback moves that peer's candidate, not by itself the selected
chain. When the peer's chain is no longer than the local one, a rollback to an
earlier block of the local chain is ignored, including past the security
parameter. The security parameter refuses the peer once its chain would
otherwise be selected.

The operation retains the blocks and journal data needed to undo the applied
branch even when chain selection has already replaced the primary sequence.
Reading the new primary chain at the old slots cannot reconstruct the old
branch's effects.

A competing suffix does not replace the primary chain on header evidence
alone. Its bodies are fetched into an isolated candidate and validated from
the common ancestor in a ledger transaction that is always rolled back, while
the primary chain and ledger tip stay unchanged. The switch proceeds only if
the primary tip and header verification context still match those used for
selection and validation; an incomplete, stale or invalid candidate is
discarded. Applying an already selected block changes that context only when
it moves the epoch, era or protocol parameters, as at an epoch boundary.
An authorized competing header that does not join the primary header queue
stays in its peer's history, so later headers on that chain can be verified
against it.

The switch itself is two commits: the rewind to the common ancestor, then the
ledger applying the fork's blocks. Local readers see the old tip or the new
one, never the ancestor between them, as with the reference node's atomic
chain switch. From before the rewind until the ledger publishes the fork's
tip, ledger read snapshots (state queries, live UTxO reads) wait, the tip shown
to readers, the protocol parameters reported with it and an empty mempool's
snapshot stay at the old tip, mempool
revalidation does not commit, and a chain follower's undo reports the tip
after the fork's blocks join the chain. A switch whose blocks are never
applied releases readers after a bounded wait, at the state the ledger
reached.

Rollback below an imported Mithril trust boundary is refused. The node does
not possess the earlier state needed to justify such a rewind. Recovery must
respect that boundary instead of truncating until a local inconsistency
appears to disappear.

### ledger.tx

Forward transaction events describe committed ledger effects; a failed
transaction commit publishes none. Undo events describe the branch the
ledger actually applied. Undo must reach an ordered consumer before later
forward effects from the replacement branch.

The transaction event lane orders events of that type, but multiple publishing
goroutines still require serialization before enqueueing. The ledger enqueues
without waiting for lane capacity, so block apply and rollback hold no lock for
a slow subscriber; the backlog is held in memory and is not bounded. Rollback
retains a durable intent across state truncation, then keeps the undo payload
until the lanes hand it to subscribers, so interruption does not silently lose
it. That payload is size-limited: when earlier undelivered records fill the
aggregate limit, a new rollback is not recorded and relies on live delivery,
so an interruption before that delivery loses its undo. Recovery may redeliver effects, so consumers
must account for the stream's recovery contract rather than assume exactly
once delivery.

The live UTxO set is updated as part of the ledger's commit path, rather than
being reconstructed by an ordinary event subscriber. Its recorded point must
identify the state the set actually contains. External consumers of UTxO
changes receive committed changes in their ordered lane.

## Block production and consensus providers

A consensus provider determines header eligibility, chain comparison and
production scheduling. The same selected provider is used by relay and
producer paths. The ledger supplies state; the producer owns signing
credentials and candidate construction.

Leader scheduling uses the correct epoch nonce and stake snapshot. The
forger builds from the applied ledger state and the mempool's transaction
order, validates the candidate and signs it before publishing it into chain
management and diffusion. A forged-but-unapplied block is a separate pipeline
stage; comparisons against the applied tip must not treat that difference
alone as evidence of a competing producer or stale state.

A selected rival at the leader slot can be contested before the ledger applies
it when its direct predecessor is the applied tip. The forger builds a sibling
on that shared parent, and the consensus provider decides which block wins
before the chain changes. Adopting the sibling is a one-block fork switch, with
the same guarantee to local readers and chain followers.

A node may manage several pool producers. Their credential ownership and
slot arbitration must prevent conflicting signing attempts and preserve
shared KES state. A remote KES agent moves signing authority behind an
explicit signing interface without moving block validation out of the node.

Post-quantum cryptography is an experimental per-network setting. A
`pqCrypto` object in the Shelley genesis (`enabled` and the hex
`vrfParamsSeed` of the public LaV setup) switches it on; without the object
the node behaves classically. `CardanoNodeConfig.PQConfig` is the one place
the setting is read, and it is threaded to header and block verification,
opcert checks, the leader schedule, transaction validation and the chainsync
server options. Pool identity under the setting is the hash of the cold key
object, not the header's 32-byte issuer stand-in, so call sites read it
through `internal/issuer`. Leader eligibility uses the 128-byte LaV output,
which takes hundreds of milliseconds to seconds to prove, so the schedule
proves an epoch's slots in parallel and keeps each leader slot's proof in
memory for the block header. A post-quantum producer signs from key files
only: the per-slot KES update evolves the key as each period ends, from a
successor prepared in the background, and each evolved key durably replaces the
key file before it signs, so a restart cannot resume from a spent period and no
earlier key stays on disk. Tachys runs under the
setting with Dijkstra active from genesis: the public schedule names the pool by
the hash of the cold key object and every other header check is unchanged. The
`tachys-vrffree` provider also drops the VRF certificate, which is the large
part of a post-quantum header: headers carry an empty VRF key, output and proof,
validation requires them empty, and the epoch nonce evolves from block slots
rather than VRF outputs. It has its own network and database identity, it is
not CIP-0177, and its nonce has no entropy beyond which slots have blocks.

`pqCrypto.opcertReuse` makes a header carry the cold key and signature of its
operational certificate only when it introduces the certificate on its chain.
A header that omits them is authorized by its own ancestry, the nearest block
of the same pool reached from the header's previous-block hash, so the check
holds no state a rollback must unwind and is rebuilt from stored blocks after a
restart. Every header verification path hands gOuroboros a lookup into that
ancestry, and the block forger asks the same lookup before omitting the
signature.

`pqCrypto.plutusBuiltins` opens the CIP-0206 prototype Plutus builtins,
`verifyMlDsaSignature` and `verifySlhDsaSignature`, to PlutusV3 and PlutusV4
scripts. It is a genesis field because nodes that disagree on script validity
split, and it has effect only while `pqCrypto.enabled` is true.

A pool's Mithril signer registers an STM key bound to the pool by its KES key
and signs for an aggregator that serves the reference Mithril aggregator API;
Dingo's own aggregator does not. It signs each epoch's Mithril stake
distribution and, when the protocol configuration of the previous epoch enables
them and the node's tip is in the aggregator's epoch, the Cardano stake
distribution (the mark snapshot that elects the next epoch's leaders), the
Cardano database (the digests of the completed local ImmutableDB chunks) and
the Cardano transactions (a Merkle root over per-range transaction roots, kept
in the block store; see DATABASE.md). A node without the data a root covers skips that
type, and reading a long chain for the first time is spread over rounds, so the
other signatures are not delayed. The signer does not sign
CardanoBlocksTransactions.
Every message commits to the next epoch's signer set, so the signer
does not take that set from the aggregator on trust: each signer's key must
carry its pool's operational certificate and KES signature and a valid proof
of possession, and each stake must equal the leader-election stake the node's
own ledger gives the pool; a key may appear under one pool only. The signer
re-reads its key files before each registration, so a KES or operational
certificate rotation takes effect without a restart. A Jubjub key, kept
beside the STM key file with a `.snark` suffix, is registered in every era,
bound to the pool, its stake and the recording epoch, so that it is in place
when the aggregator enters Lagrange; a pool whose stake for that epoch the
ledger cannot give registers nothing. The aggregator's reported
Mithril era selects what is signed: in Pythagoras the signer signs with the STM
key alone; in Lagrange it commits to the next signers' SNARK aggregate key in a
message hashed with the rigid scheme and attaches a Jubjub signature when its
SNARK lottery wins. In Lagrange, the signer verifies the other signers' SNARK
keys as it does their STM keys. The signer package
depends on the node, so the command layer supplies it as a node service;
services start after the block producer and stop before storage closes; a
service whose stop outlives a live restore's deadline stays on the node's
drain list until it has stopped.

Consensus provider identity is part of network and database compatibility.
An alternative algorithm must use a distinct identity and prevent incompatible
peers or persisted schedules from being accepted as ordinary Praos state.
Provider selection is not a way to reuse incompatible state silently.

### Leios

Leios separates ranking blocks from endorser blocks, votes and certificates.
Ranking-chain synchronization alone does not establish the availability or
validity of the transactions referenced by an endorser-block closure.

Linear Leios is part of every Dijkstra-era chain, and any network may fork into
Dijkstra while a node is running. Certificate verification, endorser-block
tracking and the Leios mini-protocols are therefore always composed; the chain
decides when they act. Leios requests to a peer wait until it has negotiated a
node-to-node version carrying the mini-protocols and the ledger or that peer's
headers have reached Dijkstra. Musashi, the leios run mode and a Dijkstra start
era skip that wait. Forging endorser blocks stays an explicit opt-in.

Dijkstra header encoding is selected before KES signing, independently of
that forging opt-in. Native Node 12 chains require a twelve-field header body
even without Leios content: the certificate flag is false and the announcement
is null. The exact historical DijkstraNet genesis identities retain Node 11's
ten-field Praos body through the canonical configuration policy; Musashi keeps
its twelve-field body. Relaying and storage preserve the original signed bytes.
Handshake compatibility is independent of header encoding. The exact historical
genesis policy selects the initial legacy proposal; other chains start with the
library defaults. A version-16 decoding refusal permits one retry with the
alternative four/five-field encoding. Both attempts retain the same network
magic, capabilities and version set. Inbound agreement follows the peer's
proposal encoding.

Announcements, body retrieval, validation, committee voting and certificate
formation are separate stages. Only an authenticated, validated certified
closure may contribute ledger effects. Pending work and rollback handling
must preserve the association between an endorser block and the ranking
chain that made it applicable. A voting manager keeps its local signing
history independently of rollback-pruned vote and certificate state, so
rollback cannot reopen an election for a competing local vote.

Local BLS signing reserves a credential's latest election in operational
state before creating a signature. The state belongs to the local signer,
not the selected chain: rollback, replay and chain restoration cannot lower
its floor. Network genesis and credential identities separate unrelated
signers and network respins. Persistence failure prevents local signing.
Live restore preserves this node's signing state in both replacement and
rollback directories rather than importing a snapshot's signing history.
Manager shutdown drains reservation I/O separately from committee or signing
work; a node shutdown deadline that expires during that drain aborts restore
without replacing or reopening storage.

Before voting, the ledger bounds the complete ordered closure against the whole
protocol capacity of the announcing ledger view, using the same capacity
validation as local forging.

Background voting validation follows a monotonic local round floor: a newer
admitted ranking header makes earlier rounds obsolete even if no vote was
emitted. Processing an admission publishes `leios.voting_round_changed`, so
networking retries closures whose validation arrived before local voting
processed that header. Publication is asynchronous, and the retry subscription
remains attached under backpressure until networking closes. Its context ends on supersession, rollback, shutdown or the voting
deadline. Certificate and ledger-application validation keep their independent
caller-owned lifecycles, including validation of expired cached closures.

Votes are BLS signatures by default. A network whose genesis sets
`pqCrypto.leiosVotes` to `fn-dsa-512` uses FN-DSA-512 votes instead, selected
once at startup and not per vote. FN-DSA signatures do not aggregate, so the
certificate keeps the signers bitfield and carries a vote list of every
signer's signature, which the manager decodes against the bitfield, tallies
for quorum and verifies against each voter's registered key. Seats are
persistent, so a vote needs no eligibility proof. A pool registers its
FN-DSA-512 vote key, with a proof of possession, only through genesis; the
transaction certificate rules still require BLS keys.

Leios storage and committee state have their own ownership, but transaction
execution still uses the ledger's ordered state transition path. Protocol
construction and voting rules belong with [the Leios implementation](ledger/leios/doc.go).

## Composition and resource lifecycle

A Dingo process runs one or more named node compositions. A flat configuration
runs one instance named `cardano`; a `chains:` mapping runs the named instances
in stable name order. Each instance owns its storage, chain listeners,
lifecycle, plugin host and EventBus. A failure or clean exit in one instance
stops the other instances in reverse startup order so the process has one
supervised lifetime. Mutable paths and overlapping listener addresses are
rejected before startup.

An EventBus is the event namespace for one chain instance. Identical event
type names on two instances do not share subscribers or delivery queues.
Prometheus collectors use both `chain` (the instance name) and `network`
labels; this keeps two instances on the same Cardano network distinct. One
instance owns the process metrics endpoint, profiling endpoint and OTLP export
for the shared process registry.

Each named chain composition owns one in-process `plugin.Host`. Providers
register explicitly on that instance. Factories retain typed configuration and
service contracts; registry type erasure stays at the host boundary. Domain
packages neither self-register during initialization nor share a global
registry.

A capability names a versioned contract. Configuration selects a provider for
that contract; the host rejects undeclared or incompatible selections.
Configuration precedence is CLI, environment, YAML, then defaults. Parsing
rules and provider configuration are defined by their owning types and the
[plugin development reference](database/plugin/PLUGIN_DEVELOPMENT.md).

Startup resolves consensus before opening storage, constructs the ledger and
mempool, then starts enabled client services against ready dependencies.
Failures unwind acquired resources. Normal shutdown stops consumers before
the dependencies they use, and the host tears down providers in reverse
start order.

A provider may also run as a separate executable that serves its capability
over gRPC on a private Unix socket. The host resolves it to the same typed
service a compiled-in provider returns, so consumers do not know where a
provider runs. The plugin process is untrusted until it proves it holds the
host's one-time launch token; the host never sends the token to an unproven
listener, and the contract versions must match exactly while the SDK is
pre-1.0. The host validates the plugin's configuration against its manifest
schema, narrows its permissions to what the operator allows within the
manifest, and sends it the result; the plugin's logs and metrics reach the
node's logger and registry. The granted permissions are passed to the plugin,
not enforced: the host does not sandbox the process. A plugin that exits or stops answering keepalives is a fatal
component failure: the node shuts down through its ordinary path, stopping
providers in reverse start order. The process is launched through one command
seam so a sandbox can wrap it. Protocol details are in the
[plugin development reference](database/plugin/PLUGIN_DEVELOPMENT.md#out-of-process-providers).

External plugins are distributed as signed OCI artifacts and managed by
`dingo plugin`, which is the only writer of the plugin directory and
`plugins.lock` (package `plugin/pluginstore`). An install accepts a release
only when a Sigstore bundle stored beside its index digest was signed by an
identity in the trust policy, which defaults to Blink Labs' release workflow.
`plugins.lock` is the node's authority for what may run: it pins each plugin
to the index digest, the hashes of the installed files and the granted
permissions, and a node resolves an external provider's command only from a
lock entry whose files on disk still match, refusing to start otherwise. The
granted permissions are passed to the plugin as its operator narrowing. A
`file://` provider bypasses all of this and works only under an explicit
development setting.

### Live database lifecycle

Snapshot, restore and truncate operations cross component lifetimes.
Composition quiesces writers and dependent services before replacing stores,
then recreates dependent components with the same effective configuration
and adapters. A live replacement must not retain handles into the retired
store or leave a worker acting on an earlier component generation.

Cancellation bounds waiting; it does not prove that an underlying storage
close has finished. If draining ownership cannot be confirmed, the node
requests a supervised restart rather than reopen the same data directory
under an outstanding owner. A successful reconstruction must establish the
same validation and provider configuration as initial startup.

Snapshots represent a consistent point across the stores they include.
Snapshot trust and payload integrity are checked before an imported snapshot
becomes serving state. Local snapshot completion and successful cloud
publication are distinct facts; retry and retention use durable completion
state rather than infer success from a directory's presence.

### Bootstrap and external ingest

Mithril bootstrap authenticates an imported ledger state and establishes a
trust boundary. Imported state must be complete for the supported era before
network execution continues. A partially imported set is marked and cannot
be served as a completed ledger state. Conway and later states import, and
so does a Babbage state holding no pending effect the import does not read
and whose genesis delegates are those of the Shelley genesis.
When the snapshot's ledger state cannot be imported because it is any other
pre-Conway state, a fresh
bootstrap rebuilds the ledger by replaying the snapshot's certified immutable
files, as an ImmutableDB load does. The replay reads those files through the
bootstrap's vetted directory handle, checked against their certified digests,
and its tip must match the certified slot and hash, or the bootstrap fails and
stays resumable. That ledger trusts no snapshot state, so no trust boundary is
recorded.

An imported ledger state carries each output re-encoded, not as its block
carries it. Every import, a snapshot restore, a sync bootstrap or catch-up
and a node's re-import, gives every imported output still live back its
bytes from its producing block before it completes, and so before the node
serves the state: from the stored blocks, and for the blocks history expiry
removed or a restore never stored, from the imported artifact's verified
immutable files, read once more and not stored. An import that cannot read
a producing block fails rather than serve its outputs re-encoded. A resumed
import imports again and restores the bytes again. Outputs no block produced
keep the re-encoding.

Certified stream catch-up and manual loading reuse the ledger's execution
engine. External ingest pauses normal application and checks the expected
applied point so two writers cannot commit competing continuations. Blocks
stored by an interrupted batch remain replayable from the durable point.
Network discovery and rollback have their own coordination; pausing one loop
is not proof that the rest of the node has stopped.

The plugin SDK is a separate module for plugin and chain-role contracts; it is
not an API client SDK. It cannot import the node module or its internal
packages, and Cardano-specific types are isolated under `sdk/cardano`.
Ouroboros and chain management read the ledger through the SDK ledger role,
and chain selection compares neutral SDK points and tips through the SDK
consensus role. The root composition layer adapts Cardano's
ledger and observed Praos select views without exposing those concrete
dependencies to the execution path in either package. A compatibility-only
alias preserves the original exported `ChainSelectorConfig.Consensus` provider
type; the import-boundary check exempts that one file and rejects the concrete
dependency everywhere else. The block forger takes each pool's leader check
and forged-block validation through the SDK consensus role, publishes through
the SDK network role and reads the ledger-applied tip through the SDK ledger
role; composition builds the consensus role over that pool's own leader
schedule, so leader election stays behind the role and neither package
depends on the other, on chain management or on the network stack. The forge
gates still read the applied tip and security parameter as one snapshot from
the forger's own safety interface, which the separate role calls cannot
provide. The forger's earlier leader, validator and broadcaster interfaces
remain for embedders and give way to the roles when both are set. Node composition also
adapts the selected built-in Cardano mempool provider to the optional SDK
mempool role; network transaction admission uses that role, while relay,
forging and query paths retain the domain-owned mempool service. Cardano's default, FIFO and DAG implementations
remain built in rather than externally supplied. Import-boundary checks cover
both modules, keep the built-in providers below the SDK role adapter and
prevent the execution packages from restoring the concrete dependency
direction.

## Concurrency and communication

Mutable ledger state has a serialized writer. Queries read a consistent view
at the requested point or return an explicit unavailable-state error.
Decoded objects shared through caches are immutable after publication;
workers must not initialize or mutate fields after exposing them to peers.

Synchronous reads use injected interfaces or callbacks. Cross-component
notifications use the EventBus. Synchronous publication, unordered async
publication and per-type ordered publication are different contracts; a
caller chooses the one its consumer needs. Ordering one event type does not
order separate types or concurrent publishers automatically.

Delivery applies backpressure instead of silently losing a live consumer's
work. Ordinary stalled subscribers can be detached under their delivery
policy; consumers that require lossless delivery select the corresponding
policy explicitly. A publisher must not hold a lock its subscriber needs,
because a full queue would turn that dependency into a deadlock.

Components own the goroutines and subscriptions they start. Shutdown cancels
work, releases blocked publishers and drains tracked workers before closing
the resources those workers use. Store replacement pins operations to the
store generation that created their transaction and waits for old users
before closing it. Request cancellation belongs to the serving instance so
closing an old connection cannot cancel a replacement's requests.

Closing an Ouroboros connection returns only after the callbacks running on it
have returned, so a close has the same lock hazard as a publication. Code that
is a callback of the connection, or holds a lock one takes, only begins the
shutdown. Other code waits for it under a bounded timeout. A callback that
blocks must end when the connection begins shutting down.

Event delivery details are specified in [event/doc.go](event/doc.go). Local
lock protocols, queue sizing, timers and worker scheduling are documented
beside their implementation.

## Lifecycle observations

API listeners start server spans for Blockfrost, Kupo, Mesh, MCP, UTxO RPC,
Ogmios and Bark HTTP requests and Midnight gRPC calls. HTTP span names use
registered route patterns rather than path values. Ogmios starts a child span
for each HTTP or WebSocket JSON-RPC message. Incoming trace context is
propagated to handler work through the request context.

Complete tracing observes native boundaries in networking, forging, chain
selection and ledger publication through the existing OpenTelemetry exporter.
It is disabled by default. Observations do not participate in consensus or
change which ledger views a forge attempt acquires. Native stages retain their
own names and order, including retries and unsuccessful attempts.

Receipt, decode, protocol send calls, request transport writes, validated fork
installation and applied-tip publication are separate facts. Native BlockFetch
receipt and library decode observations include failures before Dingo's callback.
An asynchronous EventBus delivery time cannot substitute for any of those
boundaries. Applied blocks share the timestamp and generation of their actual
publication chunk.

Live spans use a bounded nonblocking exporter and can be lost under pressure.
Retained transport records are replayed in bounded batches on shutdown, sharing
the live source and counters while keeping exporter backpressure off producers.
Export calls are serialized because an exporter need not support concurrency.
The exporter retains per-source monotonic offsets for native span and event
times before serialization, with explicit availability for wall-only inputs.
Full string identities are preserved; count-limit truncation is detected. Source
sequences, final counts and transport recorder loss counters make that loss
detectable; shutdown returns an error for an incomplete recording. Consumers
must reconcile the recording and successful shutdown before certifying a
measurement. The [benchmark reference](docs/benchmarks.md#complete-lifecycle-observations)
defines the observation identities and boundaries. This adds no stored schema
or database format.

## Benchmark orchestration

The opt-in Linux benchmark adapters live in `internal/test/devnet` and the
`cmd/dingo` test binary. They share readiness and chain-agreement helpers through
`testing.TB`, then control ordinary managed daemons or verify existing isolated
processes. Attachments never grant lifecycle control. Process ownership uses
kernel PID-generation handles; runtime resources belong to the daemon, not the
benchmark controller.

`internal/test/devnet/experiment` owns the durable evidence journal, raw stream
framing, native completeness checks, external workload adapters and transaction
ancestry accounting. After managed reference streams seal, the controller uses
the analysis reducer to bind full native verdict membership to per-node outcomes.
This replay occurs outside measurement and preserves an unspecified refusal
reason as such. Reference nodes additionally have an independent NtC
selected-chain follower that preserves original full-block CBOR, observed
rollback history and the final canonical path. Its initial caught-up barrier
precedes measurement. External receipt bounds selection from above without
claiming to expose internal transitions coalesced by the follower protocol.
Header observers and separate body-fetch clients retain
full history independently of the scenario helper's bounded memory. They are
collector roles rather than eligible cluster nodes. Declared disruptions first
quiesce active body requests, then keep queued work until the managed node is
ready again. Explicit corpus archives retain unavailable losing bodies without
claiming that the measured node served them; final canonical bodies still require
measured-node fetches. Filesystem result acceptance requires a synced completion
receipt bound to the journal digest, in addition to its logical footer.

Corpus replay, the reference generator, existing evaluation and Bark lifecycle
APIs exercise production operations without test hooks in node components.
Correctness queries acquire explicit full points on Dingo and the independent
reference. Fixed windows, fresh mutable state, cache declarations, asynchronous
completion and recording quality are prerequisites for interpreting the output.
The [controlled benchmark guide](internal/test/devnet/experiment/README.md)
describes execution and artifacts. This changes no database format or runtime
component boundary.

## External interfaces

Node-to-node protocols exchange chain data and participate in peer governance.
Node-to-client and application APIs expose ledger queries, indexed history and
transaction submission through their respective services. Query adapters
select authoritative current state or the independent history index according
to the request, rather than redirecting validation through an API database.

Bark exposes node management, database lifecycle and event services. Its
remote event stream is a separate delivery boundary; slow remote clients
must not hold the internal ledger's event consumers. A node can also follow
other nodes' event streams: Bark republishes their events on the local
EventBus under a distinct type that its own event stream does not serve, so
a followed event is never sent back out. MCP, Midnight and DMQ
have dedicated adapters and lifecycle ownership. Midnight indexes
primary-chain blocks after the durable ledger tip confirms their lineage.
It queues blocks awaiting commit and processes rollback on the chain-update
stream. Off-chain metadata enriches API results without becoming consensus
input. The Ogmios transport gives each WebSocket connection its own protocol
session and each HTTP POST a fresh session. A connection answers each
mini-protocol's requests in order and different mini-protocols' requests
independently, so a request that waits, such as an acquired mempool snapshot
awaiting a change, does not stall the connection's other protocols. A request
that names no method the session serves, or whose envelope is malformed, is
answered as it is read, ahead of every request read after it. The
reader never blocks on a busy protocol, so its queue is unbounded unless an
operator sets a per-protocol count or byte bound, which closes a connection
that exceeds it. A session
holds its own mempool snapshot, chain cursor and acquired ledger state. Over
HTTP, as in Ogmios, every method is served on a session that ends with the
response, so a cursor or acquired state a request opens is released with it.
The cursor serves a block only once the ledger has
applied it. An acquired ledger state is a database snapshot pinned at one chain
point; it is closed after the node-to-client view lifetime and reopened at the
same point by the next query, which is refused as expired if the point has been
rolled back or the ledger no longer holds its history, and the client then
releases and
acquires again. Disconnecting or stopping the listener cancels
in-flight requests and releases the session.

The Ogmios transport depends only on provider interfaces. The package
`api/ogmios/nodeadapter` implements them over the ledger state and mempool, and
`Node.startOgmiosAPI` is the only code in the root package that wires them in.

### API restrictions

Dingo implements upstream API contracts. Client-facing APIs support anonymous
requests over plaintext HTTP and retain their wildcard/all-interface binding
behavior. TLS remains optional. An operator may opt Bark's database service,
lifecycle service, or EventService `Publish`/`PublishBatch` into client
authorization by listing certificate fingerprints or client common names for
it. Such a service then requires mutual TLS with a client certificate the
configured client CA verified, whose fingerprint is listed or whose subject is
a listed common name alone with explicit client-auth extended key usage; the CA
by itself never authorizes a caller, and the Bark listener serves TLS. With
both lists empty, the default, every Bark service accepts anonymous callers. ArchiveService, EventService `Subscribe`,
`SubscribeWithAck`, `ListEventTypes` and `GetEventSchema`, health and
reflection stay anonymous even when another service is opted in. Bark's TLS
key pair and client CA bundle are reloaded when their files change on disk; a
change that fails to load keeps the previous files in use.

APIs are unrestricted by default: there is no default-on rate limit,
admission pool, client/stream/session cap, concurrency cap or work budget.
Any supported operator limit is an explicit opt-in, with zero or unset
meaning unlimited. The exception is the request body or message size limit
of the Blockfrost, Kupo, Mesh, Ogmios, UTxO RPC and Bark servers. Each
defaults to a value derived from protocol maxima (transaction, block and
header sizes and the encoding each API applies) with headroom over any
legitimate request, and an operator can raise it, lower it, or set 0 for
unlimited. Protocol correctness limits and node-to-node peer protections
are separate concerns.

### API security

Shared TLS configuration and per-provider overrides are resolved at the
composition boundary and passed to each server. The same effective policy
must survive live restore and truncate. Listener ownership follows the
server lifecycle, including sockets supplied by an embedding application.
Configuration-field precedence and certificate loading are specified in
[the configuration example](dingo.yaml.example) and
[API configuration](internal/apiconfig).

## Design references

- [Database design](DATABASE.md): storage contracts, persisted formats,
  commit ordering and recovery.
- [Go code reference](docs/code-reference.md): package and exported-symbol
  documentation for the checked-out revision.
- [Plugin development](database/plugin/PLUGIN_DEVELOPMENT.md): provider
  contracts and composition.
- [Genesis synchronization](GENESIS_SYNC.md): synchronization policy and
  operator configuration.
- [Koios parity](internal/koiosparity/README.md): epoch alignment and the
  fields compared with Koios.
- [Node parity](internal/nodeparity/README.md): running the live comparison
  tests against a reference node or Koios.
- [MCP design](docs/mcp/architecture.md): the MCP adapter's internal structure.
