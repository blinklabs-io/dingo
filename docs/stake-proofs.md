# Verifying an epoch stake distribution

A pool has 100 ada in a snapshot. Alice delegates to another pool. The old
pool total and the delegation certificate alone cannot tell a client whether
to move 1 ada or 100 ada. The client needs authenticated evidence of Alice's
balance. If a transaction spends an older output it also needs to know whose
stake that output carried.

The original `v1` proof covers one transition to the **mark** at the start
of epoch `E`. In Praos this becomes the **set** for leadership in `E+1`.
Amounts are lovelace. Every registered pool has an entry, including pools
with zero stake. Pool keys, VRFs, circulating supply and reward calculation
inputs are outside the distribution.

To calculate the next Conway mark including rewards, see
[the standalone verifier](#verify-one-conway-mark-with-a-compact-checkpoint).
For multiple epochs see [continuous compact verification](#continuous-compact-conway-verification).
The bootstrap below describes the original `v1` proof.

## What the verifier must already know

For the supported mainnet rules the client supplies two independent 32-byte
values. They must be authenticated outside the proof service.

1. A checkpoint digest for the previous ledger point. It binds the target
   epoch, start slot and header hash to the stake projection described below.
   A client that has validated the starting ledger can compute the digest
   locally and discard the projection.
2. The hash of the **first valid canonical header** in the target epoch.
   This can come from the client's own validated chain, including ancestry
   from a later authenticated point. A server can invent a suffix if the
   client accepts the server's choice of endpoint.

Cardano headers bind the block bodies and ancestry. They contain no root
of the ledger's stake projection. A previous block hash, a previous pool
distribution or a Merkle path from the responding node alone is insufficient.
If all the client knows is a digest of an arbitrary serialized ledger, it
must first authenticate the projection against that state. This implementation
does not prove that conversion or establish which chain is valid.

The starting projection for this single boundary contains the following
information, derived from one consistent ledger view.

* The registered pool IDs and baseline balances by pool. Keep delegations
  to absent pools separately in case the pool registers again.
* Each live stake-bearing output's transaction ID, index, credential and
  coin. A missing entry means zero stake. A credential includes its key or
  script tag. Conway drops pointer stake.
* Each credential's delegation and combined balance from those outputs,
  spendable rewards including unfolded credits, and the pending reward
  update determined by the earlier frozen reward basis. Include pending
  amounts even for credentials that may register again. Only a credential
  delegated at capture contributes to its pool.

The balances and pool totals are computed from the exported rows. Committing
to the derived totals lets the verifier avoid reading untouched credentials.
The minimum client state here is specific to a valid chain and a single mark.
A client starting before the reward update is known must authenticate its
calculation from the earlier snapshots, pool performance, pots and protocol
parameters or wait for a checkpoint that includes it. The output root cannot
serve as the next input checkpoint for a `v1` proof.

## How the proof works

A Merkle path answers a membership question once a root is trusted. A
signature over the root would introduce a signer assumption. A succinct
execution proof could reduce verification work but would require an audited
implementation of the relevant era rules and Cardano encodings in a proving
system. This version uses authenticated partial replay. It uses the existing
Go decoders and BLAKE2b-256 and has no signer or Mithril dependency.

`Bootstrap.Checkpoint` commits to the mainnet profile
`dingo/mainnet/stake/v1`, ledger point, sorted pool totals and registration
flags, and a binary Patricia tree of output and credential records. Generation
replays the interval to discover the paths needed by the verifier. It outputs
the shared paths once. A lookup must reach a matching leaf, a different leaf
proving absence or an empty tree. A hidden subtree cannot stand in for
absence. The proof carries the pool totals and only the opened part of the
tree.

The prover reads the blocks again to emit the headers and raw transaction
body sequences. It replaces the witness and auxiliary data sequences with
their hashes. The verifier hashes the concatenated component hashes in
Cardano order, including the invalid transaction indices for Conway, and
compares each result to the header. Parent hashes bind the exact sequence,
including empty blocks. The first header crossing the boundary proves where
to stop. Its transactions are excluded.

For each touched credential the verifier removes its old contribution once.
It processes spends, outputs, withdrawals, delegation and pool changes.
A failed script consumes collateral and can produce collateral return.
At the boundary it adds each final delegated balance to its final pool.
The supported profiles take the snapshot before pool reaping and governance
enactment. See the ledger rules for [SNAP](https://raw.githubusercontent.com/IntersectMBO/cardano-ledger/master/eras/shelley/impl/src/Cardano/Ledger/Shelley/Rules/Snap.hs),
[Shelley MIR](https://raw.githubusercontent.com/IntersectMBO/cardano-ledger/master/eras/shelley/impl/src/Cardano/Ledger/Shelley/Rules/Mir.hs)
and [Conway NEWEPOCH](https://raw.githubusercontent.com/IntersectMBO/cardano-ledger/master/eras/conway/impl/src/Cardano/Ledger/Conway/Rules/NewEpoch.hs).

The verifier checks the resulting root against the proof and returns the
whole derived distribution. It assumes the anchored blocks already satisfy
consensus and transaction validity. It does no chain selection, KES, VRF,
signature or script validation.

The mainnet transition profiles cover a checkpoint in a Conway epoch
starting with epoch 507 and a next boundary still under Conway rules
(header major versions 9 through 11), plus the first Shelley epoch from
the Byron tip or a checkpoint before slot 4563840. The latter interval
starts before any mainnet MIR or live pointer and has no prior reward
update. Replay resolves pointer registrations and reserve MIRs there.
Do not use this for other eras, a change of stake rules, alternative reward
rules or a sequence of recursive proofs. Header versions alone cannot
establish the active ledger rules. The client must know the applicable era.

## Retain and query marks

Both switches are off by default and work independently.

```yaml
retainStakeDistributions: true
stakeProofAddress: "127.0.0.1:8099"
```

The CLI equivalents are `--retain-stake-distributions` and
`--stake-proof-address`. The environment variables are
`DINGO_RETAIN_STAKE_DISTRIBUTIONS` and `DINGO_STAKE_PROOF_ADDRESS`.
Retention keeps surviving and future pool rows across age-based pruning.
Rollback and replacement still apply. It does not backfill missing history,
extend block retention or archive the starting projection. See
[storage behavior](../DATABASE.md).

The anonymous HTTP service reads completed mark rows and their summary
in one query view. It checks the calculation version, count and total.
It caches one immutable tree for the last requested epoch and pinned database
version. A write or store replacement forces a miss. Views with staged
changes bypass the cache. The endpoints work on any network with
these snapshots. Pool IDs are 56 hex digits. Amounts are decimal strings.

```sh
base=http://127.0.0.1:8099/v1/marks/209
pool=00000036d515e12e18cd3c88c74f09a67984c2c279a5296aa96efe89
curl -fsS "$base" > distribution.json
curl -fsS "$base/pools/$pool" > opening.json
stakeproof distribution "$root" distribution.json
stakeproof member "$root" "$pool" opening.json
```

Use the root from successful transition verification or another
independently authenticated commitment. The opening binds the requested
pool. A 404 means history or a pool was unavailable and proves no absence.
Malformed IDs return 400. Unavailable ledger reads return 503.

The mark format sorts unique pool IDs by unsigned byte order. Integers
are big endian. Let `H` denote BLAKE2b-256. Each leaf is
`H(0x00 || pool[28] || stake_u64)`. Each node is
`H(0x01 || left || right)`. Split at the largest power of two strictly
smaller than the leaf count. The empty tree is `H(0x02)`. The final root
is `H("dingo/mark/v1" || networkMagic_u32 || epoch_u64 || boundarySlot_u64 || count_u64 || total_u64 || tree)`.
An opening carries its index and siblings in root-to-leaf order.

## Produce and verify offline

An embedding application can call `Node.StakeProofBootstrap(ctx)` on an
already trusted running mainnet Conway node and JSON-encode the result.
The call pins a view, computes the pending reward update and scans the live
accounts and UTxOs. Database snapshots, restore and shutdown wait for live
proof reads to release the store. Keep the file if later regeneration
matters. Once the boundary is stable, call
`Node.WriteStakeProofBlocks(ctx, start, end, w)`
with the exported header hash and boundary header hash. A block archive can
also supply `stakeproof.WriteBlock` frames, each a four-byte big-endian length
followed by the original block CBOR without the era wrapper. Include the
first block after the checkpoint through the first block of the next epoch.

The Go entry points are `stakeproof.Generate` and
`stakeproof.VerifyTransition`. The latter only needs a proof reader and
the two authenticated hashes. The CLI uses the same package without a
running node or database. Transition files are generated offline. The HTTP
service only serves distributions and membership proofs.

The following example uses fixed historical mainnet points as test vectors.
Verify the provenance of both anchors independently for any real use.
Run from the repository root. Set `DINGO_STAKE_PEER` to a mainnet relay
that serves historical node-to-node BlockFetch ranges. The fixture test
downloads roughly 273 MB and checks both files against pinned SHA-256
digests. An existing verified corpus can be reused without a peer.

```sh
export DINGO_STAKE_DATA="$(mktemp -d)"
export DINGO_STAKE_PEER=backbone.mainnet.cardanofoundation.org:3001
go test ./ledger/stakeproof -run '^TestFetchMainnet$' -count=1 -timeout=25m
unset DINGO_STAKE_PEER
d="$DINGO_STAKE_DATA"
go build -o "$d/stakeproof" ./ledger/stakeproof/cmd/stakeproof
export PATH="$d:$PATH"
cat > "$d/state.json" <<'JSON'
{"target":209,"slot":4492799,"header":"f8084c61b6a238acec985b59310b6ecec49c0ab8352249afd7268da5cff2a457"}
JSON
checkpoint=a5c5f9096d50d51cde4589c271eafbf0ba19a7511e8da3e72c511a7c6c0c5f2f
end=cf8c63a909d91776e27f7d05457e823a9dba606a7ab499ac435e7904ee70d7c8
test "$(stakeproof checkpoint "$d/state.json")" = "$checkpoint"
stakeproof prove "$d/state.json" "$d/208.bin" "$end" "$d/209.proof" > "$d/mark.json"
stakeproof verify "$checkpoint" "$end" "$d/209.proof" > "$d/verified.json"
cmp "$d/mark.json" "$d/verified.json"
root=50600486dc6df75791abfa091d64ad9360ffa2412ea242cc231c1636c51b3270
stakeproof distribution "$root" "$d/verified.json" > /dev/null
wc -c "$d/209.proof" "$d/verified.json"
```

The CLI refuses to overwrite an existing proof. Prefix the two proof commands
with `/usr/bin/time -l` on macOS or `/usr/bin/time -v` on Linux for peak RSS.

### Reduce prover costs

If 1,000 clients ask for the same transition, produce one file and serve
copies. Give each checkpoint and canonical endpoint its own path. Wait for
a stable boundary before advertising it. Withdraw the path if its chain
becomes orphaned. A client must still authenticate both anchors.

The following commands continue the example above. They use the existing Go
binary and write files outside the node database. The output directory must
support hard links. The CLI writes private temporary files and links the
finished proof into place last. An interrupted two-file publication can
leave a header file without a proof. Use a fresh path in that case.

```sh
stakeproof prove --zstd --reuse "$checkpoint" "$d/state.json" "$d/208.bin" "$end" "$d/209.zst" > "$d/mark-zstd.json"
stakeproof verify "$checkpoint" "$end" "$d/209.zst" > "$d/checked.json"
cmp "$d/verified.json" "$d/checked.json"
pool=00000036d515e12e18cd3c88c74f09a67984c2c279a5296aa96efe89
stakeproof opening "$root" "$pool" "$d/checked.json" > "$d/pool.json"
stakeproof member "$root" "$pool" "$d/pool.json"
```

On a miss `--reuse` checks the projection digest before proving. On a hit it
verifies the existing proof against both arguments and skips the state and
block files. A corrupt or mismatched file fails the command. Reuse preserves
the existing encoding. It still pays for verification, so a static file
server should serve the finished artifact directly. Neither retention nor
the HTTP service needs to be enabled for an offline publisher. A verified
mark suffices to regenerate membership proofs. A transition needs the saved
proof or its complete inputs.

Clients that already hold the exact original headers can skip downloading
a second copy. Keep both files available for other clients.

```sh
stakeproof prove --zstd --headers "$d/209.headers" "$d/state.json" "$d/208.bin" "$end" "$d/209.body" > "$d/split-mark.json"
stakeproof verify --headers "$d/209.headers" "$checkpoint" "$end" "$d/209.body" > "$d/split-check.json"
cmp "$d/verified.json" "$d/split-check.json"
```

The separate stream contains one `WriteBlock` frame per original header
including the boundary. The proof uses `dingo/mainnet/stake/h1` in place of
the transport prefix and leaves each header field empty. The checkpoint
digest remains in the `v1` domain. Verification consumes both streams to EOF.
Missing or extra headers fail verification. The verifier still checks every
parent link, slot, body hash and endpoint. A list of header hashes alone
is insufficient.

`--zstd` uses the existing Go Zstandard encoder with one worker per stream
and a 4 MiB window. The verifier detects compression separately for each
stream and accepts windows up to 8 MiB. This bounds the decoder window.
It does not bound total replay work. Normal single-file proofs decompress
to the original v1 bytes.

### Reuse a prepared checkpoint

For a prover embedded in a node, call `Node.PrepareStakeProver(ctx, nil)`.
The call adds rows directly to the index builder. It releases the ledger
view before sorting and hashing. Use `p.Point().Header` as the start for
`Node.WriteStakeProofBlocks`. Use `p.Checkpoint()` for the digest that
clients must authenticate independently. `p.WriteProof` accepts
`stakeproof.Encoding{Zstd: true}` and an optional `Headers` writer.
Use `stakeproof.VerifyWithHeaders` for the two-stream variant.

For an existing export call `Bootstrap.Prepare()`. The index stores sorted
pages of up to 64 records and the hashes of the upper branches. It expands
only the paths used by each proof. Concurrent generations use private paths.
Pass the previous prover to the next node export or call `p.Refresh(next)`
on a fresh bootstrap to reuse hashes of byte-identical pages. Refresh still
reads and sorts the new projection and recomputes balances and pool totals.
It requires both indexes in memory during construction. No proof index is
written on the consensus path or saved in recovery checkpoints. Restarting
a prover requires rebuilding its index if a finished artifact is unavailable.

### Measurements after optimization

I used the same M5 and mainnet files as the baseline below. Sizes are bytes.
The headers column is the extra download for clients without a header cache.

| Input | Raw | Zstandard | Separate body | Separate headers |
| --- | ---: | ---: | ---: | ---: |
| Shelley 208 to mark 209 | 42,100,680 | 21,652,010 | 11,889,351 | 9,447,262 |
| Same mark from slot 4562600 | 34,631,532 | 18,033,129 | 9,866,059 | 7,904,355 |
| Conway 555 block evidence only | 142,007,682 | 42,811,960 | 31,949,755 | 7,137,889 |

The full Shelley proof matched the previous CLI output byte for byte after
decompression. Both header modes returned the same distribution. Generating
from the prepared later checkpoint took 0.95 s raw, 1.23 s compressed or
1.38 s with two compressed streams. These are medians of three runs of two
operations. Packaging compressed Conway block evidence took 1.91 s or
1.96 s with separate headers over three single runs. It excludes stake
openings and transaction replay. A complete Conway cost remains unknown.

For an isolated synthetic test I used 5 million outputs, 1.25 million
credentials and 3,000 pools. The following values are medians of three
fresh processes. Peak RSS includes all resident input data. The first row
uses the pre-change implementation at `fdf02e8` and the same generated rows.

| Operation | Time | Peak RSS |
| --- | ---: | ---: |
| Previous in-memory build | 9.37 s | 2.30 GB |
| Compact in-memory build | 7.56 s | 1.15 GB |
| Refresh after changing one in 1,000 output values | 4.82 s | 1.77 GB |
| Stream rows with output count hint | 10.19 s | 0.75 GB |

The streaming timer includes synthetic row generation. The other timers
start with the rows prepared. None measures the running node, ledger scan,
reward calculation or subsequent replay. A 3,000-pool synthetic ledger
query took 7.19 ms on a cache miss versus 14.1 microseconds on a hit.
Allocations fell from 3.44 MB to 7.53 KB per request. Both include the pinned
read and JSON encoding. They exclude HTTP. This is one repeatedly requested
epoch with no interleaved writes.

```sh
go test ./ledger -run '^$' -bench '^BenchmarkMarkOpening$' -benchmem -count=3
go test ./ledger/stakeproof -run '^$' -bench '^BenchmarkMainnetProver$' -benchtime=2x -count=3
go test ./ledger/stakeproof -run '^$' -bench '^BenchmarkMainnetConwayBlocks/(zstd|detached)$' -benchtime=1x -count=3
go test -c -o "$d/prover.test" ./ledger/stakeproof
export DINGO_STAKE_OUTPUTS=5000000
for op in build refresh stream
do
  for run in 1 2 3
  do
    /usr/bin/time -l "$d/prover.test" -test.run '^$' -test.bench "^BenchmarkProverProjection/$op$" -test.benchtime=1x -test.benchmem
  done
done
```

Use `/usr/bin/time -v` on Linux. The standalone CLI streams its JSON input.
Its allocator behavior can differ from the streaming fixture because JSON
has no row count hint.

## Verify one Conway mark with a compact checkpoint

A pool member can withdraw rewards and deregister after the checkpoint.
The client needs the old spendable balance to process the withdrawal.
It also needs the frozen reward inputs to calculate what to credit at
the boundary. It checks registration again before counting those credits.

This experimental path computes one mark on a CPU. A client keeps a
seekable checkpoint file and needs no Dingo database. Anyone with the
retained blocks can publish the same link for all clients starting at
that point. Publishing a link requires no checkpoint scan, reward
calculation, signing key or proof index.

### Establish the checkpoint

Use an offline **copy** of a previously authenticated Conway database.
Opening it uses Dingo's normal startup path including any needed migration
or recovery. The export stops at the applied ledger tip. Use a new output
path. The command writes the receipt to standard output on success.

```sh
go build -o stakeproof ./ledger/stakeproof/cmd/stakeproof
dingo database export-stake --network mainnet --data-dir "$copy" \
    checkpoint.zst > receipt.json
```

A running node can call `Node.WriteCompactStakeCheckpoint` instead. It
holds a pinned read view while scanning all accounts and live outputs.
It reads frozen members one pool at a time when the rows are retained.
Reconstructing a pruned snapshot can require all the member rows in
memory. Missing or incomplete reward inputs can prevent export.

Keep the receipt from the trusted export. Its `digest` is BLAKE2b-256 of
the exact compressed file. Recompressing the file changes the digest.
A client that already knows this digest can download the file from any
mirror. Taking the digest and the file from the same untrusted provider
would let that provider invent the starting balances. A Cardano header
alone does not authenticate this projection.

For the next mark in epoch `E` the authenticated file binds the network,
epoch schedule, reward stability window, tip slot and hash, registered
pools, and registered key and script credentials with their spendable
balances and pool delegations. Each live output supplies its transaction
ID, index, coin and stake credential or a flag for no stake. Even an
output with no stake can be spent as collateral. The reward calculation
uses the frozen `E-3` stake snapshot with pool terms, owners, reward
accounts and member stakes, performance counts, ADA pots and the
applicable reward parameters. The file contains no list of promised
reward credits. This is a sufficient projection for the supported rules.
It omits the state needed to advance beyond the mark.

### Package and verify

The publisher needs only the public point fields of the receipt and the
blocks after that point through the first block of epoch `E`. Use
`Node.WriteCompactStakeLink` or start with a `Node.WriteStakeProofBlocks`
export. The client must independently authenticate `end`, the hash of the
first **valid canonical** header in `E`. Both hashes are 64 hex digits.

```sh
./stakeproof compact-link receipt.json blocks.bin "$end" next.zst
digest=$(jq -r .digest trusted-receipt.json)
./stakeproof compact-verify "$digest" checkpoint.zst "$end" next.zst > mark.json
```

Here `trusted-receipt.json` is the client's copy of the original receipt.
The Go API is `stakeproof.VerifyCompact`. It authenticates the checkpoint
before decoding it and checks the digest again during use. It verifies
header ancestry and body commitments including the invalid transaction
indices. The link carries witness and auxiliary data hashes. The client
relies on the authenticated chain for transaction validity and chain
selection. No operator signature or Mithril certificate is involved.

The verifier tracks spends and new outputs while applying transactions.
It scans old outputs once against the final delegations and rejects
unresolved inputs. Memory depends on registered accounts, changes since
the checkpoint and the largest reward pool. After calculating rewards it
returns the complete mark and its Merkle root. The crossing block is
authenticated but its transactions occur after the mark.

Use standard Conway rules only. The implementation accepts Conway
header versions 9 through 11 and reward inputs from protocol versions
8 through 11. On mainnet the checkpoint epoch must be at least 507.
The compact files are separate from `v1` proofs and full-state links.
The single-mark command stops here. To resume from the crossing block
use a [continuation checkpoint](#continuous-compact-conway-verification)
from the start.

### Check the result

On the accelerated all-Dingo DevNet I stopped a separate relay to take
a private copy at slot 281. I exported the checkpoint and let the relay
resume. After the boundary I compared the standalone result to
`LedgerState.MarkDistribution` on a later copy. I repeated this from
slot 401. The entries including a zero-stake pool, totals and roots all
matched. These were separate checks with fresh starting states.

| Target epoch | Blocks | Checkpoint bytes | Link bytes | Total lovelace |
| --- | ---: | ---: | ---: | ---: |
| 3 | 27 | 1,386 | 8,799 | 2,100,119,073,393 |
| 4 | 32 | 1,385 | 10,071 | 2,100,184,082,656 |

The [captured files](../ledger/stakeproof/testdata) run offline. The
second test below exports a new checkpoint from a controlled ledger.
It compares the verifier with normal epoch rollover after a withdrawal
and deregistration.

```sh
go test ./ledger/stakeproof -run '^TestCompactDevNetMarks$' -count=1
go test ./ledger -run '^TestCompactStakeCheckpointMatchesRollover$' -count=1
```

To check the CLI directly, run this from the repository root after
building `stakeproof`. These hashes belong only to the saved DevNet run.

```sh
d=ledger/stakeproof/testdata/devnet-3
digest=46b982f4bc6571276339695c2adda162a25e143341460c0f387f15e63df57ab8
end=199daa8a784e9af13a6053de9627a2bb7a9b952682cf41e9df20716ff20ebe98
./stakeproof compact-verify "$digest" "$d/checkpoint.zst" "$end" "$d/link.zst"
```

The [cost study](conway-stake-study.md) separates mainnet block work
from a synthetic checkpoint with a million accounts. A matching mainnet
ledger at the starting point is still needed for a full comparison.

## Follow consecutive boundaries

A mark tells us the amount delegated to each pool. It cannot tell us
which outputs will be spent or which rewards are due at the next
boundary. Verifying one `v1` proof cannot authenticate the next starting
projection. The continuous verifier starts with state it has authenticated
once. It never accepts a replacement state
from a proof provider.

Each operator can publish a separate file called a link. A link covers
the blocks **after** the start point through the **entire first block**
of the next epoch. That block triggers the mark before its transactions
take effect. Those transactions must be applied exactly once before
continuing. The next link starts after that block.

The client authenticates the final boundary header hash for the whole
batch independently of the providers. It can use ancestry from a later
validated header. Parent hashes then authenticate every intermediate
header. The verifier checks the body commitments, slots, starting point,
epoch order and end of every file. It rejects gaps, overlap and a final
hash mismatch. It never needs a fresh trusted ledger digest between
links. A new batch still requires a canonical end. An old checkpoint
alone cannot establish chain selection or freshness.

### Continuous compact Conway verification

Start with an offline copy of an authenticated ledger. Export the
checkpoint once with `Node.WriteStakeContinuation` or the command below.
Keep the receipt locally. A client that already knows the correct digest
can download the file from anywhere. A digest supplied by the file server
alone cannot authenticate the bootstrap.

```sh
dingo database export-stake --continuous --network mainnet --data-dir "$copy" \
    start.zst > trusted.json
```

For a checkpoint in epoch `E` the client needs the applied tip, network,
genesis and protocol rules, live outputs including collateral, stake and
reward balances, delegations, pools, deposits and pending retirements.
It needs the reward inputs for future rounds including the marks from
`E-2` through `E`, issuer counts, fees and pots. It also needs the current
governance state including votes, pending enactments and return accounts.
The checkpoint includes block metadata for nonces and the reward timing
rules. A late first block can cause Dingo to repeat the previous round.
The export preserves the earlier reward basis for this case. This is a
sufficient set of inputs. The format also carries some internal Dingo
history and requires compatible [storage layouts](../DATABASE.md).
A single-mark checkpoint omits state needed for the next boundary.

Operators serve the same `compact-link` files as above. Start each new
link immediately after the preceding crossing block. On the client use
`mainnet` for the bundled configuration or supply a trusted Cardano
configuration file. Authenticate the last valid canonical crossing
header of each batch independently. The verifier checks the chain of
body and header hashes before replay. It relies on that chain for script
and signature validity. It cannot determine the canonical chain itself.

```sh
digest=$(jq -r .digest trusted.json)
./stakeproof compact-follow mainnet "$digest" start.zst "$end" next.zst \
    first.link second.link > result.json
jq '.distributions[] | {epoch, total, root}' result.json
jq '.next' result.json > next.json
./stakeproof compact-follow mainnet "$(jq -r .digest next.json)" next.zst \
    "$later_end" later.zst third.link > later.json
```

The Go entry point is
`continuous.Verify(ctx, cfg, checkpoint, digest, end, next, links...)`
in `ledger/stakeproof/continuous`. It returns the ordered distributions
and a receipt for the new file written to `next`. Each mark includes rewards
and precedes pool retirement refunds, governance payouts and the crossing
block's transactions. The returned state includes all of those effects.
Keep the file and its local receipt together. The receipt's point is
sufficient for a publisher to construct the next link. The digest
identifies the exact file bytes. Only the distribution root is a Merkle
commitment.

The client needs temporary disk for a checked copy of the input, staged
links and a private replay database. It writes a new checkpoint once per
batch. The CLI refuses to overwrite an existing file. Discard partial Go
output on error. Keep the previous state until success and retain an
earlier checkpoint if a rollback is possible. Stop at an era change.

To reproduce the two saved DevNet transitions from the repository root
use the following command with a fresh output path. The supplied hashes
are specific to this captured chain.

```sh
go build -o stakeproof ./ledger/stakeproof/cmd/stakeproof
d=ledger/stakeproof/testdata
digest=ade01acfd37a759479ce1465846b6d56f3aec00eb82f7f59f628460ac201b656
end=b17a63e088164eafc75961feb4cd702215f6445e1ed42e185930b146500637af
./stakeproof compact-follow "$d/continuous/config.json" "$digest" \
    "$d/continuous/start.zst" "$end" next.zst \
    "$d/devnet-3/link.zst" "$d/continuous/to-4.zst"
```

### Publish a full-state link

Use `Node.WriteStakeLink(ctx, start, end, writer)` to stream a compressed
link directly from retained canonical blocks. Discard partial output on
error. A node need not retain historical marks or build a stake index.
An archive with the same blocks can produce an interchangeable link.
For an existing `Node.WriteStakeProofBlocks` export run the following.

```sh
stakeproof link point.json blocks.bin "$end" next.link
```

The point JSON contains `target` (the epoch of the next mark), `slot` and
`header` (the hash of the last applied block). The uncompressed format is
the literal prefix `dingo/mainnet/stake/link/v1`, the target and slot as
big-endian 64-bit integers, the 32-byte header hash and one length-prefixed
frame per block. The mainnet target determines the supported profile.
The CLI publishes only a complete file and refuses to overwrite it.
Publish the file once alongside its start and end points through a static
file server. The live mark API does no on-demand replay.

### Mainnet Conway

Use a private offline copy of a **previously authenticated Dingo database**.
The chain and ledger tips must both equal the point in `point.json`.
The [Conway epoch rule](https://github.com/IntersectMBO/cardano-ledger/blob/master/eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Epoch.hs)
captures the mark before pool retirement refunds. Those refunds can affect
a later mark. The copy needs the normal replay inputs including UTxOs,
account and pool state, pending retirements, reward snapshots, block
counts, fees, reserves, protocol parameters, governance and consensus
state. This is a sufficient
bootstrap. It is larger than the minimum for a single mark. Authenticating
only the tip hash of a database supplied by a stranger is unsafe.

For example, start after the first block of epoch 555. Accept a link
to 556 from one operator and another to 557 from a different operator.
Independently authenticate the last hash before using this example.

```sh
cat > point.json <<'JSON'
{"target":556,"slot":154396838,"header":"ecac82aefcbb0cd76277e92b976f11a04abfab66ccd4cca24194dc141cba5725"}
JSON
end=589c21d8cf21dfc7119a46d51b1d279ad59fabdd12162011301e49ae09e4dfb7
dingo database follow-stake --network mainnet --data-dir "$copy" \
    point.json "$end" 556.link 557.link > marks.json
```

The command verifies **all** links into a private temporary file before
opening the database. It then uses the normal offline Dingo replay and
snapshot hooks for each boundary. The output is an ordered JSON array
of distributions. The copy advances in place. For the next batch use
that same copy and a point with the new tip hash, its slot and the next
target epoch. No intermediate mark or checkpoint from a server enters
the ledger. A local replay or storage failure can leave a committed prefix.
Keep the original until success. Resume from a known good copy on failure
or if the authenticated chain changes.

Conway links retain full block CBOR so Dingo has the same inputs it would
have during ordinary replay. They support consecutive Conway boundaries
from epoch 507, under the existing mainnet profile. Stop at an era change.
The client needs space for its ledger, its growing chain and the
uncompressed batch. This is a full-state reference verifier. A wallet
with just the `v1` checkpoint digest cannot do this today.

I authenticated 42,874 mainnet blocks from the first block of epoch 555
(excluded) to the first block of 557 (included). After staging both links
together I compared each block with the original bytes. The temporary file
was 456,836,268 bytes. The two compressed links totaled 144,598,682 bytes.

| Mainnet block range | Compressed bytes | Package | Authenticate and stage |
| --- | ---: | ---: | ---: |
| 555 to 556 | 68,420,007 | 2.63 s | 1.51 s |
| 556 to 557 | 76,178,675 | 2.69 s | 1.67 s |

These are medians of three single operations on the same M5. Both ranges
ran in the same benchmark invocation. Neither timing includes ledger
replay. I had no authenticated mainnet database at this point.
I tested the replay adapter separately across two real Preview boundaries
with the bundled Alonzo fixtures. The public command accepts mainnet
Conway only. A complete mainnet replay comparison remains outstanding.

The [compact Conway study](conway-stake-study.md) measures block evidence,
client storage and reward calculation. It also reports the cost of advancing
a small DevNet checkpoint through two consecutive compact links.

### Standalone historical verifier

Mainnet Shelley marks 209 through 211 have no pool performance reward
credits. Starting at the authenticated Byron tip gives an empty staking
state. The standalone Go verifier can follow this interval with the compact
transaction body evidence used by `v1`. It retains live stake outputs,
accounts, pointer registrations, pool refund accounts and retirements in
memory. It applies instantaneous rewards to registered accounts and
processes refunds and delegation removal after each mark. It refuses
mark 212 because the next reward calculation needs further ledger state.

In Go, `NewShelleyChain(byronTip).Follow(ctx, end, links...)` returns a
new chain and all derived marks. The previous chain remains usable after
a failed or successful call. The CLI starts from the Byron tip on each run.

The following commands continue the offline example. The additional
fixtures for epochs 209, 210 and 556 require about 322 MB. BlockFetch includes
the first block of each requested range. For the two pinned files the
first frames are 1,828 and 2,542 bytes including the length. Skip those
frames because the preceding link already includes each crossing block.

```sh
export DINGO_STAKE_PEER=backbone.mainnet.cardanofoundation.org:3001
go test ./ledger/stakeproof -run '^TestFetchMainnetLinks$' -count=1 -timeout=40m
unset DINGO_STAKE_PEER
go test ./ledger/stakeproof -run '^TestMainnet(Shelley|Conway)Links$' -count=1
go test ./ledger/stakeproof -run '^$' -bench '^BenchmarkStakeLinks$' -benchtime=1x -count=3
byron=f8084c61b6a238acec985b59310b6ecec49c0ab8352249afd7268da5cff2a457
h209=cf8c63a909d91776e27f7d05457e823a9dba606a7ab499ac435e7904ee70d7c8
h210=08ee1bf259bfcef72a3a65ff5bf147ae8937503b1c9ff93018ba027947412395
h211=33a28456a44277cbfb3457082467e56f16554932eb2a9eb7ceca97740bd4f4db
printf '{"target":210,"slot":4924800,"header":"%s"}\n' "$h209" > "$d/209.point"
printf '{"target":211,"slot":5356800,"header":"%s"}\n' "$h210" > "$d/210.point"
tail -c +1829 "$d/209.bin" > "$d/209.range"
tail -c +2543 "$d/210.bin" > "$d/210.range"
stakeproof link "$d/state.json" "$d/208.bin" "$h209" "$d/209.link"
stakeproof link "$d/209.point" "$d/209.range" "$h210" "$d/210.link"
stakeproof link "$d/210.point" "$d/210.range" "$h211" "$d/211.link"
stakeproof follow "$byron" "$h211" "$d/209.link" "$d/210.link" "$d/211.link" > "$d/marks.json"
```

On the M5 the three compressed links totaled 54,066,594 bytes. A single
CLI run took 2.04 s to verify all three with peak RSS of 112 MB. The
derived totals matched the active stake reported by Koios for epochs
[210](https://api.koios.rest/api/v1/epoch_info?_epoch_no=210),
[211](https://api.koios.rest/api/v1/epoch_info?_epoch_no=211) and
[212](https://api.koios.rest/api/v1/epoch_info?_epoch_no=212).
These are aggregate cross-checks. The regression roots for the latter
two marks come from this implementation.

## Mainnet measurements

These baseline measurements predate the optimization. They ran on an Apple M5 with 16 GB of memory, macOS arm64
and Go 1.26.12. Each benchmark ran separately after the integration tests
and linters had finished. Transition times are medians of three benchmark runs of
three operations each. Generation reads local framed blocks and writes to
a discard sink. Verification reads the generated proof from memory. The
standalone command streams files. Cumulative allocations from Go include
reused and collected memory over the operation. Peak RSS is the high-water
mark of a separate CLI process.

| Workload | Generated bytes | Generate | Verify | Cumulative allocation, generate / verify |
| --- | ---: | ---: | ---: | ---: |
| Mainnet 208 to mark 209, full transition | 42,100,680 | 1.228 s | 0.827 s | 812 / 512 MB |
| Regenerate mark 209 from slot 4562600 | 34,631,532 | 0.990 s | 0.670 s | 619 / 386 MB |
| Mainnet 555, block evidence only | 142,007,682 | 1.014 s | 0.449 s | 799 / 439 MB |

The Shelley corpus contains 56,273,548 bytes including framing and the
first block of epoch 209. The proof covers all [21,556 blocks and 53,708
transactions of epoch 208](https://api.koios.rest/api/v1/epoch_info?_epoch_no=208).
The CLI peaked at 59,408,384 bytes generating and 59,441,152 bytes verifying.
The derived JSON was 67,169 bytes including its newline. The 737 pools
sum to 6,057,875,150,904,311 lovelace, matching [epoch 210 active
stake](https://api.koios.rest/api/v1/epoch_info?_epoch_no=210).
The [first](https://api.koios.rest/api/v1/pool_history?_pool_bech32=pool1qqqqqdk4zhsjuxxd8jyvwncf5eucfskz0xjjj64fdmlgj735lr9&_epoch_no=210),
[middle](https://api.koios.rest/api/v1/pool_history?_pool_bech32=pool10jn0wjlh9y3w2ygq84u2llvlnxfz3lc4g0ssqlmpp3w3y2d2lw5&_epoch_no=210)
and [last](https://api.koios.rest/api/v1/pool_history?_pool_bech32=pool1lllmq2jgcqrag5c77lpc5m34fsqn63leadyx9tzx842n66ly3ql&_epoch_no=210)
pool balances in key order also matched Koios. These are independent
spot checks. The pinned root is a regression vector from this implementation.

The Byron checkpoint starts empty. For the second row the benchmark first
reconstructs a nonempty checkpoint by replaying 3,490 blocks to height
4494000, whose header is pinned in the [mainnet checkpoints](../config/cardano/mainnet/checkpoints.json).
It has 381 pools, 5,593 delegations and 42,950 stake-bearing outputs.
Regeneration rebuilds the tree from these in-memory rows and replays the
remaining 18,066 blocks. It excludes reconstructing the checkpoint itself.
The checkpoint portion occupies 3,259,769 bytes including the format prefix.
The shorter suffix explains the smaller proof. Both histories return the
same root.

The 217,014,974-byte Conway corpus includes [epoch 555](https://api.koios.rest/api/v1/epoch_info?_epoch_no=555)
and the first block of epoch 556. The block benchmark starts after the
first block of 555 and checks the next 21,272 blocks and the closing header.
No authenticated historical Conway starting ledger was available. This row
measures packaging and authenticating block data only. It excludes state
openings and transaction replay. The Conway stake tests use constructed
transactions, including failed script collateral. These figures cannot
predict the total cost of a modern transition.

For the middle pool the JSON opening was 886 bytes. Rebuilding the root
and generating that opening from retained entries took 0.609 ms. Verifying
it took 2.445 microseconds. Both are medians of three one-second runs. The
timings exclude the database read, JSON and HTTP.

### Synchronization and storage

The retention benchmark repeats the measured mark's pool IDs and balances
at 32 boundaries in Badger. It commits each capture, asks for age cleanup
and reopens the store to count live keys and values. Without retention the
four surviving epochs contained 2,948 rows and 1,009,420 bytes. With
retention there were 23,584 rows and 8,075,360 bytes, or 252,355 bytes per
epoch at this pool count. The median capture and cleanup cost over three
runs was 5.560 ms with pruning and 1.170 ms with retention. Skipping deletes
saves work in this test. These are logical row sizes, excluding compaction,
journals, checkpoints and filesystem overhead.

The synchronization benchmark replays epoch 208 into the live UTxO store
with one commit per block. Both runs start with a copy of the measured mark
due for deletion. They apply the outputs and in-epoch spends, save the new
mark and request cleanup. The three-run median was 1.915 s with pruning
(range 1.910 to 1.955 s) and 1.944 s with retention (1.897 to 2.021 s).
The difference is smaller than the run-to-run variation.
The benchmark excludes spends of pre-Shelley
outputs, decoding, networking, validation and other ledger families. It
measures storage overhead during sync. Whole-node catch-up time remains
unmeasured.

### Reproduce the measurements

Use the files from the offline example. The fixtures are opt-in. Ordinary
tests require no external relay.

```sh
export DINGO_STAKE_MARK="$DINGO_STAKE_DATA/mark.json"
go test ./ledger/stakeproof -run '^TestMainnetMark209$' -count=1
go test ./ledger/stakeproof -run '^$' -bench '^BenchmarkMainnet' -benchtime=3x -count=3
go test ./ledger/stakeproof -run '^$' -bench '^BenchmarkMainnetTransition/.*opening' -benchtime=1s -count=3
go test ./internal/utxoset -run '^$' -bench '^BenchmarkStakeRetention$' -benchtime=32x -count=3
go test ./internal/utxoset -run '^$' -bench '^BenchmarkStakeSync$' -benchtime=1x -count=3
```

### Production limits

Historical pool lookups are practical at this scale. The node does no
per-block proving or Merkle maintenance. It reads all pools on a cache miss.
A client can reuse a verified root for many pool requests.

Transition verification still processes every intervening header and
transaction body. A single proof already costs tens of megabytes in the
first Shelley epoch. The `v1` prover keeps the projected state in memory.
Retaining a distribution alone cannot regenerate a transition.
Archive either the proof itself or the starting projection and complete
block range. Full Conway exports, live node peak memory,
long-term compaction and the cost of reconstructing lost checkpoints
remain unmeasured. Treat this as an offline prototype. A production light
client would need independently authenticated anchors, more era coverage,
differential tests against full ledger snapshots and resource testing on
untrusted inputs before relying on it.
