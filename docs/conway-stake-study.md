# Can a small client follow Conway stake?

A client sees an output in epoch 555 and sees it spent in epoch 556.
If it saved the coin and stake credential it can debit the right account
without asking anyone. If it saved only a Merkle root it needs an opening.
Neither option tells it how much that account earned in rewards.

An operator can publish one compressed link per settled interval.
Anyone with the blocks can regenerate it. A mirror can distribute the
same bytes to every client with the same starting point. This makes it
possible to offer the service without running a ledger index for proofs.

The [standalone verifier](stake-proofs.md#continuous-compact-conway-verification)
can advance a compact checkpoint through consecutive Conway epochs.
It returns the marks and the state needed to continue. The smaller
[single-mark checkpoint](stake-proofs.md#verify-one-conway-mark-with-a-compact-checkpoint)
stops at the first mark. The [full-state verifier](stake-proofs.md#mainnet-conway)
can also follow the chain on a private copy of a Dingo database.

The mainnet [benchmark](../ledger/stakeproof/conway_carry_test.go) uses the
same link writer and decoder as the standalone verifier. I had the blocks
but no authenticated starting ledger. The mainnet measurements therefore
cover packaging, checking evidence and carrying observed outputs across
two intervals. I did not derive the two mainnet marks.

## Operator cost

The input was 42,874 mainnet blocks. Each interval excludes the first block
of its starting epoch and includes the first block of the next. The mark
precedes the crossing block's transactions. The next interval needs their
effects so the file includes the body of that block.

| Interval | Full link bytes | Compact bytes | Compact generation |
| --- | ---: | ---: | ---: |
| 555 to 556 | 68,420,007 | 42,816,489 | 1.98 s |
| 556 to 557 | 76,178,675 | 47,573,326 | 2.17 s |

Both formats use Zstandard. Sending the transaction bodies, invalid
transaction indices, headers and hashes of the witness and auxiliary data
saved 37.5% across the two files. Peak process memory for compact generation
was 44.3 MB. The timings include local file reads and compressed writes.
They exclude exporting blocks from a live node, serving downloads and
saving a bootstrap snapshot.

With the DevNet suite running in a VM and other checks sharing the host,
the same jobs took 4.98 s and 5.30 s. I used the runs after shutdown
in the table. The two runs illustrate timing variability. Neither measures
the impact on a syncing mainnet node.

At this sample mean, retaining 73 files would cost 3.30 GB per year.
Serving 1,000 clients one file each would transfer 45.2 GB per interval.
These are estimates using decimal units. A mirror can serve identical
bytes. Keeping just the latest file costs about 45 MB on average but a
node that prunes the source blocks also loses the ability to regenerate
older files.

A relay could keep serving ordinary Cardano blocks. A separate publisher
could fetch them through BlockFetch as the fixture downloader does. The
relay bears the cost of serving the original blocks. The publisher
pays for packaging and downloads. Neither needs a signing key or special
hardware for this step. Packaging runs outside block processing.
Contention with a running node during packaging remains unmeasured.

## Checkpoint cost

A link publisher never has to run the checkpoint exporter. A client
can use any copy of the checkpoint once it has independently authenticated
the file digest. A publisher offering both downloads should budget for
the larger file separately. With the single-mark verifier a new interval
still requires a fresh authenticated checkpoint.

The [synthetic benchmark](../ledger/stakeproof/compact_test.go) streams
four million outputs, one million registered accounts and one million
frozen reward inputs across 2,000 pools. Each account owns four equal
outputs. The compressed checkpoint was 302,333,499 bytes. Sending it
to 1,000 clients would add 302 GB of traffic at this size.

| Operation | Time | Peak process memory |
| --- | ---: | ---: |
| Generate rows and export checkpoint | 5.90 s | 44.7 MB |
| Authenticate file and derive mark | 3.3 s | 378 MB |

Export includes generating deterministic identifiers, packing rows,
compression and writing a local file. The benchmark omits live database
reads, output CBOR decoding and any historical reconstruction. Verification
includes the initial digest pass, a second pass decoding the file, reward
calculation and a single crossing block with no transactions. Peak memory
includes setup. The measured size depends on the generated data. A full
interval also needs memory for spent references and new outputs. Adding
these timings to the block scan below would not measure end-to-end
mainnet verification.

## What clients can resolve

The scan checked each header's parent and body hash and compared the last
header hash with the pinned endpoint of each file. It decoded 336,783
transactions across both files in 11.55 s. Peak process memory was
121 MB including setup. This scan includes both crossing bodies. It
started with no outputs and counted every missing input. The standalone
verifier stops before applying the crossing body and rejects any
unresolved spend.

| Source of consumed output | 555 to 556 | 556 to 557 |
| --- | ---: | ---: |
| Created earlier in this file | 315,744 | 354,305 |
| Saved from the first file | 0 | 47,403 |
| At or before the starting point | 113,537 | 88,817 |

Keeping the first file's 121,266 surviving outputs raised coverage in the
second file from 72.2% to 81.9%. They take 8,367,354 bytes packed. After both
files, 214,457 observed outputs remained, or 14,797,533 bytes packed. Each
row uses 32 bytes for the hash of the transaction ID and output index, eight
for lovelace and 29 for the stake credential or an explicit no-stake tag.
These experimental rows use 69 MB per million outputs before database
overhead. The standalone checkpoint stores the full transaction ID and
index for streaming in order. It uses 73 bytes for a staking output and
45 bytes otherwise before compression. Ten million staking outputs
would use 730 MB for those checkpoint rows before compression.
The measured counts exclude older outputs and all account and snapshot
data. The client deletes spent rows so these observations cannot predict
annual growth.

As a separate cross-check I decoded the original full blocks with
`ledger.NewBlockFromCbor`. I walked transaction inputs and outputs
directly and hashed the original body bytes for transaction IDs. Every
surviving row and every spend carried across the boundary matched the
compact scan. Both paths use the Go ledger decoder. This checks the
projection against the original blocks within the same implementation.

I also committed the first batch with the existing Patricia tree and
generated one shared Merkle proof for those 47,403 later spends. Building
the index from unordered rows took 90 ms. From that index the proof took
133 ms to produce, 3,901,106 bytes compressed and 90 ms to verify. The
verifier checked the root and every returned value against the local scan.
This measures only the known overlap. It excludes identifying the source
batch and proving the 88,817 older spends. A verifier with just the root
would still need to hash the batch before discarding it.

The [Utreexo research](https://www.dci.mit.edu/posts/utreexo-a-dynamic-hash-based-accumulator-optimized-for-the-bitcoin-utxo-set)
describes a related trade between client storage and proof traffic. The
experiment here uses a fixed batch. I would reserve this option for
clients with tight storage budgets. A provider would have to find old
outputs and retain or rebuild their indexes. Each spent input needs a
positive opening against a client-authenticated batch, including outputs
without stake. Otherwise the provider could show absence in a different
batch and hide a real stake debit.

## Continuous verification

The [replay test](../ledger/stakeproof/continuous/verify_test.go) starts
from one authenticated DevNet checkpoint at slot 281. The first link ends
at slot 362 and the second at 480. Both marks match the relay's independently
recorded roots. Restarting from the first result produces the same second
mark and final checkpoint on this fixture. Two more controlled intervals
exercise the reward round that consumes the first locally derived mark.
Separate tests cover a late first block, collateral returns, pool
retirement refunds and the return of a governance action deposit.

| Two DevNet boundaries with three pools | Measured |
| --- | ---: |
| Starting checkpoint | 9,368 bytes |
| Two compressed links | 23,696 bytes |
| Returned checkpoint | 11,466 bytes |
| Verify both links and write state | 102 ms |
| Peak CLI process memory | 48 MB |

The time is the median of three single runs of `BenchmarkContinuousDevNet`
with `GOMAXPROCS=2`. The memory measurement uses the same two links with
the [CLI example](stake-proofs.md#continuous-compact-conway-verification)
under `/usr/bin/time -l`. This tiny network tests the sequence of ledger
effects. It cannot predict the cost of restoring a mainnet ledger.

The operator packages the same compact links. A client stores its latest
checkpoint locally. A verifier that runs once per epoch rereads and
rewrites its state every epoch. Batching several epochs amortizes this
work and increases the space needed for staged blocks. The current
checkpoint keeps some Dingo history. Its size can grow with chain activity.
Neither the mainnet checkpoint size nor the peak disk and memory needed
for mainnet ledger replay has been measured here.

The mainnet test compared all 42,874 projected block hashes against full
block decoding. The IDs and validity flags matched for all 336,783
transactions. This checks the input to the epoch engine. Computing and
checking the resulting mainnet distributions still requires an
authenticated ledger at the starting point.

```sh
GOMAXPROCS=2 go test ./ledger/stakeproof/continuous -count=1
GOMAXPROCS=2 go test ./ledger/stakeproof/continuous -run '^$' \
    -bench '^BenchmarkContinuousDevNet$' -benchtime=1x -count=3
# With the mainnet corpus described below
go test ./ledger/stakeproof -run '^TestMainnetCompactReplay$' -count=1 -v
```

## What the checkpoint must carry

For a continuing client, bind one checkpoint to the network, rule version,
slot, header hash and exact position relative to the boundary. Derive the
checkpoint digest from a previously verified ledger. The client can then
download the snapshot from anyone and check it against the digest.
A digest from the file server alone cannot do this.

The following dependencies assume valid canonical blocks and a client
starting just after the first block of epoch 555. The smallest sufficient
encoding still needs testing.

* Keep coin and stake ownership for every live output or an authenticated
  way to recover them. Include collateral and returns. Keep reward balances
  separate from output stake. Track registration and both pool and voting
  delegations. Keep pool parameters, owners, reward accounts, deposits,
  pending updates and retirements.
* Keep the frozen stake and pool inputs for rewards, block counts by issuer,
  fees, reserves, treasury and the applicable parameter history. Dingo's
  [reward schedule](../ledger/epochengine/reward_calculation.go) uses mark
  553, performance in 554 and pots at 555 for the boundary into 556. It
  needs mark 554 for 557 and mark 555 for 558. An authenticated pending
  update can replace its own calculation inputs if no later round needs
  them. A pool total cannot replace individual balances because member
  rewards round individually.
* Keep pending governance decisions or their frozen inputs. Track
  proposals, deposits, return accounts, votes, previous actions, DRep
  registration and expiry, committee state, voting weights, thresholds,
  treasury withdrawals and donations. The [voting snapshot](https://github.com/IntersectMBO/cardano-ledger/blob/master/eras/conway/impl/src/Cardano/Ledger/Conway/Governance/DRepPulser.hs)
  and [ratification rules](https://github.com/IntersectMBO/cardano-ledger/blob/master/eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Ratify.hs)
  determine which actions take effect. A list of credits supplied by the
  operator cannot substitute for this calculation.

At each boundary [apply the reward update](https://github.com/IntersectMBO/cardano-ledger/blob/master/eras/conway/impl/src/Cardano/Ledger/Conway/Rules/NewEpoch.hs)
with registration filtering. [Capture the mark before pool reaping and
governance payouts](https://github.com/IntersectMBO/cardano-ledger/blob/master/eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Epoch.hs).
Carry those later effects into the next interval. The two files contained
69,162 withdrawal entries, 268 votes and four proposals. Neither contained
a phase-two failure. A separate test exercises collateral consumption and
return to a non-staking address.

For each batch the client must independently authenticate the final
header on the valid canonical chain. The compact evidence cannot check
scripts, signatures or chain selection. Once the client has checked the
batch and derived its new state it can switch operators. It must never
substitute an operator's reward totals, governance decisions or next
checkpoint for its own.

## Reward calculation

I compared [Dingo's existing reward paths](../ledger/rewards/rewards_chunked_bench_test.go)
using a synthetic protocol version 10 snapshot with 2,000 pools and 500
delegators per pool. Both started with all inputs in memory and produced
991,018 reward records. The pool-by-pool run discarded each pool's results
after counting the records. It reconciled totals at the end. The
whole-round run held the entire result. Neither wrote account updates.

| Method | Time | Peak process memory | Cumulative allocations |
| --- | ---: | ---: | ---: |
| Whole round | 1.24 s | 662 MB | 1,489 MB |
| One pool at a time | 0.45 s | 120 MB | 767 MB |

The single-mark verifier uses the per-pool calculation.
Continuous replay uses the normal ledger engine. The synthetic benchmark
assumes one delegation per credential in a consistent snapshot. It
does not measure reading those rows, keeping multiple snapshots, skewed
pool sizes or applying governance. The next test needs an authenticated
mainnet checkpoint. Compare every pool and the resulting state against
ordinary Dingo replay for at least four boundaries so a newly derived
mark feeds a later reward round. Include a retirement and an enacted
governance payout before considering a wallet release.

## Reproduce

I used Go 1.26.12 on macOS arm64 with an Apple M5 and 16 GB of RAM. The
benchmarks ran separately with `GOMAXPROCS=2`. Times are medians
of three single operations. Peak RSS is the high water mark of each test
process including setup. The [fixture download](../ledger/stakeproof/link_mainnet_test.go)
also fetches the Shelley samples. Block benchmarks check the pinned SHA-256
digests before timing. A local corpus needs only `555.bin` and `556.bin`.

```sh
export DINGO_STAKE_DATA="$(mktemp -d)"
export DINGO_STAKE_PEER=backbone.mainnet.cardanofoundation.org:3001
go test ./ledger/stakeproof -run '^TestFetchMainnetLinks$' -count=1 -timeout=40m
unset DINGO_STAKE_PEER
```

With `DINGO_STAKE_DATA` set to that directory, run from the repository
root. On Linux use `/usr/bin/time -v` for memory measurements.

```sh
d=$(mktemp -d)
go test -c -o "$d/proof.test" ./ledger/stakeproof
go test -c -o "$d/rewards.test" ./ledger/rewards
export GOMAXPROCS=2
for op in Compact Carry Openings
do
    /usr/bin/time -l "$d/proof.test" -test.run '^$' \
        -test.bench "^BenchmarkConway$op$" \
        -test.benchtime=1x -test.benchmem -test.count=3
done
for op in export verify
do
    /usr/bin/time -l "$d/proof.test" -test.run '^$' \
        -test.bench "^BenchmarkCompactCheckpoint$/^$op$" \
        -test.benchtime=1x -test.benchmem -test.count=3
done
for op in whole by-pool
do
    /usr/bin/time -l "$d/rewards.test" -test.run '^$' \
        -test.bench "^BenchmarkConwayRewardRound$/^$op$" \
        -test.benchtime=1x -test.benchmem -test.count=3
done
```
