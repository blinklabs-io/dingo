# Dingo

<div align="center">
  <img src="./.github/assets/dingo-logo-with-text-horizontal.png" alt="Dingo Logo" width="640">
  <br>
  <img alt="GitHub" src="https://img.shields.io/github/license/blinklabs-io/dingo">
  <a href="https://pkg.go.dev/github.com/blinklabs-io/dingo"><img src="https://pkg.go.dev/badge/github.com/blinklabs-io/dingo.svg" alt="Go Reference"></a>
  <a href="https://discord.gg/5fPRZnX4qW"><img src="https://img.shields.io/badge/Discord-7289DA?style=flat&logo=discord&logoColor=white" alt="Discord"></a>
</div>

> ⚠️ **WARNING: Dingo is under heavy active development and is not yet ready for
> mainnet block production use. It should only be used on testnets (preview,
> preprod, musashi, dijkstra) and devnets. Do not use Dingo on mainnet for block
> production with real funds.**

Dingo is Blink Labs' Cardano node implementation in Go. It implements the
Ouroboros networking and consensus protocols, validates ledger state, and
provides pluggable storage and client interfaces.

## Documentation by audience

- **Node operators:** [Dingo
  guides](https://docs.blinklabs.io/guides/dingo/001-dingo/), including the
  [quick
  start](https://docs.blinklabs.io/guides/dingo/002-quick-start-overview/),
  [configuration and storage
  modes](https://docs.blinklabs.io/guides/dingo/005-node-configuration/),
  [bootstrap and data
  maintenance](https://docs.blinklabs.io/guides/dingo/007-bootstrap-and-data-maintenance/),
  and [stake pool
  operation](https://docs.blinklabs.io/guides/dingo/spo-guides/000-spo-guide/).
- **Application developers:** [APIs and archive
  services](https://docs.blinklabs.io/guides/dingo/006-apis-and-archive/) and
  [using Dingo with Cardano
  CLI](https://docs.blinklabs.io/guides/dingo/004-using-dingo-with-cardano-cli/).
- The Kupo-compatible API is disabled by default. To enable it, configure
  `DINGO_PLUGINS_API_KUPO_CONFIG_PORT` and use API storage mode.
- The Ogmios v7 JSON-RPC transport is disabled by default. Set
  `DINGO_PLUGINS_API_OGMIOS_CONFIG_PORT=1337` to enable WebSocket and HTTP
  JSON-RPC at `/`. The transport is available in both storage modes and
  uses the shared API TLS configuration. It serves transaction submission
  and evaluation (`submitTransaction`, `evaluateTransaction`) and mempool
  monitoring (`acquireMempool`, `nextTransaction`, `hasTransaction`,
  `sizeOfMempool`, `releaseMempool`) and chain synchronization
  (`findIntersection`, `nextBlock`, WebSocket only because a cursor needs a
  connection to live in) and the first ledger-state queries
  (`acquireLedgerState`, `releaseLedgerState`, `queryLedgerState/tip`,
  `queryLedgerState/epoch`, `queryLedgerState/eraStart`,
  `queryLedgerState/eraSummaries`) and the protocol parameter and economy
  queries (`queryLedgerState/protocolParameters`,
  `queryLedgerState/treasuryAndReserves`, `queryLedgerState/nonces`,
  `queryLedgerState/liveStakeDistribution`,
  `queryLedgerState/projectedRewards`), the stake pool queries
  (`queryLedgerState/stakePools`, `queryLedgerState/stakePoolsPerformances`,
  `queryLedgerState/operationalCertificates`), the UTxO and reward account
  queries (`queryLedgerState/utxo`, `queryLedgerState/rewardAccountSummaries`,
  `queryLedgerState/rewardsProvenance`), and the governance queries
  (`queryLedgerState/constitution`, `queryLedgerState/constitutionalCommittee`,
  `queryLedgerState/governanceProposals`,
  `queryLedgerState/delegateRepresentatives`), answered from Conway on.
  Acquiring a ledger state is WebSocket only for the same reason, and a query
  without one reads the tip. `queryLedgerState/dump` is refused, as Dingo
  does not keep the ledger's `NewEpochState` in the node's encoding. The
  network queries (`queryNetwork/tip`, `queryNetwork/blockHeight`,
  `queryNetwork/startTime`) answer from the same ledger state, and
  `queryNetwork/genesisConfiguration` from the node's genesis files for
  `byron`, `shelley`, `alonzo`, `conway` and `dijkstra`. `GET /health`
  returns the Ogmios health report for the ledger tip: `200` when the tip was
  within a minute of the wall clock as it arrived, `202` while syncing, and
  `500` when the ledger cannot be read. Its `version` is Dingo's.
- **Dingo contributors:** [development guide](docs/development.md), [local
  DevNet](docs/devnet.md), [benchmarks and profiling](docs/benchmarks.md),
  [architecture](ARCHITECTURE.md), [database design](DATABASE.md), and [plugin
  development](database/plugin/PLUGIN_DEVELOPMENT.md).

## Network sync and runtime usage

v0.95.0 measurements used 8-core, 32-GiB Linux hosts. Mithril rows use
`dingo mithril sync` followed by `serve`. CPU and RAM are peaks in post-Ready
runtime samples lasting ~20–33m. Disk is the database plus retained Mithril
cache measured at each sample end. Sync times end at Ready except Mainnet Core,
timed to Mithril bootstrap completion.

| Network | Mode / sync | Dingo version · runtime sample | CPU | RAM | Disk | Sync time |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Preview | Core / Mithril sync + serve | v0.95.0 · ~29m sample | 2.23 cores | 4.90 GiB | ~21 GiB | ~16m to Ready |
| Preview | API / Mithril sync + serve | v0.95.0 · ~29m sample | 2.15 cores | 5.11 GiB | ~29 GiB | ~24m to Ready |
| Preprod | Core / Mithril sync + serve | v0.95.0 · ~29m sample | 0.09 cores | 6.05 GiB | ~27 GiB | ~43m to Ready |
| Preprod | API / Mithril sync + serve | v0.95.0 · ~29m sample | 1.58 cores | 4.06 GiB | ~38 GiB | ~24m to Ready |
| Mainnet | Core / Mithril sync + serve | v0.95.0 · ~20m sample | 2.04 cores | 13.39 GiB | ~236 GiB | ~1h 28m bootstrap |
| Dijkstra | Core / Genesis | v0.95.0 · ~31m sample | 0.05 cores | 1.19 GiB | ~0.4 GiB | ~21m to Ready |
| Dijkstra | API / Genesis | v0.95.0 · ~33m sample | 0.08 cores | 1.40 GiB | ~0.5 GiB | ~7m to Ready |
| Musashi | Core / Genesis | v0.92.0 · ~7h | 1.1 cores | 16.4 GiB | ~75 GiB | 17h 22m |

Mainnet API database (2026-11-08): metadata ~752 GiB; blob ~188 GiB; total
~941 GiB lower bound.

## Codebase

| Area | Location |
| --- | --- |
| Application composition and CLI | `node.go`, `internal/node/`, `cmd/dingo/` |
| Ledger validation and state | `ledger/`, `ledgerstate/` |
| Ouroboros protocols and peer management | `ouroboros/`, `connmanager/`, `peergov/`, `topology/` |
| Persistence and transaction pool | `database/`, `mempool/` |
| Client APIs and Dingo archive service | `api/`, `bark/` |

## Build and test

The `@blinklabs/dingo` NPM package installs the matching release binary for
Linux, FreeBSD or macOS on amd64/arm64. It requires Node.js 22 or
later and `tar`. Run it with `npx @blinklabs/dingo --help`, or install it with
`npm install --global @blinklabs/dingo` and run `dingo --help`. Arguments, exit
codes and termination signals are passed to the release binary. Installation
fails if the platform has no released binary or the archive cannot be fetched
and extracted. If install scripts were disabled for a global installation,
`npm rebuild --global @blinklabs/dingo` runs the installer.

`npm test` checks the packed package and local, global and npx invocation using
an isolated release archive fixture.

Use Go 1.26 or later and `make`:

```sh
make build
./dingo --help
./dingo devnet

# Keep the chain between runs, then reset it when needed:
./dingo devnet --data-dir ./.dingo-devnet
./dingo devnet --data-dir ./.dingo-devnet --reset
```

The npm package supports the same commands, including
`npx @blinklabs/dingo devnet --data-dir ./.dingo-devnet`.

`dingo devnet` writes test funding credentials to `cardano/keys/` under its
state directory: `faucet.skey`, `faucet.vkey`, and `faucet.addr`. The faucet
address starts with 900,000 test ADA; use its signing key to make transactions
on network magic `42`. With the persistent command above, read the address with
`cat ./.dingo-devnet/cardano/keys/faucet.addr`. Without `--data-dir`, the files
are in the temporary directory printed at startup and are removed on exit.
These public test keys must never hold real funds. See the
[local DevNet guide](docs/devnet.md) for details.

Run the test suite with race detection using `make test`. See the [development
guide](docs/development.md) for repository checks, integration environments, and
profiling. For basic node setup and usage, follow the [operator quick
start](https://docs.blinklabs.io/guides/dingo/002-quick-start-overview/).

## Repository documentation

- [Development](docs/development.md)
- [Architecture](ARCHITECTURE.md)
- [Database](DATABASE.md)
- [MCP integration](docs/mcp/README.md)
- [Local DevNet](docs/devnet.md)
- [Benchmarks and profiling](docs/benchmarks.md)
- [Monitoring dashboards](docs/dashboards/README.md)
- [Badger garbage collection](docs/badger-gc.md)
- [Container image policy](docs/container-image.md)
