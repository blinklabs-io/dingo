# Ogmios v7 API

Dingo serves a subset of the Ogmios v7 JSON-RPC API. The transport is disabled
by default. Set `DINGO_PLUGINS_API_OGMIOS_CONFIG_PORT=1337` to enable WebSocket
and HTTP JSON-RPC at `/`. It is available in both storage modes and uses the
shared API TLS configuration.

Methods marked WebSocket only keep state on the connection, so they are refused
over HTTP.

## Transactions

| Method | Purpose |
| --- | --- |
| `submitTransaction` | Submit a transaction. |
| `evaluateTransaction` | Evaluate the execution units of a transaction. |

## Mempool monitoring

| Method | Purpose |
| --- | --- |
| `acquireMempool` | Take a snapshot of the mempool. |
| `nextTransaction` | Read the next transaction in the snapshot. |
| `hasTransaction` | Check whether the snapshot holds a transaction. |
| `sizeOfMempool` | Report the size of the snapshot. |
| `releaseMempool` | Release the snapshot. |

## Chain synchronization

These methods are WebSocket only, because the cursor lives on the connection.

| Method | Purpose |
| --- | --- |
| `findIntersection` | Set the cursor to the best common point. |
| `nextBlock` | Advance the cursor and return the next block or rollback. |

## Ledger state

`acquireLedgerState` and `releaseLedgerState` are WebSocket only for the same
reason. A `queryLedgerState` call made without an acquired state reads the tip.

| Group | Methods |
| --- | --- |
| Chain position | `queryLedgerState/tip`, `queryLedgerState/epoch`, `queryLedgerState/eraStart`, `queryLedgerState/eraSummaries` |
| Parameters and economy | `queryLedgerState/protocolParameters`, `queryLedgerState/treasuryAndReserves`, `queryLedgerState/nonces`, `queryLedgerState/liveStakeDistribution`, `queryLedgerState/projectedRewards` |
| Stake pools | `queryLedgerState/stakePools`, `queryLedgerState/stakePoolsPerformances`, `queryLedgerState/operationalCertificates` |
| UTxO and rewards | `queryLedgerState/utxo`, `queryLedgerState/rewardAccountSummaries`, `queryLedgerState/rewardsProvenance` |
| Governance, answered from Conway on | `queryLedgerState/constitution`, `queryLedgerState/constitutionalCommittee`, `queryLedgerState/governanceProposals`, `queryLedgerState/delegateRepresentatives` |

`queryLedgerState/dump` is refused. Dingo does not keep the ledger's
`NewEpochState` in the node's encoding. Ogmios itself, attached to Dingo over
node-to-client, loses its connection on `dump` and `rewardsProvenance`; see
[node-to-client local state queries](node-to-client.md).

## Network

The tip, block height and start time answer from the same ledger state.
`queryNetwork/genesisConfiguration` answers from the node's genesis files for
`byron`, `shelley`, `alonzo`, `conway` and `dijkstra`.

| Method |
| --- |
| `queryNetwork/tip` |
| `queryNetwork/blockHeight` |
| `queryNetwork/startTime` |
| `queryNetwork/genesisConfiguration` |

## Health

`GET /health` on the same port returns the Ogmios health report for the ledger
tip, with Ogmios's status codes: `200` when the tip was within a minute of the
wall clock as it arrived, `202` while syncing, and `500` when the ledger cannot
be read. Its `version` is Dingo's.
