# Node-to-client local state queries

Dingo answers the node-to-client LocalStateQuery protocol that cardano-cli,
Ogmios and other local clients use. A few queries are decoded but not answered,
because a faithful reply needs state Dingo does not hold, and a wrong reply
would be taken for the node's.

LocalStateQuery has no failure reply to a query. Dingo therefore ends the
node-to-client connection when it refuses one, and logs the reason:

```
msg="node-to-client connection closed" error="protocol error: query not answered: DebugNewEpochState needs the whole epoch state in the ledger's encoding, which is not held in that form"
```

Every other mini-protocol on that connection ends with it, so a client that
multiplexes its work over one connection loses its chain sync, mempool
monitoring and other queries too.

## Queries never answered

| Query | Why |
| --- | --- |
| `DebugNewEpochState` | Returns the whole ledger state in the node's encoding, which Dingo does not keep. |
| `DebugEpochState` | Same. |

These are unsupported by design. Answering them would mean rebuilding the
node's whole in-memory ledger state from Dingo's database and keeping that
encoding in step with every cardano-node release; on mainnet the reply runs to
gigabytes. Clients that need ledger data should use the specific queries
instead.

Ogmios v7 sends `DebugNewEpochState` for `queryLedgerState/dump` and
`queryLedgerState/rewardsProvenance`. With Ogmios attached to Dingo over
node-to-client, either method closes Ogmios's connection to Dingo, and the
WebSocket that sent it closes with it. Other Ogmios methods are unaffected; open
a separate WebSocket for anything that must survive such a call.

Dingo's own Ogmios endpoint ([Ogmios v7 API](ogmios.md)) refuses
`queryLedgerState/dump` with an error reply instead of closing the connection.

## Queries answered only in some states

The comment on `queryShelleyLeaf` in `ledger/queries.go` lists the queries
Dingo refuses only in particular ledger states, such as some governance queries
while a boundary snapshot is still being written.
