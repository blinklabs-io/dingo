# Dingo Database

## Snapshot manifest limits

Snapshot manifest I/O defaults to a 1 MiB encoded size limit before JSON
decoding. Library callers can pass `lifecycle.WithManifestMaxBytes(n)` to
manifest read/write/parse, label, catalog, snapshot, and restore operations.
Use the same option for creation and consumption; zero selects 1 MiB and
negative values fail before I/O. Cloud callers pass the option when
registering S3/GCS destinations to set their catalog and fetch defaults.
`PeekManifest` and `FetchCloudManifest` also accept per-call options; a custom
destination must implement `ConfigurableCloudManifestFetcher` to honor
those options, otherwise an explicit error is returned. The optional
arguments change exported Go function types; direct existing calls retain
their default behavior. Manifest encoding and checksums are unchanged.
These limits bound manifest I/O, not bulk cloud snapshot downloads.
Limit violations wrap `lifecycle.ErrManifestTooLarge`. Bark snapshot verify
and restore report this as `ResourceExhausted` for local and cloud manifests,
distinct from missing snapshots, checksum corruption, or cloud transport errors.

## Mithril MemPack datum hashes

The UTxO-HD MemPack tag-3 output stores its `DataHash32` as four
little-endian `Word64` values. `ledgerstate` converts each word to the
big-endian hash bytes before writing `utxo.datum_hash` and reconstructing
the output CBOR. Tag-1 `SafeHash` and the datum-hash variant inside tag-5
outputs already contain raw digest bytes and must not undergo that conversion.

An import made with the incorrect tag-3 decoder can contain a datum hash with
each eight-byte word reversed in both metadata and output CBOR. Updating the
decoder does not repair existing imports. Recovery requires a fresh import
with the corrected decoder or a verified repair from original outputs that
updates both stores; reversing all stored datum hashes would also alter
correctly imported outputs.

## Mithril MemPack multi-asset name deduplication

MemPack's flat multi-asset representation (`ledgerstate.decodeFlatMultiAsset`)
deduplicates asset names in its Region E content block: when two or more
entries in the same output carry byte-identical asset names, the Haskell
encoder writes the name once and every such entry's name offset points at
that single occurrence. The decoder previously computed an entry's name
length from `nextEntry.nameOff - thisEntry.nameOff` (position-relative)
instead of from the entry's own offset against the next *distinct* offset
(offset-keyed); the former reads 0 for every entry but the last one sharing
that offset. The decoder also allocated a name only when the computed length
was greater than zero, leaving Go's `nil` slice otherwise. Combined, a
zero-length result meant one of two things: a deduplicated (non-empty) name
wrongly computed as length 0, or a genuinely empty Cardano asset name, which
is valid and also produced length 0. Both classes decoded as `nil`, and a nil
`ParsedAsset.Name` encodes as CBOR null instead of a bytestring, so both a
deduplicated name and a genuine empty name were silently dropped from the
persisted UTxO CBOR under the old decoder. The fix resolves each length by
offset (not position) and always allocates, even for a zero-length result,
so a deduplicated name now decodes correctly and a genuine empty name decodes
as a proper non-nil, zero-length slice (CBOR bytestring(0), `0x40`) rather
than null.

As with the tag-3 datum-hash decoder above, this is a decode-time defect:
fixing `decodeFlatMultiAsset` does not repair a UTxO already imported with the
broken decoder. Recovery requires a fresh Mithril import with the corrected
decoder, or a verified repair that reconstructs the missing asset name from
the original snapshot data and rewrites both the affected `utxo` row's stored
CBOR and any metadata derived from it. A stored asset with a null CBOR name
is unambiguous evidence of the old decoder having run on it, but does not by
itself distinguish which of the two classes above produced it.

## Storage provider ownership

The released ledger-state migration borrows the already-resolved ImmutableDB
provider while reading its source database. Promoted block markers remain
resolvable during rewind and copying; the migration does not create a new
ImmutableDB when none was recorded. The storage host retains provider ownership
across migration and normal ledger startup.

The v0.94.2 ledger source retains inline payload columns even after its
IndexerDB copy has been converted to block offsets. The `released` database
role reads those bytes directly while moving ledger state; current ledger
and IndexerDB roles continue to require encoded payload offsets.

The `chainstate/consensus_provider_identity` block-store value
(`database.ConsensusProviderIdentityKey`) binds a database to the
versioned consensus semantics that created it. A database with no stored tip and
no key adopts the selected provider and writes its marker. A nonempty database
without the key predates provider selection, is treated as `praos/v1`, and may
only be opened with Praos. The value is not in `sync_state`, so the cleanup
that ends a Mithril import never removes it; a database from a release that
kept it there has the row copied into the block store when it opens. Startup rejects a different selected identity before ledger
processing. Leader schedule records separately carry the same identity and a
format version, so cached production schedules are reused only by the provider
that computed them. Tachys uses the `tachys/cip177/<revision>` namespace;
selecting it against an unmarked nonempty or Praos database fails rather than
reinterpreting stored chain state.

Blob and metadata stores are constructed by the application plugin host and
injected with `database.New(config, database.Stores{Blob: ..., Metadata: ...})`.
The database drains only database-owned workers; the host closes providers
after ledger/database shutdown. Selection and config live under
`plugins.storage`. Schemas, relationships, blob keys, CBOR offsets, transaction
behavior, and persisted formats are unchanged. Library callers of Mithril
`Sync` or `NeedsSync` may leave `SyncConfig.StoragePlugins` unset to select the
local `badger` blob and `sqlite` metadata providers.

The ledger's database keeps no metadata store, so a Mithril import into it
takes no planner statistics and drops no deferred
indexes; those belong to the IndexerDB. The `metadata_planner_stats_backfill` sync-state key is a row only a
v0.94.2 API database holds, recording the history backfill checkpoint its
statistics were taken after; nothing writes it now. Mithril ready-state cleanup
still leaves the row in place alongside the deferred-index marker, and the MCP
maintenance status reports whether the store it reads holds one.

A transaction on the ledger's database has no SQL connection that observes its
context. `Txn.Do` therefore checks the context given to `Database.Transaction`
or `NewTxn` before it runs the function, and rolls back and returns the
context's error when it is already cancelled, as a metadata transaction does
when it cannot take a connection. Blob reads and writes inside the function
still do not observe cancellation.

Single-output SQLite inserts return their generated ID from the driver result
after checking the affected-row count. An ignored conflict preserves its
existing output ID and provenance-repair behavior. Other metadata backends
retain their native returning or upsert paths.

A spend is a row appended to `utxo_spend`, keyed by the spent output's `utxo.id`,
not an update of the output's row. `spendUtxos` (`utxo_spend.go`) resolves the
outputs a transaction consumes with one batched read by producer hash
(`spendLookup`, which also returns each output's stake credential and amount and
the spend row that already covers it), then inserts one `utxo_spend` row per
output it spent. The primary key is the output's id, so an output cannot be
spent twice. An output with no stored row is skipped, one already spent by the
same transaction is left alone, and one spent by another transaction is a
`ErrUtxoConflict` unless the caller tolerates it (the Leios closure path). An
output is live exactly while it has no `utxo_spend` row; `liveUtxo`,
`liveAtSlot` and `utxoSpendJoin` in `utxo_sql.go` are the only statements of
that test. The write is an append keyed by chain position, so replay inserts no
spend by looking an output up in a secondary index of a changing column.

A historical replay batch (the IndexerDB writer) queues its spends
in the batch accumulator instead (`replayQueue`, `replay_queue.go`) and writes
them at `FlushBatch` in chain order, so a batch costs one spend lookup per 400
producing transactions and one insert per 32 spends rather than both per
transaction. A spend of an output the batch inserted is resolved from memory;
any other is resolved by the lookup when the queue is written, which is when a
conflict with a stored spend is reported. The same queue holds each
transaction's `address_transaction` rows: the addresses of an input, collateral
or reference input the batch inserted come from memory, and those of a stored
one from the same lookup (`spendLookup` also returns the payment credential), so
the batch reads no input address per transaction. The queue also holds each
transaction's `utxo_collateral_edge` and `utxo_reference_edge` rows, in input
order and naming each output once per set: the id of an output the batch
inserted comes from memory and that of a stored one from the same lookup, and
an output with no stored row has no edge. The flush that queues the batch's
address rows writes the edges on their own first, by multi-row
`INSERT ... ON CONFLICT (utxo_id, tx_id) DO NOTHING`, so a
transaction the batch applies twice keeps one edge per output. While edges are
queued, every statement on the batch's transaction that names an edge table
writes them first (`barrierQueryer`). A spend's stake delta joins the
accumulator's queued deltas only when its row is written, so a reader that nets
those deltas against `utxo` counts it once. While spends are queued, every
statement on the batch's transaction that names `utxo_spend` or
`reward_live_stake` writes them first (`barrierQueryer`), so reads inside the
batch see them. A rollback to a savepoint or of the transaction restores the
queue with the rest of the accumulator.

The queue also holds the outputs of every transaction the batch applies for
the first time and whose identity row it inserted: such a transaction has no
stored output, so none of its outputs can conflict. Each output takes its row
id when the transaction is applied, above every id the `utxo` sequence has
handed out and in the order the per-transaction inserts would take them, and
its address, asset, pointer and reference-script rows name that id
(`reserveReplayOutputIDs`). SQLite continues its `AUTOINCREMENT` sequence and
MySQL its InnoDB `AUTO_INCREMENT` counter, read (from `SHOW CREATE TABLE`,
since `information_schema` reports a cached value) once whenever nothing is
queued; an explicit id advances the counter for later inserts. These ids are
safe because the IndexerDB writer is the only writer of `utxo` while a batch
is open: it applies one batch at a time under its run lock, which rollback
takes too. PostgreSQL draws the ids from the column's sequence in blocks of
at least 1024 (`nextval` over `generate_series`), so they are unique whatever
else inserts; the ids of a block left unassigned when nothing is queued are
skipped. The queued rows are written with multi-row inserts, followed by
their pointer and reference-script rows, at `FlushBatch`, before the queued
spends are written, before a restamp, and before any statement on the
batch's transaction that names `utxo`, a `utxo_` table or `asset_holding`
(`barrierQueryer`). That barrier also keeps any other `utxo` insert -- a
transaction applied again or whose identity row was stored, which inserts its
outputs as before -- from taking an id below a queued one.

SQLite keeps planner statistics current while the node runs. A node synced from
genesis never ran `ANALYZE`, and without `sqlite_stat1` the planner picks
indexes by shape alone. `Store.OptimizePlannerStatsContext` runs a
bounded `ANALYZE` (`analysis_limit` of 1000 rows per index, the connection's own
limit restored afterwards) on the write connection, outside any transaction, at startup,
and after each epoch rollover commits. There is no timer between rollovers. An
epoch pass is skipped until some table's highest rowid (`MAX(rowid)`, one
b-tree descent per table) has grown by 25%, and by at least 1000 rows, since the
last completed pass, because a pass re-analyzes every table and holds the only
write connection while most tables barely change between epochs. A table whose
highest rowid falls, after a rollback or a vacuum that renumbers rowids, is
measured from the lower value: one recorded at 10000 and seen at 5000 passes
again at 6250, though that is still below the last completed pass. The
measure is per table and not the file size: a large database whose
`transaction` and `certs` tables were recorded at almost no rows still passes as
they fill, and a vacuum that shrinks the file does not suppress later passes.
A startup pass always runs. The table sizes of the last pass
are held in memory, since a restart runs a startup pass. A pass excludes
other planner-statistics passes but not WAL checkpoints, which keep the WAL bounded while
it runs. `PRAGMA
optimize` is not used because it re-analyzes a table only after a large change
in its row count, leaving a steadily growing table with stale statistics. The
pass holds one write connection throughout, because `analysis_limit` is per
connection.

The IndexerDB catches up from genesis behind a ledger already at its tip, so
its tables grow by orders of magnitude with no epoch rollover to refresh their
statistics. After each writer pass that moves the IndexerDB's tip, at most once
a minute (`plannerstats.CatchUpRequestInterval`), the node requests a
catch-up pass. It is gated on growth like an epoch pass, measured from the last
pass of either kind, and it runs no full `ANALYZE`: a full pass holds the write
connection, and on a catch-up IndexerDB of a few gigabytes each took minutes,
long enough to stall the writer for most of the catch-up. For each
table that grew past its statistics it multiplies the `sqlite_stat1` entry
counts by the table's highest rowid over its largest recorded entry count, so
a partial index keeps its share. It scales by the same factor the average
rows per value of an index prefix that held between 2 and 16 distinct values
when analyzed, such as `account.active`, since such a column keeps its few
values as the table grows; it keeps every other average, including that of a
prefix that held one value, which may be a column still all NULL. Left
unscaled, `active = TRUE` keeps the selectivity it had on a small table, and
`GetAccountsByCredential` scans the active accounts per chunk instead of
seeking `idx_account_credential`. The pass then deletes the table's
`sqlite_stat4` samples,
which were counted at the old size, and reloads the statistics on the write
connection and the read pool. SQLite records a zero count for an index or table
that was empty when analyzed, and a zero stays zero under any scale, so each
zero entry of a table that now holds rows is analyzed again on its own, bounded
like a full pass. The rescale and each of those analyzes commit before the
reload, so when a pass fails after any of them the reload stays due, and the
next pass reloads even though it finds the counts already matching. Statistics taken when `transaction` held a few
rows otherwise turn the writer's hash lookups (`GetTransactionIdentitiesByHash`,
`GetUtxoSpendLookup`) into full scans of `transaction`. A catch-up pass does
not reset the growth an epoch pass is gated on. Only an API node's IndexerDB, which holds the API history, has a
manager: the node starts its listeners first and runs the startup pass on the
manager worker, so planner maintenance does not delay API availability. Epoch
passes follow because statistics recorded at startup can understate tables that block application then
fills (a node bootstrapped from Mithril records `transaction` and `certs` at
almost no rows), and every query that reaches `transaction` through `certs` then
plans a full scan per lookup until the next run. Every pass that runs
re-analyzes every table, and sampling bounds the index work of each. The write
pool has one connection, so writers still wait
for the run. Sampled analysis updates
`sqlite_stat1` and does not compute full `sqlite_stat4` histograms; explicit
full `ANALYZE` remains available for completed backfills. PostgreSQL and MySQL
report the operation unsupported.

Statistics taken over a spend table in which few rows exist, or one spender
covers most of them, misdescribe `idx_utxo_spend_spender_tx_id`: it is recorded
as one value covering the whole table, and live operation holds only about a
security window of spend rows, so sampled statistics stay close to that shape.
Under them, the rollback sweep's stake-credential lookup for the UTxOs spent by
rolled-back transactions (`rollbackSpentStakeRefsQuery` in
`DeleteTransactionsAfterSlot`) could plan a chunk holding a single transaction
id as a pass over every spend row while the ledger held its write lock. On
SQLite the statement therefore names `idx_utxo_spend_spender_tx_id` with
`INDEXED BY` whenever that index exists, and it carries no `DISTINCT`: the
caller deduplicates the credentials in Go. The index is a critical deferred
index, so while a bulk-load rebuild is pending the hint is omitted rather than
failing the rollback; any plan scans without the index.

A run counts as having changed statistics when a 64-bit FNV-1a hash of every
`sqlite_stat1` row (`tbl`, `idx` and `stat`, in order) differs before and
after. Only then does the store refresh state that keeps the old
numbers. Pooled connections load statistics when they open, and later updates
do not invalidate other connections' schemas, so for a file-backed store the
read pool's idle limit is set to zero and restored, closing idle connections so
the next reader loads the new statistics; a connection checked out during the
refresh is covered by a five-minute `SetConnMaxLifetime`, which database/sql
applies only when a connection is idle or returned. When the read and write
pools are the same (in-memory shared-cache), idle connections are never
dropped to zero because the database is destroyed with its last connection;
`ANALYZE sqlite_schema` runs on a held connection instead. The cached hot
statements are re-prepared and swapped in without leaving the cache empty; a
replaced statement a caller has already looked up stays open until that call
returns, and is closed then.
SQLite already re-plans a statement on the connection that ran the analysis, so
the swap matters for statements whose cached plan could outlive the change on
another connection, not for the write connection.

Statistics can be wrong rather than small. A Mithril bootstrap analyzes the
tables before any imported output has been spent, so `utxo_spend` is empty and
its indexes are recorded as holding nothing. A rollback's one-hash lookup by
spender must still search `idx_utxo_spend_spender_tx_id`, which the
`INDEXED BY` hint above guarantees. `idx_utxo_collateral_return_for_tx_id` is
unique and partial (`WHERE collateral_return_for_tx_id IS NOT NULL`) so its
statistics stay selective whenever they were taken; the deferred-index manifest
carries the same predicate (`deferred.Index.Where`), so a bulk-load rebuild
restores it partial. MySQL has no partial indexes and keeps the full indexes its
foreign keys require.

The `block_nonce` uniqueness index leads with `slot` (schema version 56).
Block hashes are uniformly random, so a hash-leading index dirtied a different
leaf for nearly every row of an apply chunk; an ascending slot keeps inserts on
the index's right edge. Every `block_nonce` read and delete supplies a slot or
a slot range, and none looks a row up by hash alone. The upsert's
`ON CONFLICT (hash, slot)` target resolves against the same column set.

Schema version 61 (`utxo-transaction-identity`) makes `transaction` an identity
table and keys outputs, spenders and input edges by its row id. It is a
user-visible change for anyone reading the metadata database with SQL:

- `transaction` holds `id` and `hash` only, one row per transaction hash the
  store knows: a transaction applied to the chain, or one named only by an
  imported or recovered output (the producer of an imported output, a gap
  recovery's spender). `hash` is `NOT NULL` and unique.
- `applied_transaction` holds everything specific to an application:
  `tx_id` (primary key, foreign key to `transaction.id` `ON DELETE CASCADE`),
  `block_id` (the `block_identity.id` of the block, `NULL` for a transaction
  with no block), `metadata`, `slot`, `type`, `fee`, `collateral_fee`, `ttl`,
  `block_index`, `valid` and `cbor_offset` (IndexerDB only), with
  `idx_applied_transaction_slot` and `idx_applied_transaction_block_id` on
  (`block_id`, `block_index`). A row exists exactly when the transaction was
  applied. Readers that mean an
  applied transaction (the transaction, block, address-history,
  certificate-position and fee readers) join it, so an identity-only row never
  surfaces as a transaction.
- `block_identity` is `id` and `hash` (unique, `NOT NULL`): one row per block
  hash ever written to `applied_transaction`, so each hash is stored once
  instead of once per transaction row and index entry. Rows are never deleted.
- `utxo` is `id`, `tx_id`, `output_idx`, `collateral_return_for_tx_id`,
  `payment_key`, `staking_key`, `credential_tag`, `datum_hash`, `amount`,
  `payment_script`, `added_slot`, `created_slot`, `created_block_index` and
  `cbor_offset` (IndexerDB only). `tx_id` is `NOT NULL` and is the row id of the producing transaction for
  every output, a collateral return included; `collateral_return_for_tx_id`
  (equal to `tx_id`) marks the return, so a reader that means regular outputs
  adds `collateral_return_for_tx_id IS NULL`. Both columns are foreign keys to
  `transaction(id)` with no `ON DELETE` action; each is indexed so a delete of
  a `transaction` row never scans `utxo`. The 32-byte `utxo.tx_id` hash,
  `referenced_by_tx_id`, `collateral_by_tx_id`, the generated `producer_tx_id`
  and their indexes are gone. Hashes are projected by joining `transaction`.
- `utxo_spend` is `utxo_id`, `spender_tx_id` and `slot`: one row for each spent
  output, none for a live one. `utxo_id` is the primary key and a foreign key to
  `utxo(id)` `ON DELETE CASCADE`, so deleting an output deletes its spend and
  no output is spent twice. `spender_tx_id` is a foreign key to
  `transaction(id)` with no `ON DELETE` action, indexed by
  `idx_utxo_spend_spender_tx_id`; it is NULL for an output marked spent without
  a known spender. `slot` is the spend's slot, indexed by `idx_utxo_spend_slot`,
  which rollback reads as a range. A migrated output with an unknown deletion
  slot keeps a row with a NULL slot and stays out of live and historical
  liveness reads. The columns are written once and the rows
  are deleted only by a rollback, a prune of the output, or a live re-import of
  the output.
- `utxo_reference_edge` and `utxo_collateral_edge` are `(utxo_id, tx_id)`, both
  integers, primary key `(utxo_id, tx_id)`, foreign key `utxo_id -> utxo(id)`
  `ON DELETE CASCADE` and an index on `tx_id`. The hash-keyed
  `utxo_reference_input` and `utxo_collateral_input` are dropped.

One unique index, `idx_utxo_tx_id_output_idx` over `(tx_id, output_idx)`,
identifies an output whichever way it arrived. It is integer-keyed, so inserts
append (transaction ids grow with apply order) instead of landing at a random
leaf the way a hash-keyed index does, and imported and produced outputs can no
longer coexist under two identities. Statements that name an output by hash
resolve the producer in a scalar subquery,
`tx_id = (SELECT id FROM "transaction" WHERE hash = ?) AND output_idx = ?`
(`utxo_sql.go`), which is one probe of the unique `transaction.hash` index and
one of the output index. List-shaped SQLite statements join from the hash
index, `FROM "transaction" t CROSS JOIN utxo u ON u.tx_id = t.id WHERE t.hash
IN (...)`; the `CROSS JOIN` fixes the loop order, and PostgreSQL and MySQL use a plain
`JOIN`, which PostgreSQL requires. No SQL is rewritten at run
time: a list-shaped SQLite statement exists only in a fixed set of sizes
(powers of two, the apply path's batch sizes, and the 200 and 400 caps),
composed once at start-up, and callers pad the arguments with NULL, which
matches no row. Every SQLite statement of the apply path is prepared at start
and served from the statement cache.

Test stores can defer hot-statement preparation until first use. A statement
first used inside a transaction is prepared on that transaction's connection
and reused until commit or rollback, which closes it and releases its cache
entry. It never requests another connection from the write pool.

A multi-row statement whose text depends on its row count runs on the write
transaction's own prepared statements, one per text, which die with the
transaction. The writes a replay batch issues many times per transaction take
their row counts from a bounded set, so a later write reuses the statement
instead of parsing a new text: the queued outputs are written in statements
of the largest count the parameter limit allows and then of descending powers
of two, and the account reads that keep the DRep power aggregates current pad
their credential list with NULL to the next power of two.

Applying a transaction inserts its identity row, `INSERT INTO "transaction"
(hash) ... ON CONFLICT (hash) DO NOTHING` (the existing id is read back on a
conflict), then its `applied_transaction` row. Whether the application row was
created is what the replay-cleanup shortcuts key on: an application row that
did not exist has no child rows, so a first application skips the cleanup
deletes even when an import created the identity row earlier; a replay updates
the position columns and runs the cleanup. Imports and recovered inputs create
only the identity row of a producer they have to name (`transactionIdentityIDs`
in `utxo_identity.go`) and never an application row. An output an import stored
before its producer was applied is one row under the producer's id; applying
the producer repairs the collateral-return marker and restamps the output's
creation position (`created_slot`, `created_block_index`) from its application
row. `insertTransactionRows` restamps the position too, whenever the identity
row already existed, because gap and metadata-only ingestion write the
application row without replaying the outputs.

A historical replay batch (the IndexerDB writer) writes these rows set-based.
Before it applies a run of blocks, the writer hands the hashes of their
transactions and of the blocks holding them to `ResolveBatchIdentities`
(`identity_batch.go`), as many blocks as are decoded: one lookup by hash, one
multi-row `INSERT ... ON CONFLICT (hash) DO NOTHING` of the missing rows and
one lookup of those per 400 hashes, for `"transaction"` and `block_identity`
each, plus a read of the application rows of identity rows that were already
stored. A stored row is found by its hash and kept. The accumulator keeps the
ids for the rest of the SQL transaction, across a flush, and drops them on
commit or rollback; a transaction it does not hold is resolved as above. The
batch queues each application row (`replayQueue`) instead of inserting it, and
whether the row is new comes from the resolution: a row the batch inserted has
none, and a stored one has one exactly when the read found it. `FlushBatch`
writes the queued rows with multi-row upserts, which keep a stored row's
content and set the position columns, the collateral fee and the entry the
replay carries, as the single-row update does, and then restamps, with one
`UPDATE` per 400 transactions, the outputs of every transaction whose identity
row was stored or which the batch applied twice; a stored output always
names a stored identity row. Any other statement that names `applied_transaction` inside the
batch writes the queued rows first (`barrierQueryer`). An output insert or
repair does not: it names the table only to read its producer's position, and
the insert binds the position it applies the producer at as the fallback
(`utxoInsertValues`), so the output of a queued producer takes the same
position.

The IndexerDB writer derives the rows that depend on a transaction's content
alone on its decode workers, while the previous batch commits
(`Database.PrepareTransaction`, `prepared_rows.go`): the output rows, the
located metadata column, and the metadata label, mint and burn, witness,
script and datum rows, the last naming no transaction row. Applying the
transaction takes them instead of deriving them again and names the row id it
resolved; spends, stake deltas, certificates, edges and every row that reads
stored state are still derived by the write. The rows are used only by the
transaction, position and block offsets they were prepared for, and only on
the replay-batch path whose detail rows reach the accumulator whole, so every
shape's rows are queued in the order the write would queue them and the rows
are identical. A transaction prepared for nothing, or whose derivation failed,
is derived by the write, which reports the error. Prepared rows count toward
the writer's decode budget from when they are built until the writer takes
their block.

`"transaction".id` is `AUTOINCREMENT` on SQLite (an identity sequence on
PostgreSQL and MySQL) and that is load-bearing: `utxo.tx_id`,
`utxo_spend.spender_tx_id` and the edge tables name a transaction by id, so a
deleted transaction's id must never be handed to another row. The migration
carries the old autoincrement high-water mark over to the new tables.

Rollback (`DeleteTransactionsAfterSlot`) deletes, for the transactions whose
application row is above the rollback slot: it clears the spends they recorded,
deletes their edges, their outputs (an imported output a rolled-back producer
had adopted goes with it, as before), their detail rows (`certs`,
`key_witness`, `plutus_data`, `redeemer`, `redeemer_data`, `redeemer_script`,
`witness_scripts`, `leios_transaction_context`) and their application rows, all
explicitly rather than through cascades; the identity row is then deleted unless
an output, a spend or an edge still names it. Deleting outputs
(`DeleteUtxos`) deletes the identity rows it leaves with no application row,
output, spend or edge, so identity rows an import created for producers that
were never applied do not accumulate. A transaction applied again after a
rollback takes a new id.

An insert of an output that is already stored returns `types.ErrUtxoConflict`
on every dialect, from the unique `(tx_id, output_idx)` violation. Keyset
cursors that name a transaction (the Blockfrost address-UTxO cursor, the MCP and
UTxO RPC paging tokens) still carry the 32-byte hash; the store resolves it to
the row id once per page, because ties on `(slot, block_index, output_idx)` now
order by the integer `tx_id`. A client that pages across the upgrade can see
one tie reordered once.

The migration builds `transaction_identity`, `applied_transaction`,
`utxo_identity` and the integer edge tables beside the old ones, copies in id
order in batches with integer joins (the producer of an imported output and the
spender hash of a spent one get identity rows first; an edge naming a hash with
no transaction row is dropped; a row whose `transaction_id` and `tx_id` hash
disagree keeps the linked producer and is logged), copies the input edges a
fixed number per batch, so an output named by many transactions cannot make a
batch unbounded, checks the row counts,
swaps the new tables in for the old ones and builds the secondary indexes before
it completes. SQLite and PostgreSQL make the swap in the runner transaction.
MySQL uses one atomic `RENAME TABLE` statement for both `utxo` tables, retains
the old table until the foreign keys and `transaction` columns are complete,
and resumes from either side of that rename after an interruption. It is
resumable from its cursor at every batch. PostgreSQL and MySQL keep
`transaction` in place and drop its columns after the copy. A database that ran
the unmerged `utxo-spender-tx-ids`,
`utxo-input-edge-tx-ids` or `utxo-producer-output-index` migrations has no
upgrade path and is resynced.

The stake-key lookup indexes `idx_utxo_staking_key` and
`idx_utxo_staking_amount` (`credential_tag`, `staking_key`, `amount`) include
only outputs with a non-NULL `staking_key` on SQLite and PostgreSQL. Enterprise
outputs cannot contribute to credential stake totals and need no entries in
these indexes. The upgrade builds the retained live-stake index immediately; the
simple stake-key index waits if a deferred rebuild is pending. A deferred
rebuild preserves both partial predicates. MySQL keeps full indexes.

A live per-credential sum reads `idx_utxo_staking_amount` and tests each output
against the spend table's primary key, `NOT EXISTS (SELECT 1 FROM utxo_spend s
WHERE s.utxo_id = utxo.id)`; spent outputs stay in the index but cost one probe
each. Spending an output therefore writes only `utxo_spend`: no `utxo` index
entry moves, and the spend lands at the end of `utxo_spend`'s primary key and of
`idx_utxo_spend_slot`, since output ids and spend slots only rise. Creating an
output writes nothing to the spend table. Rollback reads the spend rows above
the rollback slot through `idx_utxo_spend_slot` (`utxoUnspendAfterSlotQuery`,
`utxoStakeRefsDeletedAfterSlotQuery`, the spent-history slot range) and deletes
them. Address lookups use `idx_utxo_staking_key` and `idx_utxo_payment_key`,
and the as-of readers join by credential or by `utxo.id`. The script-locked
supply sum reads `idx_utxo_payment_script_amount`, which holds script outputs
only so that the exact-address lookups, which bind `payment_script`, are never
offered an index over it.

`dingo_database_sql_planner_stats_runs_total{trigger,result}`,
`dingo_database_sql_planner_stats_duration_seconds{trigger}` and
`dingo_database_sql_planner_stats_errors_total` report runs (`trigger` is
`startup`, `epoch` or `catchup`; `result` is `changed`, `unchanged`, `skipped`
or `error`). `plannerStatsRefreshEnabled` (environment
`DINGO_PLANNER_STATS_REFRESH_ENABLED`, default true) disables the whole
mechanism and exists only as an escape hatch.

MCP's `dingo://node/status` reports critical index availability separately from
background index maintenance and recorded post-backfill statistics. A pending
background rebuild alone does not make critical index readiness fail. These
fields describe metadata maintenance, not ledger synchronization or validation.

MCP's SQL tools validate the main SQL statement after CTE definitions and reject
mutations before execution. Read-only EXPLAIN and metadata PRAGMAs remain
supported. The tools use a separate read-only SQLite connection at the active
provider's resolved file location, exposed through the optional
`sqlstore.Store.SQLitePath()` capability. A metadata provider `dataDir` override
therefore also controls MCP's read target. Other backends and in-memory SQLite
return no file location. MCP owns the extra connection pool and closes it when
the API stops; it never borrows or closes the provider's pools. The SQL tools,
`get_asset_info`, `get_utxos_by_asset`, and raw-credential `get_utxos` have no
concurrency limit, asset-row scan cap or offset ceiling, and MCP does not refuse
reads based on the metadata `-wal` size. SQL row limits are enforced during iteration,
including PRAGMA results. Arbitrary queries and EXPLAIN use a dedicated borrowed
connection with `query_only` and SQLite limits: 64 KiB per value or encoded row,
64 KiB SQL, and 32 result columns. `sqlite_query` also rejects a response after
1 MiB of decoded cell data. Settings are restored before returning injected
connections to their pool. The SQL byte limit is also checked before
tokenization. Schema inspection binds table names through SQLite table-valued
PRAGMAs, including reserved identifiers such as `transaction`. UTxO and asset queries
keep outputs with no `utxo_spend` row; native-asset supply is summed from decimal quantities with
arbitrary precision. Asset pages order by UTxO ID and asset ID so policy-only
queries have a stable order even when one UTxO holds multiple matching assets.
Asset-name filters match one decoded byte sequence: hexadecimal input takes
precedence over literal UTF-8, whitespace is significant, and names are limited
to 32 bytes. Asset registry, mint-history, and CIP-25 query failures are
reported as errors rather than absent metadata. Governance detail queries honor
the same lifecycle filter as listings. The MCP table catalog reads column names
and declared types from the connected SQLite schema on each request; its db-sync
cheatsheet examples target the production metadata schema. Datum/script
resolution reads the API indexes: core mode does not populate them, while API
mode indexes inline and witness datums subject to retained/backfilled history.
MCP distinguishes database query failures from missing indexed hashes; neither
missing rows nor empty core-mode indexes prove absence on-chain. MCP governance
proposal lookups, listings, and vote tallies exclude rows with `deleted_slot`
set. Query and scan failures return tool errors, not empty proposal lists or
zero vote counts. These reads do not alter the schema or stored governance
state. With a ledger state, `get_epoch_summary`, `get_governance_state` and
`get_governance_proposal` read through the ledger's `LedgerDB`
(`GetEpochs`, `GetEpoch`, `GetEpochSummary`, `GetConstitution`, `LatestCommitteeQuorum`, `GetCommitteeMembers`,
`GetActiveDreps`, `GetDrepByCredential`, `GetGovernanceProposal`,
`GetAllGovernanceProposals`, `GetGovernanceVotes`) and print what the SQL reads
print. `get_epoch_summary`'s block count comes from the IndexerDB's
`block_nonce` rows on a node with an IndexerDB, and otherwise from
`GetBlockNoncesInSlotRange`, which covers only the window the ledger retains.
While the IndexerDB holds no `epoch` row, as on a fresh node before its first
epoch boundary, the tool answers from the ledger state instead. `LedgerDB` also carries `GetLatestEpochSummary`,
`GetPoolKeyHashesRetiredByEpoch`, `GetGovernanceProposalsRefundedAt` and
`GetPostSnapshotRewardCreditEvents`, which the in-process Koios parity source
reads through it. MCP exact-address UTxO queries use `Database.UtxosByAddressPage`: a
context-bound coordinated read transaction scans bounded candidate batches and
compares output CBOR before returning matches. The continuation cursor records
the last fully examined candidate, including nonmatches; deadlines can return
partial progress. Candidate scans skip native-asset loading. Existing nonpaged callers retain their pagination and matching semantics. See
the [MCP guide](docs/mcp/README.md#metadata-and-query-semantics) for page bounds
and live-state consistency semantics.

Validated API-mode blocks batch output-address rows, transaction address history,
key witnesses and metadata labels until block completion. UTxOs, assets, datums,
scripts and live stake remain visible after each transaction. The block-local
accumulator flushes before returning from block application; a flush failure
aborts the enclosing transaction. Providers without the optional validated-block
batch capability keep immediate index writes. Trusted replay retains its
chunk-owned accumulator and flush boundary.

Certified Leios closures batch API-only output-address rows with transaction
address history, key witnesses and metadata labels. UTxO rows, native assets,
datums, scripts and live stake changes remain visible before the next
transaction validates. SQLite can stage bounded plain-payment windows within a
mixed closure. An interior window needs at least 32 transactions; a final plain
suffix keeps complete-closure admission. Existing reference, output-byte,
freshness and input-relation limits still apply. An active payment window's
staged UTxOs, ordered stake changes and API rows flush inside the same SQL
transaction before the next window validates. Without an active overlay, API
rows stay queued until a later flush. Short or declined windows use immediate
UTxO writes. The final window flushes before commit; a later failure rolls back
all windows and their queued indexes together.

Blockfrost historical and governance reads are served from existing tables
through `HistoryStore` (`database/plugin/metadata/history_store.go`); migration
v47 only adds the `reward_stake_input (credential_tag, staking_key, epoch)`
index. Epoch totals sum `utxo` outputs and transaction fees over the epoch's
slot range. Output totals use exact database-side arbitrary-precision
aggregation and return a non-nil `*big.Int` from
`SumTransactionOutputsInSlotRange`; repeated transfers can exceed both signed
and unsigned 64-bit totals without exceeding the supply in any one output. The
Blockfrost response preserves the total as a decimal string. Totals count a
Leios closure transaction at its `leios_transaction_context` slot. The slot
range of epoch 0 also holds the genesis transactions, which
`SetGenesisTransaction` records at slot 0 in the synthetic block keyed by the
Byron genesis hash; db-sync keeps that block outside every epoch, so the
Blockfrost adapter subtracts that block's `GetBlockTransactionTotals` count
and output from epoch 0's. Output
aggregation selects normal transactions by their slot index and closure
transactions by their execution-slot index in disjoint branches before reading
outputs by transaction ID; it does not scan retained transaction history for a
single epoch. The exact arbitrary-precision sum includes valid outputs and
phase-2-invalid collateral returns, including spent outputs while retained.
Complete historical totals require API storage mode; a core node keeps no
spent outputs. Epoch and pool block lists read `block_nonce` joined to
`pool_opcert_sequence`. API storage mode keeps every non-checkpoint
`block_nonce` row for those lists (one row per block); core mode prunes them
outside the three-epoch nonce window, keeping each epoch's checkpoint rows. The
historical metadata backfill of an earlier release wrote a `block_nonce` row
for every block it replayed below the Mithril anchor, but not for the anchor
block itself, whose row the import seeded from the ledger state. The IndexerDB
block indexer writes a row for every block it indexes, with a NULL `nonce` for
a Byron block, which has no nonce function. An IndexerDB indexed by an earlier
release may lack the rows of its Byron blocks: at startup, before its writer
starts, the indexer service reads the Byron blocks through the IndexerDB tip from
the ledger's database and adds a row for each block without one, marking the
first block of each epoch as a checkpoint, then records
`indexer.byron_block_nonce_repair` in `sync_state`. A run that fails is logged,
the writer starts anyway, and the next startup retries it; once the marker is
recorded the repair does not run again. A database whose Byron blocks
still lack rows, after a backfill, also refuses a range starting
before the first indexed epoch, except for a single pool's block list
(`database.PoolBlockHistoryRetained`), since no pool produced a Byron block.
`database.BlockHistoryRetained` refuses a list whose range reaches a bootstrap
anchor until a completed backfill has left rows at or below it, or lies before
the epoch of the earliest non-checkpoint row
(`GetEarliestNonCheckpointBlockSlot`), so a database pruned before this rule
applied answers "not retained" rather than a short list. The epoch summary
(`/epochs/{number}`, `/next`, `/previous`) takes its block count and block
times from `block_nonce` too and answers "not retained" by the same rule;
`/epochs/latest` does not, so it keeps answering while a backfill runs. Pool
history adds a bootstrap snapshot's imported block counts for epochs at or below the Mithril
anchor, as the pool detail endpoint does. Account address totals sum lovelace
without a width bound. Epoch stakes, pool history and delegators, and account
stake history read the reward snapshot tables; the snapshot labelled E is the
distribution active in epoch E+1. Account MIRs, asset balances and address
totals read `move_instantaneous_rewards_reward`, `asset_holding`,
`asset_identity` and `utxo`. The
single-DRep detail read uses one context-bound read transaction after its
epoch-boundary wait, so cancellation covers every metadata query and all fields
come from one database view. The vote endpoints list every cast, not only each
voter's current vote: one row per `governance_vote_history` entry, so a revote
keeps its earlier casts. `GetGovernanceVotesPage` lists casts in db-sync's
order: by slot, by the cast transaction's `block_index` (joined through
`transaction.hash`), then in the ledger's order of a transaction's voting
procedures: voter kind (committee, DRep, stake pool), `voter_credential_tag`
descending (a script hash before a key hash), `voter_credential` bytes, then the
proposal's transaction hash and action index. History row ids are not used
until last, since a transaction's casts are written in map iteration order. A cast counts toward the tally (`counted`) only when it
is the voter's latest on the proposal and its DRep has not deregistered. Since
v48, `SetGovernanceVote` records each cast's transaction hash and `cert_index`
in the history, including a revote that repeats the value; a cast's `cert_index`
is its position among that voter's procedures in the transaction, ordered by
governance action id and counted from 0 for each voter, as db-sync's
`voting_procedure.index` is. A history entry written before v48 carries neither,
so the endpoint decodes the block at the entry's slot (`database.BlockBySlot`)
and matches it to the voter's valid casts on the proposal there. Those older
entries record a cast only when it changed the value or anchor, so the casts
fall into runs of one value, of which only each run's first cast was recorded,
and the first run goes unrecorded when it repeats the value from before the
block: the vote's entries at a slot are the first casts of its last runs, in
recording order, and each must carry the value its cast did. A vote's earliest
entries have no earlier value, so they record every run. The exception is the
entry migration v22 seeded for a vote that predated it, which copied the vote's
state after its last cast: it is the vote's earliest entry and the only one at
its slot, it lands on its block's final cast, and that block's earlier casts are
not listed. A seed is told apart from transition history when its block holds
more than one run of value, or when its slot is after the vote's `added_slot`; a
single run of repeated casts in the vote's first block fits both and answers
`404` "not retained". A revote that repeated the value before v48 is not listed.
When the block is not held, or no valid transaction in it carries the vote, the
endpoint answers `404` "not retained by this node" instead of omitting the vote
or inventing a transaction. Within one slot, casts list in insertion order,
which is the order the ledger applied them.

A filter on the voter kind alone (every committee cast that is not tombstoned
and whose proposal is not deleted) matches most of the history, so `GetGovernanceVotesPage` reads it in slot order instead of through
the voter index: the count scans `governance_vote_history` with `CROSS JOIN`
fixing the join order in SQLite, and the page first walks the
`transition_slot` index to the slots of its first and last casts, then orders
only the casts of those slots. A cold committee credential's casts select the
votes whose hot credential is `IN` its `auth_committee_hot` rows, which probes
the voter index once per authorized credential. Neither count joins the cast's
transaction, which matches at most one row.

Migration `v48` (`governance-vote-cast`) adds the nullable `tx_hash` and
`cert_index` columns to `governance_vote_history`; it backfills nothing, so
entries written before it leave both `NULL`.

Blockfrost asset-holder pages aggregate live quantities in metadata storage,
and historical Mesh balances aggregate address balances without materializing
the matching UTxOs. Blockfrost address-list pages use the exact address index
for SQL ordering and offset after API-mode startup backfill, avoiding CBOR scans
of earlier outputs on deep pages. The same read sums an exact address's balance.
It tests liveness on `utxo_address.utxo_id`, so SQLite probes `utxo_spend` from
each index entry and reads the `utxo` row only of a live output. A busy address
is mostly spent outputs: on Preview, one script address with 456,523 rows and 44
live ones read in 0.23-0.27 s instead of 0.74-1.14 s when every `utxo` row was
read before the spend probe. The probe per historical row remains. The page does
not count the address: its total
is exact only when the page reaches the end of the address. If that index is not
available, address listing retains the CBOR candidate scan. Historical
balance queries sum every matching row; they return `ErrTooManyUtxoResults`
only when the caller passes a positive row bound and the address exceeds it. `utxo_address`
keeps each UTxO's canonical rendered address as bytes so exact pointer and
bootstrap identities are available to both queries. Migration v42 adds the
table; API-mode startup backfills all retained
UTxOs in cancellable batches before APIs become available, records completion
in sync_state, and logs progress. Startup fails if an output CBOR cannot be
resolved. A failed backfill leaves completion unset, so the next startup
resumes from rows still missing an address. Core-mode nodes skip the backfill.
The completion key `dingo:utxo-addresses:backfilled` replaces the earlier
`dingo:asset-utxo-addresses:backfilled`, which covered only live asset-bearing
outputs, so an existing API-mode database runs the backfill once on its first
start after upgrade. The backfill runs inside database open: the node starts
no API, sync, or block processing until it has resolved and decoded the output
CBOR of every retained UTxO without an address row, so the pause grows with the
retained UTxO set. Rows the earlier backfill already addressed are skipped.
API-mode UTxO writes persist the address in the same metadata transaction;
core-mode writes omit this API-only relation.
SQLite uses an exact unsigned 64-bit aggregate that returns a fixed-width
decimal key; PostgreSQL and MySQL use decimal aggregation with an explicit
overflow check. Holder count and LIMIT/OFFSET page reads share the request's
read transaction and never hydrate unrelated output CBOR.

The blob-store reference can be replaced while the database is live.
`Database.SetBlobStore` installs the new store and returns the one it replaced
together with a drain func. Operations already in flight keep running against
the store they pinned: a `Txn` pins the blob store it opened on for its whole
lifetime and exposes it as `Txn.BlobStore()`, and blob work outside a
transaction brackets itself with `Database.PinBlob`. The drain func returns
once every operation pinned on the replaced store has finished, which is the
point at which that store may be closed — `SetBlobStore` never closes it, and a
caller that intends to close the replaced store must not install it again
before drain returns, because a second installation of the same store counts
its pins separately. The two production callers (`node.go` and
`node_lifecycle.go`, the latter on the live reconfigure path) install a
`bark.BlobStoreBark` wrapper over the store they were handed and keep it alive
inside the wrapper, so they have nothing to drain. `Database.Blob()` returns
the currently installed store without a pin, for callers that only need to
identify, wrap, or ask a whole-store question of it; it must be used within the
call that obtained it.

The Badger provider threads the host's stop context through its close path.
On-disk Badger configuration rejects compression with a zero-byte block cache
before the store opens, because Badger requires a block cache for compressed
tables. Core mode keeps both disabled by default; enabling compression also
requires a positive `blockCacheSize`.
Stopping periodic value-log GC prevents a successful rewrite from starting a
second pass. Badger does not expose cancellation for a rewrite already in
flight, so that rewrite drains through a one-time background close while the
provider returns the stop context error at its deadline. A later direct
`Close` waits for that same cleanup instead of starting a competing close.
Live restore and truncate treat this deadline as an unconfirmed drain and
request a supervised restart instead of reopening the same data directory
while the background close may still own it. `LedgerState.Close` preserves an
unconfirmed result across the subsequent normal shutdown call, which then
skips database and provider teardown until the supervised process exit.

Standalone command/bootstrap composition owns these stores through
`internal/plugins.DatabaseRuntime`. `OpenDatabase` returns either a live
runtime with a nil error or a nil runtime with an error, so conventional error
handling cannot leak provider resources. Callers close a live runtime.

`databasePath` (including its `CARDANO_DATABASE_PATH` environment binding and
the `--data-dir` flag) is the shared data-directory shortcut for both local
storage providers. `plugins.storage.blob.config.dataDir` and
`plugins.storage.metadata.config.dataDir` may override the paths independently;
when either is unset, that provider inherits `databasePath`.

File-backed SQLite sizes its page cache and memory map per connection role.
The single write connection gets a large page cache, because the page cache is
private to a connection and the writer re-reads the B-tree pages its inserts
touch. Read connections share pages through the memory map, which is backed by
the OS page cache, so each keeps a modest cache of its own and the read pool's
total does not grow by a large cache per connection. The defaults depend on
the store's storage mode. An API-mode store, which is the IndexerDB when one is
configured, takes the replay's writes during catch-up and serves the API's
reads, so it gets the larger write cache and memory map:

| Setting (`plugins.storage.metadata.config.*`) | Applies to | Core default | API default |
|---|---|---|---|
| `writeCacheSizeMb` | the write connection's `cache_size` | 128 MiB | 256 MiB |
| `readCacheSizeMb` | each read connection's `cache_size` | 32 MiB | 32 MiB |
| `mmapSizeMb` | every connection's `mmap_size` | 256 MiB | 1024 MiB |

Zero or unset selects the default; a value above 1048576 is refused. They are
set through YAML or the generic plugin environment variables, such as
`DINGO_PLUGINS_STORAGE_METADATA_CONFIG_WRITE_CACHE_SIZE_MB`. A SQLite IndexerDB
derives its configuration from the metadata selection, so it inherits any
value set there. SQLite allocates cache pages as it uses them, so a small
database does not reach these sizes. The in-memory database used without a
data directory does not apply them.

File-backed SQLite supports an optional
`plugins.storage.metadata.config.vacuumIntervalSeconds` setting. It defaults to
`0`, which disables space reclaim. A full `VACUUM` rewrites the file under
SQLite's database-wide write lock, and no connection choice avoids that lock: a
writer on any other connection fails with `SQLITE_BUSY` once its busy timeout
elapses, and ledger code does not retry it. The reclaim job therefore runs on
the single-connection write pool, where ledger writes queue in Go rather than
fail, and it keeps each hold short. The first run on a database whose
`auto_vacuum` mode is not `INCREMENTAL` sets that mode and performs one full
`VACUUM`, which holds the pool for the whole rewrite (minutes on a large
database). Every later run releases free pages with `PRAGMA incremental_vacuum`
in steps of 1000 pages and returns the connection to the pool between steps, so
queued writes run between steps. If a step does not reduce `freelist_count`, the
run stops with an error instead of continuing without progress. Incremental
vacuum returns free pages to the filesystem; it does not defragment the file.
The job runs on its own ticker and does not change the separate daily committee
authorization cleanup schedule.

The maintenance and VACUUM tickers wait their interval plus up to 10% random
jitter between runs, so they do not recur at the same offset every day. A run
that comes due while any connection in the shared SQL pool is in use is
postponed and rechecked after the shorter of the interval and one minute. For
PostgreSQL and MySQL, read and write handles share one pool, so read traffic can
also postpone a run. A job postponed ten consecutive
times logs a warning naming the job.

Dingo stores chain state in two sibling stores:

- The metadata store is a relational SQL database managed by the metadata
  plugins in `database/plugin/metadata/`. SQLite is the default backend and is
  always built. The `dingo_extra_plugins` tag adds operational PostgreSQL and
  MySQL providers using the same shared store, direct drivers, v1alpha1 schema,
  and dialect-specific migration locks. All providers retain
  `poolMaxOpenConns`, `poolMaxIdleConns`, and `poolConnMaxLifetime`.
- The blob store is a key/value object store managed by the blob plugins in
  `database/plugin/blob/`. The always-built plugin is `badger`; `gcs` and `s3`
  are optional and are built only with the `dingo_extra_plugins` build tag.

The PostgreSQL metadata provider defaults `sslMode` to `require`, so new
connections negotiate TLS unless an operator explicitly selects another mode
(for example, `disable` for a loopback-only database). This is an intentional
security-sensitive default change for existing deployments that omit
`sslMode`; remote PostgreSQL deployments must support TLS before upgrading.

Both PostgreSQL and MySQL also accept `statementTimeout` and `lockTimeout`,
bounding how long the server will run a single statement or wait for a row
lock before erroring. Both default to zero rather than an opinionated
non-zero value, so an existing deployment that never configures them keeps
today's behavior; an operator opts in explicitly. A zero value leaves the
underlying server setting at whatever its own default already is, which is
not uniformly "unbounded": for Postgres, `statement_timeout`/`lock_timeout`
both default to 0 (genuinely unbounded), so zero here matches that exactly;
for MySQL, `max_execution_time` likewise defaults to 0 (unbounded), but
`innodb_lock_wait_timeout` defaults to 50 seconds, so a zero `lockTimeout`
leaves MySQL's own 50-second wait in effect rather than making lock waits
unbounded. They are applied as session-level settings on every new
connection, not just the first one in the pool -- for Postgres, as
`statement_timeout`/`lock_timeout` DSN runtime parameters (values in
milliseconds, Postgres's own unit for these GUCs); for MySQL, as
`max_execution_time` (milliseconds; a MySQL server-side limit on top-level
read-only `SELECT` statements only, not writes) and
`innodb_lock_wait_timeout` (whole seconds -- that variable's native
resolution, so a configured value under one second rounds up rather than
silently becoming zero) session variables, issued via the
`go-sql-driver/mysql` `Config.Params` mechanism that re-applies them on every
new physical connection. Both are ignored when `dsn` is set explicitly,
consistent with `sslMode`/`timeZone`. A configured sub-millisecond
`statementTimeout`/`lockTimeout` (Postgres) or `statementTimeout` (MySQL)
rounds up to 1ms rather than truncating to zero (indistinguishable from
unset). MySQL additionally accepts `readTimeout`/`writeTimeout`, the
driver's own transport-level I/O deadlines per socket read/write -- not a
statement-level bound, and also zero/disabled by default.

PostgreSQL defaults `sslMode` to `verify-full`, requiring encryption and
verification of the server certificate and hostname. MySQL leaves local
loopback connections unchanged, but a provider-generated connection to any
other host defaults to `tls=true`, which requires encryption and verifies the
server certificate and hostname. Operators can set `sslMode` explicitly when
the server needs different behavior; an explicit `dsn` remains authoritative.

The providers open their direct database/sql drivers and return the shared
`database/plugin/metadata/sqlstore.Store`. Schema ownership is explicit:
versioned DDL lives under `database/plugin/metadata/sqlstore/migrations`,
fixed-shape queries and generated sqlc output are internal to `sqlstore`, and
models in
`database/models` are domain transfer types only; they do not define SQL
columns, relationships, indexes, or migrations. There is no ORM,
`AutoMigrate`, or provider-specific business-query implementation.

The initial full database schema release is `v1alpha1`, stored as integer
version 1 for migration ordering. A fresh full metadata store creates it from
embedded DDL. A partial IndexerDB profile instead uses its own version-1
restricted registry and never installs unrelated full-schema tables. Existing
unversioned metadata databases are intentionally rejected: the database/sql
cutover is a clean break, so users must remove the data directory (metadata and
blob stores) and resync from genesis. This keeps startup deterministic and
avoids carrying a large, fragile compatibility layer for obsolete schemas.
Reference inputs are stored in the `utxo_reference_edge` association
table (`utxo_reference_input` until schema version 61) so multiple transactions can reference one output; the legacy
single-column marker is not used by the new store. `v1alpha1` also creates the
`node_settings_gate` table described below: the schema is unreleased, so a new
table belongs in the initial version rather than in a version of its own.

Migration versions 1 through 75 are the released sequential history and remain
unchanged. The one later migration, `active-payload-indexes`, is listed in
`schemaVersions` with its SQL under `v76/<dialect>/`; its version comes from
`migrations.StableVersion` as an `int64`, which stays intact on 32-bit builds.
A migration added after it declares its `version`, `name`, and `after`
(predecessor) in a JSON manifest under
`database/plugin/metadata/sqlstore/migrations/migration-manifests/`, with SQL
under the matching `v<version>/<dialect>/` directory, so independent branches
add migrations without editing a shared registry list.
Migrations with the same predecessor are ordered by stable version, and each
predecessor is applied before its descendants. A database may already have one
such sibling applied when another is added; the runner retains the completed
migration and applies the missing sibling without replaying or reordering it.
Stored versions are validated by identifier, checksum, and predecessor state;
an incomplete migration requires its predecessor to be complete. Keep migration
names unique and never change a released migration's name, version, predecessor,
SQL, or backfill revision.

Collateral inputs are stored in the `utxo_collateral_edge` association table,
keyed by `(utxo_id, tx_id)` (`utxo_collateral_input` keyed by hash until
schema version 61). This is the authoritative many-to-many
relationship: one output can be collateral for multiple transactions, and
rollback removes only the association belonging to the rolled-back
transaction. Migration `v14` copies non-NULL legacy
`utxo.collateral_by_tx_id` markers before new writes use the association table;
the copy is idempotent and applies equally to SQLite, PostgreSQL, and MySQL.
Because the legacy scalar overwrote earlier owners, `v14` cannot reconstruct
those discarded edges. The blob store may still retain transaction/block CBOR,
but migrations do not parse it; recovering such history requires an explicit
chain reindex/resync before it can be represented in this table.

The v1alpha1 schema also includes
`idx_pool_opcert_sequence_pool_sequence` (see `pool_opcert_sequence` below).
It is created as part of the initial schema on fresh databases.
Trusted replay can defer `idx_pool_opcert_sequence_pool_sequence` during bulk
loads; `idx_pool_opcert_sequence_slot` stays resident for the epoch block
counts. MySQL rebuilds the composite index with the schema's
`pool_key_hash(255)` prefix.

Migration `v2` (`leios-key-registration`, integer version 2) is the first
real post-release migration: it additively (`ALTER TABLE ... ADD COLUMN`)
adds `leios_key_public` and `leios_key_possession_proof` to `pool` and
`pool_registration` (see the Pools section below). Only a SQLite
`expand.sql` is checked in; the shared migration registry translates it to
PostgreSQL/MySQL DDL the same way it does for `v1alpha1`.

Migration `v3` (`token-registry-metadata`, integer version 3) creates the
`token_registry_entry` table and its unique `subject` index for the CIP-26
off-chain token registry sync (see the Off-chain Metadata Cache section
below). Like `v2` it ships only a SQLite `expand.sql`. `subject` is a `TEXT`
column, which MySQL cannot index without a prefix length; the registry's
translation derives that `(255)` prefix from the `CREATE TABLE` carried in the
same migration, so the table definition and its index have to stay together in
`v3`.

Migration `v4` (`account-import-baseline`, integer version 4) creates the
`account_import_baseline` table (see the Accounts section below) and backfills
it from the existing `account` rows whose `created_slot` is 0 that have no
account certificate at all. Like `v2` and `v3` it ships only a SQLite
`expand.sql`. `staking_key` is a `blob` inside the composite primary key, so
MySQL needs the same `(255)` prefix the registry derives from the
`CREATE TABLE` in this migration; it is declared `NOT NULL` because the
baseline is only ever read back by equality on the credential, which no NULL
key can match, and a legacy `account` row with a NULL `staking_key` is
therefore skipped rather than backfilled.

The certificate filter is the reason the backfill is narrower than
`created_slot = 0`. Once any certificate has been applied to an imported
account, `updateCertificateAccount` has overwritten `pool`, `drep`, and
`drep_type` on the live row and set `added_slot` to the certificate's slot
while leaving `created_slot` at 0, so those columns describe the certificate
rather than the import. Recording them would claim a provenance the row does
not have: a rollback to before that certificate would restore its pool or
DRep, and a baseline slot bumped past an earlier deregistration would let the
virtual registration outrank it and mark a deregistered credential active. The
pre-certificate values are not recoverable — the snapshot they came from is not
retained, and a delegation certificate records only the pool the account moved
to — so such an account is left with no baseline, which keeps the derivation
from its real certificate history and leaves `pool`/`drep` exactly where a
pre-`v4` rollback left them. The filter reads the ten `accountWitnessTables`
certificate tables the restore path itself consults, one `NOT EXISTS` each,
through their `idx_*_credential` indexes.

Both statements are re-runnable after an interrupted upgrade: the table uses
`CREATE TABLE IF NOT EXISTS`, and the backfill filters rows already present
with a `LEFT JOIN` rather than a `NOT EXISTS` subquery, because MySQL rejects a
subquery over an `INSERT`'s own target table but permits that table in the
`SELECT`'s `FROM` clause. The `NOT EXISTS` clauses are unaffected by that
restriction, since they read tables other than the `INSERT`'s target. The
backfill scans `account` once with no index on `created_slot`; on an imported
database most rows match, so a scan is the access path either way, and each
matching row costs ten indexed certificate probes.

Migration `v5` (`leios-snapshot-keys`, integer version 5) additively adds the
nullable `leios_key_public` and `leios_key_possession_proof` columns to
`pool_stake_snapshot`. The SQLite `expand.sql` is translated by the shared
registry to PostgreSQL `BYTEA` and MySQL `BLOB`, so every metadata provider has
the same stored shape. Existing snapshot rows deliberately remain NULL: the
key registered in the current `pool` row cannot prove which key was effective
at an older boundary, so the migration never backfills historical rows from
live pool state.

Migration `v6` (`governance-ratification-history`, integer version 6) adds
`governance_proposal_ratification_history`. Each row records the exact
ratification state after a transition, keyed by proposal and transition slot;
a clear transition stores NULL marker values. The migration backfills every
existing paired ratification marker at its recorded `ratified_slot`. Runtime
rollback first removes transitions after the rollback point, then restores the
proposal from its latest remaining history row (or to pending when none
remains). The append-only lifecycle sequence makes repeated clear/re-ratify
cycles rollback-safe and survives restart on all SQL metadata providers.

Migration `v7` (`account-import-deposit`, integer version 7) adds
`account_import_baseline.deposit_amount`. Existing baselines stay NULL because
their imports discarded the value and substituting today's protocol parameter
would invent history.

Migration `v8` (`committee-credential-tags`, integer version 8) adds the
key/script credential tag to `committee_member`, `auth_committee_hot`, and
`resign_committee_cold`, plus the hot-credential tag to
`auth_committee_hot`. It also records each member's `term_start_slot`,
backfilled from `added_slot` for existing rows. Existing credentials default
to key hashes. The migration replaces hash-only member uniqueness with
`(cold_credential_tag, cold_cred_hash, added_slot)` and adds tagged cold/hot
lookup indexes. Key and script credentials with the same hash remain distinct,
while removal and later re-election create rollback-safe membership history on
SQLite, PostgreSQL, and MySQL. Authorization and resignation queries are
bounded by the selected member term: a resignation recorded at or after the
term's start slot marks that member resigned. Resignation therefore carries
forward into a later renewal of the same membership rather than being cleared
by it, matching cardano-ledger, where committee state is keyed by cold
credential with no term component and an enacted `UpdateCommittee` retains the
existing entry for a member that is still in the committee it enacts
(`Map.intersection` in the Conway EPOCH rule). A resigned member cannot
authorize a hot key until it is removed from the committee and elected again.

Committee validation derives its authority signal from the include-deleted
member set and the loaded Conway genesis. Genesis initialization seeds a
nonempty genesis committee. Removal is a soft delete, so a committee emptied
by a NoConfidence enactment still has rows carrying `deleted_slot` and remains
authoritative. An explicitly empty genesis committee is also authoritative,
without requiring a sentinel row. Certificate and voter membership checks
remain enforced in both empty states. No rows without an empty genesis
declaration do not establish authority; validation cannot infer non-membership
from missing state. A completed Mithril import whose snapshot slot
(`mithril_ledger_slot`) is in Conway or later makes its committee set
authoritative: startup does not seat a genesis member missing from that set,
because the member was removed before the snapshot. It records the member as
soft-deleted at slot 0, so committee history is non-empty even when the
snapshot has no committee (NoConfidence), and no rollback restores it. When
the snapshot epoch starts after slot 0, a live slot-0 row for a genesis
credential can only be a seat an earlier startup inferred, so startup
soft-deletes it at slot 0 as well. The era is read at the snapshot slot, not
the current tip, so a pre-Conway snapshot retains the genesis members for the
later hard fork even after the node has synced into Conway. A failed database
lookup still fails closed, even with an empty genesis committee.

Migration `v9` (`committee-term-start-presence`, integer version 9) adds
`committee_member.term_start_slot_set`. Existing rows are marked present
without changing `term_start_slot`, including a valid zero. New writes persist
the presence bit so slot zero remains distinct from a legacy caller that omits
the term start and falls back to `added_slot`.

Migration `v10` (`reward-seed-failure`, integer version 10) creates the
`reward_seed_failure` table. An imported reward basis that cannot be persisted
records its bounded failure reason and capture slot there, so the later reward
boundary reports the durable import cause instead of guessing that the basis
predates bootstrap. Successful seeding clears the marker, and rollback removes
markers captured after its target slot.

Migration `v13` (`pointer-address-stake`, integer version 13) adds
`utxo_pointer`. It records the certificate position a pointer address names so
stake held at such an address can reach its credential.
Rows are written only for outputs applied after the upgrade: the `utxo` table
stores no address bytes, so a database synced earlier keeps understating pointer
stake for its existing outputs until it is resynced or the rows are rebuilt from
the output CBOR in the blob store.

Migration `v14` (`collateral-transaction-associations`, integer version 14)
adds `utxo_collateral_input` and backfills one edge per non-NULL legacy
`utxo.collateral_by_tx_id`. The scalar column held a single owner, so a UTxO
used as collateral by more than one transaction kept only the last writer and
rollback of that writer discarded the association for the others.

Migration `v16` (`governance-proposal-optional-anchor`, integer version 16)
makes `governance_proposal.anchor_url` and `anchor_hash` nullable on every SQL
provider. SQLite rebuilds `governance_proposal` and its ratification-history
table because it cannot drop the existing `NOT NULL` constraints in place.
The runner disables SQLite foreign-key enforcement before starting the expand
transaction, commits the complete rebuild and its phase advance together, and
restores the connection's original foreign-key mode with an independent bounded
context even when the migration context was canceled. A failed rebuild therefore
leaves the original tables intact and a retry still begins from `expand`.

Migration `v19` (`asset-name-hex-column-drop`, integer version 19) drops
`asset.name_hex` and its `idx_asset_name_hex` index -- the first migration to
remove rather than add schema. `DROP INDEX` runs before `ALTER TABLE ... DROP
COLUMN`: SQLite refuses to drop a column an index still references. Unlike
every prior migration's `ADD COLUMN`/`CREATE TABLE`/`CREATE INDEX`, neither
statement is naturally idempotent on replay, so the runner gained matching
"already applied" guards for a dropped column/index alongside its existing
duplicate-column/duplicate-index guards for `ADD COLUMN`, confirming absence
against the live schema before swallowing the error.

An `ADD COLUMN` duplicate-column error is accepted as an already-applied
statement only when the existing column matches the declared type,
nullability and default. The lookup is bound to the migration's own schema
(PostgreSQL resolves the table through the connection's `search_path`, MySQL
through `DATABASE()`). A definition carrying any other constraint (`UNIQUE`,
`CHECK`, `REFERENCES`, ...) cannot be read back from the catalog and is never
accepted.

Migration `v21` (`asset-amount-fingerprint-index-drop`, integer version 21)
drops `idx_asset_amount` and `idx_asset_fingerprint`, carrying no column drop:
`asset.amount` and `asset.fingerprint` are genuinely read and returned via the
blockfrost/mesh API adapters, only their indexes back no predicate.
`DROP INDEX IF EXISTS` is natively idempotent on SQLite and PostgreSQL replay,
so only MySQL's translated `DROP INDEX <name> ON <table>` form reaches the
runner's existing, already-generic "already applied" guard.

Migration `applied-transaction-block-identity` (identifier derived from its
name, after `epoch-start-slot-index`, declared in `migration-manifests/`)
stores each block hash once. The expand phase creates `block_identity` and adds
`applied_transaction.block_id`. A resumable backfill reads `tx_id` ranges of
50,000 rows; each batch inserts the range's distinct block hashes, in order of
their first transaction, then sets `block_id` from the dictionary, and commits
both with its cursor (the last `tx_id`). The last batch fails the migration
while any row that has a `block_hash` has no `block_id`. The contract phase
creates `idx_applied_transaction_block_id`, drops
`idx_applied_transaction_block_hash` and then drops the `block_hash` column,
which SQLite refuses to do while an index names it. A replay that finds the
column gone treats the backfill as finished. The old index leaves the deferred
manifest and the new one takes its place. The index
v61 builds on `block_hash` is left in that migration and dropped here, so an
upgrade from before v61 builds it once and removes it.

Migration `v73` (`asset-identity-holdings`, integer version 73) replaces the
per-output `asset` table with `asset_identity` (one row per distinct
`(policy_id, name)`) and `asset_holding` (one row per output and asset,
`WITHOUT ROWID` on SQLite; the clause is SQLite-only and is stripped for
PostgreSQL and MySQL). The expand phase creates both tables and
`idx_asset_holding_asset_id`. A resumable backfill copies the legacy rows in
`asset.id` ranges of 50,000: it inserts the range's distinct identities, then
the holdings joined to `utxo` and `asset_identity`, and commits both with its
cursor (`last_id`, `scanned`, `copied`, `orphans`, `merged`, `coalesced`, which
the migration log prints after each batch). `amount` is copied verbatim as
text, including `NULL` and text that is not a canonical decimal. The final
batch fails the migration unless the cursor accounts for every legacy row and
`asset_holding` holds exactly the rows copied, so the contract phase, which
runs `DROP TABLE asset` and with it `idx_asset_unique`, `idx_asset_policy_id`
and `idx_asset_utxo_id`, never drops a source that was not fully copied.

- A legacy row with a `NULL` `policy_id` or `name` is stored with the empty
  value and counted in `coalesced`. The API renders a `NULL` and an empty name
  identically, so responses do not change, but a MemPack-imported output whose
  asset name was stored as `NULL` now matches an empty-name lookup.
- A legacy row whose `utxo_id` is `NULL` or names no `utxo` row is dropped and
  counted in `orphans`: the new table's `NOT NULL` constraint would refuse a
  `NULL` `utxo_id`, and its foreign key a dangling one.
- Rows that land on one `(utxo, policy, name)` (a `NULL` name and an empty name
  of one asset on one output) merge when their amount text is identical, and
  fail the migration when it differs.
- The migration builds `idx_asset_holding_asset_id` itself and never drops it
  (migration `asset-holding-deleted-slot` later replaced it with an index that
  also led with the output's spend slot, and migration `utxo-spend-rows`
  restored `idx_asset_holding_asset_id`).
  A pending `metadata_indexes_pending` marker left by an interrupted bulk load
  does not change that; `idx_asset_policy_id` leaves the manifest because its
  table is dropped.

Measured on a Preview SQLite database bootstrapped from Mithril (epoch 1476,
1,472,619 legacy asset rows):

| Measure | `asset` | identities + holdings |
| --- | ---: | ---: |
| Asset tables and indexes | 77,415 pages (317 MB) | 24,984 pages (102 MB) |
| Database pages in use | 387,299 | 334,867 |
| WAL frames per block, 3 runs of about 2,000 blocks | 17.59, 17.11, 18.48 | 15.66, 16.74, 17.79 |

The migration copied every row into 487,298 identities with no orphans or
merges in about 10 seconds, with a peak WAL of 62 MB. The dropped table's pages
stay on the freelist until `VACUUM`, so the file does not shrink. Preview
outputs carry few assets per block, so the WAL difference there is within
run-to-run spread; the reduction grows with assets per output. Query plans for
the asset reads show no full scan of either table.

Writers create identities on demand: a per-row insert writes the holding when
the identity exists and otherwise inserts the identity (`ON CONFLICT DO
NOTHING`) and retries once; a batched flush selects the distinct assets,
inserts the missing identities in `(policy_id, name)` order, selects them again
(locking, on PostgreSQL and MySQL, so a concurrent writer's committed row is
seen), then inserts the holdings in `(utxo_id, asset_id)` order. No identity id
is cached between statements, since a rolled-back transaction would leave a
cached id naming a row that was never committed. Concurrent writers that create
the same identity converge on PostgreSQL; on MySQL InnoDB aborts one of them
with a deadlock that only a retry of the whole transaction recovers from. The
node runs one metadata writer.

Every hot asset read resolves the asset through the `asset_identity` unique
key and reads its holdings through `idx_asset_holding_asset_id` or the
`(utxo_id, asset_id)` primary key; `TestAssetReadsNeverScanAssetTables` fails
on a plan step that scans either table.
`TestAssetHoldingInsertsDirtyFewPages` compares WAL frames per commit against
a table shaped like the legacy `asset` table over the same rows.

The change is forward-only and breaks external SQL that reads `asset`: the
`asset` table, its `fingerprint` and `id` columns and its indexes no longer
exist. Join `asset_holding` to `asset_identity` instead, and compute a
fingerprint with CIP-14 (bech32 of the blake2b-160 hash of the policy id and
name).

Migration `v22` (`governance-vote-history`, integer version 22) creates
`governance_vote_history`, the same rollback-journal pattern `v6`
(`governance-ratification-history`) established for proposal ratification,
applied to vote replacement instead. Like `v6` it ships only a
SQLite `expand.sql` and backfills one history row per pre-existing vote from
its current value, guarded by a `LEFT JOIN ... WHERE history.id IS NULL` so a
replayed migration does not duplicate the backfilled row.

Migration `v23` (`committee-zero-quorum`, integer version 23) converts legacy
committee quorum rows whose value is `0` into SQL NULL. Those rows were written
as NoConfidence clear markers; new clear markers use NULL, leaving numeric zero
available as a valid enacted UnitInterval threshold.

Migration `v26` (`leios-key-registration-effective-epoch`, integer version
26) adds the nullable registration-effective epoch to pool stake snapshots.
Migration `v27` (`leios-imported-key-age-unknown`, integer version 27) marks
imported pool registrations whose source registration slot is unavailable, so
the synthetic import slot cannot restart a key's protocol TTL.
Migration `v28` (`leios-key-registration-epoch`, integer version 28) stores an
imported registration's effective epoch when the reference state provides it.
Migration `v29` (`leios-snapshot-registration-epoch-backfill`, integer
version 29) restores snapshot key epochs from matching known registrations and
retained epoch history. It leaves genuinely unknown imported ages NULL.
Migration `v30` (`reward-account-output-folded`, integer version 30) adds the
per-output marker that keeps reward credits from being counted again after
they are written into `account.reward`.

Migration `v31` (`reward-credit-round-table`, integer version 31) moves pending
reward-credit round state from the metadata JSON list into an indexed table.

Migration `v32` (`reward-pool-leader-deficit`, integer version 32) adds
`leader_reward_deficit` to `reward_pool_output` so calculated Dijkstra reward
rounds retain the magnitude of negative leader rewards.

Migration `v33` (`governance-proposal-order`, integer version 33) adds the
`governance_proposal_order` companion table and backfills it from each
proposal's stored transaction.

Migration `v35` (`account-drep-clear-history`, integer version 35) creates the
rollback journal used for PV10 dangling-DRep clears and DRep deregistration
clears. It cannot reconstruct clears that happened before the migration. An
older database that has already crossed PV10 can continue only when a complete
Mithril account baseline at or after that boundary supersedes the unavailable
PV10 clear history; otherwise the upgrade fails and requires a resync.

Migration `v36` (`committee-hot-authorization-prune-order`, integer version
36) adds a tagged cold-credential index ordered by descending `added_slot` and
`certificate_id`. Batched pruning can select superseded rows in order without
sorting the full authorization history for that credential.

Migration `v37` (`drep-expiry-history`, integer version 37) records DRep expiry
changes by slot so LocalStateQuery can answer DRep state at an acquired point.

Migration `v38` (`pool-relay-type`, integer version 38) records the relay
constructor on each pool registration, preserving the distinction between
single-host and multi-host name relays when returning pool parameters.

Migration `v39` (`midnight-rollback-journal`, integer version 39) adds the
`midnight_candidate_removals` and `midnight_epoch_transitions` rollback
journals.

Migration `v40` (`drep-dormancy-state`, integer version 40) adds the
idempotence marker for dormant-expiry boundaries and a singleton
counter/history for consecutive no-proposal epochs. Boundary increments and
proposal-driven resets are journaled for rollback; proposal-driven resets run
before certificate processing, and snapshot import initializes the counter
from parsed ledger state.

Migration `v41` (`drep-delegator-state`, integer version 41) adds
`drep_delegator`, a rollbackable reverse index of stake credentials recorded
in each active DRep’s ledger delegator set. Its backfill and PV10 transition
follow the ledger’s active account delegation rules, and the schema preserves
reverse delegators imported from cert-state snapshots.

Migration `v44` (`committee-renewal-term-start-repair`, integer version 44)
changes no schema. Its backfill repairs `committee_member.term_start_slot` on
rows written by an `UpdateCommittee` enactment that renewed a seated member
before enactment preserved that member's term start; the fresh stamp hid the
member's still-valid hot-key authorization, and such rows are normally beyond
the rollback window. For each tagged cold credential, rows are walked in
`added_slot` order. A row whose `added_slot` equals its predecessor's
`deleted_slot` replaced a seated member in place, because `SetCommitteeMembers`
soft-deletes the live row at the new row's `added_slot`. When an
`UpdateCommittee` proposal with stored action CBOR was enacted at that slot,
the row was written by a renewal and takes the predecessor's (already
repaired) term start. Among enactments the shape is unambiguous: one action
cannot both remove and re-add a credential, and committee enactments delay any
further enactment in the same epoch. A row added after a gap followed a
removal or `NoConfidence` and keeps its own term start. A Mithril import that
runs over an existing database writes the same replace-in-place shape at the
snapshot anchor and deliberately starts a fresh term there, sometimes beside an
imported `UpdateCommittee` it records as enacted at the anchor. Enactment runs
at the boundary slot and stamped a term start earlier than it, while the import
stamps the anchor itself, which never exceeds the `mithril_ledger_slot`
recorded for the latest import. A row whose `term_start_slot` is not below its
`added_slot` and whose `added_slot` is at or below that recorded slot is
therefore left alone. Above it, or on a database that never imported a
snapshot, such a row is a renewal that migration v8 backfilled to its
`added_slot`, so it is repaired.
Batches page by tagged cold credential so a chain of renewals is never split.

v44 repairs renewals only. Before enactment took the later of the proposal's
slot and the closing epoch's first slot, a credential new to the committee or
rejoining was stamped with the proposal's `added_slot` alone. v44 does not
repair those rows, and a renewal chain it repairs inherits that start, so such
terms still differ from a replay until the database is resynced.

Migration `v45` (`script-redeemer-reference-index`, integer version 45) adds
`redeemer_script` and `utxo_reference_script`, which back the Blockfrost script
redeemer and reference-UTxO listings. Both exist only in API storage mode and
are filled as transactions are applied, so a database that predates the
migration lists only the transactions and outputs applied after it, until a
historical backfill replays the older ones.

Migration `v49` (`opcert-counter-unsigned-order`, integer version 49) shifts
existing operational-certificate counters by `-2^63`. The store flips the
counter's sign bit at its SQL boundary, so signed `INTEGER`/`BIGINT` ordering
matches the ledger's complete `uint64` domain while public values remain
unchanged.

The upgrade runner owns a `schema_migrations` row per migration
with `version`, stable `name`, SHA-256 `checksum`, `phase`, opaque `cursor`,
`dirty`, Unix-millisecond `started_at`/`updated_at`, and nullable
`completed_at`. Phases are `expand`, `backfill`, `contract`, and `complete`. The
runner marks a phase dirty before work, executes idempotent DDL, and commits
each data batch and cursor checkpoint in the same transaction. SQLite also
commits each expand DDL set and its phase advance in one transaction. The runner
only marks a version complete after contract/index DDL succeeds. Completed
checksum drift, missing predecessors, unknown phases, inconsistent completion
state, and a database newer than the binary are hard startup errors. File-backed
SQLite uses a cross-process lock file and in-memory SQLite uses a process lock. Store
readiness remains false until the locked, offline run succeeds. PostgreSQL/MySQL
advisory locks are connection-owned for the complete migration run. Optional SQLite
VACUUM receives the provider stop context. The SQLite driver requests
`sqlite3_interrupt` when an `ExecContext` or `QueryContext` context is canceled.
A progress callback retains cancellation observed before execution, so
cancellation during parameter binding is not lost when SQLite starts its first
active statement. SQLite exits when execution reaches an interruptible point;
this does not bound blocking I/O or user-defined callbacks. Shutdown can still
reach its deadline before an active VACUUM callback exits; a later close call
can wait for that callback to drain.

The Go model `models.Block` has `TableName() == "block"`, but it is not migrated
into the metadata database. Blocks are stored in the blob store. SQL rows refer
to blocks with `slot`, `block_hash`, and other hash columns. `Block.Decode` is
Leios-aware for Conway-tagged blocks (`ledger.BlockTypeConway`): it calls
`DecodeConwayBlock` (`database/models/leios_block.go`), which tries gouroboros'
strict Conway decoder first and only falls back to reconstructing a
Leios-extended block when strict decode fails. This is detection-based, so the
Musashi prototype's Conway-tagged blocks (block type 7 carrying a 12-field
Leios-extended header body) decode from stored CBOR while real Conway networks
(mainnet/preprod/preview) are unaffected. Dijkstra decoding also accepts the
earlier four-component block body retained in Musashi history: it maps the
body's invalid-transaction index set onto the current per-transaction validity
flags for typed access while retaining the original block and body CBOR. Both
compatibility decoders preserve the original wire bytes, so `Block.Cbor()`
returns the verbatim block and any `DOFF` byte offsets recorded against the
stored block CBOR stay valid.

## API Surface

Genesis CBOR presence queries return `(bool, error)`: only a missing key or an
exhausted, error-free iterator means absence. Backend errors reach ledger
startup instead of triggering genesis creation.
Synthetic genesis is identified by its ID-zero metadata, not merely its slot:
genuine Byron slot-zero blocks are not a network mismatch. A different stored
synthetic genesis hash rejects startup rather than creating a second baseline.
Block-range backfill rejects invalid iterator items instead of skipping data.

Use the Go APIs when code runs inside Dingo:

- `database.Database` in `database/database.go` owns both stores and exposes
  `Blob()`, `PinBlob()`, `SetBlobStore()`, `Metadata()`, `Transaction()`,
  `BlobTxn()`, `MetadataTxn()`, `StorageMode()`, and `Close()`. `Blob()`,
  `PinBlob()`, and `SetBlobStore()` are the only readers and writer of the
  installed blob store; see "Storage provider ownership" for the pin/drain rules
  that make replacement safe.
- `database.CborCache()` returns the `TieredCborCache`. Its cold-path entry
  points `ResolveUtxoCbor(txId, outputIdx, txn ...*Txn)` and `ResolveTxCbor(txn
  *Txn, txHash)` take the database transaction, not a bare `types.Txn` handle:
  an optional transaction makes uncommitted writes visible, and the cold read
  has to run against the store that transaction was opened on rather than
  whichever store is installed when the resolve happens. A resolve through a
  read-write transaction populates the shared hot UTxO cache only when a fresh
  read snapshot holds the identical stored value, so a UTxO row staged by the
  open transaction (and therefore subject to rollback) never reaches the shared
  cache while rows committed before the transaction began are still cached.
  `Database.ResolveUtxoCborWithRecovery(txId, outputIdx, txn)` wraps
  `ResolveUtxoCbor` for a caller that only has a bare ref (not a `*models.Utxo`
  already loaded via `GetUtxo`) and must not silently treat a recoverable
  missing blob as absent: on `types.ErrBlobKeyNotFound` it falls back to the
  same producing-block reconstruction `loadCbor` performs for
  `UtxoByRef`/`IterateLiveUtxos`, returning `ErrUtxoCborUnavailable` only once
  that recovery itself confirms the CBOR cannot be rebuilt.
- `database.UtxosByAddressBoundedPage` uses ascending keyset batches to cap
  candidate rows and retained output CBOR while preserving a resumption cursor.
  It skips native-asset hydration because callers decode the original output
  CBOR, and it checks cancellation between SQL, blob, and decode steps. A
  query's `OutputFilter` is applied to each decoded candidate after the address
  check; the cursor advances over the candidates it rejects, as over coarse
  address siblings. A caller's transaction may be passed so the page shares
  its read snapshot.
  `UtxosByAddressPage` shares the same scan without a byte cap for internal
  callers that impose their own output bound. `database.ScanUtxosByAddress` runs
  the same bounded pages to exhaustion inside one read transaction, calling a
  visitor per page and returning the tip read in that transaction, so every page
  and the tip share one snapshot (SQLite WAL read snapshot, REPEATABLE READ on
  PostgreSQL and MySQL, a Badger read transaction for blob CBOR) and a block
  applied mid-scan neither duplicates nor drops an output. The transaction stays
  open while the visitor runs; on SQLite a long scan delays WAL checkpointing
  until it ends.
- `database.IterateLiveUtxoRefs` binds each SQL scan to
  the call context even when the caller supplies a longer-lived transaction.
  This preserves the transaction snapshot while allowing a per-query deadline to
  interrupt enumeration.
- `database.Txn` in `database/txn.go` coordinates sibling metadata/blob
  transactions. A write commit commits the blob transaction first, flushes
  it, then commits metadata. `Txn.BlobStore()` returns
  the blob store the transaction was opened on — the store its `Blob()` handle
  belongs to, and the one every blob call inside the transaction must use.
  Acquired LocalStateQuery views anchor their live ledger-set snapshot before
  the coordinated metadata/blob snapshot resumes commits. The view retains
  that set snapshot until its read transaction finishes. Committed changes
  awaiting application cause acquisition to release and retry the snapshot
  inside the caller's deadline, so the set's journal also contains them.
  An additional-store snapshot failure releases the
  database snapshot and rejects acquisition.
  `Txn.IsCommitted()` waits for an in-progress commit to publish its result;
  only the coordinated snapshot anchor uses the non-blocking
  `Txn.CommitPublished()` observation under the commit-phase barrier.
  A contended live-set snapshot lock drops the database snapshot and retries
  within the acquisition deadline, and a provider panic releases that lock
  while unwinding. Query views over the set require snapshot and historical-read
  capabilities, and acquisition verifies that the snapshot's journal reaches
  the requested point before it succeeds. A historical child releases its
  parent borrow on construction errors and panics as well as on close.
- `metadata.MetadataStore` in `database/plugin/metadata/store.go` is the
  compatibility composition of the SQL-facing capabilities. New components
  should accept the narrowest one they use rather than the composition.
  Cross-cutting: `LifecycleStore` (close), `SettingsStore` (singleton
  database/node settings and gates), `TxnStore` (creates the
  `database/types.Txn` read and write handles), and `SlotRangeStore` (the
  small aggregate surface used by API adapters). Storage domains:
  - `UtxoStore` — the UTxO set, its spent-output history, and the address,
    credential, and asset lookups over it.
  - `TransactionStore` — chain transactions, their metadata, and the address
    and metadata-label indexes derived from them. Not `TxnStore`.
  - `CertificateStore` — the `certs` table and its per-type detail tables,
    MIR certificates, genesis delegations, and the per-credential
    certificate-history readers.
  - `EpochStore` — the `epoch` table.
  - `GovernanceStore` — governance proposals and votes, the constitutional
    committee and its quorum, DReps including voting power and activity, the
    constitution, and the rollback deletes for those tables.
  - `StakeSnapshotStore` — epoch-boundary pool stake snapshots, the epoch
    summaries computed from them, and historical per-boundary stake.

`SettingsStore` node settings/gate reads and writes accept `context.Context`.
The IndexerDB's startup passes that context through to SQL, including
conditional gate insertion transactions. The ledger's settings are not in SQL;
see "Node settings" below.


  Accounts, pools, rewards and live stake, protocol parameters, block nonces,
  datums and scripts, assets, treasury/reserves and donations, Midnight
  indexer state, sync state, and backfill checkpoints remain composed while
  their SQL ports are completed.
- `blob.BlobStore` in `database/plugin/blob/store.go` is the blob-facing
  interface. It provides raw `Get`/`Set`/`Delete`/iteration plus block, UTxO,
  transaction, signed-URL, and tombstone methods.
- `types.Txn`, `types.BlobIterator`, `types.BlockMetadata`, and blob key helpers
  live in `database/types/`.

Direct SQL users should treat this document as a map of the metadata store. The
blob store remains the source of block CBOR, UTxO CBOR, and transaction
CBOR/offset bytes.

### Testing storage plugins

`internal/test/storagetest` is a shared conformance suite that every blob and
metadata plugin runs against, so `badger`/`aws`/`gcs` (blob) and
`sqlite`/`mysql`/`postgres` (metadata) are all checked against the same
`BlobStore`/`MetadataStore` contract instead of each plugin inventing its own
CRUD test shape -- including a large-payload round-trip, an operation-timeout
bound, one empty-state read through each extracted domain interface's
narrowed handle plus a constitution round trip through `GovernanceStore`, and
(as standalone per-plugin tests) unreachable-endpoint, bad-credential, and
Stop/Close resource-cleanup checks.
`internal/integration/storage_migration_test.go` separately covers migrating
a dataset from one plugin to another. See
[`internal/test/storagetest/README.md`](internal/test/storagetest/README.md)
and "Conformance tests" in `database/plugin/PLUGIN_DEVELOPMENT.md` for how to
wire a new plugin's conformance test and which environment variables each
cloud/database backend needs. Cloud- and database-backed plugins skip their
credential-requiring tests cleanly (never fail `go test ./...`) when
unconfigured. The service gate runs GCS conformance, Badger-to-GCS migration,
and repeated provider lifecycle checks against an in-memory GCS emulator on
every merge-group validation and manual CI dispatch (and on pull requests
while the merge queue is disabled). The gate requires each named suite to
report a pass, uses a bucket private to the workflow run plus per-test object
prefixes, and relies on test cleanup and the ephemeral service container to
remove objects on both successful and failed runs.

## Database Lifecycle (Snapshot, Restore, Truncate)

Mithril import completion removes transient `sync_state` rows by key while
leaving the deferred-index pending marker and the post-backfill
planner-statistics marker untouched. The block producer's fence is not in
`sync_state` (it is `chainstate/forge_fence:<poolid>` in the block store), so
the cleanup never reads or removes it.

`database/lifecycle/` (package `lifecycle`) implements point-in-time database
snapshots, restore from a snapshot, and truncation to an earlier chain point,
shared by the offline `dingo database` CLI commands and, for truncate, the live
ledger rollback path. It is a pure library over `*database.Database` — no CLI,
config, or node-composition knowledge — with node-facing orchestration in
`internal/dblifecycle` (`Service` for the CLI, `Manager` for automatic
epoch-boundary snapshots).

**Backup-capable plugin interfaces.** Two new optional interfaces, checked via
type assertion the same way `plugin.LoggerSetter` is (`database/plugin/log.go`):

- `blob.Backuper` / `blob.Restorer` (`database/plugin/blob/backup.go`):
  stream-based (`io.Writer`/`io.Reader`), implemented by the badger plugin
  (`database/plugin/blob/badger/backup.go`) as a thin wrapper over Badger's
  native `DB.Backup`/`DB.Load`. Badger's backup is MVCC-consistent as of
  whenever it runs and does not itself block concurrent readers or writers. Some
  malformed/corrupted backup streams make Badger's `Load` return a clean error,
  but others make it panic outright (e.g. a corrupted length header producing a
  negative/oversized slice length); `BlobStoreBadger.Restore` recovers any such
  panic and returns it as a normal error instead, so a corrupted or adversarial
  backup stream can never crash the calling process. Before handing the stream
  to `Load`, `Restore` also makes a cheap, allocation-bounded pass over the same
  length-prefixed record framing (`validateLoadRecordSizes`, spooling a
  non-seekable reader to a temp file first so both passes can read from the
  start) and rejects any declared record length over `maxLoadRecordSize`
  (512MiB) with a normal error — `Load`'s own length prefix is an unvalidated
  raw `uint64` it trusts unconditionally before allocating a buffer of that
  size, and an allocation large enough to fail can produce a fatal,
  unrecoverable runtime OOM that no `recover()` can catch, unlike the panic case
  above. Badger's own docs require `Load` to be the only thing operating on the
  store — no concurrent reads, writes, or GC — so `restoreBlobStore`
  (`database/lifecycle/restore.go`) resolves the blob plugin with
  `blob.ProviderDependencies.RunMode` set to `"load"`; the badger provider
  (`database/plugin/blob/badger/provider.go`) treats `RunMode="load"` as an
  absolute GC disable, even when the provider config sets `gc: true`, so a
  long-running `Restore` cannot have the periodic `RunValueLogGC` ticker fire
  concurrently with `Load`.

  `s3`/`gcs` (`database/plugin/blob/aws/backup.go`,
  `database/plugin/blob/gcs/backup.go`, both behind `dingo_extra_plugins`)
  implement the same interface with a generic key-iteration dump instead:
  neither backend has a point-in-time snapshot primitive the way Badger's
  `Backup`/`Load` does. Both are thin wrappers around one shared implementation,
  `database/plugin/blob/internal/blobbackup` — the two plugins are otherwise
  near-identical siblings (see their `database.go` files), so this is one
  framing/consistency/batching implementation instead of two copies that could
  silently drift apart on a format or version change; each plugin's
  `Backup`/`Restore` method just calls `blobbackup.Backup`/`blobbackup.Restore`
  with its own `maxBlobReadBytes` bound and an error-message prefix ("s3
  backup"/"gcs backup" etc). `blobbackup.Backup` opens a read-only transaction,
  walks every key with the store's own forward `NewIterator` (empty prefix), and
  writes each key/value as a `[4-byte key length][key][8-byte value
  length][value]` record behind a small magic/version header — a package-private
  framing, unrelated to Badger's. The last thing `Backup` writes, once the walk
  is confirmed complete, is a terminator: `terminatorMarker` (an out-of-band
  declared key length no real record could ever have), followed by a 12-byte
  footer (an 8-byte record count and a 4-byte CRC32 checksum, both computed over
  every record actually written). Without any terminator at all, a backup file
  truncated exactly at a record boundary reads back identically to a complete
  one (`io.ReadFull` reports a clean `io.EOF` either way), so `Restore` would
  have no way to tell "every key was captured" from "the stream stopped early
  but happened to stop cleanly" — a silent partial restore that looks
  successful. The marker's 4 bytes alone aren't sufficient proof of that,
  though: `0xFFFFFFFF` ("all bits set") is a realistic corruption pattern for
  some storage/flash failure modes, not just an arbitrary value, so a truncated
  or corrupted stream that happens to place those exact bytes at a key-length
  read position would otherwise be silently accepted as complete — the same bug,
  just moved. `blobbackup.ReadRecord` therefore returns a typed
  `*blobbackup.ErrTerminator` (wrapping `io.EOF`, so `errors.Is(_, io.EOF)`
  still recognizes it) carrying the footer's declared count/checksum, and
  `Restore` uses `errors.As` to compare them against a running count/checksum it
  accumulates over every record it actually read (via the same `WriteRecord`
  framing, fed into a `crc32.NewIEEE()` hasher) — only a match is accepted as a
  genuine end; any mismatch is reported as a corrupted-or-truncated stream. A
  real end-of-file before ever reaching a terminator at all is a separate,
  simpler "missing terminator" error, deliberately not wrapping the underlying
  `io.EOF` so `errors.Is(_, io.EOF)` can't mistake it for a clean end either.
  `blobbackup.Restore` requires an empty store (one iterator check via
  `blobbackup.IsEmpty`, mirroring `isEmptyBadgerStore` — `IsEmpty` checks the
  iterator's error both before and after `Rewind`, since a transient listing
  failure on the very first page reports identically to "no keys" otherwise) and
  replays records in batches (1000 records or 32MiB, whichever comes first) each
  in its own write transaction, rather than one transaction for the whole
  stream: both cloud plugins' write transactions buffer every staged change in
  memory until `Commit`, so an unbounded single transaction would hold an entire
  large store's contents in memory before issuing its first PUT.
  `blobbackup.WriteRecord` bounds both key and value length against the same
  limits `blobbackup.ReadRecord` enforces on the way back in (`MaxKeyLen`, the
  caller's own `maxBlobReadBytes`), so an oversized value fails loudly at
  `Backup` time instead of producing a file that is silently guaranteed to fail
  every future `Restore`. A batch that fails partway through `Restore` can leave
  earlier, already-committed batches in the store — both plugins' transactions
  apply and durably commit each batch independently, so a later batch's failure
  cannot retroactively undo one that already succeeded — and a failed `Restore`
  must not be retried against the same store; `IsEmpty`'s precondition check
  will (correctly) refuse it as no longer empty, so the caller needs a fresh
  store to try again. `Restore` tracks how many batches it has already committed
  and, once that count is nonzero, appends an explicit warning to every
  subsequent error it returns (`partialDataWarning`) — an operator reading a
  failed restore's error text doesn't have to already know this internal
  batching detail to realize the store holds partial data and must be discarded,
  not retried. That counter alone isn't sufficient, though: a cloud store's
  transaction `Commit` can report failure while having already durably written
  some of that same batch's keys, if its own internal compensating undo also
  failed (`types.ErrPartialCommit`, from `s3Txn.Commit`/`gcsTxn.Commit`) —
  `partialDataWarning` also checks for that sentinel directly, so a first-ever
  batch's commit failing this way still warns correctly even though the batch
  counter never got to increment. `Restore` also verifies there is nothing after
  a validated terminator — one extra byte read must return `io.EOF` — so a
  second backup stream concatenated after the first (or trailing garbage) is
  rejected as a malformed backup instead of silently restoring only the first
  one; a non-`io.EOF` failure on that same read (context cancellation, a real
  I/O error) is reported as itself, not misreported as trailing data. `Backup`'s
  per-key loop also rechecks `ctx.Err()` before each `ValueCopy`/iterator
  advance — the iterator itself manages its own internal call context rather
  than accepting the caller's, so an in-flight network call can't be preempted
  mid-call, but this bounds how long a cancellation takes to actually stop the
  walk to at most one more per-key operation instead of running to completion
  regardless of `ctx`. Because there is no snapshot primitive,
  `lifecycle.Snapshot`'s existing `PauseCommitsContext` window (below) covers
  the whole key-iteration walk for these two plugins, not just a brief pause —
  for a very large S3/GCS-backed store this means new writes are blocked for as
  long as the full bucket walk takes, an inherent tradeoff of this backend
  family, not a defect.

- `metadata.Backuper` / `metadata.Restorer`
  (`database/plugin/metadata/backup.go`): path-based (`BackupTo(ctx, dstPath)` /
  `RestoreFrom(ctx, srcPath)`), implemented by the sqlite plugin
  (`database/plugin/metadata/sqlite/backup.go`) via the SQL `VACUUM INTO`
  statement (a brief read lock under WAL) for backup, and a plain file copy for
  restore. SQLite stages the completed vacuum in a private directory and
  publishes it with a same-filesystem hard link, so a destination created
  concurrently after the initial existence check is never replaced
  (`sqlstore.PublishBackupFile`, shared with the postgres/mysql implementations
  below). `PublishBackupFile` also fsyncs the staged file itself before linking
  it into place, not just the destination directory afterward — `VACUUM INTO`
  fsyncs its own output as part of closing the file, but `pg_dump`/`mysqldump`
  do not, so relying on each write callback to handle that itself would have
  left a durable directory entry pointing at a file whose contents were never
  actually flushed to disk for those two backends. Once `os.Link` has published
  `dstPath`, every remaining step (the directory syncs, removing the staging
  directory) is only making that publish more durable, not deciding whether it
  happened — so a failure in any of them still durably leaves `dstPath` behind
  while reporting the whole call as failed. `PublishBackupFile` best-effort
  removes it in that case (guarded by `os.SameFile` against ever deleting
  something a concurrent creator populated at the same path instead, then
  syncing `dstDir` again afterward so that removal is itself durable, not just
  the earlier publish), so a retry isn't permanently blocked by the "destination
  already exists" check the next call makes, forcing an operator to notice and
  delete it by hand. This guard is itself not atomic — `os.SameFile` and
  `os.Remove` are two separate syscalls with no portable equivalent of "delete
  this path only if it's still this inode" — so it remains a best-effort check
  backed by the documented invariant that nothing else writes `dstPath` directly
  under this package's own contract, not a hard guarantee; closing that window
  for real would need locking infrastructure this code doesn't have. The
  `os.Lstat` verification right after `os.Link` is itself treated as a
  publish failure if it errors, not merely consulted to decide whether cleanup
  should run — otherwise `dstPath` disappearing (or becoming unreadable) in the
  instant after a successful `Link` could let this function reach its happy path
  and return `nil` with no durable backup file actually in place. That failure
  path still attempts the same cleanup every other late failure does, just
  registered before it returns rather than after: with no `publishedInfo` to
  compare against (the lstat that would have produced it is what failed), it
  falls back to comparing `dstPath` against the still-staged file's identity
  instead, since `stagedPath` is only removed by the (separately registered,
  earlier, so later-running) staging-directory cleanup. Path-based rather than
  stream-based because `VACUUM INTO` is itself path-oriented; a cloud snapshot
  destination would be layered on as an upload/download step around the local
  path, not a plugin-interface change. `RestoreFrom` must run before the store
  has ever been started, or after `Close()` — but `plugin.Resolve` always
  constructs and starts a provider together, with no construct-only step.
  `database/lifecycle`'s `restoreMetadataStore`/`restoreBlobStore`
  (`database/lifecycle/restore.go`) resolve the manifest-recorded provider
  against a `*plugin.Host` supplied as an explicit parameter to
  `RestoreValidated` or `RestoreRecoverable`. Composition code (`node.go`,
  `cmd/dingo`, `internal/dblifecycle`, `bark`) owns that host. It typically
  uses `internal/plugins.NewHost` to build a fresh host for the restore and
  stops it after the call. Provider `dataDir` overrides must be absent, nil, or
  an empty string; non-string values are rejected rather than relying on
  provider decoding to coerce them and bypass the staging directory.
  `restoreMetadataStore` resolves the metadata provider on the injected host
  just long enough to construct it, calls `Reset` on it if the provider
  implements `metadata.Resettable` (see below), immediately `StopCapability`s
  it, then resets `targetDataDir` back to empty before calling `RestoreFrom` —
  undoing whatever the brief resolve-and-start wrote, so the actual restore
  lands on what is, from `RestoreFrom`'s perspective, a never-started store.

- `metadata.Resettable` (`database/plugin/metadata/backup.go`): an optional
  `Reset(ctx) error` a metadata provider implements when a directory wipe alone
  can't undo `restoreMetadataStore`'s brief resolve-and-start. For sqlite (the
  only file-based metadata provider; badger is a blob backend), deleting
  `targetDataDir` is the whole story — that directory is the entirety of what
  the brief start touched. For postgres/mysql, that brief start instead ran real
  migrations against the actual configured remote database (found via a live
  end-to-end restore attempt against a real Postgres server, which failed
  because the migrated-but-otherwise-empty database no longer looked "empty" to
  `RestoreFrom`'s own precondition check) — a directory wipe does nothing to a
  remote server. Both providers' `Reset` (`resetDatabase` in each package's
  `backup.go`) drops every table it can see through the same query
  `databaseIsEmpty` already uses to define "empty" — all tables in the
  PostgreSQL store's schema scope (the exact derived schema, or every non-system
  schema except `dingo_core_*` and `dingo_indexer_*` for the default store;
  CASCADE handles FK ordering), and all tables in the configured database for
  mysql (with `FOREIGN_KEY_CHECKS` disabled for the same reason, on a single
  dedicated `*sql.Conn` pinned for the whole operation since that setting is
  session-scoped and `*sql.DB` is a pool that could otherwise run the drops on
  a different, still-FK-enforcing connection) —
  deliberately not dropping schemas/databases themselves, since an operator's
  search_path/database naming is left untouched. Both the emptiness check and
  the reset restrict to `table_type = 'BASE TABLE'`, since neither can be told
  to clear a view (postgres rejects `DROP TABLE` on one outright; MySQL just
  emits a note and silently leaves it in place) — without that restriction a
  view sitting alongside dingo's own tables would either abort the reset or make
  an otherwise-empty database wrongly report "not empty" with no way to fix it.
  Before dropping anything, `resetDatabase` also calls `refuseIfTargetHasData`,
  which checks every table besides the migrations bookkeeping table
  (`schema_migrations`) for an actual row and refuses with a clear error if any
  has one: dingo's own migrations never insert into a domain table, so a
  database `restoreMetadataStore`'s brief resolve-and-start just finished
  migrating has zero rows in everything else, and a nonzero count anywhere means
  this target isn't that — most plausibly a live node's own database, reused or
  pointed at by a misconfigured DSN, whose real accumulated data `Reset`'s
  unconditional `DROP TABLE` would otherwise destroy with no way back. For
  postgres specifically, that exemption is scoped to `(schema, name)`, not name
  alone: `resetDatabase` scans every in-scope non-system schema, and
  `migrations/runner.go`'s own `hasUserTables` query creates `schema_migrations`
  in `current_schema()` (typically `public`, but operator-configurable) — a
  same-named table an operator's own tooling created in some other schema is not
  dingo's bookkeeping table, and a name-only exemption would let a populated one
  of those slip past the check and then get dropped anyway. Postgres's
  `resetDatabase` also calls `refuseIfDependentViewsExist` before dropping
  anything: `DROP TABLE ... CASCADE` (used for FK-safe ordering among the tables
  being dropped) cascades to any *view* that depends on one of those tables too,
  not just other tables — confirmed live against a real Postgres server
  ("NOTICE: drop cascades to view") — which would otherwise silently destroy an
  operator-owned view the moment it depends on one of dingo's tables, exactly
  the collateral damage `table_type = 'BASE TABLE'` filtering elsewhere in this
  file exists to prevent. There is no way to recreate such a view correctly
  after the fact either, since `RestoreFrom` (which runs after `Reset`, not
  before) is what recreates the tables the view would depend on — so
  `resetDatabase` fails loudly instead, querying
  `pg_depend`/`pg_rewrite`/`pg_class` directly (`relkind IN ('v', 'm')`) rather
  than `information_schema.view_table_usage`: confirmed live, that SQL-standard
  information_schema view only ever covers plain views and returns zero rows for
  a *materialized* view's dependency, even though `DROP TABLE ... CASCADE`
  cascades to a dependent materialized view exactly the same way. `Reset` must
  run before `StopCapability`, not after: it needs the still-open connection
  pool, which `StopCapability` closes.

  Before calling `Reset`, `prepareRestore` confirms both backup files exist,
  runs the metadata provider's structural check, and reads the complete
  S3/GCS backup through
  `blob.BackupValidator`, verifying every record, the terminator count and
  CRC32 checksum, and the absence of trailing data before either live store is
  reset. For a live replacement of populated PostgreSQL/MySQL metadata it also
  captures a rollback backup. S3/GCS blob restore instead writes into a fresh
  object namespace. The staged data directory carries that namespace in
  `.dingo-blob-namespace`; cloud providers append
  `.dingo-namespaces/<id>/` to their configured object prefix when the marker
  is present. The legacy layout remains selected when the marker is absent.
  Metadata restore recreates the staging directory, so lifecycle writes the
  same marker again before opening the blob provider. Validation therefore
  reads the staged metadata and staged blob namespace as one pair, while every
  failure before activation leaves the configured cloud prefix unchanged and
  attempts to remove objects written to the failed namespace. Cleanup failures
  are reported as `ErrRestoreRollbackPending`. The existing atomic
  directory rename activates the local store and its cloud namespace selector.

  Local restore staging uses a unique sibling name and retains open handles on
  both the staging directory and any accepted empty target. Failure cleanup
  recursively removes entries through the retained staging handle; stale-work
  cleanup opens and identity-checks each enumerated directory before doing the
  same. On Unix, each staging, payload-copy, and cloud-download directory is
  held with an exclusive `flock` on its own descriptor from creation until
  removal or activation. The kernel drops that lock when the process exits,
  including on SIGKILL, so the next restore into the same parent removes a
  populated directory no process holds before it starts, and never removes one
  that is still held, whatever its age. Activation moves an existing empty
  target and the completed staging tree through random quarantine names with
  no-replace renames and checks their identities after each move. Failed
  rollback retains the last confirmed quarantine name for stale-work recovery. A
  writer that replaces one of the saved names can therefore make the restore
  fail, but cannot redirect recursive cleanup into the replacement or publish
  the replacement as validated data. Activation fails closed when the running
  operating system or kernel cannot provide an atomic no-replace directory
  rename.

  PostgreSQL/MySQL metadata changes before that rename, so live restore also
  fsyncs a recovery record beside the staging directory before mutation. Startup
  uses that record and the live/backup directory state to compensate an
  incomplete swap or finish cleanup after an activated swap. On Unix it refuses
  a recovery or work directory owned by neither the node's user nor root.
  Accepting an S3 or GCS blob record, which deletes the superseded namespace,
  requires the operation marker the restore wrote, as rollback does. Any
  metadata reset or restore failure, final consistency failure, or cancellation
  after mutation restores the original metadata backup under
  `context.WithoutCancel`. Rollback
  errors are joined with the original restore error as
  `ErrRestoreRollbackPending`, while a retryable `RestoreRecovery` handle and
  the backup directory named in the error remain available. Offline restore
  removes the rollback copy only after both replacement stores pass
  `validateRestoredDatabase`; live node restore uses `RestoreRecoverable` to
  retain it through the local directory swap and node reinitialization as well.
  Commit reclaims a superseded namespaced cloud generation. The first migration
  from the marker-free layout retains its legacy keys because the legacy prefix
  contains the newly active namespace.

  `Reset` still destroys a live client/server metadata target's tables directly,
  but live restore now brackets that mutation with the rollback operation above.
  It is wired through `sqlstore.Config.Reset` (mirroring
  `BackupTo`/`RestoreFrom`); every backend built on the shared `sqlstore.Store`
  (sqlite included) therefore satisfies the `Resettable` interface, but sqlite
  leaves `Config.Reset` unset, so its `Store.Reset` is a documented no-op rather
  than evidence it needs more than a directory wipe. `Store.Reset` holds the
  same `startMu` mutex `Start`/`CloseContext` already use, so a concurrent close
  can't pull the connection pool out from under an in-progress reset.

  `postgres`/`mysql` (`database/plugin/metadata/postgres/backup.go`,
  `database/plugin/metadata/mysql/backup.go`, both behind `dingo_extra_plugins`)
  shell out to each backend's native dump tool — `pg_dump
  --format=custom`/`pg_restore` for postgres, `mysqldump`/`mysql` for mysql —
  since neither has a `VACUUM INTO` equivalent. Connection credentials are
  passed via environment (`PGPASSWORD`/`MYSQL_PWD`), never as a subprocess
  argument, so they never appear in `ps`/`/proc/*/cmdline` output. `mysqldump`
  also runs with `--single-transaction`, giving it one consistent InnoDB
  snapshot for the whole dump without blocking concurrent writers — without it,
  a node actively writing metadata during the dump could leave a backup mixing
  rows from different points in time. Both backends refuse to restore when the
  target already has tables in the operation's schema or database scope — there
  is no fresh, never-created data directory to enforce this the way
  badger/sqlite's file-based contracts do, so it's checked explicitly instead of
  silently merging into a populated schema/database. `BackupTo` for both is
  published through the same `sqlstore.PublishBackupFile` helper sqlite uses.

  Postgres connection parameters are derived from the configured DSN with
  `pgconn.ParseConfig` (accepts either URI or keyword=value style); any DSN
  query parameter that isn't one of the handful of real libpq connection
  keywords (e.g. an operator-set `timezone`, or the `options=-c...` fragment
  `database/plugin/metadata/sqlstore/dialect_integration_test.go`'s
  search-path-isolated tests rely on) is folded into `PGOPTIONS` instead of
  forwarded as a raw `PG<NAME>` variable, since real `pg_dump`/`pg_restore`
  (linked against actual libpq, unlike pgx's own lenient Go DSN parser) reject
  an unrecognized top-level connection keyword outright — each folded value is
  backslash-escaped (`escapePGOption`) so an embedded space or backslash
  survives the server's own whitespace-splitting parse of that startup parameter
  instead of being read as a token separator or a broken escape sequence.
  `PGSSLMODE` is recovered from `pgconn.Config`'s already-resolved `*tls.Config`
  (`postgresSSLMode`) by inspecting the specific field combination each mode
  leaves behind — `ServerName` set only for `verify-full`, a custom
  `VerifyPeerCertificate` only for `verify-ca`, neither for a bare `require` —
  rather than collapsing every non-nil `TLSConfig` to `require`, which would
  silently downgrade an operator's `verify-ca`/`verify-full` configuration to
  "encrypted but unverified." A custom root CA or client certificate configured
  for `verify-ca`/`verify-full` can't be forwarded, though: `pgconn` parses
  `sslrootcert`/`sslcert`/`sslkey` into in-memory certificate material and
  discards the original file paths, and `pg_dump`/`pg_restore` need real files —
  rather than silently falling back to weaker verification in that case,
  `connEnv` fails loudly instead (this also means a legitimate
  `sslrootcert=system` configuration is rejected too, since a system-trust pool
  and a custom-file pool are indistinguishable once resolved — an accepted
  false-positive in favor of never misclassifying a custom CA as safe to skip).

  MySQL connection parameters come from `mysqldriver.ParseDSN`. The DSN's `tls`
  setting is mapped to CLI flags (`mysqlSSLArgs`) for the client tools actually
  shipped in the Docker image — Debian's `default-mysql-client`, confirmed live
  to be MariaDB's client (`mariadb-client`), not real MySQL: MariaDB's
  `mysql`/`mysqldump` reject MySQL 5.7+'s `--ssl-mode` flag outright ("unknown
  variable"), so this speaks MariaDB's older
  `--ssl`/`--skip-ssl`/`--ssl-verify-server-cert` flags instead. That older flag
  set cannot require unverified TLS, so `skip-verify` is rejected for snapshot
  and restore rather than weakened to an opportunistic connection. `preferred`
  remains opportunistic in both clients. `true` (verify CA and hostname, the
  driver's strictest mode) maps to `--ssl --ssl-verify-server-cert`. A custom
  registered TLS config name (`mysql.RegisterTLSConfig`, referencing an
  arbitrary `*tls.Config` the driver resolves internally) cannot be mapped to
  fixed flags and is rejected rather than guessed.

A plugin that implements neither interface simply cannot be snapshotted/restored
— `lifecycle.Snapshot`/`Restore` return a clear error (e.g. `blob plugin "s3"
does not support snapshotting`) rather than silently no-op'ing, and the failure
happens before any file is written, since both interfaces are type-asserted up
front.

Each backup call is independently consistent, but `lifecycle.Snapshot` runs the
two concurrently (in separate goroutines, collecting results through a tagged
result channel), not sequentially — neither Badger's `Backup` nor SQLite's
`VACUUM INTO` exposes a way to separate "capture a consistent point" from
"stream/copy it", so the full duration of whichever call runs longer must still
be covered by the same pause, bounded by the slower of the two rather than their
sum on success. If a backup fails or the caller cancels, Snapshot cancels its
peer and releases the barrier before waiting for provider cleanup; it removes
partial output after both calls stop. Without that pause, a commit landing
during either call's own window would reach one store's backup and not the
other's, and the restored copy would pair two different commit boundaries.
`database.Database.PauseCommitsContext` closes that window (its non-cancellable
sibling `PauseCommits` is what pre-dates `Snapshot` accepting a `ctx`;
`Snapshot` itself calls the cancellable variant, so a caller can give up on a
snapshot stuck waiting behind a long-running write transaction): every
read-write `Txn` that opens a metadata write transaction holds the shared
(`RLock`) side of the barrier from construction through
`Commit`/`Rollback`/`Release`, and `lifecycle.Snapshot` takes the exclusive side
around both concurrent backup calls together, so no such transaction — committed
or still open — can straddle them. The barrier is held from construction, not
just around `Commit`, because the metadata plugin's write connection pool is
sized to exactly one connection: an already-opened-but-uncommitted transaction
holds that connection regardless of whether `Commit` has been called, and if the
barrier only guarded `Commit`, `PauseCommitsContext` could acquire its lock
while such a transaction sat open — deadlocking `Snapshot`'s metadata backup
(`VACUUM INTO`, which needs that same connection) against a writer that can now
never reach `Commit`'s release. A blob-only `Txn` (`NewBlobOnlyTxn`)
deliberately does *not* participate in the barrier: unlike SQLite, Badger
natively supports concurrent read-write transactions, so a blob-only `Txn` never
holds the single metadata connection the barrier protects. Several callers (`deleteUtxoBlobs`,
`deleteTxBlobs`) open batched blob-only `Txn`s while an outer read-write `Txn`
from the same call is already open on the same goroutine — if blob-only `Txn`s
took the barrier too, that nested acquire could deadlock against a concurrent
`PauseCommitsContext` caller, since the barrier's write side isn't reentrant.
This pauses new read-write transactions only — not reads, and not a quiesce
(nothing is torn down or disconnected) — so a snapshot against a live,
actively-syncing node stays safe.

**Commit-pause bound and metrics.** The time `lifecycle.Snapshot` holds the
commit barrier is recorded in the `dingo_snapshot_commit_pause_seconds`
histogram (label `result`: `ok`, `failed`, or `exceeded`) on the database's
`PromRegistry`, and the bytes each backup wrote to disk in
`dingo_snapshot_bytes_written_total` (label `store`: `blob` or `metadata`); the
latter is also the temporary disk a snapshot needs.
`lifecycle.WithMaxCommitPause(d)` (a `ManifestOption`, so it flows through
`SnapshotToCloud` unchanged) bounds the hold: the clock starts once the barrier
is acquired and covers the tip and gate reads as well as both
backups, and when that work is still running at `d` they are cancelled, the
barrier is released, the partial snapshot directory is removed, and `Snapshot`
returns an error wrapping `lifecycle.ErrCommitPauseExceeded`. On timeout or
caller cancellation, both backups are cancelled and the barrier is released
before waiting for provider cleanup; partial output is removed after both calls
return. The snapshot call can take longer than `d` without extending the commit
pause. A failed backup cancels its peer and releases the barrier before that
cleanup wait. Time spent waiting to acquire the barrier is bounded by the
caller's context, not by `d`. A backup that returns success after `d` is still
rejected with `ErrCommitPauseExceeded`, since the deadline is measured rather
than inferred from the provider's error. Caller cancellation and a failure of
either backup follow the same release-and-cleanup path and are not reported as
`ErrCommitPauseExceeded`. `databaseLifecycle.snapshotMaxCommitPause`
(`--db-snapshot-max-commit-pause`,
`DINGO_DB_LIFECYCLE_SNAPSHOT_MAX_COMMIT_PAUSE`) sets `d` for every snapshot the
node takes: the `dingo database snapshot` CLI, Bark's `CreateSnapshot`, and
automatic epoch-boundary snapshots. The default, zero, is no bound.

**Storage scale benchmarks.** `make bench-storage-scale` runs
`BenchmarkStorageScaleUtxo`, `BenchmarkStorageScaleBlobBlocks` and
`BenchmarkStorageScaleSnapshotPause` in `internal/integration` against
file-backed Badger and SQLite stores. UTxO and block benchmarks use 100 timed
samples per scale so their latency percentiles are meaningful; the snapshot
benchmark uses one iteration because it copies the seeded stores. When
`DINGO_BENCH_SCALE` is set, Badger uses production value-log and memtable sizes;
plain `go test -bench=.` keeps the bounded test sizes. Environment knobs:

| Variable | Default | Meaning |
|---|---|---|
| `DINGO_BENCH_SCALE` | `10000` (`1m` under the make target) | Comma-separated UTxO counts; `k`, `m` and `b` suffixes accepted. Invalid values fail the run. |
| `DINGO_BENCH_BLOCKS` | `1000` (`100k` under the make target) | Block count, one value per run. Set independently of `DINGO_BENCH_SCALE`: block volume does not follow from UTxO cardinality. |
| `DINGO_BENCH_BLOCK_BYTES` | `32768` | Bytes per block payload. |
| `DINGO_BENCH_LATENCY_SAMPLES` | `20000` | Latency samples kept per series; later samples are dropped. |
| `DINGO_BENCH_DATADIR` | temporary directory | Volume the stores and snapshots are written to. Point it at the disk being measured. |

Reported metrics: `lookup-*` and `write-batch-*` (p50, p95, p99, max nanoseconds
per UTxO lookup and per 1000-row insert transaction), `read-*` (per block read),
`seed-rows/s` and `write-blocks/s`, `block-volume-bytes` (blocks times payload
bytes written), `data-dir-allocated-bytes`, `blob-dir-allocated-bytes` and
`blob-dir-allocated-bytes-after-flatten` (allocated filesystem blocks for the
data and blob directories; omitted when the filesystem does not expose
allocated-block counts), `sst-tables` and `flatten-s` (Badger table count, and
size and duration of a forced compaction), `rss-bytes` (process resident set,
Linux only), and for the snapshot benchmark `commit-pause-s` (the mean
`dingo_snapshot_commit_pause_seconds` observation) with `snapshot-blob-bytes`
and `snapshot-metadata-bytes`. RSS is process-wide and includes earlier
sub-benchmarks, so compare it across separate runs of one scale rather than
within one.

Mainnet run: record the live Mainnet UTxO count, block count and blob-store
bytes at the start of the run, then set `DINGO_BENCH_SCALE` to that UTxO count,
`DINGO_BENCH_BLOCKS` to the block count, and `DINGO_BENCH_BLOCK_BYTES` to the
blob-store bytes divided by the block count, for example `DINGO_BENCH_SCALE=11m
DINGO_BENCH_BLOCKS=12m DINGO_BENCH_BLOCK_BYTES=20000
DINGO_BENCH_DATADIR=/path/on/target/volume make bench-storage-scale`.
`block-volume-bytes` reports the synthetic volume written, so the approximation
to the measured volume can be stated with the results. Blocks take
`DINGO_BENCH_BLOCKS` times `DINGO_BENCH_BLOCK_BYTES` on disk, and the snapshot
benchmark needs further free space of the same order for the snapshot copy. A
UTxO count above the captured Mainnet cardinality is a synthetic stress point
and is reported as such, not as a Mainnet forecast. To run one benchmark, call
`go test -run='^$' -bench=<name> -benchtime=100x ./internal/integration` for
UTxO or block benchmarks, or use `-benchtime=1x` for snapshots. Scale values are
positive counts with optional `k`, `m`, or `b` suffixes; block payloads must be
at least eight bytes. Seeding dominates wall-clock time and is outside the timed
region. Results are specific to the host and filesystem; record the hardware
alongside them.

**Snapshot directory layout**, written by `lifecycle.Snapshot`:

```
<snapshot-dir>/
  manifest.json      # lifecycle.Manifest — see below
  blob.bak            # badger Backup() stream
  metadata.sqlite      # sqlite VACUUM INTO output; only in a v0.94.2 snapshot
  utxoset.bak          # live UTxO set badger Backup() stream; only when the node keeps the set
  .cloud-mirrored      # present only once MirrorToCloud's upload succeeds — see below
```

The configured snapshot root is restricted to its trusted owner before startup
probes or snapshot services use it. Each snapshot leaf and metadata staging
directory is restricted before backup bytes are written; Unix uses `0700`
directories and `0600` files, while Windows applies a protected owner-only DACL
to each directory handle so its files inherit the same boundary.

`Snapshot` creates `<snapshot-dir>` itself via a plain, non-recursive `os.Mkdir`
(parents created separately via `os.MkdirAll`), not `os.MkdirAll` on the leaf
directory — `MkdirAll` doesn't error when the directory already exists, so it
can't tell "I just created this" apart from "another concurrent `Snapshot` call
to the same path already exists," and a failure-cleanup path that then
`os.RemoveAll`s the directory on any later error would delete the other,
still-in-flight (or already-succeeded) call's backup files. Only the call whose
`Mkdir` actually wins may safely remove the directory on failure; a losing call
gets `fs.ErrExist` immediately and never touches the directory at all.

`.cloud-mirrored`
(`lifecycle.CloudMirrorMarkerPath`/`lifecycle.IsCloudMirrored`, written/checked
by `lifecycle.MirrorToCloud`) exists only when a cloud destination is configured
and the upload plus catalog update or repair have succeeded. Its content is a
versioned cryptographic digest of the exact destination URI, so credentials and
provider parameters are never persisted in the marker. Its presence lets a
caller distinguish "this snapshot is fully mirrored and indexed" from "the local
copy exists but the cloud operation never completed".
`lifecycle.IsCloudMirroredTo(dir, cloudDest)` compares the marker digest with
the current destination, so a marker left by an older configuration cannot
suppress a required upload. S3 and GCS never upload or download the reserved
marker name and remove any legacy remote marker after each successful upload.
`internal/dblifecycle.Manager` retries just the cloud upload (via
`MirrorToCloud` directly, not a full re-`Snapshot`) for any local snapshot
directory `IsCloudMirroredTo` says isn't mirrored to the current destination —
both for the specific epoch a redelivered transition event names, and via
`Manager.retryUnmirroredSnapshots`, which scans all of `SnapshotDir` for
stranded local-only snapshots from `Start` (on restart) and at the top of every
subsequent epoch transition (so advancing past a failed epoch, not just
redelivering its event, also heals it). Retry ownership lives in
`internal/dblifecycle/manager.go`; cloud completion markers live in
`database/lifecycle/snapshot_cloud.go`.

`Snapshot` synchronizes and closes both backup files after releasing the commit
barrier, then synchronizes the snapshot directory and its immediate parent
before publishing `manifest.json`. Publication therefore follows durable backup
contents and directory entries; file or directory synchronization errors fail
the snapshot and trigger cleanup. A process interrupted before publication may
leave a partial directory, which catalog discovery skips and restore rejects
because it has no manifest. This uses the platform guarantees of
`internal/fsyncdir` (directory flushes are best-effort on Windows when a
writable directory handle is unavailable). Missing destination ancestors are
recorded before directory creation, and each new ancestor entry is synchronized
before publishing the manifest as well.

**Manifest** (`lifecycle.Manifest`, `database/lifecycle/manifest.go`): JSON, not
CBOR, since it is operator/tooling-facing metadata rather than chain data.
Records `StorageMode`/`Network`/`BlobPlugin`/`MetadataPlugin` (restore refuses a
plugin mismatch), `CommitTimestamp` (written as zero and read by nothing; the
key stays because `checksum()` re-encodes the struct and a v0.94.2 manifest
carries it), `TipSlot`/`TipHash`/`TipBlockNumber`,
`DingoVersion`, byte sizes, an optional `Name`/`Description` label, `Gates` (a
`nodesettings.Values` snapshot of the source database's persisted node settings
gates — `network_magic`, `start_era`, genesis hashes, ledger-semantics gates,
etc. — read via `Database.NodeSettingsGates` at backup time, which for the
ledger is the data directory's `dingo.dbinfo`; `gates,omitempty` in
JSON; adding it did not bump `FormatVersion`, but it is not actually backward
compatible the way that omission implies: `checksum()` covers the whole struct,
so a build that predates `Gates` ignores the unknown `gates` key on unmarshal
and then recomputes the checksum without a field it never saw, rejecting an
otherwise-valid manifest as `ErrManifestCorrupted` — acceptable only because
this manifest format is unreleased, so no such build is deployed anywhere to hit
it), and a `Checksum` (SHA-256 over the manifest's own JSON with `Checksum`
blanked, catching a corrupted or hand-edited file — not a security mechanism).
`WriteManifest`/`ReadManifest` handle checksum computation/validation and reject
a manifest whose `FormatVersion` is newer than the running build understands
(`WriteManifest` takes its `Manifest` by value and computes the checksum/format
version onto that local copy before writing, so `Snapshot`/`SnapshotToCloud`
re-read the manifest they just wrote via `ReadManifest` rather than returning
their own pre-write copy, which would otherwise have an empty `Checksum` and
stale `FormatVersion` — nothing reads those fields off the immediate in-memory
return value today, since every real caller re-reads from disk/cloud, but the
returned `Manifest` is now accurate regardless). A checksum failure returns
`lifecycle.ErrManifestCorrupted` specifically (wrapped, so `errors.Is` sees
through `ReadManifest`'s path-prefixed error) — distinct from a manifest simply
not existing — so a caller like bark's `resolveSnapshotSource` can report a
snapshot that's present but corrupted as such (`CodeDataLoss`) instead of
collapsing it into `CodeNotFound`; `DeleteSnapshot` treats a local snapshot as
a directory containing a regular `manifest.json` file and does not parse it, so
a corrupted local snapshot can still be cleaned up while the catalog database,
work directories and other non-snapshot entries under `SnapshotDir` cannot be
deleted; it also rejects any `snapshot_id` starting with `.dingo-`, the prefix
of those internal entries.
`Manifest.CheckCompatibility(blobPlugin, metadataPlugin, storageMode, network,
gates)` bundles `CheckPluginMatch` with a `StorageMode`/`Network` comparison and
`CheckGateMatch(configured nodesettings.Values)`, for a caller that must refuse
an incompatible target *before* touching it —
`internal/dblifecycle.Service.Restore` (the offline path) checks it against the
target's actual configured plugins/network/storage mode/gates via
`lifecycle.RestoreValidated`'s `validate` callback, run immediately after the
manifest is resolved and before `targetDataDir` is touched. A cloud restore
reuses the same download for both compatibility checking and restoration.
`CheckGateMatch` runs `nodesettings.Evaluate` against `m.Gates` (as
persisted) and `configured` (as explicit), so it rejects a mismatch by the same
per-class policy `evaluateAndPersistGates` enforces at startup rather than by
raw equality — a `LatchBool` gate the manifest recorded `off` restores cleanly
onto a target configured `on` (the same one-way upgrade a live resume permits),
while the reverse direction, or a `Frozen`/`FrozenFillOnce` disagreement, still
fails. It compares only gates present in both `m.Gates` and `configured`, so a
gate either side cannot supply (an older snapshot missing a newer gate, or a
caller with no cardano config loaded to supply the genesis hashes) is not an
error; it never compares `blob_store_id` (the restored blob store is always the
snapshot's, so its identity legitimately differs from the target's) and excludes
`metadata_plugin`/`blob_plugin` since `CheckPluginMatch` already reports those —
all three are filtered out of `configured` before `Evaluate` ever sees them.
`internal/dblifecycle.Service`'s `intendedGateValues` builds the configured side
from `internal/config.Config` — covering `network_magic`, `start_era`, and the
ledger-semantics gates, but not the genesis hashes, which only a running node's
parsed cardano config can supply. `PeekManifest` (resolve and read a snapshot's
manifest, local or cloud, without restoring anything) is the standalone
equivalent for a caller that only wants the manifest, not a restore — for a
cloud `snapshotDir`, it fetches just the one `manifest.json` object via
`CloudManifestFetcher` when the destination type supports it (S3/GCS both do),
rather than downloading the full snapshot just to read its manifest; it falls
back to downloading only the manifest for a destination type that doesn't
implement `CloudManifestFetcher`. The live path (`(n *Node).Restore`) already
had the equivalent compatibility check via `validateRestoredAgainstNodeConfig`,
since it opens the staged restore with the node's own real `database.Config` and
lets `database.New`'s own `CheckNodeSettings` catch a mismatch. Without
`CheckCompatibility`, the offline path's own `validateRestoredDatabase` only
opens the restored copy using the *manifest's own* recorded plugins — a
self-consistency check, not a check against what the caller actually intends to
run it with. A snapshot created by `Snapshot` has empty `Name` and `Description`
fields. Bark's `CreateSnapshot` RPC passes its name and description to
`SnapshotToCloud`, which updates the local manifest before any upload. Pass
an empty cloud destination to create a labeled local snapshot.

**Snapshot catalog** (`database/lifecycle/catalog.go` and `catalog_index.go`):
`ListSnapshotsContext` scans a base directory's immediate subdirectories for a
valid `manifest.json`, returning one `SnapshotEntry{ID, Manifest}` per readable
snapshot (directory name as ID), newest first. Those durable directories and the
configured cloud destination are authoritative;
`.dingo-snapshot-catalog-v1.sqlite` is a disposable index that Bark rebuilds
from local directories and a compatibility scan of the cloud provider before
accepting requests. Cloud rows store only a manifest authenticated by the
configured trust key, keyed by snapshot ID; both full reconciliation and
incremental mirror updates authenticate each entry before publishing it. Their
returned `SnapshotInfo.location` is a credential-free display URI derived from
the active configuration at read time. It is not an authenticated provider URI
and cannot be used for restore, verify, or delete; those RPCs accept the
snapshot ID and resolve the configured destination on the server. Catalog
metadata binds the cloud set to a versioned SHA-256 digest of the exact parsed
destination passed to the provider factory, including user information, query,
and fragment without storing those raw values in the catalog. Pages include
cloud rows only when that digest matches the reconciled current configuration.
Provider reconciliation uses `SnapshotCatalogLister` with fixed positive limits
for page requests, listed prefixes and objects, manifest fetches, retained
entries, and reported problems. GCS catalog discovery uses one explicit JSON
list request per charged page while snapshot data operations retain the gRPC
client. Cancellation, a provider error, or `ErrSnapshotCatalogScanLimit` makes
the scan incomplete: Bark does not replace or publish its entries, and
local-only pages remain usable. An explicitly empty destination clears the old
cloud set. After an incomplete startup scan, listing requests retry cloud
reconciliation with exponential backoff (30 seconds initially, capped at 5
minutes); concurrent listing requests serialize reconciliation attempts and
share the resulting retry state. Provider scans run outside the catalog gate and
publish only if the catalog generation is unchanged. A materialized
`available_snapshots` table keeps exactly one effective row per ID; a local row
takes precedence over its cloud duplicate. Its `(created_sec DESC, created_ns
DESC, id DESC)` index lets both first and continuation pages stop after
`pageSize+1` index entries without a union scan or temporary sort. Provider
construction finishes before acquiring the catalog gate. Catalog publication
shares the gate with incremental mirror and delete updates. The generation check
prevents a mirror completed during startup reconciliation from being erased by
an earlier scan result. Successful mirrors and cloud deletes update the source
and effective rows in one transaction, while local pruning switches the
effective row to its cloud source, so a cloud-only snapshot remains listed. A
malformed catalog or invalid metadata schema/value is replaced during that
rebuild. Recovery assigns a fresh random positive 63-bit generation rather than
restarting at generation 1, making a collision with a token retained from before
corruption negligible. SQLite `CORRUPT` and `NOTADB` result codes authorize
recovery, as do the fixed metadata query's missing table or column errors;
operational failures such as cancellation, lock contention, permissions,
read-only storage, inability to open the file, and filesystem I/O remain errors.
The catalog uses WAL mode, a five-second SQLite busy timeout, context-aware
operations, and one in-process gate whose acquisition also observes
cancellation. Atomic replacement removes stale target WAL and shared-memory
sidecars after closing the rebuilt database and before renaming it into place.
Page reads open an existing database in read/write mode and therefore cannot
create an empty file when initialization has not run. The index orders by
manifest `CreatedAt` descending with the snapshot ID descending as a stable
tie-breaker, and keyset page tokens include the catalog generation and last
ordering tuple. A create, label change, repair, mirror, or delete updates the
index transactionally; a changed generation invalidates an older page token
instead of returning a page from two catalog states. Once cloud reconciliation
is current, each request reads at most one more index row than its capped page
size, reads manifests only for that page, and performs no provider listing or
cloud manifest fetch. Invalid cloud IDs and manifests make reconciliation
incomplete rather than publishing a partial replacement. Partial local or cloud
reconciliation retains ErrSnapshotCatalogIncomplete even when joined with
another error, and a configured provider without bounded snapshot-listing
support is incomplete rather than successful. A local rebuild carries forward
readable, validated cloud rows. `SnapshotToCloud` supplies manifest publication
with a provider-aware repair callback, so even total catalog corruption is
rebuilt from both authoritative sources rather than returning success with
cloud-only rows missing. If a durable mirror or cloud deletion cannot update the
disposable catalog, the catalog is rebuilt immediately from local directories
and the cloud provider; the operation succeeds only when that repair reconciles
the authoritative sources. If manifest publication succeeds but neither its
catalog update nor repair succeeds, the complete snapshot remains available for
a later rebuild and the caller receives `ErrSnapshotCatalogUpdate`; cleanup is
limited to failures before durable manifest publication. A snapshot directory or
cloud object written while Bark is stopped is imported by the next startup
rebuild. Automatic snapshots and all local callers of `WriteManifest` update the
live local index directly. `MirrorToCloud` updates or repairs the cloud catalog
before writing its digest-only completion marker, so a failed catalog repair
remains retryable. The node derives one effective destination by appending
`SnapshotCloudDestinationPrefix` to the configured base and passes that same
value to manual snapshots, automatic mirror and retention operations, and Bark
reconciliation. A subdirectory that exists but lacks a valid manifest (still
being written, or failed partway through) is silently skipped by discovery.

**Snapshot manifest and payload integrity.** `manifest.json` declares the only
payload files a snapshot holds, `blob.bak` and `metadata.sqlite` (the
metadata file keeps that name for every metadata backend), by size (`blobBytes`,
`metadataBytes`) and SHA-256 (`blobSha256`, `metadataSha256`). A snapshot of a
database without a metadata store, as the ledger's is, carries no
`metadata.sqlite` and declares zero `metadataBytes` and no `metadataSha256`.
Every v0.94.2 manifest declares the file; restoring it leaves a v0.94.2 data
directory, whose first open moves its ledger state. It declares `utxoset.bak`
by `utxoSetBytes` and `utxoSetSha256` when the node keeps the live UTxO set. When
`databaseLifecycle.snapshotTrustKeyFile` names a regular, non-symlink file
holding a shared secret (at least 16 bytes and at most 1 KiB), `Snapshot` also
writes `authentication`, an HMAC-SHA256 under that secret over the manifest with
`checksum` and `authentication` blanked; the unkeyed `checksum` stays a
corruption check only. The node reads the key from one validated file handle and
enforces platform-specific ownership and access-control rules: Unix requires the
current user to own the file with no group or other access; Windows accepts
ownership by the current user or by `BUILTIN\Administrators` when the process
belongs to that group, and allows only the owner, Administrators, SYSTEM,
Creator Owner, and Owner Rights DACL trustees (plus the restricted local
Administrator ACE when Administrators owns the file). Cloud snapshot creation,
manifest inspection, and restore require this trust key so a writer to the
bucket cannot replace both the payloads and their declared sizes or digests.
Local snapshot creation rejects a group- or other-writable parent without the
sticky bit and keeps the newly created directory open while it writes, hashes,
and publishes the backup. The metadata backup is staged in a private directory
beside the snapshot, never in the system temp directory, and moved into the open
directory by handle. This prevents a directory replacement from redirecting
later writes; `Snapshot` then returns `ErrSnapshotDirectoryReplaced`, empties
only the directory it opened, and leaves the replacement untouched. An unkeyed
local restore is accepted on Unix only when the snapshot directory and its fixed
files are owned by the current user or root, are not group- or other-writable,
and every lexical and symlink-resolved directory ancestor, and every symlink in
the path, is owned by the current user or root, with the sticky bit required on
any ancestor writable by group or other. A build that does not stamp
`version.Version`, which includes every test binary, also accepts a sticky
ancestor directory owned by another user, such as a shared temporary root; a
release build never does, and the snapshot directory and its files must still
be owned by the current user or root. The error names the refused ancestor;
set its sticky bit (`chmod +t`) or remove its group and other write access.
Group membership is not trusted: setgid does not stop another member of the
group from renaming entries. A Kubernetes `fsGroup` volume root is group-writable
and setgid, so the deployer or operator must set the sticky bit on it. The
kubelet's `fsGroup` permission change keeps a sticky bit that is already set.
Windows local restores require the trust key. A restore reads the manifest first and, under a trust key, refuses
one whose tag is missing or wrong (`ErrManifestUnauthenticated`) or that
declares no digests. `FormatVersion` 2 adds `id`, the snapshot ID (the snapshot
directory name or cloud prefix segment), inside the authenticated bytes. Under a
trust key, `ReadManifest`, `PeekManifest`, `FetchCloudManifest`, restore,
verify, and catalog listing and reconciliation require the signed `id` to equal
the directory name or object-prefix segment the snapshot was requested by, so a
complete older snapshot copied under a newer name fails with
`ErrManifestIDMismatch` (wrapping `ErrManifestUnauthenticated`). A symlinked
snapshot directory is addressed by the link's name. `WithManifestID` supplies
the expected ID where the manifest is read from a location whose name is not the
ID, such as a temporary download directory. A format 1 manifest carries no
signed ID, so a keyed verification refuses it with `ErrManifestLegacyFormat`
(also wrapping `ErrManifestUnauthenticated`): the snapshot predates signed IDs
and must be re-created. Without a trust key nothing is authenticated, so neither
the ID nor the format version is checked, as before. The expected cloud ID is
the last segment of the cleaned URI path the destination reads, and a keyed read
of a URI with no path segment, such as the bucket root, is refused with
`ErrManifestIDMismatch`, since snapshots are always written one segment below
the destination. `MirrorToCloud` applies the same checks to a signed local
manifest before uploading it. Only after that does it fetch payloads: a cloud
snapshot downloads `manifest.json`, then exactly the two declared files through
`CloudDestination.DownloadFiles`, each stopped at its authenticated declared
size, never listing the prefix, so an extra or oversized object under it is
never read. Before any target or external store is touched, each payload is
checked against its declared size and digest (`ErrSnapshotPayloadMismatch`), for
local snapshot directories too. A manifest written before these fields existed
has no digests and is checked by size only, which is refused when a trust key is
configured. Bark's `Restore` and `VerifySnapshot` probe a local snapshot's
manifest with the same trust key (unkeyed only when none is configured). Under a
trust key, a local manifest that fails authentication, its checksum, or its size
bound is logged with the snapshot ID and is not used, since a writer to the
snapshot directory can cause any of the three; the cloud mirror of the same ID
is selected, with a log line, only if its own manifest authenticates, and
otherwise the RPC returns the local failure's code (`CodeDataLoss`, or
`CodeResourceExhausted` for the size bound) naming both outcomes. Without a key
a corrupted or oversized local manifest is reported without consulting the cloud
copy. Any other local manifest that exists but cannot be read is logged before
the cloud destination is checked. Every node that restores another node's
snapshots needs the same secret file.

`lifecycle.RestoreValidated` restores both stores into an absent or empty target
directory. It opens the staged database with `database.New` to run the startup
consistency checks (`CheckNodeSettings`) and checks the restored tip against the
manifest before returning success.

**Cloud snapshot destinations.** `lifecycle.SnapshotToCloud` wraps
`lifecycle.Snapshot` unchanged, then — if a destination URI is configured —
additionally uploads the snapshot directory's files to object storage under
`<cloudDest>/<snapshotID>` (`snapshotID` = the local snapshot directory's base
name), mirroring the local `SnapshotDir/<snapshotID>` layout; the local copy is
always kept, so cloud is a mirror, not a replacement (a failed upload still
returns an error, since the operator asked for both copies). Nesting under the
snapshot's own ID — rather than uploading flat directly under `cloudDest` — is
what lets more than one snapshot exist at the same configured cloud destination
at once: a flat upload would silently overwrite every previous snapshot's
objects with the newest one's. `database/lifecycle/destination.go` defines the
`CloudDestination` interface (`UploadDir`, non-recursive over a snapshot
directory's flat file list, and `DownloadFiles`, which fetches exactly the named
objects with a per-object byte bound), an optional `SnapshotLister` interface
for cataloging what's already stored at a destination, and
`DestinationRegistry`, an instance-owned registry of schemes and their factories.
Every function that resolves a cloud destination (`SnapshotToCloud`,
`MirrorToCloud`, `RestoreValidated`, `RestoreRecoverable`, `PeekManifest`,
`ListCloudSnapshots`, `FetchCloudManifest`, `DeleteCloudSnapshot`) takes a
`*DestinationRegistry` explicitly. A nil registry behaves as an empty one.
The built-in implementations use the same build tag as the optional storage
plugins and expose explicit registration functions.

- `destination_s3.go` (`dingo_extra_plugins`) — scheme `s3://bucket/prefix`,
  using `s3.NewFromConfig` + `manager.Uploader`/`manager.Downloader` for
  streaming transfer, and `ListObjectsV2`'s delimiter-based listing
  (`CommonPrefixes`) for `SnapshotLister`. Auth is entirely the AWS SDK default
  credential chain (`config.LoadDefaultConfig`) — no explicit access-key/secret
  config, matching `database/plugin/blob/aws`'s convention. An `AWS_ENDPOINT`
  env var (checked directly, since it isn't a standard AWS SDK variable
  `LoadDefaultConfig` would pick up on its own) redirects to a self-hosted
  S3-compatible store — typically MinIO — via `BaseEndpoint` + `UsePathStyle`,
  mirroring `database/plugin/blob/aws`'s `WithEndpoint` option; without this, a
  `snapshotCloudDestination` pointed at anything other than genuine AWS S3 would
  silently try to authenticate against real AWS regardless of intent.
- `destination_gcs.go` (`dingo_extra_plugins`) — scheme `gcs://bucket/prefix`
  (matching `database/plugin/blob/gcs`'s own dataDir scheme, not `gs://`, for
  consistency), using GCS's own `Query.Delimiter`-based listing
  (`ObjectAttrs.Prefix` entries) for `SnapshotLister`. Auth is Application
  Default Credentials via `storage.NewGRPCClient`, matching
  `database/plugin/blob/gcs`'s convention — no explicit service-account config.

**Authenticated snapshot upload.** `MirrorToCloud` requires the trust key and
refuses a local manifest that does not authenticate, including a format 1 or
digest-less one (`ErrManifestUnauthenticated`); such a snapshot must be
re-created rather than gaining the cloud trust root through automatic retry.
Built-in and gRPC destinations open `manifest.json` and the declared payloads
as stable regular files through one `os.Root` (a
symlink or a swapped entry is refused), authenticate the manifest and check
each payload's size and digest through those handles, and upload from the same
handles, payloads first and the manifest last, so a remote manifest marks a
complete upload. The immutable chunk, primary and secondary files, which can
number in the thousands, are not held open together: a pool of eight workers
opens each in turn, checks it against its declared size and digest, uploads or
stages it, and closes it, and the first error cancels the rest. Open
descriptors stay bounded by the pool size plus the fixed payload count.
No other directory entry is read or uploaded. A destination
that implements only `UploadDir` reads pathnames, so `MirrorToCloud` copies the
declared files from the verified handles into a private `.dingo-cloud-upload-*`
directory beside the snapshot, authenticates that copy, uploads it, and removes
it; replacing a file in the snapshot directory after verification cannot change
the uploaded bytes.

`RegisterBuiltinDestinations(*DestinationRegistry)` registers every scheme
compiled into this build (both under `dingo_extra_plugins`, none otherwise — a
`!dingo_extra_plugins`-tagged file provides a no-op version so callers don't
need their own build tag) — composition code (`node.go`'s `New`, and
`cmd/dingo/database.go`'s CLI commands) calls `NewDestinationRegistry` followed
by `RegisterBuiltinDestinations` once at startup and threads the resulting
registry down through `internal/dblifecycle.Manager`/`Service`,
`bark.BarkConfig.DestinationRegistry`, and `dingo.Node`'s own
`destinationRegistry` field — nothing in this call chain re-resolves schemes
against a package-level registry.

An external destination implements `storage.backup/v0` and runs on the
node's plugin host. Set `plugins.storage.backup.provider` to its URI scheme
and `plugins.storage.backup.config.command` to the executable. The scheme can
also be set with `--backup-provider` or `DINGO_PLUGINS_STORAGE_BACKUP_PROVIDER`.
For example,
to mirror to `s3://backups/preview` using an installed backup plugin:

```yaml
plugins:
  storage:
    backup:
      provider: s3
      config:
        command: /usr/local/bin/dingo-backup-s3
databaseLifecycle:
  snapshotCloudDestination: s3://backups/preview
  snapshotTrustKeyFile: /etc/dingo/snapshot-trust.key
```

The selected external destination takes precedence over the matching compiled-in
scheme and works without `dingo_extra_plugins`. The external process receives
its own configured `config.env`; Dingo does not forward its environment or
the snapshot signing key. The plugin transfers individual named objects in
bounded gRPC chunks and lists snapshot prefixes in pages. Dingo owns manifest
authentication, payload checks, and local snapshot and restore paths.

A nonempty `databaseLifecycle.snapshotCloudDestination` requires a trust key
and a valid URI whose scheme matches the selected external provider or an
available compiled-in destination. Local snapshot directories and local
restore paths keep their existing behavior.

**Interrupted truncate marker.** Before `lifecycle.Truncate` begins its batched
blob deletion, it records `chainstate/database_lifecycle_truncate_pending` in the
block store (`database.PendingTruncateKey`, written with
`Database.SetChainStateSynced` so it is flushed before the first delete),
including the target ID/slot/hash, original blob-tip ID/slot/hash, Mithril
floor, and a checksum covering the complete marker. The checksum prevents a
damaged deletion bound from being resumed; the original blob tip cannot simply
be required to remain present because an interrupted attempt may already have
deleted it, and it may legitimately be ahead of the applied metadata tip.
Recovery therefore accepts a current blob tip below the recorded tip as partial
delete progress, requires an equal tip to match the recorded slot/hash, and
fails closed if the current blob tip is newer than the authenticated upper
bound. Tip identity is read directly from the highest `bi` index entry rather
than by resolving its referenced block object: an irreversible cloud delete can
fail after removing the block object but before removing that index, and the
remaining authenticated index must be allowed to drive idempotent cleanup on
retry. This prevents a stale-but-valid marker from deleting only its old blob
range while metadata truncation removes state through a subsequently advanced
tip. The marker remains durable if cancellation or a storage error lands after
one or more blob batches commit, making the intermediate state detectable rather
than leaving metadata silently referencing already-deleted block blobs. A
subsequent truncate validates the marker, resumes the recorded operation
(missing blobs are idempotently skipped), performs metadata truncation, and
clears the marker in the same metadata transaction. Normal node startup refuses
to serve while this marker exists and directs the operator to rerun truncate;
the offline lifecycle service can open the database and complete that recovery.

**Leader schedules.** Block-store chain state names
`leader_schedule:<pool-id-hex>:<epoch>` (`leader.NewChainStateScheduleStore`)
hold JSON fields `format_version`, `epoch`, `pool_id`,
`pool_stake`, `total_stake`, `epoch_nonce`, `epoch_start_slot`,
`epoch_slot_count`, `era_id`, `consensus_identity`,
`distribution_commitment`, and `leader_slots`. Version 7 includes the Tachys
public-distribution commitment and exact epoch context. Election reload rejects
older and unversioned records rather than reusing schedules computed under
different eligibility or persistence rules. Praos records recheck their nonce
and stake inputs. Tachys records additionally require an exact range, era, and
full-distribution commitment match.
The evaluator is not serialized, and the version change needs no SQL schema
migration.

**Rollback notification outbox.** `chainstate/ledger.rollback.pending`
(`database.RollbackIntentKey`) is a version-2 JSON record in the block store,
not in `sync_state`, containing `format_version`, the target `slot` and hex
`hash`, and a newest-first `blocks` array. Each block is named, not carried:
`hash`, `prev_hash`, `id`, `slot`, `number`, `type`. A ranking block that
applied a certified endorser block also names it (`endorser_hash`,
`endorser_slot`) and the transactions of it that the ranking block applied, as
`endorser_txs`: `[start, count]` ranges of positions in the endorser block, in
application order. The writer reads which transactions a block applied from the
transaction index recorded under the ranking block, before the truncation
removes those entries.

The bodies stay in the block store until the record clears. Removing a block
from the primary chain (`database.BlockRetireTxn`, used by every chain
rollback) deletes its `bp`, `bi`, `bh` and metadata keys and writes its CBOR
under `rb` + slot + hash in the same blob transaction, so a rolled-back block
is never found by point, hash or index, and its body is never absent between
the truncation and the delivery of its undo. An operator truncate that runs
while a record is pending first copies each body the record names to its `rb`
key, one transaction per body, and then deletes blocks as it always does. A rollback that learns of the removed
blocks only after the chain dropped them (the lagging ledger iterator's
captured `RollbackBlocks`) writes any body the block store did not keep before
it writes the record. Reading a named block tries the chain first and the `rb`
key second; a block found in neither is replayed without a body and logged.
The endorser transactions are read from the endorser block provider, and from
the Leios store when the provider is not serving (a rollback recovered at
start runs before the network stack exists). The Leios store is not held
by the record: a pinned endorser block is never collected, `RollbackPins`
moves a rolled-back certification's endorser block back to the volatile
partition instead of deleting it, and collection is bounded by the pin
watermark the rollback lowered, so the transactions are normally still there
when a recovery reads them. An endorser block that has been collected, or was
never persisted, leaves that ranking block's endorser undo to be resolved from
what the truncation left, and logged when it cannot be.

Deleting the `rb` bodies is the last step: the record is cleared only after
the ledger rollback committed and ordered undo delivery completed, and
`Database.ReleaseRolledBackBlocks` then deletes the `rb` keys, except, on a
node with an IndexerDB, those up to the IndexerDB tip while that tip is itself
a retained body: those stay until the writer rolls back past them. The release
runs only while no record is pending, after each clear, at the end of a
rollback that wrote no record, and at ledger start, so a stop between the
clear and the delete leaves bodies the next start removes. Mithril import
completion removes the record (`Database.ClearImportedChainState`).

Metadata-only replay resolves the blocks from the ledger's applied points
through the published ledger tip, not from the primary chain suffix. It
enqueues Undo only after the truncation commits, while the
transaction event mutex still excludes a later Apply. A deeper multi-window
rollback merges its blocks into the pending record rather than replacing the
earlier ones. If a reconciliation rewind is refused before changing the chain,
the prior record is restored; a newly created one is cleared. Recovery is
at-least-once, and consumers must tolerate a duplicate undo after a crash. An
applied point whose body was removed with no record pending and no `rb` key
left cannot be captured after a restart; recovery logs and counts that
notification gap instead of substituting a block from the replacement chain.

A record names at most 4096 blocks, 65536 endorser transaction ranges covering
at most 1048576 transactions, and each hash is at most 64 bytes; a larger rollback logs a degraded-recovery
warning and continues with live delivery. A record recovery cannot replay as a
truncation -- its point leads the applied ledger tip, or has left the primary
chain -- still has its undo delivered before the record is removed. A stored
value over 4 MiB, with an unknown field, another `format_version`, or beyond
the writer's limits is unreadable: it is logged and removed so one damaged
record cannot permanently prevent startup.

A v0.94.2 database holds the record as a version-1 `sync_state` row that
carries each block's `cbor`, because that release deleted the bodies from the
block store when it truncated the chain. The open-time move
(`moveReleasedRollbackIntent`) reads the row with
`MetadataStore.GetSyncStateBounded` (about 91 MB, the size that release could
write), decodes the `blocks` array element by element under that release's
4096-block and 64 MiB limits, writes each body back as an `rb` key in a
transaction of its own, writes the version-2 record with `Sync`, and removes
the row. A block-store record that already exists is kept and the row only
removed. An unreadable row is removed without a record, as that release's
recovery did.

**Mid-epoch era switch.** Key `mid_epoch_era_switch` in `sync_state` holds
`epoch:slot:from_era:to_era` for the last era translation applied inside an epoch
that follows an empty epoch. The epoch row carries `to_era` and the translated
`pparams` row is keyed at `slot`; a rollback or truncation to an earlier slot
restores the row's `from_era` and deletes the key in the same sweep.

**Pending ratification.** The LedgerDB set's `1` row holds a JSON record
(`epoch`, `boundary_slot`, `id`, and `snapshot` when the boundary left that
epoch's `pool_stake_snapshot`, `epoch_summary` and reward-input rows to the
same job) naming the latest boundary whose RATIFY decision or mark snapshot
has not been written yet. The ledger reads and writes it through its
`LedgerDB` as the key `dingo:governance:ratify-pending`. The row is journaled
at the record's `boundary_slot`, the slot the decision is written at, so a
rollback that keeps the boundary keeps the record or its deletion together
with the decision, and a rollback below the boundary leaves neither. The
incomplete stake input rows (`S` kind 2) and the delegator inactivity
activation (`0` rows) are journaled at their boundary slots the same way; no
rollback code deletes any of the three. A store written by a release that
kept them in `sync_state` has them loaded into the set at startup, before the
SQL copy of the family that owns each is deleted. A pending
ratification record whose `boundary_slot` is above that store's tip is not
loaded: the store was reverted below the boundary before the load, and the
ledger applies the boundary again and writes the record itself.
`GetPostSnapshotRewardCredits(slot)` returns each stake credential's total of
the `account_reward_delta` credits at `slot` with `post_snapshot` set, which the
deferred mark snapshot subtracts from the live stake read to recover the SNAP
point. `GetPostSnapshotRewardCreditEvents(slot)` returns the same credits one
row each with their `tx_hash` source hash, which the Koios parity check pairs
with proposals to find the deposit refunds a boundary credited. It is
answered from the set's post-snapshot
credits, which keep the source hash of each credit the set followed; a credit
the set loaded from the store is a total with no source hash, so a slot holding
one fails with `ErrLedgerStateUnserved` rather than list events it cannot
name. The reward round's block counts and epoch fees, and the capture's
`CountEpochPoolBlocks`, fail with `ErrLedgerStateUnserved` when the set
cannot serve them. The boundary
transaction writes it; the transaction that writes the decision's ratified and
expired marks -- the background ratification job's, or the next boundary's --
deletes it. A background job can decide while the boundary is running. Its
writer waits for the boundary to release the write phase, then checks that
the same pending record is still present before applying the decision.
A rollback below `boundary_slot` removes it through the set's
journal. Start-up with the record present rewinds below the boundary through
a rollback intent, because the state the decision must be taken on no longer
exists; a rewind beyond the intent's block limit fails start-up.

**Reward precompute chunk cursor.** Key
`dingo:stake-reward:precompute-cursor:<snapshot epoch>` in `sync_state` holds a
version-2 JSON record: `format_version`, `snapshot_epoch`, the `generation` the
round was resolved under, `input_fingerprint` (a hash of every pool-level input
the calculation reads -- ADA pots, reward snapshot, pool inputs, reward
parameters, block counts and prefilter slot), the hex `last_pool_key_hash` and
`completed_pools` count of committed pools, the running
`effective_rewards`/`unspendable_rewards` totals, `done`, and, once done,
`output_fingerprint`, a hash of the finished `reward_pool_output` rows. Each
chunk reads it and resumes from the next pool (ascending `pool_key_hash`,
`GetRewardPoolInputs`'s order) only while the input fingerprint matches and the
epoch holds one pool output per completed pool; otherwise it clears the epoch's
outputs (`DeleteRewardOutputsForEpoch`) and starts over. A resumed round keeps
the captured slot the cursor records, whichever slot the background run, the
epoch boundary or start-up resolved it at, so a round's output rows carry one
captured slot; a round resumed before rounds adopted the cursor's slot holds
rows at several. A chunk saves its pool outputs and their account outputs in
one transaction at one captured slot. A finished cursor whose output
fingerprint matches the stored pool outputs is the precompute's completion
record.

Background reward precompute captures the rollback generation and boundary
fence before reading the epoch or opening a calculation snapshot. Every
chunk and single-pass writer checks those values before opening its write
transaction. A change to either value invalidates the attempt; while a
boundary owns the write phase, precompute leaves the write to the boundary.

**Credited reward rounds.** Table `reward_credit_round` holds one
`{snapshot_epoch, boundary_slot}` (`models.RewardCreditRound`) row for each
reward round an epoch boundary applied without writing account rows. The row
remains until rollback crosses its boundary, preventing the same snapshot from
being applied twice. A credential's balance is `account.reward` plus its
output rows in an applied round with `spendable = TRUE`, `guarded = FALSE` and
`folded = FALSE`. The MCP `get_account` tool (from the ledger state or the SQLite
database) and the Blockfrost account endpoint report that sum.
`GetLiveStakeInputsForPools`, DRep voting-power reads and historical stake
reconstruction join through this table, so the set of applied rounds does not
consume a growing SQL bind list. Historical reads include only rounds whose
`boundary_slot` is at or before the requested slot.
`ClaimPendingRewardCreditsForCredential` (one stake credential's rows) and
`ClaimUnfoldedRewardCredits` (up to a limit of one round's rows, in `id` order)
select a credited round's unfolded rows, with `FOR UPDATE` on PostgreSQL and
MySQL, set `folded` on them and return them for the caller to write to their
accounts in the same transaction. `FoldPendingRewardAccountOutputs` sets
`folded` on one credential's rows. Lookups of one stake credential's unfolded
rows test the flag as `NOT folded`, so SQLite reads them on the credential
index rather than the `(spendable, guarded, folded, epoch)` pending index,
which serves the per-round probes (`HasPendingRewardCreditRounds`,
`ClaimUnfoldedRewardCredits`, and the compaction due probe
`HasUnfoldedRewardCreditsThroughEpoch`, which tests the rounds through a given
epoch). `GetPendingRewardCreditRounds` and
`SetPendingRewardCreditRounds` read and replace the table rows.
`ClaimUnfoldedRewardCredits` selects the ids on the pending index first and
then reads the rows by primary key, so a claim, including an empty one, does not
visit every spendable, unguarded row. On SQLite the row read names the table
`NOT INDEXED`: statistics taken while the table was small put a few rows behind
each epoch, and with them SQLite searched
`idx_reward_account_output_epoch_pool_cred_type` for every credited round to
keep the listed ids.
`DeleteRewardStateAfterSlot` drops every round whose `boundary_slot` is after
the rollback slot and clears `folded` on its surviving outputs. It also zeroes
`reward_ada_pots.rewards` for every pots epoch from 2 up whose snapshot epoch
(two below the pots epoch) has no `reward_pool_output` left: applying a round
writes its pot into the earlier pots-epoch row, which the sweep does not
delete, and a nonzero pot marks a round as precomputed, so a pot whose outputs
the rollback removed must not survive it. A round whose outputs survive keeps
its pot.
`DeleteRewardStateBeforeEpoch` keeps applied rounds' unfolded rows. Migration
31 imports any earlier JSON list from
`models.PendingRewardCreditRoundsKey` into this table.

**Reward eligibility recheck.** Key `dingo:reward-credit:eligibility-recheck`
(`models.RewardEligibilityRecheckKey`) holds the JSON list of credentials whose
account state `RestoreAccountStateAtSlot` restored in a rollback.
`TakeRewardEligibilityRecheck` returns and clears it; the epoch boundary
re-reads those credentials' registration, together with every credential
`GetStakeCredentialsWithRegistrationEvents` returns for the slots between the
round's pots capture and the boundary; the boundary reads it for every
per-pool round it applies, whether or not a rollback ran, and the set's
registration history answers it. A node whose live set serves the
outputs ignores the list: the cursor's `rollback_seq` and `captured_slot`
fields (additive to the version-2 record) tell the boundary whether a rollback
ran since the round began.

**Pending reward stake inputs.** An `S` row of kind 2 marks a mark snapshot
whose `reward_stake_input` rows the set holds only in part, and is valued with
the snapshot's boundary slot. The set writes a snapshot's stake rows in the
boundary's own apply, so the ledger never creates one: a row exists only in a
store migrated from a release that wrote those rows after the boundary
committed and stopped before the last of them, recorded there under the
`sync_state` key `dingo:stake-reward:stake-inputs-pending` as
`{"entries": [{epoch, boundary_slot}]}`. Startup first rebuilds each such
epoch from that store's UTxO and delegation history and clears its entry; the
load of the reward inputs copies each entry that remains into the set before
the key is deleted with the reward inputs' SQL rows. While
a snapshot is marked its stake rows are incomplete: a reward round rebuilds
them from the historical reconstruction and clears the mark in the same
transaction, and a read-only reader is refused them.

The truncate deletion range ends at the newest block in the indexed blob chain,
not at the metadata ledger tip. During live synchronization, BlockFetch can have
persisted a speculative blob tail that the ledger has not applied yet. If the
requested target equals the metadata tip, that tail must still be deleted;
treating the operation as a no-op would leave non-contiguous block indexes
visible after the live node rebuild and prevent ChainSync from making forward
progress.

`lifecycle.RestoreValidated` accepts a local directory or a cloud destination URI
for `snapshotDir`. With a cloud URI, it fetches the manifest and downloads the
declared payloads into a temporary local directory (`downloadCloudFiles`)
before proceeding with restore. A local snapshot's
payloads are copied the same way before verification, so a file replaced after
its digest check is never read. Both the downloads and the copies are created
beside the restore target, on the volume sized for the restored data, never in
the system temp directory, and are removed when the restore returns. Restore and
snapshot verification remove matching sibling work directories older than seven
days before starting, unless a running restore still holds them; newer
directories may belong to another active operation. On Unix, a populated
staging, payload-copy, or cloud-download directory left by a restore that exited
without cleaning up is removed at once, since no process holds its lock. Windows
directory handles take no such lock, so there only the seven-day cutoff applies.
On Unix, a matching directory owned by another user is skipped rather than
opened or removed.
Bark snapshot verification authenticates and inspects the manifest before
resolving storage providers and supports only Badger plus SQLite, whose complete
restore fits inside the temporary local target. It rejects PostgreSQL/MySQL
metadata and S3/GCS blobs before starting a provider because they need
separately configured disposable resources; reusing the live provider
configuration would mutate the active database or leave a new object namespace
behind. Restoring from the cloud requires the full per-snapshot URI
(`<cloudDest>/<snapshotID>`, the same one `SnapshotToCloud` uploaded to), not
the bare base destination, which is a catalog of potentially many snapshots.
This is also how a snapshot captured on one node can be restored onto another,
since the two never need to share a filesystem.

Local restore copies the two manifest-declared payloads into a private temporary
directory, bounded by their declared sizes, and verifies and consumes those
copies. Replacing a source pathname after verification cannot change the bytes
restored. Cloud downloads reject existing output paths and propagate transfer
completion errors. `TruncateAfterSlot` and `RollbackMetadataAfterSlot` lower
the history-expiry cursor to the rollback point through the blob handle of
their transaction, or in a blob transaction of its own when the transaction
carries none, since replay stores blocks only above it; a cursor already at or below the point
is left alone, so a routine rollback does not restart the scan at slot 0. An
expiry failure ends the current round before any later block is processed.
A block a payload in use still names (`BlockHoldsActivePayloads`) is not
expired, and the cursor moves past it: the pruner records it in the
`history_expiry_held` chain state (`Database.HistoryExpiryHeld`, slot and hash
pairs) and checks each recorded block at the start of every round, expiring it
once nothing uses it. A round therefore costs the newly eligible blocks plus one
check per held block, not a re-scan of the chain after the first held block.
The held blocks are saved before the cursor moves past them, and a failed save
leaves the cursor where it was, so no block is passed without being recorded.
Both rollback entry points drop the held blocks above the rollback point with
the cursor; a recorded block nothing uses any more is dropped from the record,
including one that is already expired or no longer stored.

`database/lifecycle/cloud_destination_credentials_test.go`
(`dingo_extra_plugins`) exercises both real implementations end to end — upload,
list, fetch-manifest, download+restore, delete — against a real bucket, skipping
outright when no credentials are configured
(`DINGO_TEST_S3_BUCKET`/`DINGO_TEST_GCS_BUCKET`, the same convention
`internal/integration/storage_migration_test.go` already uses for the blob-store
plugins); CI's MinIO service exercises the S3 half for real via `AWS_ENDPOINT`.
Before this, only the generic orchestration logic
(`SnapshotToCloud`/`ListCloudSnapshots`/etc.) had test coverage, against a fake
`CloudDestination` — the real S3/GCS client code itself had none.

`lifecycle.ListCloudSnapshots(ctx, cloudDest, manifestOpts...)` lists every
authenticated snapshot stored at a base cloud destination: it parses `cloudDest`
into a `CloudDestination` and, if that implementation satisfies
`SnapshotLister`, calls it — each S3/GCS implementation enumerates the sub-paths
one level under the configured prefix (its own delimiter-based listing) and
fetches just each one's `manifest.json` (via the new `ParseManifest([]byte)`,
factored out of `ReadManifest` so a manifest fetched as in-memory bytes
validates the same way one read from a local file does), never downloading the
full blob/metadata backups just to build a catalog. `ok=false` (not an error)
means cloud listing isn't available — an empty `cloudDest`, or a destination
type that doesn't implement `SnapshotLister` — so callers can degrade to
local-only rather than failing.

Two further optional `CloudDestination` capabilities, meaningful on a
destination parsed from a *specific snapshot's own* URI (`JoinCloudURI(base,
snapshotID)`), not a base destination: `CloudManifestFetcher.FetchManifest(ctx)`
fetches just that one snapshot's manifest (used to cheaply check "does this
snapshot exist here" without a full download), and `CloudDeleter.Delete(ctx)`
removes everything at that location (both refuse outright on an empty prefix, to
avoid a misuse that would otherwise list/delete an entire bucket).
`lifecycle.FetchCloudManifest`/`lifecycle.DeleteCloudSnapshot` are the
corresponding package-level helpers, each with an `ok bool` return
distinguishing "destination type doesn't support this" from a real failure. When
`ok=true`, a non-nil `err` from `FetchCloudManifest` means an actual fetch was
attempted: `errors.Is(err, lifecycle.ErrCloudSnapshotNotFound)` distinguishes a
confirmed-absent manifest (both S3's `NoSuchKey`/`NotFound` and GCS's
`storage.ErrObjectNotExist` are wrapped in this sentinel by their respective
`FetchManifest` implementations) from a real communication failure (auth,
network, timeout) that happens to occur while checking — bark's
`cloudSnapshotExists` uses exactly this distinction so a snapshot whose cloud
probe merely *failed* is reported as `CodeUnavailable`, not folded into the same
`CodeNotFound` a genuinely-absent snapshot gets (which would otherwise be
indistinguishable from real data loss to an operator). Together these are what
let bark's `Restore`/`VerifySnapshot`/`DeleteSnapshot` handlers act on a
snapshot whose local copy is gone (deleted, or never synced to this node) but
whose cloud mirror still exists. The RPC handlers live in `bark/database.go`.

**Truncate.** A rollback to a point has three scopes in
`database/truncate.go`, which share one implementation
(`Database.rollbackAfterSlot`):

- `Database.TruncateAfterSlot` moves the ledger's database back to the point.
  The ledger state is in the LedgerDB, which rolls back from its own journal,
  so this reverts block-store state only: the offsets of the transactions the
  LedgerDB indexed after the slot, the Leios certification markers and the
  Leios pins certified above it (see "LeiosDB"), the history-expiry cursor
  and held blocks, and `chainstate/tip`. It issues
  no SQL statement. `ledger.LedgerState.rollback` and `lifecycle.Truncate` of
  a database whose ledger state has moved call it. The ledger's rollback finds
  the transactions through the set it named with `SetLiveUtxoSource`, before
  its own staged rollback commits. An offline `lifecycle.Truncate` has no such
  binding and rolls the set back before this call, so it removes those
  offsets itself first, from the set's index (`TruncateTxIndex`): the
  rollback forgets the transactions it drops, and a stop between the two
  repeats the deletes.
- `Database.RollbackMetadataAfterSlot` reverts the metadata rows above the
  point and leaves the tip: the IndexerDB's rollback of its own rows
  (`internal/node.Backfill.RollbackTo`).
- `Database.RevertStoredLedgerAfterSlot` reverts the rows and moves the tip,
  for a v0.94.2 database whose ledger state is still in its metadata store. It
  needs a transaction over both stores (`Database.Transaction`).
  Its caller is the revert before the move into the LedgerDB
  (`lifecycle.RewindMetadata`), in the v0.94.2 migration. `lifecycle.Truncate`
  opens a migrated database, so it moves only the block-store state back
  (`Database.TruncateAfterSlot`) after the set's own rollback.

The row sweep of the last two deletes certificates, account/pool/DRep state,
protocol parameters, governance, epochs, reward state, block nonces, network
state, and UTxOs/transactions added after a slot, and restores UTxOs spent
after that slot; a family whose rows are already deleted is skipped. A sweep
given no transaction opens one over both stores, and a transaction with no
metadata handle is refused, so the rows never revert statement by statement.
The UTxO and transaction portions of the sweep are
keyed on slot alone (`added_slot > slot`, spend `slot > slot`), unlike
`DeleteBlockNoncesAfterPoint`, which is point-aware (`slot > ? OR (slot = ? AND
hash <> ?)`) so same-slot competitors cannot survive. Because those UTxO/tx
predicates cannot express a same-slot competitor, a rollback target at the
applied tip's slot with a different hash would restore and delete nothing at
that slot; `ledger.LedgerState.rollback` is what prevents that, redirecting
below the contested slot rather than the sweep handling it.
`RestorePoolStateAtSlot` runs *before* `DeleteCertificatesAfterSlot` in this
sweep, not after: it detects which pools need their denormalized
`pledge`/`cost`/`margin`/VRF/reward-account fields reverted by querying
`PoolRegistration` rows with `added_slot > slot` — the very rows
`DeleteCertificatesAfterSlot` removes, so restoring first (while those rows
still exist) is what lets it find the surviving prior registration to revert to,
rather than silently leaving every re-registered pool's discarded values in
place. It also deletes pools with no registration at or below `slot`, removing
their `pool_registration_owner` and `pool_registration_relay` rows first:
those tables reference `pool` directly (`fk_pool_owners`, `fk_pool_relays`) as
well as through their registration, and MySQL and PostgreSQL reject the pool
delete while such rows remain. The denormalized-field `UPDATE` and the companion
`latest_op_cert_sequence` `UPDATE` immediately after it are both scoped to only
the pools a given rollback actually affects — a CTE restricts the first to pools
with a `PoolRegistration` row above `slot`, and the second is restricted to the
`pool_key_hash` values `RestorePoolStateAtSlot`'s own leading `DELETE FROM
pool_opcert_sequence WHERE slot > slot` actually removed (captured before that
delete runs, since the rows it needs are gone afterward) — rather than rewriting
every pool row on every rollback. That capture reads the discarded slot range
without SQL `DISTINCT` and deduplicates the slot-bounded result in memory. On
SQLite, `DISTINCT pool_key_hash` otherwise chooses the pool-ordered index and
scans the retained block history instead of ranging over the `slot` index. The
unscoped shape this replaced computed each
pool's correct latest value regardless (so it never produced a wrong result),
but its cost was `O(pool_count²)` per rollback and completely flat against
rollback depth: at mainnet scale (2823 pools) the denormalized-field statement
alone cost ~1.5s of every ~2s `TruncateAfterSlot` sweep, held for the ledger
write lock's whole duration on every fork (`fork_depth=1` rollbacks are the
common case). The scoped statement is built through
`sqlstore.Dialect.UpdateFromJoinSQL`, since MySQL has no `UPDATE ... FROM`
syntax and needs `UPDATE ... JOIN ... ON ... SET ...` instead. The MySQL form
qualifies every assignment target with the target table (`pool.pledge = ...`),
because the joined "latest known value" source projects columns with the same
names as `pool`'s own; the SQLite and PostgreSQL `UPDATE ... SET ... FROM ...`
form keeps assignment targets unqualified, since both engines reject a
table-qualified target there. `database.MithrilTrustBoundarySlot` reads the
persisted Mithril trust-boundary sync-state key so an offline truncate can
enforce the same floor the live ledger does, without needing a running
`*LedgerState`; it treats a failed read the same as "no boundary recorded"
(returns 0, logging the failure), which is the right fail-open behavior for its
other caller (a consumed-UTxO recovery heuristic) but wrong for a safety check —
`MithrilTrustBoundarySlotStrict` is the fail-closed variant `lifecycle.Truncate`
actually uses for its boundary check, propagating a read error instead of
silently treating it as "no boundary" and letting an unverifiable truncate
through. Because a Mithril sync writes the boundary only when it completes,
`lifecycle.Truncate` first refuses a database whose `sync_status` is
`in_progress`: its imported rows sit above any target and no boundary exists
yet to refuse it. It propagates an unparseable value the same way, and an empty one too:
`GetSyncState` reports an absent key as the empty string, so before concluding
that no boundary was recorded the strict variant asks the `sync_state` keyspace
(`ListSyncStateKeysByPrefix`) whether the row exists at all — a row that exists
and holds nothing is a malformed boundary, not the absence of one. That extra
query runs only on the empty-value path, and `MithrilTrustBoundarySlot` skips it
entirely: it discards every failure as 0 anyway. Consumed-input recovery reads
it at most once per call, only after a producer is absent from both stored and
in-flight state. After the sweep, `TruncateAfterSlot` loads the new tip's
evolving nonce with a single exact-point `GetBlockNonce(point)` lookup.
`GetBlockNonce` reports a missing row as `(nil, nil)`, not an error, so silently
continuing used to seed the resumed evolving-nonce fold (`LedgerState.loadTip` →
`ledgerProcessBlocks`'s `runningNonce`) from empty bytes — corrupting every
block nonce computed for the rest of that epoch and, through it, the following
epoch's nonce, which fails VRF verification for every header in that epoch
regardless of which honest peer serves it (observed live on 4
independently-synced Preview-testnet nodes). The LedgerDB's `block_nonce`
family retains only the last 3 epochs plus each epoch's single checkpoint row
in every storage mode (`ledger/chainsync.go`'s
`cleanupBlockNoncesBefore`). An API node's IndexerDB retains the historical
block rows used by Blockfrost epoch and pool block lists, so an unbounded
disaster-recovery truncate — or, for Ouroboros Genesis chain selection, an
ordinary rollback deeper than the Praos security parameter, since Genesis has no
k-bound — can land on a slot whose own row was already pruned by that routine
retention. For a non-Byron target with an empty lookup, `TruncateAfterSlot` now
consults `hasBlockNonceCheckpointAtOrBeforeSlot`: if a valid checkpoint row
(`is_checkpoint` with a 32-byte nonce, retained forever regardless of the
3-epoch window) survives at or before the target's slot, the truncate proceeds with a nil nonce instead of
being rejected, deferring reconstruction to the ledger layer — this package
deliberately has no era/VRF knowledge to fold a nonce itself.
The ledger uses `reconstructTruncateGapBlockNonces` to fold the evolving nonce
from the nearest surviving checkpoint through the retained block CBOR up to the
target. It shares the per-block VRF fold (`foldBlockEtaV`) with the Mithril repair.
Startup runs this reconstruction after the Mithril repair. In-process rollback
runs it after the rollback transaction commits and before publishing the
restored tip and its nonce together. `lifecycle.DeleteBlocksAfter` only removes
blocks strictly after its target, so the block bodies remain available to the
fold.
`hasBlockNonceCheckpointAtOrBeforeSlot` checks only that a checkpoint row with
a 32-byte nonce exists; rows with any other nonce length are ignored, here and
by the ledger. With a chain attached, the ledger takes the newest such
checkpoint that is on the primary chain, skipping checkpoints of abandoned
forks. A missing canonical checkpoint fails startup or triggers a fatal
rollback error before the restored tip is published. Without an attached chain
(offline tooling) there is no membership check: reconstruction folds from the
newest valid checkpoint at or before the target, so it is only as safe as the
database's own checkpoint rows. Every epoch writes a checkpoint, and the Mithril
repair guarantees one at the trust boundary. Byron-era targets are exempt
because PBFT blocks have no Praos nonce.

`lifecycle.Truncate` additionally removes blob-store blocks above the target via
`lifecycle.DeleteBlocksAfter`, which batches deletes across many blob
transactions (`DefaultBlockDeleteBatchSize`, 10,000 blocks per transaction)
rather than the one-transaction-per-block pattern
`Chain.Rollback`/`ChainManager.removeBlockByIndex` use — adequate for a normal
bounded rollback, too slow for a truncate spanning a large fraction of the
chain. Iterator errors are checked both before and after each batch walk so an
S3/GCS listing failure cannot be mistaken for a genuinely empty range and
followed by metadata truncation. Failed-batch counts follow backend transaction
semantics: Badger rolls the batch back and reports only earlier committed
batches, while the GCS/S3 transaction handles implement `types.IrreversibleTxn`,
making already-issued object deletions explicit and countable even when the
batch later fails. Target resolution
(`lifecycle.ResolveTargetByHash`/`ResolveTargetBySlot`/`ResolveTargetByNumber`)
accepts a block hash, a slot (resolved to the highest existing block at or
before it, since most slots have no block of their own), or a block number
(binary-searched over the blob store's internal block ID space, since block
number/height is not itself an indexed blob key). That ID space is not
guaranteed contiguous: a chain bootstrapped or drain-imported from a Mithril
snapshot can leave gaps of never-imported IDs, so
`ResolveTargetBySlot`/`ResolveTargetByNumber`'s binary search probes via
`database.BlockAtOrAfterIndex` (seeks forward to the next actually-indexed block
on a gap) rather than `BlockByIndex` (fails outright on any missing ID) — the
same recovery `chain.go`'s forward iterator already uses for the same kind of
gap. `ResolveTargetBySlot`/`ResolveTargetByNumber` are structurally guaranteed
to return a block on the current genesis-to-tip lineage, since they
binary-search that same ID space; `ResolveTargetByHash` resolves purely through
the hash index and has no such guarantee. `Truncate` itself cross-checks this
regardless of which resolver was used — reading `target.ID`'s block back via
`BlockByIndex` and requiring both its slot and hash match
`target.Slot`/`target.Hash` — because `DeleteBlocksAfter` deletes blob-store
blocks by ID range while `TruncateAfterSlot` deletes metadata using
`target.Slot` directly as the cutoff (not `target.ID`), and the two only
describe the same rollback when `target`'s ID, slot, and hash all genuinely
match the same block on the current chain; checking hash alone would still let a
target with a valid ID/hash pair but a forged or otherwise-wrong slot cut blob
and metadata history at two different points. A mismatch on either field fails
closed (`ErrTruncateNotStarted`) before any deletion, rather than letting blob
and metadata history diverge. Unlike `Chain.Rollback`, truncate does not reject
a target beyond the configured security parameter: that guard protects
*automatic* rollback during normal sync, while an operator explicitly invoking
truncate (the CIP-0135 disaster-recovery case — a network partition longer than
Ouroboros Praos's rollback limit) is the informed-consent replacement for it.
`lifecycle.Truncate` returns the number of blocks `DeleteBlocksAfter` actually
reports having deleted, not `tipBlock.ID - target.ID`: with a sparse ID space,
that difference is only an upper bound on how many blocks exist in the range,
not a count of how many actually do. This is what surfaces as `blocks_removed`
in the `dingo database truncate` CLI output and bark's `GetTruncateStatus` RPC.

**Automatic snapshots and the CLI.** `internal/dblifecycle.Manager` subscribes
to `event.EpochTransitionEventType` on the EventBus — the same async, decoupled
pattern `ledger/snapshot.Manager` uses for stake/reward snapshots, not the
synchronous in-transaction hook, since a multi-gigabyte backup must never run
inside the ledger's write transaction — and captures a snapshot into a
deterministically named `epoch-<N>` directory when
`databaseLifecycle.snapshotEnabled` is set, gated by `snapshotEveryNEpochs` and
pruned to `snapshotRetention`; if `databaseLifecycle.snapshotCloudDestination`
is also set, every automatic snapshot is additionally mirrored to that
destination via `lifecycle.SnapshotToCloud` (see "Cloud snapshot destinations"
above). Automatic snapshots are rejected when the primary blob provider is `s3`
or `gcs`: those providers have no version-capture primitive, so their backup is
an unbounded remote-object iteration that would hold `PauseCommitsContext` for
its full duration. They are also rejected for the `badger` primary provider:
Badger's native backup API combines MVCC-view selection with streaming every
retained version and does not expose a separate, cheap capture step, so the
commit barrier would otherwise span the full production-scale local backup. This
restriction is limited to the automatic manager; the `dingo database snapshot`
CLI and Bark's `DatabaseService` manual `CreateSnapshot` operation remain
available for an operator who deliberately accepts that duration. The
deterministic naming makes a redelivered epoch-transition event (e.g. after a
restart) a harmless no-op: `Snapshot` already refuses to overwrite an existing
directory. `internal/dblifecycle.Service` is the single entry point both the
`dingo database snapshot|restore|truncate` CLI commands
(`cmd/dingo/database.go`) and bark's `DatabaseService` handler
(`bark/database.go`) call. By default it opens its own `*database.Database`
against the configured data directory the same way `load`/`mithril` do (offline
mode — must not run against a data directory a `dingo serve` process currently
has open); `Service.SetLiveNode` optionally binds it to an already-running
`*dingo.Node` instead, so Snapshot/Restore/Truncate all operate on that node's
live storage in-process rather than requiring a stopped node (Restore/Truncate
quiesce and rebuild it; Snapshot reads it directly, never quiescing).
`node.go`'s `Run()` does exactly this when bark is enabled with a snapshot
directory configured. See [live database lifecycle](ARCHITECTURE.md#live-database-lifecycle)
for the ownership boundary, `node_lifecycle.go` for live reconstruction and
`bark/database.go` for the gRPC surface.

## Mithril Snapshot Store

`dingo mithril snapshot create` and `dingo mithril serve` keep artifacts in an
object store selected by `mithril.server.artifactStore` (a directory, or an
`s3://` or `gcs://` URI in builds with `dingo_extra_plugins`), not in the
metadata or blob stores. A snapshot's objects are keyed under its 64-hex-digit
artifact hash; certificates are keyed by certificate hash under
`certificates/`, and the aggregator state is a single root object:

| Key | Content |
|---|---|
| `<hash>/artifact.json` | `CardanoDatabaseSnapshot` JSON without locations; written last and used as the completion marker |
| `<hash>/<NNNNN>.tar.zst` | zstd tar of the `immutable/NNNNN.{chunk,primary,secondary}` trio |
| `<hash>/digests.tar.zst` | zstd tar holding `digests.json`, the SHA-256 of every immutable file |
| `<hash>/ancillary.tar.zst` | zstd tar of the newest `ledger/` state files and `ancillary_manifest.json`, the Ed25519-signed digest map |
| `certificates/<hash>.json` | Mithril certificate JSON served by `/certificate/<hash>` |
| `aggregator.json` | aggregator epoch, protocol parameters, closed signer set (BLS key, proof of possession, stake) and the genesis and latest certificate hashes; signer stake and BLS key come from the configured stake distribution, and a restart refuses a set whose stake or keys that distribution does not grant |

Local stores write each object to a uniquely named `.partial-*` file and
rename it, so a reader never sees a partial object and concurrent writers of
one key do not share a file. A run that fails before writing `artifact.json`
deletes the objects under the hash unless another run has published the
snapshot whole. Removal, by a failed run or by retention
(`mithril.server.keepSnapshots`), deletes `artifact.json` first, so an
interrupted removal leaves an unlisted remainder rather than a listed snapshot
with missing archives, then reads `artifact.json` back after deleting the
archives and deletes it again unless every archive has been rewritten. Every
write of `artifact.json`, by a producer or by the aggregator when it records a
certificate, opens each archive afterwards and deletes `artifact.json` again
when one is missing or cannot be confirmed.

## Store Topology

```mermaid
flowchart LR
    Node[Dingo node / ledger / API packages]
    DB[database.Database]
    Txn[database.Txn]
    Metadata[metadata.MetadataStore]
    Blob[blob.BlobStore]
    SQL[(SQLite / PostgreSQL / MySQL metadata DB)]
    KV[(Badger / GCS / S3 blob store)]

    Node --> DB
    DB --> Txn
    Txn --> Metadata
    Txn --> Blob
    Metadata --> SQL
    Blob --> KV
```

`dingo load` from an HTTPS ImmutableDB root, or HTTP on loopback for local
development, keeps a source-keyed download cache under
`<databasePath>/immutable-download`.
Non-loopback HTTP and private or special-use HTTPS destinations are rejected
for the initial request, every redirect, and every resolved dial target. The
downloader does not use proxy settings. `staging/` holds chunk triads
in flight, each file written as `<name>.part` and renamed when complete;
`ready/` holds the contiguous chunks the loader reads. A copied chunk leaves
`ready/` once a later chunk holding a block is copied, so the cache keeps the
chunk holding the chain tip, which the next run resumes from. Source keys keep
completed files from one root out of another root's replay. Aggregate transfer
and cache bounds follow the requested chunk range and format limits. Before a
chunk enters `ready/`, every index-derived block span is checked against the
maximum network block size. Each downloaded block body is verified against its
header commitment before `Chain.AddBlocks` persists it. Each write also
preserves free space on the cache filesystem; an unsuccessful import removes
its staging files after all fetch workers stop.
The loader can persist blob batches ahead of the ledger worker. Any replay
failure rewinds that blob suffix to the last applied metadata tip before the
command returns, so a rejected batch cannot become the next run's canonical
starting point. If the storage backend refuses that rewind, the command returns
both errors and the database requires recovery before another load.

## Live UTxO set

On every on-disk database `<databasePath>/ledger/utxo` holds the live UTxO set
and the ledger state it computes (`internal/utxoset` over
`database/ledgerdb/badgerutxo`); the metadata store keeps no `utxo` rows. Each
ledger commit's UTxO changes are applied to it synchronously after the
commit and before the next block is validated, so it does not depend on the
event bus. A commit is one Badger transaction when it fits; otherwise it is
written in several, the first setting a failure mark and the last writing the
tip and clearing it, so the tip moves only with the whole commit and a stop
in between is rewound at startup. A commit of several blocks writes a journal
record for each block, including one that changed no output
(`Set.withBlockPoints` adds its point from the commit's block nonces), so
every block of the journal window is a point `Store.Rollback` accepts. A
block whose own changes exceed one transaction, such as one carrying a large
endorser block's transactions, is written in parts with a record each; a
rollback that undoes such a block records itself pending first, so a stop
part way is finished at the next start.
Validation reads the set alone. Every key
tag and marker is declared once, in `database/ledgerdb/badgerutxo/keys.go`;
`TestKeyFamiliesDoNotOverlap` fails when two families share a first byte or a
key is a prefix of another, and the bytes are persisted in existing stores, so
they never change. The set keeps an output index under the marker namespace
(`mai <body> <txid:32> <index:4 BE>`, no value): a payment credential body
(`p` + 28 bytes; the whole address `a` + bytes for an address with no payment
credential), a stake credential body (`s` + 28 bytes) and an inline datum hash
body (`d` + 32 bytes), each derived from the output's CBOR by
`ledger.UtxoIndexBodies`. Every write of an output row writes or deletes its
index rows in the same Badger transaction (apply, remove and rollback replay),
and a bootstrap writes them in the write batch that writes the outputs, so the
index follows the journal and a bootstrap drops it with the outputs. A reader loads the output an index row names and never trusts the row
alone. A set from before the index is indexed when it opens, before the ledger
follows the chain: transactions of 500 outputs each write their rows and the
last output indexed (`mxaiafter`), a stopped build resumes after it, and
`mxaidone` marks the index complete; a resync is never required. Address reads
use it to find the outputs of one address, stake credential or datum, and the
UTxO RPC QueryService and MCP serve address reads of a core node from it.

A read inside an open write transaction sees that transaction's staged
changes over the set's committed state, as a SQLite read sees the
transaction's own writes, so a multi-block commit can validate a block
against the blocks before it.

A read transaction pinned at a past commit, as the deferred ratification
job's is right after its boundary commits, reads the set as of the pin.
`badgerutxo.Store.Snapshot` returns a read-only `Store` over one Badger
read transaction: every typed reader (UTxOs, sums, nonces, epoch state,
accounts, DReps, votes and proposals, pools, committee, reward rows, and
the rest) answers from the database as of the call, and a write through it
fails with `ErrSnapshotReadOnly`. The ledger takes it under the same lock a
commit's apply holds exclusively, and pairs it with the batches committed
but not yet applied, so the pinned view is the set as the pin's commit left
it. Releasing the snapshot (`Close`) waits for reads in flight; Badger keeps
the versions a snapshot can read until then, and a `Load*` rebuild, which
drops rows by prefix, must not run while one is held (they run at startup,
before the ledger).

The journal floor is at or below the immutable tip. A node goroutine reads
the ledger's immutable point (`LedgerState.ImmutablePoint`, `k` blocks behind
the ledger tip) every few seconds and records it on the set
(`utxoset.Set.UpdateAnchor`, `Store.SetAnchor`). The commit path only reads
the recorded anchor: it never calls the ledger or the chain, which hold their
locks while they apply the set. `PruneJournal` clamps the slot it is given to
the anchor, so the stability-window prune can never drop a record a rollback
within the last `k` blocks needs; a stale anchor only prunes less, and the
journal is not pruned until one is recorded. A `Load*` rebuild is the one thing
that raises the floor past the anchor, since it drops the rows' history. `Store.AnchorView`
(`Set.AnchorView`, which reads the recorded anchor) opens a read-only view of the outputs as of the anchor, for
export paths: the same Badger snapshot read through the journal's prior states
as `AsOf`, so blocks applied after the anchor are not seen and the live set is
unchanged. It returns `ErrAnchorUnknown` before an anchor is recorded and
`ErrAnchorBelowJournalFloor` (wrapping `ErrRollbackBeyondJournal`) when the
floor is past the anchor.

`mtip` is the ledger point the last applied commit left the ledger at: the
block a block-apply commit set as the ledger tip, or a rollback's target. A
commit that changes the set without moving the ledger, such as the Allegra
AVVM removal, leaves it unchanged, and genesis records none. The set
therefore always equals the ledger's live set as of `mtip`. At startup,
after database recovery, a set at the ledger tip is used as it is. A set
behind it, after a crash between the two commits or a failed update, is
caught up by rolling the ledger back to `mtip` with the ordinary rollback,
whose change leaves a set already at that point unchanged, and letting the
ledger apply the blocks after it again. When `mtip` is not an applied block
on the primary chain, or the rollback would cross the Mithril trust boundary,
the set recovers through its journal, a checkpoint or a Mithril re-import;
`Set.Reconcile` reads nothing from the metadata store, only the ledger's tip
(`chainstate/tip` in the block store).
While the ledger stands at origin a set with no tip starts empty, with every
ledger-state family loaded empty, the zero DRep dormancy counter included; a
set past origin that lacks a family stops the node, since nothing else holds
that state. Only the v0.94.2 migration rebuilds the set from a metadata store
and loads families from it (`Set.ReconcileReleased`).

The stake sums classify an output as `models.UtxoLedgerToModel` does for a
`utxo` row: the stake key hash with its credential tag, else the pointer,
else no stake. They change in the same Badger transaction as the outputs, on
apply, rollback and rebuild, so a credential's sum equals the sum of
`amount` over the metadata store's live rows with that `(credential_tag,
staking_key)`, the value `reward_live_stake.utxo_stake` holds.

### Ledger state in the live UTxO set

The live set also keeps copies of metadata-store rows that a rollback
truncates by slot, written in the same Badger transaction as the commit's
UTxO changes. Their tags and markers are declared in
`database/ledgerdb/badgerutxo/keys.go`:

| Key | Value |
|---|---|
| `n` + slot (8 bytes, big-endian) + block hash | a `block_nonce` row: checkpoint flag (1 byte), then the nonce |
| `e` + epoch (8 bytes, big-endian) | an `epoch` row: start slot and era (8 bytes each, big-endian), then the row's CBOR |
| `s` + epoch (8 bytes, big-endian) + type length (1 byte) + type + pool key hash | a `pool_stake_snapshot` row's CBOR; the encoded row carries its captured slot |
| `f` + epoch (8 bytes, big-endian) | an `epoch_summary` row's CBOR, without its `id` |
| `mera` | the last mid-epoch era switch: epoch, slot, source era and target era (8 bytes each, big-endian) |
| `t` + slot (8 bytes, big-endian) | a `network_state` row: treasury and reserves (8 bytes each, big-endian) |
| `d` + slot (8 bytes, big-endian) | a `network_donation` row: epoch and amount (8 bytes each, big-endian) |
| `p` + era, epoch, sequence (8 bytes each, big-endian) | a `pparams` row: added slot (8 bytes, big-endian), then the row's CBOR |
| `q` + added slot, sequence (8 bytes each, big-endian) | era and epoch of `pparams` row sequence, for rollback |
| `mpseq` | the next `pparams` sequence number |
| `c` + credential tag (1 byte) + key | an account: DRep type, active flag, reward, added slot, created slot and expiration epoch, then pool and DRep (length-prefixed), an inactivity-activation membership flag and its activation epoch. A legacy value ending after the DRep decodes with no activation membership |
| `b` + pool length (1 byte) + pool + credential | an active account delegating to that pool; empty value |
| `v` + DRep type (1 byte) + DRep length (1 byte) + DRep + credential | an active account delegating to that DRep; empty value |
| `k` + slot (8 bytes, big-endian) + primary key | the state journal: the row under that key (an account, a DRep, a DRep delegator link, the dormancy counter) before its first change at that slot: `0` for absent, else `1` and the value |
| `r` + slot (8 bytes, big-endian) + kind (1 byte: credit or withdrawal) + source length (1 byte) + source + credential | a reward credit, by its source, or a withdrawal, by its transaction, applied at that slot; empty value |
| `g` + credential tag (1 byte) + credential | a DRep: active flag, added slot, last activity epoch and expiry epoch (8 bytes each, big-endian), then anchor URL and hash (length-prefixed) |
| `l` + DRep tag (1 byte) + DRep length (1 byte) + DRep + stake credential | a live link in a DRep's delegator set, as `drep_delegator` keeps it; empty value |
| `zdormant` | the DRep dormancy counter (8 bytes, big-endian) |
| `mdreps` | set once the DReps, links and dormancy counter are complete |
| `w` + pool key hash | a registered pool's state (CBOR): the registration in effect, a re-registration waiting for the next epoch, the pending retirement epoch and the deposit held. Each registration includes its optional Leios key registration epoch; records written before that field was added decode it as absent |
| `mpools` | set once every registered pool's state is loaded |
| `y` + pool length (1 byte) + pool key hash + slot (8 bytes, big-endian) + position (8 bytes, big-endian) | a pool registration or retirement certificate: a retirement flag, the registration (as in `w`, with its added slot) and the retirement epoch; the position orders events inside a slot |
| `mpoolhist2` | set once every pool certificate event is loaded with its effective slot; the earlier `mpoolhist` marked events without it and makes the set reload them |
| `mesummary` | set once every `epoch_summary` row is loaded |
| `h` + tag (1 byte) + key length (1 byte) + stake key + slot (8 bytes, big-endian) + position (8 bytes, big-endian) | a stake registration or deregistration certificate: a registered flag, the deposit (absent when unknown), the transaction and block hashes, the transaction slot and which table a registration belongs to; the position orders events inside a slot |
| `i` + tag (1 byte) + credential length (1 byte) + DRep credential | a DRep's latest registration: the slot and the deposit (absent when unknown) |
| `mreghist2` | set once every stake registration event and DRep deposit is loaded, each event with its effective slot; the earlier `mreghist` marked events without it and makes the set reload them |
| `B` + credential tag (1 byte) + key | an account's import baseline: an active flag (1 byte), the baseline slot (8 bytes, big-endian), a deposit-known flag (1 byte) and the deposit (8 bytes, big-endian) |
| `mbaseline` | set once every import baseline is loaded |
| `K` + credential tag (1 byte) + key length (1 byte) + key + slot (8 bytes, big-endian) | a slot at which a credential was witnessed by an account certificate or a reward withdrawal; empty value. A witness of a Leios closure takes effect at the closure's context slot, before the slot it was applied at, and appends that effective slot (8 bytes, big-endian) to the key; the applied-slot reads (`LastWitnessSlot`) count it at the applied slot and `LastWitnessEffectiveSlot` at the effective slot. A reward withdrawal of such a closure also writes a row of its own, the witness's key with one marker byte (`01`) appended, so a certificate of the closure that witnesses the credential at the same slots does not stand for it (`EachWithdrawalWitness`); the set loads these rows with `IterateAccountWithdrawalEffectiveSlots`, which lists the withdrawals whose transaction context slot differs from their applied slot |
| `mwitness2` | set once every witness slot is loaded with its effective slot; the earlier `mwitness` marked rows without it and makes the set reload them |
| `L` + applied slot (8 bytes, big-endian) + kind (1 byte) + transaction hash (32 bytes) + output index (4 bytes, big-endian) | a staked output a Leios closure transaction created (kind 0) or spent (kind 1) whose context slot is before the slot it was applied at: the effective slot (8 bytes), the lovelace (8 bytes) and the credential stake sum key. Only a stake credential output of such a closure has a row, so an output of any other transaction costs no byte (about 92 bytes per row, key and value); the live output's own row is unchanged. Rows are journaled at the applied slot, so a rollback removes them, and pruned with the journal below its floor |
| `mclosureutxo` | set once every closure output effect is loaded from the store (`IterateLeiosClosureUtxoEffects`: the `utxo` rows of closure transactions with `leios_transaction_context.slot` different from `added_slot`, or from the spend row's `slot` for a spend); a store with no UTxO rows loads none, and the set keeps them from then on |
| `D` + credential tag (1 byte) + key length (1 byte) + key + applied slot (8 bytes, big-endian) + position (8 bytes, big-endian) | a pool delegation certificate of a stake credential (a stake delegation, or a registration or vote delegation that names a pool): the effective slot (8 bytes; the closure's context slot of a Leios closure's certificate, else the applied slot repeated as zero) and the pool key hash. Journaled at the applied slot, so a rollback removes it |
| `3` + transaction hash (32 bytes) | the transaction index: one row per transaction the ledger has applied on its chain, valued with the slot of the block it was applied in (8 bytes, big-endian), its position in that block (4 bytes, big-endian), its era id (1 byte), a phase-2 validity flag (1 byte) and the block's hash. A Leios closure transaction names the ranking block that certified its endorser block; a genesis transaction names slot 0 and the genesis hash. A live-ledger row is journaled at its block's slot, so a rollback removes entries for the blocks it undoes, and is never pruned: endorser-block deduplication, input provenance in replay recovery and the continuation audit, spent-output resolution and governance proposal repair look up transactions of any age. Core `tx_history_backfill` rows are not journaled; each carries an `mtxbo1:` ownership marker until live ledger application takes ownership, and history expiry removes only the marked rows of the block being expired and raises the earliest covered slot, a rollback moves the lineage back by the security parameter, and a reset removes only rows that remain marked. A row is 79 bytes of key and value, plus a 42-byte state journal entry while its live-ledger block is inside the rollback window |
| `4` + DRep type (1 byte) + credential length (1 byte) + credential | the maintained voting power of a DRep: the lovelace of its delegating accounts as UTxO stake (the account's stake sum) plus reward balance, and the number of those accounts (8 bytes, big-endian each). A DRep with no delegating account has no row. The AlwaysAbstain and AlwaysNoConfidence types have an empty credential |
| `5` + credential tag (1 byte) + credential | one active DRep-delegating account's contribution: the DRep type (1 byte), the account's UTxO stake, reward balance and CIP-0163 expiration epoch (8 bytes, big-endian each) and the DRep credential. It exists exactly when the account row has a DRep index key (`v`) |
| `6` + epoch (8 bytes, big-endian) + DRep type (1 byte) + credential length (1 byte) + credential | the lovelace of the unfolded reward output rows (`O`) of that epoch held by the accounts delegating to the DRep (8 bytes, big-endian). A DRep's power adds the rows of the epochs that have a round row (`W`), which is how the set counts unfolded credited rounds without a credit touching every delegator |
| `%` + DRep type (1 byte) + credential length (1 byte) + credential + expiration epoch (8 bytes, big-endian) | the part of the DRep's `4` row held by delegating accounts whose CIP-0163 expiration epoch is that nonzero epoch, valued as the `4` row. A DRep power read gated at epoch E subtracts the rows below E. No row when the count is zero |
| `^` + epoch (8 bytes, big-endian) + DRep type (1 byte) + credential length (1 byte) + credential + expiration epoch (8 bytes, big-endian) | the part of the DRep's `6` row of that epoch held by delegating accounts whose expiration epoch is that nonzero epoch (8 bytes, big-endian) |
| `!` + pool length (1 byte) + pool key hash | the maintained live stake of a pool: the lovelace its delegating active accounts hold as UTxO stake (the account's stake sum) plus reward balance, how many such accounts there are, and how many of them hold a positive amount (8 bytes, big-endian each). Unfolded reward outputs are not part of it. A pool with no delegating account has no row |
| `(` + pool length (1 byte) + pool key hash + expiration epoch (8 bytes, big-endian) | the part of the pool's `!` row held by delegating accounts whose CIP-0163 expiration epoch is that nonzero epoch, valued as the `!` row. A capture gated at epoch E subtracts the rows below E. No row when the count is zero |
| `)` + expiration epoch (8 bytes, big-endian) + credential tag (1 byte) + credential | an account delegating to a pool with that nonzero expiration epoch; empty value. A capture reads again the accounts between the previous capture's gate and its own |
| `&` + sequence (8 bytes, big-endian) + credential tag (1 byte) + credential | a credential whose pool stake contribution changed (its account's pool, activity or reward balance, or its stake sum while it delegates to a pool); empty value. The sequence is the journal sequence number the writing transaction began at |
| `+` | the stake capture record: the epoch of the last capture and the epoch of the stored stake input set it was measured against (8 bytes each), a flags byte (valid, has a base), the rollback counter (`mrbseq`) and the dirty-row cutoff sequence it was written at (8 bytes each), and the credentials whose stored stake input carries the owner flag (a 4-byte count, then tag, length and credential for each), then the CIP-0163 gate epoch the capture read under (8 bytes; a record without it was written with the gate off) |
| `*` + credential tag (1 byte) + credential | the open stake span of the credential: its pool (28 bytes) and the first epoch (8 bytes, big-endian) of the span (`7`). Journaled with the span |
| `mpoolexpiry` | set once the `!`, `(` and `)` rows agree with the account and stake sum rows they are derived from. A set without it serves no stake capture from its totals; it is built from the accounts when the set opens, after a family load or a bootstrap dropped it, and when an import finishes, and the capture record and dirty rows are dropped with it. A set marked with the earlier `mlivepool`, which has no `(` or `)` rows, is rebuilt the same way and the old marker deleted |
| `mspanindex` | set once the `*` rows name every open stake span; built from the spans when the set opens without it |
| `mtxindex` | set once the transaction index is loaded from the store (`IterateAppliedTransactions`: every `applied_transaction` row joined to its `transaction` hash, with its block hash read through `block_identity`); the rows stream through a write batch, a load that stops partway leaves no marker and starts over, and the ledger indexes every transaction it applies from then on |
| `mtxbf1:tx_history_backfill` | version byte, completion flag, next canonical block ID, earliest covered slot, optional last block ID/slot/hash; committed atomically with core `tx_history_backfill` rows, rewritten with the rows that history expiry or a rollback removes, and removed on a reset or a full bootstrap/import that replaces the transaction index |
| `mtxbo1:` + slot (8 bytes, big-endian) + block hash (32 bytes) + transaction hash (32 bytes) | one-byte presence marker identifying a `3` row inserted by core `tx_history_backfill`; the block prefix locates rows to expire even after the announcing body of a certified Leios closure has expired. Ordinary ledger application removes the marker as it takes ownership, a lineage reset removes only marked rows, and a full bootstrap/import drops the markers with the transaction index |
| `mdelegations` | set once every pool delegation certificate is loaded from the store (`IterateStakeDelegationEvents` over the four delegation tables, with the effective slot from `leios_transaction_context`) |
| `G` + slot (8 bytes, big-endian) + position (8 bytes, big-endian) | a `genesis_delegation` row: genesis key hash, delegate hash and VRF key hash |
| `M` + slot (8 bytes, big-endian) + position (8 bytes, big-endian) | a MIR certificate: source pot, target pot or per-credential amounts |
| `mgenmir` | set once every genesis delegation and MIR certificate is loaded |
| `O` + credential tag (1 byte) + key length (1 byte) + key + epoch (8 bytes, big-endian) + pool length + pool + type length + reward type | a credit-eligible, unfolded reward account output: amount, captured slot and boundary slot (8 bytes each, big-endian) |
| `F` + epoch (8 bytes, big-endian) + credential tag + key length + key + pool length + pool + type length + reward type | the epoch index of an `O` row, with no value |
| `W` + epoch (8 bytes, big-endian) | a credited reward round: its boundary slot |
| `X` + slot (8 bytes, big-endian) + credential tag + key length + key + kind (1 byte) + source | a credit applied after the SNAP point: its amount; kind 1 is a credit with its source hash, kind 0 a total loaded from the metadata store |
| `mrewardout` | set once the `O`, `F`, `W` and `X` rows are loaded |
| `o` + pool key hash | a pool's op-cert counter: the highest sequence observed, the slot of its latest observation and the sequence observed at that slot (8 bytes each, big-endian), for any pool that has issued a block, registered or not |
| `mopcerts2` | set once every pool's op-cert counter is loaded with its last sequence; the earlier `mopcerts` marked 16-byte counters and makes the set reload them |
| `C` + added slot (8 bytes, big-endian) + credential tag (1 byte) + cold hash | a committee member row, soft-deleted ones included: expiry epoch, term start slot (8 bytes each), a flags byte (term start set, deleted) and the deleted slot |
| `Q` + slot (8 bytes, big-endian) | a committee quorum row: 0, or 1 followed by the rational's text; 0 is the marker that no quorum is in effect |
| `N` + slot (8 bytes, big-endian) | a constitution row: a deleted flag and slot, then anchor URL, anchor hash and policy hash (length-prefixed) |
| `H` + credential tag (1 byte) + cold credential | the cold credential's latest hot-key authorization: hot credential tag, added slot (8 bytes) and the hot credential |
| `R` + credential tag (1 byte) + cold credential | the cold credential's latest resignation slot (8 bytes), followed, when the resignation names an anchor, by the anchor's data hash (32 bytes) and URL; a row of 8 bytes has no anchor |
| `mcommittee` | set once the committee and constitution rows are loaded |
| `P` + transaction hash (32 bytes) + action index (4 bytes, big-endian) | a governance proposal, keyed as the table's unique key is: the metadata store's row ID (8 bytes), action type, proposed and expires epochs, deposit, added slot, the lifecycle epochs and slots (ratified, enacted, expired, dropped, deleted), the submission position, parent, policy, anchor, return address and action CBOR |
| `V` + proposal key (36 bytes) + voter type (1 byte) + credential tag (1 byte) + credential | a vote on that proposal: the vote's and the proposal's metadata store row IDs (8 bytes each), choice, added slot, the last update slot, the deleted slot and the anchor |
| `mgov2` | set once the proposals and votes are loaded with their row IDs; the earlier `mgov` marked rows without them and makes the set reload them |
| `mgvseq` | the next proposal and vote row IDs (8 bytes each, big-endian). They rise with every ID a commit puts and never fall: a rollback removes rows but not the sequence. A store without the key, or one just loaded, derives them from the highest ID in the `P` and `V` rows, each of whose values starts with its 8-byte row ID |
| `x` + slot (8 bytes, big-endian) + transaction index (4 bytes, big-endian) + genesis key hash | a `pparam_update` row: target epoch (8 bytes, big-endian), then the proposal's CBOR |
| `mppupd` | set once every protocol parameter update proposal is loaded |
| `maccounts2` | set once the accounts are complete; the earlier `maccounts` marked an account-only journal key and makes the set reload them |
| `maccountact` | set once account rows and their retained journal states carry the CIP-0163 activation membership and floor. A set opened over a v0.94.2 database loads the SQL membership; when the database no longer holds it, it reconstructs membership from the journal state immediately before the activation boundary and refuses an inexact reconstruction below the journal floor |
| `mdrepexpiry` | set once the `4`, `5`, `6`, `%` and `^` rows agree with the account, stake sum and reward output rows they are derived from. A set without it, or one opened without the stake key codec, serves no maintained power; it is built from the accounts when the set opens, after a family load or a bootstrap dropped it, and when an import finishes. Until then the ledger sums the delegators. A set marked with the earlier `mdreppower`, whose contributions carry no expiration epoch, is rebuilt the same way and the old marker deleted |
| `mjfloor` | the lowest slot whose later changes the state journal still holds, as a big-endian `uint64`: a computed row is exact as of slot `s` only when `s + 1` is at least this value. Journal pruning and every row load raise it before they drop journal entries |
| `mnonce2`, `mepoch2`, `mnet`, `mpparams` | set once the nonces, the epoch and snapshot rows, the network state and donation rows, or the protocol parameter rows are complete |
| `E` + epoch (8 bytes, big-endian) + kind (1 byte) + pool key hash | kind 0: the blocks the pool minted in the epoch (8 bytes, big-endian). With kind 1 and no pool: the blocks counted in the epoch and the first slot a block may still be counted at (8 bytes each); kind 2: the fees the epoch collected (8 bytes). Opening an epoch deletes the rows of every epoch more than two below it, journaled at the opened epoch's first slot, so a rollback below that slot restores the performance epoch the re-crossed boundary's reward round reads |
| `E` + epoch + kind 3 + pool key hash, `E` + epoch + kind 4 | the same counts as kinds 0 and 1 with the slots TPraos reserves for the overlay schedule counted too, which the epoch-boundary capture's per-pool block counts need |
| `mblkfee2` | set once the `E` rows of every epoch reward calculation can still read are loaded, with kinds 3 and 4; the earlier `mblkfee` marked rows without them and makes the set reload them |
| `I` + epoch + pool key hash (28 bytes) + credential tag (1 byte) + credential (28 bytes) | one credential's stake at a reward snapshot: the stake (8 bytes, big-endian), an owner and a registered flag (1 byte), then the captured and boundary slots (8 bytes each) An epoch whose stake inputs are held as spans (`8`) has none of these rows |
| `7` + pool key hash (28 bytes) + credential tag (1 byte) + credential (28 bytes) + first epoch (8 bytes, big-endian) | one credential's stake input over the epochs `first` through `last`: the last epoch (8 bytes, big-endian; `0xffffffffffffffff` while the span is open), the stake (8 bytes) and a flag byte for owner and registered. The epoch's captured and boundary slots are the mark's, since a capture's rows share one pair |
| `8` + epoch (8 bytes, big-endian) | the mark of an epoch whose stake inputs are spans: a live flag (1 byte), the captured and boundary slots and the number of credentials (8 bytes each). A mark is voided (live flag 0) rather than deleted when the epoch's rows move to the `I` family, so a later capture still starts above it |
| `9` + last epoch (8 bytes, big-endian) + the key of a closed span without its tag | the index of a span that has closed, by the epoch it closed at; no value. Pruning reads it to find the closed spans of the epochs that left the window |
| `J` + epoch + pool key hash (28 bytes) | one pool's reward inputs: a flag byte for the margin, block counts and reward account that are present, the reward account credential tag, pledge, delegated stake, owner stake, cost, delegator count, captured and boundary slots (8 bytes each), the optional block counts, then the margin as its text and the reward account, each length-prefixed |
| `S` + epoch + kind (1 byte) + snapshot type | kind 0: a reward snapshot header (flags for the excluded stake, authoritative and epoch nonce, then the total active stake, excluded stake, pool count, delegators, captured slot, boundary slot, protocol version and calculation version, and the length-prefixed nonce). Kind 1: the imported reward basis failure, its captured slot (8 bytes) and the reason. Kind 2 (no snapshot type): the epoch's stake rows are only partly written, valued with the snapshot's boundary slot (8 bytes) |
| `A` + epoch | the epoch's ADA pots: a flag for the imported epoch fees, then treasury, reserves, fees, rewards, captured slot and imported epoch fees (8 bytes each) |
| `mrewardin` | set once the `I`, `J`, `S` and `A` rows of every epoch reward calculation can still read are loaded |
| `2` + `s` + epoch | the non-myopic likelihood state a reward boundary installed for the epoch: a complete flag, then the reward pot, captured slot and boundary slot (8 bytes each), journaled at the boundary slot. The latest state whose boundary is at or below an acquired point supplies that point's wallet-query reward pot; `complete` stays false when the history before it is missing, so the node refuses to publish a partial ranking |
| `2` + `p` + epoch + pool key hash | one pool's likelihood in that state, for every reward pool input and every pool in the reward snapshot's `mark` pool stake rows, a pool with no delegated stake included, as the node ranks only pools holding a likelihood. A pool with a reward input takes its stake from that input; a pool without one takes it from its snapshot row and its block count from the performance epoch, and is left out when that epoch's counts are unknown. A `mark` snapshot imported from a ledger-state snapshot (Mithril) holds rows only for pools with a delegator, so a pool with none has no `2p` row until the live snapshot rotation recomputes that epoch, and state saved before a node carried this coverage gains these rows only from its next reward boundary. Each row holds the cached Beta(40,1) posterior-median performance estimate (an IEEE-754 binary64), then the decayed 100-point log-likelihood distribution as 100 binary32 values in network byte order. A save replaces every `2p` row of its epoch, journaled at the state's boundary slot, so a rollback below that boundary restores what the epoch held before |
| `0` + kind 0 | the epoch the one-time CIP-0163 delegator inactivity activation ran at (8 bytes, big-endian), journaled at the activation's boundary slot |
| `minactivity` | set once the `0` row is loaded |
| `1` | the pending ratification record, the JSON the ledger reads as `dingo:governance:ratify-pending`, journaled at the boundary slot it names |
| `mratifypend` | set once the `1` row is loaded |
| `U` + epoch + kind 0x70 + pool key hash | one pool's reward output of a snapshot epoch: a flag for the apparent performance, then optimal reward, total reward, leader reward, leader reward deficit, member reward total, owner stake, undistributed, unspendable, captured slot and boundary slot (8 bytes each), then the performance as its text, length-prefixed |
| `U` + epoch + kind 0x61 + credential tag + key length + key + pool length + pool + type length + reward type | one account reward output of a snapshot epoch, credited or not: a flag byte (spendable, guarded), amount, captured slot and boundary slot (8 bytes each). The credential comes first so one credential's outputs of an epoch share a prefix |
| `Z` + epoch | the epoch's reward precompute cursor, the JSON `sync_state` carries |
| `mroutputs` | set once the `U` and `Z` rows of every epoch reward calculation can still read are loaded |
| `#` + epoch (8 bytes, big-endian) | the governance snapshot of the Conway boundary that opens that epoch: the boundary slot (8 bytes, big-endian), then `models.GovernanceBoundarySnapshot` as JSON. See [Governance boundary snapshots](#governance-boundary-snapshots) |
| `mrbseq` | a big-endian `uint64` every rollback increments in the transaction that makes it; it differs from a value read earlier exactly when a rollback has run in between (a rollback that undoes several batches increments it several times) |
| `mrbpend` | the point a rollback in more than one transaction is restoring, set before its first transaction that leaves the set between two states it held and cleared by its last. A store that starts with it finishes the rollback (`Store.ResumeRollback`, which `Set.Reconcile` calls before it rewinds a failure mark), and `ApplyLedgerBatch` refuses with `ErrRollbackPending` until then |
| `mimport` | a ledger-state import in progress: the snapshot point, then a byte that is `1` once the snapshot's outputs are all in the set. It is written before the import changes a row and removed by the import's last write (`Store.EndImport`); a store that holds it refuses to be reconciled (`ErrImportPending`) or checkpointed |
| `mloadfloor` | the tip slot plus one at the last load that dropped a row family a rollback undoes through the state journal and whose load writes no entries or tombstones for the rows before the tip. It applies only while one of those families (delegations, genesis delegations, MIR certificates, witnesses, import baselines, stake and pool history, op-certs, accounts, DReps and their links, pools, committee, governance, protocol parameter updates, closure outputs) holds a row; the DRep dormancy counter, the reward block counts and the reward output rows are not among them. A rollback, `HasJournalPoint`, `PointBefore` and `JournalFloor` treat a point below it, other than the tip, as beyond the journal, so a rollback below it takes the journal walk to the nearest point the ledger can resume from; `mjfloor` is separate and still bounds only as-of reads |
| `mlayout` | the current in-place layout-migration version |

Opening a store or restoring a checkpoint runs the same resumable layout
migration before the store is used. It removes retired reward-worker, export,
DRep-history and snapshot-capture-index keys; rewrites snapshot values and
import baselines to the layouts above; trims retired journal and reward-record
fields; and applies the configured reward-state and snapshot retention windows.
Each step is idempotent, and `mlayout` is written only after every step
finishes, so an interrupted migration resumes safely.

Snapshot prefix wipes and range-tombstone rollbacks delete snapshot rows in
transactions bounded by the store's batch size, so a large prefix uses several.

**Stake input spans.** The epoch-boundary capture saves the epoch's complete
stake set (`RewardInputChange.Complete`), and the set keeps it as the change
from the epoch before instead of one `I` row per delegator. A capture compares
the set with the open spans (`7` rows whose last epoch is open) and writes only
the credentials whose pool, stake, `owner` or `registered` differ: it closes the
span of a credential that changed or left (the span's last epoch becomes the
epoch before, and a `9` row indexes it) and opens a span at the capture epoch
for each credential that changed or is new, then writes the epoch's mark (`8`).
Every put is journaled at the capture's slot, so a rollback restores the spans,
index rows and mark a capture changed, and `RowsAt` reads them as of any slot.
The stake rows of a marked epoch are exactly the spans with
`first <= epoch <= last`, with the slots of the mark; `RewardStakeRows` returns
them in the order and pool range it returns `I` rows, and `RewardInputEpochs`
lists a live mark's epoch. An epoch with no live mark is read from `I` as
before, so a set written by an earlier release is read as it is and needs no
conversion: its epochs stay `I` rows until the prune drops them, and the first
capture after them writes one span per credential. A set written with spans is
not readable by a release that predates them, which finds no stake rows for a
marked epoch.

The delta layout is used only when the epoch is above every mark (live or
void), holds no `I` rows, no open span starts after it, the rows share one
slot pair, no credential repeats, and the commit carries no rollback and no
earlier capture. Otherwise the rows are written as `I` rows as before. A
`RewardInputStakes` write without `Complete` to a marked epoch first moves its
rows to `I` (under a range tombstone at the mark's slot) and voids the mark, so
the write overwrites the rows the epoch held, and a `RewardInputReplace` of a
marked epoch voids its mark. Open spans are never rewritten by these, so the
epochs above still read from them. `RewardInputPrune` deletes the marks below
the cutoff and the closed spans the `9` index names for epochs below it, with
no journal entry, and keeps every open span whatever epoch it started in. A
reload of the reward inputs drops all four families. A commit that carries a
rollback reads marks and spans as of the rollback target.


A state journal entry whose first value byte is `2` is a range tombstone
(`RowPut.TombstonePrefix`): its key is a prefix that held no row before the
entry's slot. Rows written under it with `RowPut.SkipJournal` carry no entry
of their own, so one entry stands for a whole epoch-keyed prefix. A rollback
past the entry deletes every row under the prefix, `RowAt` and `RowsAt` as of
an earlier slot find none of them, and `RowKeysChangedAfter` lists the rows
currently under it. `RowPut.WipePrefix` deletes every row under a prefix with
no entry at all, which is how a prune drops rows a rollback must not restore.

A batch whose `Rows`, `Accounts` and `RewardRecords` together are too many for
one transaction writes them in transactions of their own (accounts, then rows,
then records) ahead of the transaction that carries the other writes and the
tip, under the failure mark, which takes the slot of the first
UTxO change, else the tip's, else the lowest slot a row or reward block op
carries. A batch with none of those writes no mark. A rollback the batch carries
is applied in the first of them. A set that stopped between those transactions
starts with the mark, and a batch that writes the epoch again wipes the
epoch's prefix first, so rows the stopped attempt wrote and the new one does
not are gone.

A `RowPut.WipeRewardEpoch` row deletes an epoch's reward output rows and
their `F` index rows, as many as the epoch holds, so a batch with one always
writes its rows in transactions of their own, whatever their estimate. The wipe
runs after the batch's rollback, which is alone in the first transaction when
the wipe leads, and deletes a bounded number of whole outputs per transaction.
It is not journaled, so a stopped attempt leaves part of the epoch's outputs
and the batch applied again deletes the rest, then writes the puts after the
wipe.

A batch's `PruneNoncesBefore` first deletes the non-checkpoint nonces before
its slot in as many transactions as they need, after any `RowPut.WipePrefix`
delete and ahead of the batch's other writes, because nothing bounds how many nonces a prune finds and the
estimate does not count them. The batch's own prune then finds only the nonces
the batch wrote. The delete is not journaled and does not move the tip, so a
stopped attempt leaves part of them and the next prune finishes it.

Snapshot and reward block ops that do not fit beside the batch's other rows
follow, in order, in transactions of their own before the last. The batch's
accounts, rows and reward records then go ahead of them in transactions of
their own too, so a reward block op reads the rows the batch wrote, as it
does in one transaction. Each op is weighed by its writes; a snapshot delete or reward block prune by the rows it
finds, and it deletes them in as many transactions as they need. Neither
delete is journaled, so a stopped attempt leaves it part done and the next
application finishes it. The other ops write state journal entries at their
slots, which the startup rewind to the tip undoes, except snapshot puts: a
put is not journaled, and the next application writes the same rows again.

The live set computes account transitions rather than copying `account` rows.
The store keeps
them with their delegation keys in one transaction, and a rollback restores
every account changed after the target from the `k` entries, newest slot
first, on either rollback path; journal pruning drops the entries below the
rollback window. The ledger applies account certificates to the set
itself, with the same transition the metadata store uses
(`models.ApplyAccountCertificate`), and reward credits and withdrawals:
an `r` record makes each apply once, as `account_reward_delta`'s
uniqueness does, and is deleted by a rollback past its slot and pruned with
the journal. A pool reap clears the delegations the `b` keys, and the
batches the reap's transaction sees, name for that pool. CIP-0163
expiration renewals and the one-time activation stamp are applied at the
block and boundary slots their ledger callers pass. Genesis staking and
the Conway genesis delegations are data rather than transitions, so after
them the set takes every account the transaction holds that differs from
its view, at slot 0. A set without the `maccounts2` marker loads them with
`MetadataStore.IterateAccounts` during migration. The set answers account
reads, with the active filter the store applies, from its view with the
open transaction's staged batches and rollbacks overlaid; the account it
returns has the ledger fields only.

DReps, their delegator links and the dormancy counter are computed the
same way: the ledger applies DRep registrations, updates and
deregistrations in certificate order with the account certificates, keeps
the links as `drep_delegator` does (`models.ShouldRemovePriorDrepDelegation`;
a link opens only to a registered DRep), clears delegators on
deregistration by live link before protocol version 10 and by current
delegation from it, records activity and expiry, bumps and resets the
dormancy counter, and clears dangling delegations at the version 10 hard
fork. Pools are computed as the reference ledger's pool state: a
registration of an unregistered pool takes effect at once with its deposit,
one of a registered pool waits for the next boundary and cancels a pending
retirement, and each boundary promotes the waiting registrations and then
removes the pools whose retirement epoch has come. A set without the
`mpools` marker loads them from `MetadataStore.ListPoolKeyHashes` and the
registration effective for the current epoch during migration. The set
answers the registration in effect now, as the store's
`GetPoolRegistrationsEffectiveForEpoch` selects it at the epoch's start slot
(skipping a pool whose retirement epoch has come), unless the pool's
registration began after that slot or a Leios-certifying node is running. A set without the `mdreps`
marker loads them with
`MetadataStore.IterateDreps`, `IterateLiveDrepDelegators` and
`GetDormantDRepEpochs`. The DRep lookup, the active set and
the dormancy counter are answered from the set's view.

An epoch row is staged as `SetEpoch` is given it: the upsert replaces every
column, so the stored row is its arguments, and the set does not read it
back. Epoch summaries are kept beside the epoch and snapshot rows. The
snapshot manager's `SaveEpochSummary` is staged with the caller's row and
`snapshot_ready` set when the set's summary of that epoch, under the batches
the transaction sees, already has it, as the upsert's `snapshot_ready OR
excluded.snapshot_ready` leaves it. The set must hold the summaries before
serving these writes. A
rollback deletes the `f` rows of every epoch above the newest surviving `e`
row, as the metadata store does and as it does the `s` rows, and keeps them
when no epoch row is left. Nothing prunes them. A set without the
`mesummary` marker loads every summary from epoch 0 to three past the
newest epoch row; the marker is cleared and the rows dropped on a bootstrap.
`GetEpochSummary` and `GetTotalActiveStake` answer from the set's row (a ready
summary for a `"mark"` total, otherwise the sum of the epoch's snapshot rows
of the type). A read in an open write
transaction sees the transaction's staged summaries, cut back by a staged
rollback. Both the `mepoch2` and `mesummary` markers must be set before the
set serves these reads.

A pool's parameters, in the pool state and in each registration of its
history, carry the epoch the pool's Leios key was registered in, or that the
key was imported without one. `LedgerState.stampLeiosKeyRegistration` sets it
when a registration certificate is applied, as the reference ledger's
`mkStakePoolState` does: a pool that is not registered registers the key in
the transaction's epoch, and a registered pool's new parameters keep the epoch
of the key in effect when the key and possession proof are unchanged and take
the following epoch otherwise. Dijkstra dates a rotated key from its first
Mark snapshot, two epochs after the transaction, because POOLUPDATE runs
after SNAP. A genesis pool's key is registered in epoch 0.
The epoch is part of the row, so a rollback restores it with the row, and the
boundary snapshot reads the key's age from it.

Dijkstra snapshots captured with future pool parameters promoted before SNAP
can contain a rotated voting key one snapshot too early. A corrected binary
does not rewrite those persisted keys or their registration epochs. Existing
affected state requires repair from the historical registration records or
replay from before the registration certificate that set the affected key,
because the registration epoch is stamped only when that certificate is
applied and boundary promotion copies it unchanged; restamping its calculation
version alone cannot correct the captured keys.

Pool certificate history is kept beside the pool state, because consensus
reads it as of earlier slots: the pool's VRF key at a slot
(`GetPoolVrfKeyHashAtSlot`, `GetPoolEarliestVrfKeyHashAtSlot`,
`GetPoolVrfState`), every registration (`GetPoolRegistrations`), the
registration effective for an epoch window
(`GetPoolRegistrationsEffectiveForEpoch`, and
`GetPoolRegistrationsAppliedEffectiveForEpoch` over the rows applied by its
snapshot slot), the pools retiring at a boundary
(`GetPoolsRetiringAtEpoch`) and whether a pool has a row (`GetPool` including
inactive pools). Each registration and retirement a valid transaction applies
is one `y` row, ordered by slot and then the transaction's index in the block
and the certificate's index, the order the metadata store ranks
`pool_registration` and `pool_retirement` rows by. History is only added to
and never pruned: the electing snapshot needs a window of about two epochs,
but the earliest-registration read and `GetPoolRegistrations` need every
registration, the metadata store keeps them all, and a row is small and one
per certificate. A reap removes the `w` state and no `y` row. A rollback
removes the events after its target through the `k` journal, as it does any
row. A set without the `mpoolhist2` marker loads every pool's registrations and
retirements from `MetadataStore.GetPools`; the rows carry no block or
certificate index, so a loaded event's position is its rank in its slot by
certificate ID, and a retirement without a certificate ranks last. Until the
marker is set the reads fail as unserved. A Leios transaction
context moves the slot the active-pool, registration-at-slot,
effective-window and retiring reads order by, so each `y` row also holds the
certificate's effective slot (zero when it is the applied slot), which
`GetPools` gives as `EffectiveSlot` of each registration and retirement from
the closure's `leios_transaction_context`. The LedgerDB registration-at-slot
and active-pool-at-slot reads (`GetPoolRegistrationsAtSlot`,
`GetActivePoolKeyHashesAtSlot`) and the pinned pool-state read
(`GetPoolRegistrationsAppliedEffectiveForEpoch`, which `GetPoolState` and
`GetStakePoolParams` use) also leave out a certificate applied after the
slot, whatever its effective slot: the ledger as of the slot, which a rollback
to it leaves, has not applied it. The adapter answers them with the metadata
store's `GetPoolRegistrationsAppliedAtSlot`,
`GetActivePoolKeyHashesAppliedAtSlot` and
`GetPoolRegistrationsAppliedEffectiveForEpoch`; the store's own
`GetActivePoolKeyHashesAtSlot` and `GetPoolRegistrationsEffectiveForEpoch`,
and the boundary reads, select by effective slot alone. `GetPool` for active pools only is not compared: it
depends on the metadata store's tip epoch.

Stake registration history is kept beside the accounts, because registration
reads ask about earlier slots: the account registration history rows
(`GetAccountRegistrationHistoryByCredential`, with its limit, offset and
order), the newest registration at or before a slot
(`GetLatestAccountRegistrationAtOrBefore`), the stake registration
certificates of a credential (`GetStakeRegistrationsByCredential`) and the
credentials registered at a slot (`GetAccountsActiveAtSlot`) and the
credentials with an event in a slot range
(`GetStakeCredentialsWithRegistrationEvents`: every credential holding an `h`
row whose slot is in the inclusive range, which are the seven registration and
deregistration certificate kinds the metadata store's `UNION` reads). The key
leads with the credential, so the range read scans every `h` key without its
value (`badgerutxo.Store.Keys`); it runs once per reward round, and in a write
transaction it reads each candidate's history through the staged events and
rollbacks. Each stake or
account registration and deregistration certificate a valid transaction
applies is one `h` row, ordered by slot, the transaction's index in the block
and the certificate's index, as the metadata store orders its registration
tables. A registration's deposit is the one computed for the certificate
(absent when none was), a `Deregistration` certificate carries its refund and
a legacy stake deregistration records zero. History is only added to and
never pruned: the readers need every row of a credential and the metadata
store keeps them all. A rollback removes the rows after its target through the
`k` journal. A set without the `mreghist2` marker loads the credentials from
`MetadataStore.GetStakeCredentialsWithRegistrationEvents` and each one's
registration history and stake registration rows; the history rows do not
name the table a registration came from, so a loaded registration is a stake
registration when the credential has as many stake registration rows as
registrations, another type when it has none, and unknown otherwise, and
each event also keeps an `EffectiveSlot` (the closure's context slot of a Leios
closure's certificate, zero when it is the applied slot), which the load takes
from the history query's `COALESCE` over `leios_transaction_context`.
`ledger.LatestDelegationEffectiveAt` ranks a credential's pool delegations as the
store's boundary stake queries do: effective slot at or before the slot (`<=`,
`sqlstore/historical_stake.go:1263`), newest by effective slot, applied slot
and position (`:1326`, `ranked_delegation`). The boundary reads do not call it
yet.
`ledger.AdjustStakeSumsEffective` turns the credential stake sums of the outputs
live at an applied slot, read by `UtxoSetAt`, into the store's sums at that
slot from the `L` rows applied after it: an output counts when its creating
transaction's effective slot is at or before the slot (`<=`) and it is
unspent or its spending transaction's effective slot is after it (`>`)
(`sqlstore/historical_stake.go:1080-1081`, `:1122-1123`). The boundary stake
reads call it for a boundary the set has moved past, on a chain that certifies
Leios closures.
`LatestStakeEventEffectiveAt` ranks events as the store's boundary stake
queries do: effective slot at or before the slot (`<=`,
`sqlstore/historical_stake.go:1275`), newest by effective slot, applied slot
and position (`:1326`). The pointer stake queries rank by applied slot alone
(`sqlstore/pointer_stake.go:225-228`, `:592-595`), so they ignore it.

On a chain in the Dijkstra era with a certificate validator
(`LedgerState.leiosCertifies`) the four boundary stake reads derive each
credential's pool in effective order (`ledger/boundary_stake_leios.go`) instead
of from the account rows, which hold the certificate applied last:

| Derivation | Store |
|---|---|
| registered: `LatestStakeEventEffectiveAt` over the `StakeHistory` events at the snapshot slot | `ranked_registration`, `historical_stake.go:1325-1331`, events `<= ?` at `:1289` |
| pool: `LatestDelegationEffectiveAt` over the `D` rows | `ranked_delegation`, `:1317-1324`, events `<= ?` at `:1252` |
| delegation counts only when ranked at or after the registration by effective slot, applied slot, position (`>=` on the last) | `active_delegation`, `:1332-1349` |
| a credential with no certificate applied by the snapshot slot uses its account row | `noHistorySQL` account branches, `:1271-1273`, `:1310-1311` |
| pool retired: a retirement effective by the snapshot slot whose epoch starts after the delegation and by the reap slot, with no later-applied registration or retirement effective before that start (`poolReaped`) | `NOT EXISTS ... pool_retirement`, `:1350-1393` |
| UTxO stake: outputs live at the snapshot slot adjusted by `AdjustStakeSumsEffective` | `:1095-1096`, `:1137-1138` |
| reward balance, pending credits | the account and reward rows as before |
| expiry | the account row as before |

The reward balance and the expiry epoch stay in applied order, which the store
ranks by effective slot (`:1467-1482`, and the reward delta context join). The
set keeps no amount for a withdrawal, so a read refuses a credential with a
reward withdrawal of a closure applied after the snapshot slot that takes effect
at or before it, whatever else the closure holds. The expiry epoch the store
reads comes from the credential's latest witness by effective slot at or before
the snapshot (`witness_epoch`), and the set keeps it from the latest by applied
slot, so when the CIP-0163 gate is on a read refuses a credential whose two
witnesses fall in different epochs; witnesses the store does not pick, because
they are superseded or take effect after the snapshot, do not refuse it. A
retirement an import wrote without a certificate ranks as block 0, certificate
0 of its slot, as the store ranks a row with no certificate. The set reads an
account row as of the snapshot where the store's account branch reads the
current row. A read the set cannot answer fails with
`ErrLedgerStateAsOfUnavailable`. The derivation does not model the inactivity
activation window.
Outputs at pointer addresses are not adjusted, as pointer stake is not counted
from Conway on. The reads need the registration and delegation histories, the
pool certificate history, the closure output effects and the witnesses, and
must be loaded before the set serves them. The six reads above, and the two DRep deposit reads below, are
answered from the history once the set holds it; `GetAccountsActiveAtSlot`
also needs the set's accounts, and `GetDrepLastRegistrationDeposits` its DReps.

A DRep's registration deposit is one `i` row: both reads
(`GetDrepLastRegistrationDeposit`, `GetDrepLastRegistrationDeposits`) want the
newest `registration_drep` row, and that table keeps one row per DRep and
slot, so the row is replaced by each registration and restored by the `k`
journal. Updates and retirements leave it. A DRep registered by genesis has no
certificate, so the genesis governance write stages its deposit at slot 0. The
marker loads each DRep's latest deposit from
`MetadataStore.GetDrepRegistrationDepositsAtSlot`.

`GetAccountImportRegistrationByCredential` reads an account's import baseline,
the virtual registration a snapshot import, Shelley genesis staking or a
catch-up import's `DeactivateAccounts` established with no certificate. The set
keeps it as one `B` row per credential: an active flag, the baseline slot and
the deposit, absent when unknown. An inactive row, the state a newer snapshot
leaves an account in, reads as no registration, as the metadata store's read
does. Shelley genesis staking stages each delegating account's baseline at slot
0, with the key deposit; a Conway genesis delegation writes none, as the
metadata store writes none. A snapshot import writes each account's baseline
into the set (`ImportLedgerDB.ImportAccount`); a catch-up import keeps the
set's families (`BootstrapImportCatchUp`) and deactivates the accounts the
snapshot lacks, baselines included, through
`ImportLedgerDB.DeactivateAccounts`. A set without the `mbaseline` marker
loads every row from `MetadataStore.IterateAccountImportBaselines`. A rollback
restores a staged baseline through the `k` journal. The set answers the read
once it holds the rows.

`AccountLastWitnessSlots` takes, per credential, the greatest slot at or below
a bound at which a stake-witnessing certificate or a reward withdrawal names
it, which the CIP-0163 expiry gate reads at a past reward snapshot. The set
keeps one `K` row per credential and slot. It stages one for each of the ten
account certificate types at the transaction's slot, one for each withdrawal of
a positive amount, which is the reward journal row, one for a withdrawal of
zero only when the withdrawal witness write is not elided
(`BatchedTxIngestOpts.SkipWithdrawalWitnessWrite`), as the metadata store
writes it, and one at slot 0 for each Conway genesis delegation, whose
`registration` and delegation rows carry that slot. Rows are only added and
never pruned, as the metadata store's are not. A rollback deletes the rows
after its target through the `k` journal, and a read answers the greatest row
at or below the bound and at or below the lowest staged rollback, with the
staged rows laid over. A set without the `mwitness2` marker loads every row from
`MetadataStore.IterateAccountWitnessSlots`. The set answers the read once it
holds the rows.

The genesis writes are computed in the set from the genesis configuration and
read nothing back from the metadata store. `SetGenesisStakingWithDeposits`
stages each pool from `models.PoolRegistrationFromCertificate` with the pool
deposit held, and each delegating account from `models.GenesisStakeAccounts`
with its baseline; `SetGenesisGovernance` stages each initial DRep from
`models.GenesisDRep` with its deposit, and each delegation from
`models.GenesisDelegateeOf`, upserted into the account the staking wrote or a
new one, with its slot-0 witness and, to a DRep credential, its live delegator
link. The ledger's LedgerDB passes neither the genesis staking nor the genesis
governance to the metadata store; the IndexerDB writer's genesis seed
(`SeedIndexerGenesis`) writes both to the IndexerDB.

Genesis key delegations and MIR certificates are kept whole, beside the
pool history: header verification reads the delegation in force as of any
slot (`GetGenesisDelegationForSlot`, `GetGenesisDelegationsInSlotRange`), and
the epoch boundary and the MIR state queries read the certificates of an epoch
(`GetMIRCertsInSlotRange`). A delegation is one `G` row and a MIR certificate
one `M` row, both keyed by slot and then the transaction's index in the block
and the certificate's index. The rows are never pruned: there is one per
certificate, and the genesis delegations of every network number in the
dozens. A rollback removes the rows after its target through the `k` journal.
A MIR certificate's rewards are stored as signed decimal deltas and read in
credential order, since the metadata store keeps a certificate's reward map
in the order Go iterated it. A set without the `mgenmir` marker loads both
from `MetadataStore.GetGenesisDelegationsInSlotRange` and
`GetMIRCertsInSlotRange`; a loaded delegation keeps its block and certificate
index, and a loaded MIR certificate's position is its rank in its slot by row
ID. Until the marker is set the reads fail as unserved. An effect
`GetMIRCertsInSlotRange` returns from the set carries its rank in the answer
as its ID, which only labels an error.
`MIREffect.AddedSlot` carries the slot the load needs.

Reward outputs and credited rounds are kept for the consensus reads of
pending credits. The set holds a `reward_account_output` row only while it is
spendable, unguarded and unfolded (`O`, with an `F` epoch index), every
`reward_credit_round` (`W`) and every credit applied after the SNAP point
(`X`). A pending credit is an `O` row whose epoch has a `W` row, as in the
metadata store. Every writer stages its change through the ledger's LedgerDB
in its own transaction, so the precompute chunks, the eligibility recheck, the
withdrawal fold and the compaction need no ledger batch: `SaveRewardAccountOutputs`
puts an eligible output and deletes an ineligible one, `DeleteRewardOutputsForEpoch`
wipes the epoch's rows, `ClaimPendingRewardCreditsForCredential` and
`ClaimUnfoldedRewardCredits` delete the folded rows, `AddAppliedRewardCreditRound`
puts the round and `AddPostSnapshotAccountRewardByCredential` puts the credit.
Rollback follows the metadata store's rules through the `k` journal: a put is
journaled at the output's captured slot (the store deletes outputs captured
after the target), a compaction fold at the output's boundary slot, where its
account credit is journaled (the store unfolds the outputs of rounds whose
boundary is after the target), a withdrawal fold at the slot of the block that
folds it, with its account credit and reward record, so a rollback past that
block restores the output and takes the credit back together, a round at its
boundary slot and a credit at its slot; a wipe
is not journaled, as the store's delete is not undone. A write larger than a
store transaction holds is applied in chunks of 10,000 rows. A set without the
`mrewardout` marker loads the unfolded eligible outputs
(`MetadataStore.IterateUnfoldedRewardAccountOutputs`), the rounds
(`GetPendingRewardCreditRounds`) and the credits at each epoch's start slot, the
slot a boundary credits at (`GetPostSnapshotRewardCredits`; `account_reward_delta`
has no index on the post-snapshot flag). `GetPendingRewardCreditRounds`,
`HasAppliedRewardCreditRound`, `HasPendingRewardCreditRounds`,
`HasUnfoldedRewardCreditsThroughEpoch`, `GetPendingRewardAccountOutputsForCredential`
and `GetPostSnapshotRewardCredits` are answered from the rows once the set
holds them.
Not mirrored: the reward-state prune, which leaves the rows of rounds that were
never credited until the next load, and outputs that are ineligible. An output
saved again after it was folded would return to the set unfolded; the ledger
never recomputes a credited round, and the pending outputs read would count it.

Op-cert counters are computed from the writes `UpdatePoolOpCertSequence` and
`UpdatePoolOpCertSequenceBatched` make, as the `pool_opcert_sequence` rows
and `pool.latest_op_cert_sequence` do: the sequence rises only when an
observation is higher, and the latest slot only moves forward; an
observation that changes neither writes no row. The set keeps one row per
pool, not one per slot: its `k` journal entries give the counter as of any
slot inside the rollback window, so `LatestPoolOpCertSequenceAtOrBefore`
is the row after a rollback to that slot, and a rollback restores the row
from before. A set without the `mopcerts2` marker loads each pool's highest
sequence, latest slot and the sequence at that slot with `MetadataStore.LatestPoolOpCertCounters`; it
has no record of earlier slots, nor does one whose journal is pruned, and a
read there is not compared. `LatestPoolOpCertSequenceAfter` and
`LatestPoolOpCertSequenceInRange` read a row after, or in, a slot range as
the pool's latest slot lying in it and its highest sequence as the range's,
which holds while a pool's counters do not decrease. When the highest was
already reached before the range, the latest observation's own sequence (the
third value of the counter) says whether it repeated the highest, which makes
it the range's highest too; a lower counter observed last is the one case the
set cannot tell, and only the store rows answer it.
`PoolOpCertSequencesExistAtSlot` is compared on the set's reading that a
counter was observed at a slot when a pool's counter as of that slot has it
as its latest observation; the store keeps a row for each observation at its
slot, and the set moves a pool's latest slot to each slot a counter is
observed at. It is answered only within the set's record.
`LatestPoolOpCertSequencesAtOrBefore`, every pool's counter as of a slot,
requires a record of the slot for every pool. The counter reads are answered from
the set where it can tell: the latest counters always, the counter at or
before a slot when the set has a record of the slot, the existence read and
the per-pool map at a slot on the same terms, and `After` and
`InRange` when the pool has no observation in the bound or its highest
sequence rose inside it. Reads outside the retained record fail.

The committee and constitution rows are computed from the writes
`SetCommitteeMembers`, `SoftDeleteCommitteeMembers`,
`SoftDeleteAllCommitteeMembers`, `SetCommitteeQuorum`,
`ClearCommitteeQuorum` and `SetConstitution` make, and from the
`AuthCommitteeHot` and `ResignCommitteeCold` certificates of valid
transactions, as `committee_member`, `committee_quorum`, `constitution`,
`auth_committee_hot` and `resign_committee_cold` hold them. Member,
quorum and constitution rows are kept whole, each under the slot that
identifies it; a soft delete is a put of the row with its deleted slot, and
`SetCommitteeMembers` soft-deletes the credential's undeleted rows at the
new row's slot before putting it. Only the newest authorization and the
newest resignation per cold credential are kept, since every read selects
them (a certificate at an earlier slot than the newest changes nothing).
A put is journaled under the slot the metadata store's rollback compares
(the added slot, or the deleted slot of a soft delete), so a rollback removes
the rows added after its slot and restores the rows soft-deleted or
replaced after it. The set orders member rows by (added slot, tag, hash);
the metadata store orders them by row ID. These reads are answered from the set's
view, in that order and without row IDs. A set without the `mcommittee` marker loads the rows with
`GetCommitteeMembersIncludeDeleted`, `GetCommitteeHotAuthorizationsSince`,
`GetConstitution` and the new `MetadataStore.LatestCommitteeQuorum` and
`LatestCommitteeResignations`, which reads each cold credential's latest
`resign_committee_cold` row whole, its anchor included; it keeps no earlier
history than the rows it loads. `LatestCommitteeQuorum` (the highest-slot row, a cleared quorum
included) and `LatestCommitteeResignations` are answered from the same view,
which the MCP governance state reads through the ledger's `LedgerDB`.

Governance proposals and votes are computed from the writes
`SetGovernanceProposal`, `ClearGovernanceProposalRatification`,
`SetGovernanceVote` and `DeleteGovernanceVotesForDrep` make. A proposal write
merges into the existing row as the upsert does: the base fields and a
non-empty action CBOR replace the stored ones, a lifecycle field the write
sets replaces the stored one and one it leaves unset is kept, and the added
slot stays. Each lifecycle group a write sets (ratified, enacted, expired,
dropped, deleted) is journaled under its own slot, so a rollback between two
of them leaves the earlier ones, as the metadata store's per-slot rollback
does; a ratification clear is journaled under its transition slot. A vote
write replaces the vote, anchor, update slot and deleted slot, and keeps the
added slot; it is journaled under its update slot, or its added slot, and a
write that sets the deleted slot, like a DRep deregistration's soft delete,
under the deleted slot. The rows
carry the metadata store's row IDs: the upsert returns the ID and both stores
write it back into the written struct, which the decorator copies into every
put of the row (a missing ID, or one that differs from the set's row, stops
the set following the ledger). A vote names its proposal by row ID, which the
decorator resolves among every proposal row, whatever its state. The `k` journal keeps the action CBOR
with the row, so a rollback across an era translation restores the bytes from
before it; the metadata store keeps the translated ones, and reads are
compared without the CBOR. Ties in `GetLastEnactedGovernanceProposal` are
broken by row ID, as the metadata store breaks them. Every
proposal read and `GetGovernanceVotes` is answered from the set, with the
store's row IDs and order: proposal lists in the order of their `ORDER BY`
(proposed epoch, added slot, submission position, hash, action index; ratified
epoch and slot first for the ratified and enacted lists), votes in row ID
order with the soft-deleted ones left out. After a rollback across an era
translation the action CBOR is the pre-translation one, as above. A set
without the `mgov2` marker loads every proposal and vote with
`MetadataStore.GetAllGovernanceProposals` and `GetAllGovernanceVotes`;
`GetGovernanceVotesAtSlot` is answered as the other as-of reads are (see
"Ledger state as of a slot").

Update proposals are the `pparam_update` rows `SetTransactionWithOpts` and
`SetTransactionBatchedWithOpts` write for a valid transaction's classic
update, one per genesis key, at the transaction's slot and target epoch. The
slot and the transaction's index in its block order the rows as the row IDs
do; a key's proposals within one slot come from different transactions, and
the proposals of one transaction have distinct keys, so the order between
keys does not matter. The rows are journaled by slot, so a rollback to a slot
removes the proposals after it, as `DeletePParamUpdatesAfterSlot` does.
Nothing deletes or rewrites a proposal at an epoch boundary: enacting reads
them and writes only `pparams`. A set without the `mppupd` marker loads the
proposals with `MetadataStore.ListPParamUpdates`, which has no transaction
index, so the position within a slot in row order stands in for it. The
update selection reads the proposals targeting the epoch it enacts for, and
the one before, through `GetPParamUpdates`, which `LedgerDB` exposes.
`GetPParamUpdates` and `ForecastPParamUpdates` are answered from the set's
proposals, newest first, without row IDs: the forecast numbers the rows in
the order stored, which is the order the store's IDs give within a slot, and
reads an epoch record only for a proposal that carries a protocol version
update. `ComputeAndApplyPParamUpdates` computes the enactment from the
set's proposals and epoch records with `database.ComputeClassicPParamEnactmentFromRows`,
over a copy of the current parameters, and stages the `pparams` row that
results. A set that does not hold the proposals refuses the enactment. The
set's result is returned.
The selection is a function of the proposals and the epoch records, so the
proposals are also compared: for each genesis key the same proposals in the same order, newest
first, as the store's row IDs give. The order between keys is not compared,
because within one transaction it is the order of a map and the selection
reads only each key's latest.

Live stake is not a set row: a credential's `reward_live_stake` figures are
derived at read time. Its UTxO stake is the set's stake sum for the
credential (stake key or script hash, never a pointer address or a Byron
output) with the staged batches overlaid, its reward stake the account's
reward balance, and it counts only while the account is active, to the pool
the account delegates to. `GetLiveStakeInputsForPools`,
`GetDelegatedPoolKeyHashes`, `GetStakeByPools` (UTxO stake and delegator
count, no rewards) and `GetDRepVotingPower`, `...Batch` and `...ByType` (UTxO
stake plus reward, gated by the CIP-0163 expiration epoch) are answered from
those figures, except the ungated DRep reads, which come from the maintained
voting power rows (see "Maintained DRep voting power"). Pending reward credits come from the set's unfolded reward
outputs of credited rounds.
These reads and the epoch-boundary reads below are always answered from the
set, and fail with `ledger.ErrLedgerStateUnserved` when it cannot serve
them: the `reward_live_stake` table holds no rows.

The reads that build the epoch-boundary stake snapshot come from the same
rows. `GetEpochBoundaryActivePoolKeyHashes`,
`GetEpochBoundaryDelegatedPoolKeyHashes`, `GetEpochBoundaryStakeByPools`,
`GetEpochBoundaryRewardStakeInputsForPools` and `GetPointerStakeInputsForPools`
are answered from the accounts, pool states, stake sums, pointer
sums and reward rows, as the transaction sees them while the set's tip is at
or before the snapshot slot. Once the set has moved past it, they are answered
from the journals: accounts, pools, pending credits and the post-snapshot
credits as a rollback to the snapshot slot would leave them, and UTxO stake
and pointer sums from the outputs `Store.AsOf` shows live there. A credential
counts when its account is active and delegated at the snapshot slot (less the
delegations to a pool reaped at the boundary when SNAP follows enactment, so a
pool reaped there has no delegators), and its stake is its UTxO stake, the stake at pointer addresses
that name a stake registration certificate no later deregistration at or
before the snapshot slot removed, and its reward balance at the boundary slot
less the credits marked post-snapshot there, plus the pending credits of
rounds applied by then. A pointer position resolves to a credential by the
stake registration history rows, scanned once per read. An active pool is a
registered pool whose pending retirement is after the epoch of the snapshot
slot. Byron, enterprise and unnamed-pointer outputs add to no stake. The active
pools of a Leios certifying node come from the pool certificate history, which
keeps each certified certificate's effective slot. The stake reads of such a
node are derived in effective order from the certificate histories and
closure output effects (`ledger/boundary_stake_leios.go`). A read the
journals do not reach fails with `ErrLedgerStateAsOfUnavailable`. For a
snapshot slot behind the tip, the accounts and pending credits of every
credential a read needs are read in one walk of the state journal, not one
walk per credential. `GetStakeDistribution`, `GetStakeDistribution2`,
`GetRewardInfoPools` and the non-myopic member rewards query make these reads,
and the active pool read, on a LedgerDB handle bound to the request
(`LedgerState.ledgerDBContext`), so they stop with the request's context error
once the request is cancelled, as it is when the client's connection closes.
`GetPoolState` makes its pool reads on such a handle too, so its journal walks
for `GetRetiringPoolsAtSlot` and `GetPoolDepositsHeldAtSlot` stop the same
way.

A block at the boundary slot follows the rollover that opens the epoch, and the
journals cannot tell the rollover's changes at that slot from the block's.
The journal read therefore stops at the snapshot slot for registrations,
delegations and expirations, as the store ranks certificates, and removes the
delegations to a pool the boundary reaps by the pool's retirement, as the
store's pool-reap guard does. Reward balances are read at the boundary slot and
the lovelace that transactions at that slot withdrew, kept with each reward
record, is added back, so the balance is the rollover's, before the block. A
withdrawal record written before amounts were kept makes a read of a boundary
whose block withdrew fail with `ErrLedgerStateAsOfUnavailable`.

Reads made outside a ledger transaction go through the same decorator:
the hard-fork stability scan, which reads
governance proposals and live stake in a background goroutine, and the
electing snapshot's total active stake (`GetTotalActiveStake`) in header
verification.

The pool state also answers the following reads.
`GetPoolsRetiringAtEpoch` is the pools whose pending retirement epoch is the
one asked, with the reward account of their latest registration, a waiting
re-registration included, and the deposit held; a registration at or after the
boundary slot is left out. `GetActivePoolKeyHashes` and
`GetActivePoolKeyHashesAtSlot` are the registered pools whose retirement
epoch is after the latest epoch's; `GetActivePoolKeyHashesAtSlot` counts only
the certificates applied at or before its slot. The reads come from the
certificate history (`PoolEvent.EffectiveSlot`, see the pools-history family
below), which keeps the slot each certificate takes effect at, a certified
registration's or retirement's closure context slot included, and the
boundary active-pool read serves from it too. The set gives these lists
ordered by pool key hash.

The account rows answer the reads of the store's `account` table that
consensus and the stake pool queries make: `GetActiveAccountCredentials`,
`GetActiveDelegatorCountsByPool`, `GetActiveDelegatorCredentialsByPool`
(script credentials before key credentials, then by hash) and
`GetDRepDelegators` (by tag, then by hash). Each lists the active accounts
as the transaction sees them, including those it registered or delegated,
and is answered from the set's accounts. `GetDRepDelegators` for an empty
credential returns no delegators: the store holds no
DRep value for a predefined DRep, which an empty credential cannot be matched
against in the set.

Row IDs are left out of the CBOR; the `pparams` sequence numbers the rows
in write order, which is the order the metadata store's row IDs give and
`GetPParams` breaks ties by. A rollback to a slot deletes the nonces,
network states, donations and `pparams` rows after it, the epochs that start after it and the snapshots of epochs after
the newest epoch left, and gives a mid-epoch era switch's epoch row its
source era back when the switch's block is undone, as the metadata store's
truncation does. A nonce prune drops the non-checkpoint nonces below its
slot. A rewritten nonce keeps its checkpoint flag once set, as the
`block_nonce` upsert does. A set without a completion marker, including one
written with the earlier `mnonce` marker, whose rewrites could clear a
checkpoint flag, or the earlier `mepoch` marker, whose epoch rows had no era
field, loads the rows
from the metadata store when it is reconciled; `pparams` rows are listed
per era with `ListPParamsForEra` and ordered by row ID, donations with
`MetadataStore.ListNetworkDonations`, and network states are walked down
with `GetNetworkStateAsOfSlot`. A bootstrap drops them and clears the
markers.

#### Governance boundary snapshots

Each Conway-or-later epoch boundary keeps one `#` row, keyed by the epoch it
opens, holding what Conway's `DRepPulser.hs` freezes there and what RATIFY
decides from it: the complete DRep stake distribution (reward balances, live
UTxO stake and active proposal deposits, grouped by delegated DRep, with
AlwaysAbstain and AlwaysNoConfidence; every registered DRep or predefined
option some account delegates to is listed, at 0 when its delegators hold
nothing, and one nobody delegates to is absent; delegator inactivity removes
no registered DRep from it), the post-ENACT committee, quorum, constitution,
purpose roots and encoded protocol parameters, then the ordered ratified and
expired action references, the remaining treasury and the delayed flag, and,
when a proposal is pending, the pulser's pool distribution: the `mark` stake
of each pool some credential delegates to (a `delegator_count` above zero, or
stake), at 0 when its delegators hold nothing, with every pending proposal's
deposit added to the pool its return account delegates to when that pool is
listed, recorded even when it holds no pool, so that an absent
`spo_distribution` means none was recorded, and marked
`spo_distribution_delegated` (a row without the mark lists every registered
pool, one nobody delegates to at 0; the queries drop such a zero entry unless
the epoch's `mark` row shows a delegator, and are refused once that epoch's
`mark` rows are no longer held); and the DRep dormancy streak
before the boundary extended it, which the stored DRep expiries count and the
ledger's DRep registrations do not; and the pulser's DRep registrations as the
ledger encodes them (`drep_state`), read before the boundary changed anything
and with that streak taken out of each expiry, since reading them later as of
the slot before the boundary needs the state journal, which is pruned k blocks
into the epoch; and the votes on every live proposal as the boundary found
them (`proposal_votes`: each proposal's transaction hash and action index with
its live votes' voter type, credential tag, credential and value), for the same
reason: a vote changed within the epoch keeps only its latest value, so
GetGovState, GetProposals and GetRatifyState take its boundary value from this
list and read it as of the slot before the boundary only for a row without one.
The proposal action bodies complete the staged enact state. A ledger-state
import writes the imported pulser's DRep and pool distributions (the pool
distribution marked `spo_distribution_delegated`, as the ledger's), its DRep
registrations as the ledger encodes them (`imported_drep_state`, since the
imported expiries count the tip's dormancy streak rather than the boundary's),
encoded RatifyState and protocol parameters instead. Only the set holds these
rows; the metadata store and the IndexerDB have no copy. The node-to-client
governance queries that answer from the DRep pulser (`GetDRepStakeDistr`,
`GetSPOStakeDistr`, `GetRatifyState`, `GetFuturePParams`, `GetGovState`) read
them.

The row is written in the batch of the commit that applies RATIFY, which for
a deferred RATIFY is a commit after the boundary, and is journaled at the
boundary slot either way, so a rollback below the boundary removes it through
the state journal and a rollback that keeps the boundary keeps it.
Reprocessing a boundary replaces the row in the same batch as the proposal
lifecycle changes, and keeps the expirations already stored for the
boundary. `LedgerState.GovernanceBoundarySnapshotAtSlot` serves a local state
query acquired at a slot: it reads the row of the epoch holding the slot as
of that slot (`RowAt`), returns nil for a pre-Conway epoch, and returns
`models.ErrGovernanceBoundarySnapshotNotRetained` for a Conway-or-later epoch
without a row, never another epoch's row or live voting state.

Journal pruning keeps, among the rows whose boundary lies below the prune
slot, only the newest: it holds the epoch the journal floor is in, which every
slot still inside the rollback window reads. A full bootstrap drops the rows
with the rest of the set; a catch-up keeps them, after rolling the set back to
the snapshot's point when it is ahead, which removes the rows above it. Either
import then writes the snapshot's own boundary row with no journal entry,
since no rollback crosses the imported point, and an import resumed from a
checkpoint that passed the governance phase writes it when it is missing.

A set that began keeping these rows after some boundaries of the rollback
window passed is filled at start-up, newest first: after any interrupted
rollback or pending RATIFY is recovered and before block processing resumes,
`LedgerState.rebuildGovernanceBoundarySnapshots` replays each missing
boundary's rollover in a write transaction truncated to the last block below
it, with the live UTxO set's rollback staged as an overlay and RATIFY forced
on against the committed `mark` pool-stake rows of the opened epoch, takes the
snapshot RATIFY produced, rolls the transaction back and writes the row at
its boundary slot. Nothing the replay stages survives. A boundary that
already has a row is skipped, so the pass is idempotent and resumes after a
crash; the boundary named by `dingo:governance:ratify-pending` is left to its
own job. A boundary the stores cannot restore ends the pass, leaving it and
every older epoch without a row: the set's journal no longer reaches or
does not hold the block below it, that block is below the Mithril trust boundary, the
consumed-output sweep removed what the restore needs, the committed `mark`
snapshot is missing, or retention pruned the reward basis its rollover reads.

### Live UTxO set as the only copy

Every on-disk node runs this way. A database written by a release that
kept its UTxO set in the metadata store moves it into the live set at startup, before the ledger starts (`nodestorage.MigrateUtxoRows`,
`utxoset.Set.MigrateFromSQL`). The move runs at the tip the metadata store
holds, which the node first reverts below the released tip (see "Reverting a
released database below its tip"):

1. A scan of the live `utxo` rows (`IterateLiveUtxos`) counts the outputs and
   their CBOR bytes and folds each output's SHA-256, over its reference and
   CBOR, into an order-independent digest.
2. A set already at the metadata tip is kept, with its journal and rollback
   window, when step 3's digest matches. Otherwise the set is built from the
   same rows (`Store.Bootstrap` at the metadata tip) and
   `ledger.utxo_set_migration` records `bootstrapped:<slot>:<hash>`. Before a
   build the start fails with `ErrMigrationInsufficientSpace` when the data
   directory's free space is below twice the scanned bytes less what the set
   already occupies. A crash during the build leaves a store whose bootstrap
   did not finish (`mbootstrap`), which the next run rebuilds; a kept set that
   differs is rebuilt once.
3. The set is scanned and must equal the scan of step 1 in count and digest,
   or the run stops with nothing marked and nothing deleted.
4. The progress record becomes `committed`, then `ledger.utxo_set_only` is
   written. Both writes are idempotent, so a crash between them is repaired by
   the next run.
5. The progress record is removed. A database with `ledger.utxo_set_only`
   and no progress record has finished the move, and a later run does
   nothing; a crash before the removal leaves `committed`, and the next run
   writes the mark again and removes it. The `utxo` rows stay in the metadata
   store.

Until step 4 the metadata store stays whole and authoritative, so a stop at
any earlier point loses nothing. Blob output offsets written for the old rows
are left in the blob store.

#### Zero-coin Byron genesis outputs

The reference Byron to Shelley UTxO translation (`translateUTxOByronToShelley`)
drops every Byron genesis output whose coin is zero, so neither the Shelley
ledger state nor a Mithril-imported state holds one. Preview and Preprod each
have seven such outputs in their Byron genesis; mainnet has none. A zero-coin
Shelley `initialFunds` output is kept by the reference, and so by Dingo.

`buildGenesisUtxoSet` drops them, so a database created now never holds them,
in the ledger's stores or in an IndexerDB seeded by `SeedIndexerGenesis`. A
database seeded by an earlier release holds them in whichever stores it has, and
is repaired at startup from the genesis configuration. No schema migration does
this: a core-mode store never wrote `utxo_address`, no `utxo` column tells a
Byron genesis output from a Shelley one, and a store that keeps its UTxO set
only in the live set has no `utxo` rows to select from. The repair instead
names the outputs exactly: `ledger.ZeroValueByronGenesisOutputs` lists the
zero-coin outputs of `ByronGenesis().GenesisUtxos()`, the source
`buildGenesisUtxoSet` reads, and the genesis transactions no retained genesis
output shares (a genesis transaction's id is the hash of its address). A
zero-coin Byron output at the address of a Shelley `initialFunds` entry has
the same reference as that retained output, so it is not listed. A network
with none of them does nothing.

- Metadata store. `nodestorage.Reconcile.Run` starts with
  `ledger.RepairZeroValueByronGenesis`, so it runs before anything copies
  `utxo` rows into the live set. `Database.RemoveGenesisUtxos`
  (`Store.DeleteUnspentGenesisUtxos`) deletes, per listed output, the `utxo` row
  that is unspent (no `utxo_spend` row, not a collateral
  return), has amount `0`, and no `asset_holding`, `utxo_reference_edge` or
  `utxo_collateral_edge` row. Its `utxo_address`, `utxo_pointer` and
  `utxo_reference_script` rows go with it, and so does its blob output offset
  on a store that still keeps offsets. A listed genesis transaction then loses
  its `address_transaction`, `applied_transaction` (slot 0) and `transaction`
  rows when no `utxo` row, spend or edge refers to it; a store without `utxo`
  rows has only these. The deletes and the `sync_state` key
  `ledger.byron_genesis_zero_repair` commit in one transaction, so a stop
  leaves the store as it was and the next start repeats the repair. With the key
  set the repair does nothing. A spent output stays, as does a funded Byron or
  zero-coin Shelley output.
- IndexerDB. `NewIndexerService` runs the same repair on the IndexerDB, which
  has its own `sync_state` key, before the writer reads it. That covers an
  IndexerDB seeded from genesis by a release and an API store copied by the
  move to the IndexerDB layout. The writer derives IndexerDB rows by replaying
  the complete block history from genesis; a ledger database whose retained
  history starts after genesis cannot seed an empty IndexerDB.
- Live UTxO set. After `utxoset.Set.Reconcile`, `Run` calls
  `Set.RemoveZeroCoinOutputs` (`badgerutxo.Store.RemoveOutputs`) on every
  start. It deletes the listed outputs the set holds whose coin is zero, as the
  metadata repair checks the amount, and adjusts the output count and the
  stake sums in the same transaction. It writes no journal record and leaves the
  tip alone: a record would sit newest in the journal and the next rollback, of
  any depth, would undo it first and make the outputs live again. No journal
  record covers these outputs otherwise, since no block spent them. The set has
  no mark because it can be rebuilt or restored from a checkpoint that predates
  the removal; looking up the few listed keys each start is cheaper than a mark
  that could outlive them. An output the set does not hold is not touched.

Removing them changes no live stake: a Byron address has no stake credential and
the amount is zero, so no `reward_live_stake` row or stake sum includes them.
`TestRepairZeroValueByronGenesisCoreStore`,
`TestRepairZeroValueByronGenesisAPIStore` and
`TestReconcileRemovesGenesisFromAStoreWithoutUtxoRows` pin the store shapes,
`TestReconcileRemovesLegacyZeroValueByronGenesis` and
`TestReconcileResumesInterruptedGenesisRepair` the live set and the resume,
`TestReconcileKeepsOutputAtSharedZeroByronReference` and
`TestIndexerServiceKeepsOutputAtSharedZeroByronReference` a shared reference,
and `TestRemoveOutputsLeavesNoJournalRecord` the journal. The PostgreSQL and MySQL
statements are the dialect-neutral SQL of `genesis_remove.go`; the tests above
run on SQLite.

#### Reverting a released database below its tip

The set's rollback journal starts at the point the state is moved at, and a
node can be asked to roll back `k` blocks (the security parameter) below its
tip. A move at the released tip `T` would leave a set that refuses every
rollback below `T` (`ErrRollbackBeyondJournal`) until the node has applied `k`
more blocks: a fork on the node's first start would stop it, and with the
state moved out of SQL no earlier copy of it would remain to restart from.

The metadata store of a released database can be reverted: its rows carry the
slots they were added and deleted at. So the first start reverts it, before
anything moves, to the block `k` blocks below `T`
(`nodestorage.ReleasedMigration.rewindMetadataLedger`,
`lifecycle.RewindMetadata`), with the sweep an operator truncate of such a
database runs (`Database.RevertStoredLedgerAfterSlot` and the account-expiry
and cost-model recomputation around it) and without deleting a block. The UTxO rows and the
families then move at that block, and the ledger applies the blocks up to `T`
again from the blob store, as it does on any start that finds the chain ahead
of the ledger, writing a journal record for each. The node is back at `T` with
a set that rolls back to any of the last `k` blocks, as the released version
did. The IndexerDB was copied at `T` and is left there; it is ahead of the
ledger only while those blocks apply.

The target is raised to the Mithril trust boundary and to the slot the
released version had deleted spent `utxo` rows up to, which it recorded in the
`sync_state` row `consumed_utxo_prune_floor` and below which it could not roll
back either, and to the later of two blocks that share a slot, since the sweep
deletes by slot. The set's journal bounds every rollback and truncate after
the move. A database whose tip is its first block, or
whose floors leave no block below the tip, is not reverted.

The revert and the `sync_state` key `ledger.utxo_set_migration.rewound` commit
in one transaction, so a start that stops between the revert and the move does
not revert a second window. The key is removed by the first start that finds
`ledger.utxo_set_only`. A database whose move already began
(`ledger.utxo_set_migration` present) is not reverted: its set was built at
the tip it found.

Every first opener runs the same revert, because each runs
`nodestorage.Reconcile` with the security parameter
(`nodestorage.SecurityParam`). `dingo load` reverts a released database it is
the first to open and applies the kept blocks through the set
(`replayChainBlocksAheadOfLedger`) before it appends any. A released
PostgreSQL or MySQL API store is adopted as the IndexerDB and is never
reverted, since it serves from the rows a revert removes; its consensus
namespace receives a copy of the UTxO rows and the ledger-state families (see
"Storage layout and the move from a released database"), and the first node or
load to open the namespace reverts that copy and moves it. The IndexerDB stays
at `T` and is ahead of the ledger only while the kept blocks apply.

A revert that lands inside epoch 0 leaves a set with no state as of slot 0,
which the genesis mark capture (`snapshot.Manager.CaptureGenesisSnapshot`)
reads on a database past its first block. The released database recorded that
mark at genesis, and the revert keeps the `epoch_summary` and
`pool_stake_snapshot` rows of epoch 0, so a capture that cannot be computed is
skipped when the database is still in epoch 0 and holds a ready epoch 0
summary whose totals equal its mark rows. Once the kept blocks have applied
again past the boundary into epoch 1, the capture is satisfied instead by the
marks of epochs 1 and 0, the first of which that boundary records again.

Without the epoch 0 record the capture fails with
`snapshot.ErrGenesisMarkUnavailable`, which stops a block producer and is a
warning on any other node. The released version records the epoch 0 mark at
each start in epoch 0, empty when genesis registers no pools, and its block
producer does not start without it; on any other node a failed capture is
only a warning there too, so a database written by such a node can lack the
record. This version does not rebuild it: the state as of slot 0 is gone
from the set, and the reward inputs recorded with the mark are those of
genesis.

A ledger-state (Mithril) import in this mode (`ImportConfig.UtxoSet`, from
`dingo mithril sync` or the node's snapshot restore) records the same mark,
on a database with no live `utxo` rows, then loads the snapshot's UTxO set
into the live set (`Store.BootstrapImport`, at the snapshot's tip) in place of
`utxo` rows and blob output CBOR. The metadata store reads UTxO stake from the
set for the rest of the import. An import refuses to run without the set. A
catch-up (`Reconcile`) import is refused unless the set is a
`ledgerstate.CatchUpLoader` (the live `utxoset.Set` is one): it then replaces
the set's outputs with the snapshot's, and `Reconcile` skips its UTxO scan,
since the metadata store holds no `utxo` rows.

The import detaches the live source when it returns. It loads the set at the
ledger state's point, which is a block at or below the tip of the ImmutableDB
the import built (the certified immutable files and the signed ancillary
chunk). The set's rollback floor is the slot after the point it was loaded at,
so it never sits above the ImmutableDB tip: every rollback to that tip or a
block above it stays within the set's journal, and only a rollback below the
immutable tip can fall outside it. A database that records an ImmutableDB
tip refuses that rollback in the chain first
(`ErrRollbackBelowImmutableTip`); one without chunk files refuses it at the
security parameter and at `mithril_ledger_slot`. A re-import on a database
that records an ImmutableDB tip is bound by that tip as well.

The live UTxO set is always present and is the only copy of the UTxO set:
`LedgerStateConfig.UtxoSet` is required, and `NewLedgerState` refuses a
ledger without one or on a database in API storage mode. It registers the
ledger through `Database.SetLiveUtxoSource`, which stops the metadata store from
writing `utxo` rows and their child rows, the blob store's per-output offset
keys, and consumed-input recovery. A transaction the ledger applies then
writes no row to this store: no `transaction` or `applied_transaction` row,
no `leios_transaction_context` row, and no certificate, withdrawal, account,
metadata label, asset or `reward_live_stake` row. The LedgerDB holds the
transaction's ledger effects, live stake included, and its transaction index
entry (the `3` rows below), and the IndexerDB writer records its history from
the block. Genesis transactions are indexed the same way and write no row
either. A rollback names the transactions it drops from the index
(`types.TxIndexSource.TxHashesAfterSlot`), so `TransactionsDeleteRolledback`
still deletes their blob offsets, and output CBOR recovery finds a producing
block, or the ranking block of a closure, through the same source
(`TxLocation`) instead of a `transaction` row.
A rollback's UTxO change comes from the set's journal instead of the `utxo`
table. The ledger reads live stake from the LedgerDB set, never from this
store. The store's own stake reads, which summed `utxo` rows, read
`reward_live_stake` instead, a table the ledger's transactions no longer
update (single-DRep voting power goes through the batch lookup), pointer
stake takes the live pointer positions and their totals from the source
(`LivePointerStakes`) as a `VALUES` list resolved like `utxo_pointer` rows,
and a read that would fall back to `utxo` rows because `reward_live_stake` is
incomplete fails instead. The historical stake query reads the same live
sources when its slot is not behind the metadata tip, which holds at an
epoch boundary: no block after the snapshot slot is applied before the
capture, and pool retirement, governance enactment and donations change no
output. At a slot behind the tip it fails, since no history of outputs is
kept. `RebuildRewardLiveStake` takes each account's UTxO stake from the set, then
writes rows for the credentials holding stake in the set with no account
(`LiveUtxoSource.EachLiveUtxoStake`), the rows the `utxo` half of its key
source yields otherwise.

`Store.Rollback(point)` undoes the journal records after `point` newest
first, one Badger transaction per record, each also moving `mtip` back to the
tip before that record, so a crash part way leaves the set at a point it
held. It returns the net change. A block written in parts is the exception:
until its first-written part is undone `mtip` names the block while part of
it is undone, so a rollback that undoes any record continuing a block writes
the `mrbpend` mark described below before its first transaction.
A rollback whose state journal entries, or reward records, after `point` exceed
one transaction's plan (the forward plan's budget, `txnBudget`) undoes them first, newest first,
in transactions of their own, and only then the records. A boundary
journals a row per credited reward output, more than a transaction holds, so
the rollback of a block after one must not be a single transaction. Before
its first such transaction, and before it deletes the rows under the range
tombstones it undoes, it writes `mrbpend` with `point`; its last transaction
clears it. Readers wait while the mark is set, and a store that opens with it
finishes the rollback from the journal, which the stopped transactions left
reachable. A rollback in one transaction writes no mark.

A batch that carries a rollback (`LedgerBatch.DeleteNoncesAfter`) across more
state journal entries or reward records than its transaction takes, or across
a range tombstone, does the same ahead of its own transactions: it writes the
failure mark at the target slot plus one, drops the tombstoned rows and undoes
the entries in bounded transactions, and its last transaction puts back the
mark it found. A start that finds the mark rewinds to the tip before the oldest
commit after the target, and `Rollback` finishes the undo.

A load cannot give three families an exact rollback below it, which is why
they stay out of the load floor. The DRep dormancy counter and the reward block
counts load as their value at the tip, and the set has no value as of an
earlier slot to restore, since neither the metadata store nor the load holds
one. The reward output rows (`O`, `F`, `W`, `X`) load without a journal entry:
an entry that marked each row absent before its capture slot would drop the
rows a rolled-back block created, but a row the metadata store folded after the
target is not loaded at all, so a rollback below the load could not bring it
back. A rollback below a load accepts these families as they are loaded: the
only load is the v0.94.2 migration's (`Set.ReconcileReleased`), and no store
keeps an earlier value of them to restore.

`Store.RefuseLoads` makes a `Load*` fail with `ErrLoadsRefused` before it
drops a row of a family that holds rows; `Set.Reconcile` sets it, since
no metadata store holds the rows a reload would read. A release that changes
a family's layout must ship an in-place migration of the set's rows;
`Reconcile` reads the layout version the set records (`Store.FormatVersion`)
and fails with a message naming the recorded and the expected version and the
missing migration. The delegation and closure rows (loaded from certificate
and transaction tables a v0.94.2 store keeps) always reload
(`badgerutxo/loadguard.go`). A family with no row loses none, and
`LoadMarkers` is not covered. `LoadAccounts` drops only the account rows'
journal entries, not the other families'.

`Store.RowsAtBetween` and `RowsBetween` read a key range of a family, which the
reward stake rows of a pool range use rather than reading the epoch's every
row.

Records older than one Shelley stability
window behind the tip are pruned every 1,000 commits, and a rebuild or a
Mithril load drops the journal. The journal reaches back through the exact
full-point lineage to the tip before its oldest record, or only to the tip when
it holds none; a rollback past that returns `ErrRollbackBeyondJournal` and
changes nothing. A slot with a different hash is not part of that lineage.
`Store.AsOf(point)` opens a read-only view of the set only after the same
Badger snapshot proves that exact point is retained, with each output changed
after the point read at its state before the oldest such change. A point with
a slot and no hash instead reads the set as it stood after the last commit at
or before that slot, which the epoch-boundary stake reads use for a boundary
slot that holds no block. It answers pinned LocalStateQuery UTxO queries when
the set is the only copy. `AsOf.EachIndexed` reads the output index through
the same snapshot, skipping each output the point changed and matching its
restored CBOR against the bodies instead, so a pinned `GetUTxOByAddress` reads
only the outputs filed under each address's index body rather than every
output of the set. A store without a complete index returns
`ErrAddressIndexUnavailable` and the query walks the view instead.

### Ledger state in the LedgerDB

The ledger's database has no metadata store. Its ledger state is the live
UTxO set's alone; its chain state and node settings are the block store's.
SQL holds only the IndexerDB in API mode and, once, a v0.94.2 database
opened as the source of the migration (see "Storage layout and the move from
a released database"). `database.New` refuses a metadata store for the
ledger role and requires one for `RoleIndexer` and `RoleReleased`.

`nodesettings.Family` names the groups of ledger state the set holds: nonces,
epochs, summaries, era switch, network and donations, pparams and updates,
committee and constitution, op-certs, pools and history, accounts, DReps, MIR
and genesis delegations, governance, reward inputs, live stake, reward block
counts and fees, and reward outputs. A v0.94.2 metadata store kept each in
SQL tables, and the migration checks that the set loaded every family
(`ledger.FamilyLoaded`) before it records the move.

On a database with no metadata store:

- A `Database` method that reads or writes SQL ledger state or sync state
  fails with `database.ErrNoMetadataStore`; the ledger's LedgerDB answers
  those reads from the set and stages its writes for it, failing with
  `ledger.ErrLedgerStateUnserved` when the set cannot serve a read.
- A rollback reads the target's nonce and the checkpoint check through
  `database.NonceSource`, epochs and the era switch through
  `database.EpochSource`, and protocol parameters through
  `database.PParamsSource`; `ErrNoNonceSource`, `ErrNoEpochSource` and
  `ErrNoPParamsSource` stop one with no source installed. Pool reads use
  `database.PoolSource` the same way.
- `lifecycle.Truncate` installs the set it was given (`WithTruncateUtxoSet`)
  as those sources before anything else, and refuses with
  `lifecycle.ErrTruncateNeedsUtxoSet` (wrapping `ErrTruncateNotStarted`) when
  no set was opened or the set cannot serve them or does not index
  transactions.
- A staged transaction (`NewStagedTxn`) commits only what its callers stage
  for the set; it holds no store of its own.

Outside the v0.94.2 migration the set is the ledger's only copy, so
`Set.Reconcile` never rebuilds it from a store, and it calls
`Store.RefuseLoads` first, so a `Load*` over held rows fails with
`badgerutxo.ErrLoadsRefused`. A release that changes a family's layout ships an
in-place migration of the set's rows.

Readers outside the ledger's LedgerDB:

| Reader | Behavior |
|---|---|
| MCP tools | With a ledger state the tools read through its LedgerDB. On a node with an IndexerDB, `get_utxos` pages exact addresses from it; on a core node it pages them from the live UTxO set (`LedgerState.UtxosByAddressBoundedPage`). On a node with an IndexerDB, `get_epoch_summary` counts an epoch's blocks from the IndexerDB's `block_nonce` rows, which it keeps for every block it indexes; without one, or while it holds no epoch row, the count covers the ledger's retained window and says so. The SQL tools (`sqlite_query`, `sqlite_explain`) query the IndexerDB, every table of it, and on a node without one they report that an IndexerDB is needed. |
| `internal/node` backfill | Runs on the IndexerDB. |
| `internal/koiosparity` | `DatabaseSource` reads current ledger state through the ledger's LedgerDB, and the reward tables and transaction sample from the IndexerDB when the node has one. |
| `api/blockfrost` | Reads the IndexerDB, and protocol parameters through `Database.GetPParamRows`. |
| `api/mesh` | Reads blocks, address UTxOs and transaction history from the IndexerDB through `mesh.MeshDatabase`, which the node builds over it. |
| `api/utxorpc` | Reads through `utxorpc.QueryDatabase`. On an API node that is the IndexerDB, and the outputs `ReadUtxos` and `SearchUtxos` return and the `ledger_tip` they report come from one read snapshot of it, so a block committed during the call is reflected in both or in neither. On a core node, UTxOs by reference and address come from the live UTxO set, read with the ledger tip through a read snapshot that pins the set at one commit boundary, as a LocalStateQuery view does. `ReadParams` takes the protocol parameters and its `ledger_tip` from one ledger snapshot publication. Without the optional plugin SDK indexes, `utxorpc.NewLedgerQueryDatabase` reads inline datums from that set and refuses transaction lookup with `ErrQueryNeedsAPIStorage`. With them, `utxorpc.NewFeatureLedgerQueryDatabase` reads datums from the `datum_index` IndexerDB profile and transaction locations from the LedgerDB `tx_history_backfill` index after each feature reports ready. |

#### Epoch-boundary stake capture from changed credentials

The SNAP-point stake capture of the LedgerDB set does not read every credential.
The `!` rows (see the key layout above) hold each pool's stake, delegator count
and funded count, kept by the writers of their inputs in the transaction that
writes them, as the DRep power rows are, and without a journal: a rollback
restores the account and stake sum rows through the same writers. The same
writers add a `&` row for each credential whose contribution changed.

`BeginRewardStakeCapture` (on the node's staging LedgerDB) returns the pool rows
corrected for the batches the capture's transaction has staged, the credentials
with a `&` row at or above the cutoff of the stake capture record (`+`), the
credentials touched by staged batches, those with unfolded reward credits and
the owners the last stored set flags. The capture then reads the stake input of
those credentials, adds the delegators of each pool that entered or left the
active set, or is active with stake and no input row in the base epoch's stored
set (a registration repaired without the pool leaving the mark snapshot), and the
pointer stake, and `SaveRewardStakeInputDelta` stores the stake set as the
change from the base epoch's: each candidate's open span, found through the `*`
row, is closed and reopened when its input changed, opened when new and closed
when it left, and the open spans of excluded pools are closed.

Invariants:

- A `&` row's sequence is the journal sequence its transaction began at, and
  the cutoff a capture records is the sequence the commit that began it began
  at, so the rows of that commit are at or above it however the commit's writes
  are ordered. Rows below the cutoff were read by the capture and are deleted
  after the commit.
- The record is valid only for the capture whose stored set is complete, only
  while the rollback counter equals the one it holds, and only while that epoch's
  mark is live and the newest. Otherwise the next capture reads every credential,
  which is logged with its reason. So does a capture with no record, with a
  staged rollback, or with full stake rows staged for the epoch.
- A capture under the CIP-0163 gate at epoch E reads the pool rows less the
  `(` rows below E, leaves out of the staged correction, the unfolded credits
  and the stake inputs the accounts expired at E, and reads again the
  accounts in `)` between the record's gate epoch and E, which the passing
  gate moves in or out with no write. An account's change of expiration is a
  write of its account row, which moves it between `(` rows and `)` keys and
  marks it in `&`.
- A bulk replacement of the accounts or stake sums (`LoadAccounts`, a bootstrap
  or a catch-up) clears `mpoolexpiry` and drops the `!`, `(`, `)`, `&` and `+`
  families.
  So does a capture that finds the `!` rows disagreeing with each other (a pool
  row whose stake, delegator or funded count is out of range, or with no row
  for a pool a credit reaches): it reads every credential, logs a warning, and
  the next open builds the rows again.
- A Conway boundary with deferred mark snapshots begins its capture at the SNAP
  point, in the boundary transaction. With a base it reads the changes there and
  the boundary captures the mark itself, like any other incremental capture.
  Without one it leaves the read of every credential to a job after the boundary
  commits; the write that stores the mark finishes the capture, so the stored
  set is the base of the next one and the `&` rows below the cutoff are
  dropped.
- `LoadRewardInputs` drops the `*` rows with the stake spans and clears
  `mspanindex`, which the next open builds from the spans it loaded.

#### Maintained DRep voting power

The `4`, `5`, `6`, `%` and `^` families and `mdrepexpiry` (see the key layout
above) keep every DRep's voting power current, so the epoch-boundary read
(`GetDRepVotingPower`, `GetDRepVotingPowerBatch` and
`GetDRepVotingPowerByType`) is a few point gets and short range reads instead
of a sum over every delegator. With the CIP-0163 gate at epoch E the read
subtracts, from the DRep's `4` row and each credited epoch's `6` row, the `%`
and `^` rows whose expiration epoch is below E: the accounts CIP-0163 counts as
expired there. A contribution row records its account's expiration epoch, so
a renewal, the activation stamp and a rollback move the account between those
rows through the same account writer. The figure is the sum, over active
accounts whose DRep index key (`v`) names the DRep, of the stake sum under the
credential's stake key, the account's reward balance and the unfolded reward
outputs of credited rounds (an epoch with a `W` row). The count is the number
of those accounts, and the batch and by-type reads leave a DRep with none out.

Invariants:

- Every transaction that writes an input, including a rollback's restoring
  writes and an epoch wipe, updates the rows derived from it in that
  transaction: a write of an account row or a stake sum updates the
  contribution row (`5`) and, once per transaction, the DRep's totals (`4`),
  and a write of a reward output row updates the pending totals (`6`), and
  each updates the expiration rows (`%`, `^`) of an account with an
  expiration epoch. The rows
  therefore agree with their inputs at every commit.
- The families have no journal entries. A rollback restores the inputs through
  their own journals and the same writers, which restores the totals; a
  derived journal could not give the value as of a slot inside a multi-block
  batch.
- A bulk replacement of an input (`LoadAccounts`, `LoadRewardOutputs`, a
  bootstrap or a catch-up) clears `mdrepexpiry` and drops the families. They are
  rebuilt from the accounts, sums and reward outputs when the set opens, after
  a load, and when an import finishes, and are not maintained while the marker
  is absent. A set written before the families existed has none until it
  opens. A store opened without the stake key codec clears them. A build logs its progress every 100,000 accounts.
- The ledger answers from the totals when the set keeps them, corrected for
  the batches the reading transaction sees staged: for each credential whose
  account, stake sum or reward outputs a batch changed, it subtracts the
  contribution the rows hold and adds the one the transaction's view gives, and
  it counts the unfolded outputs of a round only staged batches credit. A gated
  read leaves out of that correction a contribution, or a view of an account,
  whose expiration epoch is below the gate. It sums
  the delegators instead when the set keeps no totals, when
  a staged rollback or reward epoch wipe cannot be expressed that way, and when
  a batch applies while the read runs. A read in a pinned transaction reads the
  pinned snapshot's totals.
- Tests open the set with `utxoset.Config.DRepPowerAudit`, which recomputes
  the figures from the inputs in every write transaction and fails it when the
  rows differ.

### Live UTxO set failure and recovery

The set is authoritative. When the ledger cannot apply a commit, stage a read,
or roll the set back, the set stops following the ledger and the node halts
through the ledger's fatal-error callback. The same failure writes the `mfailed` marker
into the set (the lowest slot recorded wins), a marker key in the set's own
Badger directory so it needs no metadata-store write and survives a restore of
the set.

A ledger commit larger than one Badger transaction is applied in several by
`Store.ApplyLedgerBatch`, through `applyChunked`
(`database/ledgerdb/badgerutxo/chunk.go`). A batch
whose estimated entries or bytes exceed half of `db.MaxBatchCount` or
`db.MaxBatchSize` is split at point boundaries. A point whose own changes
exceed the budget, such as a block carrying a large endorser block's
transactions, is cut into parts by output count, keeping the changes' order
and each change's removals ahead of its additions; each part gets its own
journal record, and every part after the first records the point itself as
its tip before, which `JournalPoints` and `HasJournalPoint` do not report as a
rollback target. Every
transaction but the last leaves the tip and the nonces alone: the leading ones
write the rows, accounts, reward records and snapshot and reward block ops too
many for the last (every row of a batch with a reward epoch wipe), and the
rest write UTxO changes with one journal record per point or part; the last
writes the remaining changes, the other state rows and the tip. The first
transaction also writes the `mfailed` marker at the batch's
first slot and the last removes it (or restores a lower mark already there),
so a batch that stopped between transactions, by error or by crash, starts
with the marker and `Reconcile` rewinds the journal records past the tip, which
`Rollback` undoes whether or not they are above the tip. A read transaction
begins only when no chunked batch is part written (`Store.gate`), so a reader
sees the set before the batch or after it. If Badger still refuses a
transaction, the budget is halved and the plan redone; a single point it
refuses is cut into smaller parts. A transaction whose journal record could
not be undone in one transaction is refused the same way (`appendUndoable`):
the undo writes every prior value back inline, while the apply stores them in
one journal value that Badger may keep in its value log, so a point spending
many large outputs is cut until each record's prior values fit half of
Badger's limits.

At startup `Reconcile` first rewinds a set that carries the marker, from its
journal, to the tip before its oldest journaled commit at or after the marked
slot, since a failed commit can leave rows its tip does not account for (a
reward write chunk that landed after the commit's first chunk, or the outputs
of a chunked batch that never reached its last transaction). A chunked batch
that stopped before its first journal record leaves only state journal
entries past the tip, which no committed batch writes, and the rewind goes to
the tip, undoing them: a reward block fee is additive, so applying the batch
again over them would add it twice. Whatever the
set's tip is then, the ordinary checks apply: a set behind the ledger has the
ledger rolled back to the set's tip (`ResumeUtxoSetFrom`) and the blocks after
it applied again, and the marker is cleared once the set and ledger agree.
The set holds the live stake of its own tip, so the rollback leaves the
stake of the point the ledger resumes from. A
marker the journal cannot rewind stops the node, with an error saying that no
copy of the ledger state from before the failed commit is retained, and leaves
the marker: rows the failed commit left outside the journal cannot be told
apart from the rest of the set. Only the v0.94.2 migration, which still has a
metadata `utxo` table to read, rebuilds the set from it, which clears the
marker.

A set ahead of the ledger tip, as after an offline truncate, a lifecycle
restore, is rolled back to the ledger tip with
`Store.Rollback` when that tip is a point the journal restores exactly (the
current tip, or the tip before a journaled commit: `Store.HasJournalPoint`).
The rollback is unconditional. When the tip is not such a point, the set takes
the journal walk of "Ledger state in the LedgerDB", which rolls the set back to
the nearest point the ledger can resume from. Only the v0.94.2 migration
rebuilds the set from a metadata `utxo` table.

`database/lifecycle` keeps the set in step with the database:

| Operation | Set handling |
|---|---|
| `Snapshot` with `WithUtxoSetBackup` | Streams a Badger backup of the set to `utxoset.bak` concurrently with the blob and metadata backups, inside the same commit pause. The manifest records `utxoSetBytes` and `utxoSetSha256`, and `payloadFiles` then lists the file, so the digest check, cloud upload and cloud download cover it. A manifest without the digest has no set payload. |
| `Restore` | Loads `utxoset.bak` into `ledger/utxo` of the staging directory, after the blob and metadata restores and before validation, so the existing atomic activation and rollback cover it. A snapshot without the payload restores a data directory with no set, which the next start rebuilds, or, when the set is the only copy, stops with an error saying the set has no journal point to resume from. |
| `Truncate` with `WithTruncateUtxoSet` | Before any mutation, on a database with no metadata store, binds the set to the nonce, epoch and protocol parameter reads (see "Ledger state in the LedgerDB"), refusing with `ErrTruncateNeedsUtxoSet` when it cannot, and refuses a target the set cannot be rolled back to (`journal floor` in the error, `ErrTruncateNotStarted`). The first step of the mutation, also run when a pending truncate resumes, deletes the blob offsets of the transactions the set indexed after the target; the second rolls the set back to the target, and a set at or behind the target is left to startup. |

#### Checkpoints and recovery when the journal cannot help

The journal walk and the rollbacks above need a point the set's journal
still holds. Three states leave it without one: the set trails a Mithril trust
boundary, a failed commit is older than the
journal's floor, and the ledger's tip is below the journal's floor. (A set in
a layout this release does not read is the fourth.) Each reaches
`Set.recoverUnreachable` with the journal's own error, which recovers from,
in order:

1. The newest checkpoint at or below the ledger's tip. A checkpoint is a
   Badger backup of the whole set, so every family it holds comes with it
   (`<databasePath>/ledger/utxo-checkpoints/ckpt-<slot>-<hash>.bak` and a
   `.json` description with its tip, size and SHA-256). A restore changes the
   set only after the checkpoint is proven: it checks the digest, loads the
   backup into a scratch store beside the checkpoints, refuses a layout this
   release does not read and a tip above the ledger's, and asks the ledger
   whether it can roll back to that tip (`ResumeUtxoSetFrom` under
   `ledger.WithResumeCheck`, which changes nothing). A checkpoint that fails
   any of these, as one below a trust boundary, leaves the set as it was and
   an older one is tried. Only then is the set replaced: `restore-pending.json`
   (the checkpoint's slot and hash) is written and synced in the checkpoint
   directory, the set is cleared (`Store.Reset`), the backup is loaded
   (`Store.Restore`), the restored tip is checked, and the marker is removed.
   A start that finds the marker (`Set.Reconcile` checks first) redoes the
   restore from the checkpoint it names and never uses the part-restored set;
   if that checkpoint is gone the start fails naming it. The ledger is then
   asked to roll back to the restored tip (`ResumeUtxoSetFrom`), which replays
   the blocks it already stores from the blob store.
2. A re-import of ledger state from Mithril. `ScratchReimportFunc`, which the
   node installs on every on-disk database, loads into a copy of the live
   set (`Set.newScratch`: a backup of the set restored beside it in
   `<set>-reimport`), so a re-import that fails leaves the live set untouched.
   Once the import is complete and before the run is marked finished,
   `ReimportTarget.Commit` checks the copy is at the imported point, writes it
   as a checkpoint and restores that over the live set behind the
   restore-pending marker, which a start that finds it finishes. The SQL
   ledger state is rewritten by the import itself, so a crash after it and
   before the swap leaves the run marked unfinished and the next start runs it
   again, and one after the swap and before the Mithril anchor is recorded
   finishes only that (`Node.resumeLedgerReimport`: the marks, not the import's
   own marker, say a re-import is unfinished; a set already at the ledger's tip
   needs only `mithril.FinishReimport`). The swap checkpoint is written
   unpruned, the checkpoints of the replaced state are removed once the restore
   has been checked, and the disk is checked for the copy and the checkpoint
   before the import writes anything. A copy of the live set that cannot be
   made fails the re-import; it does not load into an empty set. The function lists the network's aggregator
   artifacts, newest first (at most eight), downloads only each one's signed
   ledger state (`StartImmutable` is past the artifact's last immutable file,
   so only the digest list and the ancillary archive are fetched), skips an
   artifact whose beacon epoch is more than one past the ledger tip's epoch
   without downloading it, takes the newest state at or below the ledger's tip
   (the import's `maxTrustedSlot` is that tip) whose tip is a block of the
   primary chain (`LedgerState.ChainContainsPoint`) and, when an existing
   Mithril trust boundary lies above it, whose blocks up to that boundary are
   all still stored (history expiry may have pruned them, in which case the
   artifact is passed over before any write), and imports it as a
   catch-up through the import above. The imported point becomes the
   Mithril trust boundary unless an earlier import set a later one. The run
   writes `ledger.state_reimport.active` and `sync_status` first, so a crash
   leaves a re-import the next start runs again; `dingo serve`'s sync-state
   check lets the node start on that pair (`mithril.ReimportInterrupted`)
   and does not ask for a sync command. After the imported set is current
   the run records its point in `ledger.state_reimport.swapped`; a start
   that finds the marks finishes the run without importing again only when
   that key names the ledger's tip, since a set at the tip says nothing by
   itself when the run stopped before it wrote. The run clears the key before
   it writes and with the other marks. No block is downloaded; the
   ledger replays its stored blocks from the imported point.
3. Neither: the error is the journal's own, followed by what is missing (no
   checkpoint directory is configured, the directory holds no checkpoint at or
   below the ledger's slot, none of the checkpoints could be restored, and no
   Mithril aggregator is available for the network).

`ledgerUtxoCheckpointEpochs` (default 1; 0 writes none) and
`ledgerUtxoCheckpointKeep` (default 2) set how often a checkpoint is written
and how many are kept. They apply on every on-disk database, where the set is the only copy of the
families. The node's anchor
goroutine (`startUtxoSetAnchorUpdater`) starts one, on its own goroutine and
one at a time, when the ledger's epoch has advanced that many epochs since the
last, or at the first pass when none exists, and only while the ledger is
within 43200 slots of the wall clock: a node replaying history writes none and
counts no epoch. A write is skipped, with a warning and
`dingo_utxo_set_checkpoints_skipped_total`, when the checkpoint directory's
free space is not above the size of the newest checkpoint (or of the set's
data when none exists) plus a tenth. A set with a failure mark, an interrupted ledger-state import (`mimport`), a pending rollback or an unfinished bootstrap is refused inside the copy's read transaction, and a checkpoint that carries one is not restored. The next checkpoint and every start remove the scratch store directories a killed restore check leaves, and the checkpoint disk figure counts them. `Set.WriteCheckpoint` opens one Badger read transaction inside
`Database.PauseCommitsContext` and `Store.gate`, so no metadata commit and no
part-written chunked batch is open when the version is fixed, reads the tip
through that transaction, then writes every row through the same transaction
as a Badger backup stream to a temporary file, syncs it, writes the
description, renames the backup into place, and removes all but the newest
`keep`. The tip, journal and rows of a checkpoint are therefore one state
(Badger's own non-managed `Stream` opens a transaction per worker and does not
give that). A set with a failure mark is not checkpointed. The copy is
otherwise concurrent with commits; a commit that lands after the transaction
is opened is not in it.

Disk: each checkpoint is about the size of the set's Badger data, so
`ledgerUtxoCheckpointKeep` checkpoints plus the set itself need that many
times the set's size, and a write needs the free space of one more while it is
in progress. `dingo_database_size_bytes{store="utxoset_checkpoint"}` reports
the directory's size, sampled with the blob and metadata sizes.

The set is a directory locked by its Badger handle. An offline `database
snapshot` or `truncate` opens it from `<dataDir>/ledger/utxo` when it exists
(`dblifecycle.OpenUtxoSet`); a running node passes the set it holds to a
snapshot, closes it with the ledger before a live restore or truncate, and
opens it again before the rebuilt ledger starts.

The Mithril import's volatile-block cleanup (`dingo mithril sync`) deletes only
the stale blocks: the ledger state they were applied to is the set's, which the
import replaces, so the set's governance rows stay as the import leaves them.

#### Exporting the set as an SCLS file

`dingo database snapshot --scls <file>` writes the UTxO set as an SCLS
(CIP-0165) file. `--scls` and the native snapshot's `--dir` are mutually
exclusive. The command is offline: it opens the set under the data directory,
which fails while a node holds it, and never reads a running node's state.

The checkpoint is one Badger read transaction (`Store.CheckpointableSnapshot`),
so the tip, the era and every output come from the same version of the set.
That snapshot refuses what `Set.WriteCheckpoint` refuses (a failure mark, an
interrupted ledger-state import, a pending rollback, an unfinished bootstrap). The export persists no
checkpoint, so none is retained or cleaned up: the transaction ends with the
command, and the only file left is the output.

Outputs stream from the set in key order (`u <txid:32> <index:4 BE>`, which is
the `utxo/v0` key order) one at a time into the go-scls writer, which holds one
chunk, and the Merkle state is logarithmic, so memory does not grow with the
set. An output index above 65535 does not fit the 34-byte `utxo/v0` key and
fails the export. The set keeps each output as a transaction wrote it, or as
the MemPack import's map, and a Byron output in its Byron encoding with the
address structure inline. The export first translates a Byron output to the
Shelley form later eras hold, its address as a byte string, then re-encodes
each output the way cardano-ledger serializes a Conway UTxO entry, which is
what a reference export holds: the
2-element array (3 with a datum hash) when there is no inline datum or script
reference, otherwise a map with ascending keys; an asset-free value as a bare
coin; multiasset maps in bytewise key order, indefinite-length above 23
entries; inline datum and native script bytes unchanged; a Shelley-family
address with bytes after its payload cropped and an out-of-range pointer
zeroed, as the ledger's pre-Babbage decode does, and a Byron address
unchanged. Both the stored and the re-encoded forms go through the go-scls
typed `utxo/v0` payload codec, and a payload the codec rejects fails the
export.

The file is staged as `<output>.partial` (created exclusively; an existing
output or staged file is refused) with mode 0666 less the umask, since it holds
public ledger state rather than a node's private checkpoint. It is finalized,
fsynced, verified in full (`scls.VerifyFull`) with its root compared to the
writer's, then published by a hard link to the output, the staged name removed
and the directory synced.
The link fails rather than replace a file created at the output while the
export ran, which a rename would clobber, so the output directory must be on a
file system with hard links. A failure or an interrupt removes the staged
file. A process killed outright cannot, and the next export refuses the
leftover `<output>.partial`, naming it, rather than delete a file another
export may be writing; the operator removes it. Only a Conway tip is exported.

The manifest summary carries the tool (`dingo <version>`), the creation time
and the comment `profile=parity era=conway namespaces=utxo/v0 bootstrap=false`:
the file declares its era and namespace coverage and that it is a parity
export. It is not a bootstrap artifact; no Dingo path restarts a node from it.

### Ledger state as of a slot

The `k` journal and the rows it covers answer a read as of a past slot as a
rollback to that slot would leave them: `Store.RowAt` and `Store.RowsAt` take
a row's value before its first change after the slot, else its current value.
`RowAt` walks the journal after the slot for its one row (`Store.RowAtContext`
stops that walk once its context is done), so a reader of many
rows uses `RowsAt`, `Store.RowsAtPrefixes` for the rows under several
prefixes (no walk for no prefix), or `Store.AccountsAt` for every account,
which walk it once; `Store.JournalEntriesVisited` counts the entries these
reads and `RowKeysChangedAfter` step over.
`Store.StateReachesSlot(slot)` says whether that is exact: the UTxO journal
reaches the slot, and `slot + 1` is at least `mjfloor`. A slot at or past the
tip always is. The ledger checks it before and after reading, since pruning
raises the floor first and so a read that finishes below it was not cut.

The LocalStateQuery as-of reads answer from it: `GetDrepsAtSlot` (the `g`
rows, active ones), `GetDRepDelegatorsAtSlot` (every `c` row read as of the
slot in one pass, not the `l` links),
`GetDrepRegistrationDepositsAtSlot` (the `i` rows),
`GetGovernanceVotesAtSlot` (the `V` rows of the proposal, soft-deleted ones
left out), `GetPoolRegistrationsAtSlot` (the pool's `y` certificate events,
which are never pruned), `GetRetiringPoolsAtSlot` and
`GetPoolDepositsHeldAtSlot` (for more than one pool every `w` row read as of
the slot in one pass, for one pool its own row) and
`GetAccountsByCredentialAtSlot` (the requested `c` rows, their reward
output rows and the credited rounds, all read in one pass, which stops with
the request's context error once the request is cancelled). The votes need no history rows
of their own: a vote's `V` row and its `k` entries give its value at every
slot inside the journal window, including a vote deleted with its DRep and cast
again, which the metadata store's `governance_vote` row loses because the
recast clears `deleted_slot`. A `V` row cast at or before the slot that the
journal leaves absent there was written with no journal entry for its value
then, as an import writes a vote changed within its epoch, and fails the read
with `ledger.ErrLedgerStateAsOfUnavailable` rather than dropping the vote. The
set answers when it reaches the slot;
a slot before the journals fails with
`ledger.ErrLedgerStateAsOfUnavailable` and the store is not read. The families
are fixed per read in `asOfRead.families`: DReps for the DRep reads (plus
accounts for delegators), governance for votes, pools and history for the
pool reads, accounts for accounts, and epochs, pparams and updates, accounts,
pools and history, reward inputs and live stake for the boundary stake reads.
A read inside a write transaction that holds
staged changes is not the set's: the journals do not describe them.

The ledger builds a rollback's `ledger.utxo` event from the live UTxO set's
journal.

## Storage layout and the move from a released database

Every on-disk node runs one layout: the live UTxO set and ledger state in the
LedgerDB (`<databasePath>/ledger/utxo`), block bodies more than k behind the
applied tip in the ImmutableDB, the LeiosDB for endorser blocks, and, in API
storage mode, the API rows in the IndexerDB beside a core-mode consensus
store. The metadata and blob providers, their configuration, the data
directory, the network and the Mithril settings are the ones a release without
the layout used; they locate the stores a move reads.

A database written by such a release moves in place at startup, with no resync
and no command. The steps run in this order, and each is resumable, so a stop
between any two leaves a node that starts and continues:

1. API-mode SQLite store to the IndexerDB (`MigrateToIndexerDB`, before any command
   opens the consensus store): copy, rename, latch. It checks the volume holds
   a second copy of the store and refuses with the sizes otherwise. The released
   store's UTxO and transaction offset entries (`u` and `t` blob keys) are
   copied into the `cbor_offset` column of the IndexerDB's `utxo` and
   `applied_transaction` rows before the rename, in batches of 1000 per
   IndexerDB transaction, because the IndexerDB reads an output's CBOR from its
   own entries and a block can only rebuild the outputs it produced; the
   entries of outputs no block produced, such as genesis outputs, exist only in
   the blob store. An entry whose row the copied store does not hold is not
   copied: the entry is a column of its row. A copy that stops
   leaves only the work directory, which the next start removes before copying
   again. The `u` and `t` keys stay: they are the ledger's own entries.
   The copy's payload columns
   then become block offsets (`Database.MigratePayloadOffsets`): the released
   store kept a copy of each payload, and each is replaced, in place, by the
   offset of its bytes in the canonical block at the slot its row names (a
   datum's, script's, metadata's, label's or update's slot), read from the
   block stores. The Midnight datum columns take the offset the `datum` table
   holds for the same datum, so `datum` converts first. A column that already
   holds an offset is skipped, which makes the step resumable. A block that
   cannot be read for any reason but expiry, or that does not hold the
   payload, fails the migration with the row named. A `datum` or `script` row
   is the exception, because the released store never deleted such a row when a
   rollback abandoned the block that first carried it: when no canonical block
   is stored at the row's slot, or that block does not hold the bytes, the row
   is re-pointed to the earliest canonical transaction whose block does (a
   witness datum or script, a reference script, or an output naming the
   datum), and its slot follows. A row is unreachable only when no canonical
   transaction carries it anywhere, so before a row with no indexed carrier is
   deleted, one scan of the canonical blocks
   (`metadata.PayloadCarrierScanner`, ascending order, stopping when every
   such row has a carrier) looks for it in the places no table indexes, a
   script in a transaction's auxiliary data and a datum or reference script in
   a sub-transaction output, and re-points the row to the first block that
   carries it. Only a row carried nowhere is deleted, as a rollback now deletes
   it. The scan runs only when such rows exist. With an archive configured it
   reads expired blocks through the archive. Without one, a row that is still
   unresolved while the scan could not read an expired block is kept with a
   `DEXP` marker naming the first such block, since the row might be carried
   there: the carrier is unknown, so the block named may not be the one that
   carried it, and a read fails with `types.ErrHistoryExpired` naming it. A
   row is deleted only when every canonical block was read and none carries it. A canonical witness or
   reference script whose block lacks the bytes fails the migration with the
   row named, so a carried row is never dropped. A block that expired
   locally is handled first by the live outputs, because the ledger's live UTxO
   set does not exist yet when this migration runs. The released store
   rewrote each output of an expired block as raw CBOR in its entry, so an
   output the `utxo` table still holds unspent keeps its bytes there; a payload
   inside such an output is named by a `DLOF` live-output offset (the
   transaction hash, output index and the payload's byte range inside the
   output's CBOR, 52 bytes like a block offset), which the resolver reads from
   the ledger's live set (`Database.SetLiveOutputs`) once the node starts. An
   output whose entry is still an offset into the expired block, with the live
   set installed, takes a block offset instead. A `datum` or `script` row whose
   own block expired is also re-pointed to a later canonical transaction whose
   block or live output holds the bytes, its slot following. A live output
   that is spent later takes its payload with it, and a read then reports
   expired history. Only a payload no live output holds is dropped, as follows:
   it depends on whether an archive is configured (`barkBaseUrl`). With
   one, the migration fetches the block through the archive's block-store
   fallback to compute the offset, and a later read of the row proxies the same
   fetch. Without one, the payload is not kept: the column holds a `DEXP`
   marker (the expired block's slot and hash, no bytes), and a read fails with
   `types.ErrHistoryExpired` naming the block, never with empty or wrong
   bytes. The migration completes in both cases. The Midnight datum columns
   copy the marker from the `datum` row they take their offset from.

   An API-mode store whose `sync_status` is `backfill` is refused: a v0.94.2
   Mithril bootstrap stopped while writing its API history, which therefore
   ends below the ledger tip the IndexerDB would be recorded at, and no code in
   this version finishes that pass. Only v0.94.2 can finish it, and v0.94.2
   refuses a store whose schema is newer than its own, so the refusal comes
   before any schema change or write, on every provider
   (`metadata.ErrInterruptedBackfill`). The operator starts v0.94.2 on the
   database until the backfill finishes, then starts this version.

   The store's own open refuses: `sqlstore.Store.Start` reads `sync_status`,
   the count of applied migrations and the `storage_mode` setting in a
   read-only transaction, under the migration lock and before the first
   migration statement or the reward stake preflight, and refuses a store
   that records the backfill, has migrations pending and is not in core mode.
   That covers PostgreSQL, MySQL, a SQLite store in a directory of its own
   (`dataDir`), a restored store adopted from a staging directory, and a
   `Node` started without the `dingo` command. `settingsresolve.Apply`
   returns the refusal from its settings read, which is the first open of the
   store. For the SQLite store in the data directory it refuses earlier
   still, from a read-only read of the file, so not even the provider opens
   it. That read is skipped once `dingo.dbinfo` holds the settings, since
   their move is the first open that upgrades the schema, and startup then
   opens no SQL store in the data directory. A store already at this version's schema is outside this check, since
   v0.94.2 no longer opens it; the migration refuses it before it copies
   anything, and the database is then restored as v0.94.2 left it.

   A PostgreSQL or MySQL API-mode store is adopted in place as the IndexerDB
   instead, and the consensus store is built beside it in a consensus
   namespace (see [IndexerDB stores](#indexerdb-stores)). Each step commits before the
   next, and a stop at any point leaves a node that resumes on the next start:
   1. Create the consensus namespace if it is absent.
   2. Convert the API store's payload columns to block offsets as above,
      record the IndexerDB tip, checkpoints and copied offset entries in the
      API store, as the SQLite copy records them in its copy, and latch
      `indexer_layout=split` there. From here a release without the layout
      refuses the store; the next start continues below.
   3. Copy the consensus state into the namespace, table by table, parents
      before the tables whose foreign keys reference them. Each batch of
      500 rows commits with its cursor, so a stop resumes after the last
      committed batch; a table without a single-column primary key has no
      cursor and is copied in one transaction, read and written 500 rows at
      a time. The copy carries every table of the schema except the API-only
      tables (`address_transaction`, `address_transaction_rebuild_source`,
      `asset_holding`, `asset_identity`, `minted_asset`, `redeemer_data`,
      `redeemer_script`,
      `transaction_metadata_label`) and
      any table whose foreign keys reference one of those. Core mode writes no asset holdings, so the
      namespace holds none, as the store of a node that ran in core mode from
      its first block holds none. That includes the `utxo` rows and
      the tables and `sync_state` keys of the ledger-state families: the
      namespace is left as a released SQLite consensus store is, so steps 2
      to 4 below revert it and move its state into the LedgerDB. On
      PostgreSQL each copied table's sequences are moved past the copied
      keys.
   4. Latch the namespace as core mode with an IndexerDB, together with
      its completion marker `dingo:storage:core-copy:complete`.
   5. Record `dingo:storage:core-copy:adopted` in the API store. A start that
      finds this marker beside a namespace without the completion marker
      refuses, naming the namespace: the namespace was dropped or emptied
      after adoption, and adopting again would rebuild the ledger from the
      IndexerDB's tip.

   The `dingo` command adopts the store before any command opens a store.
   `Node.Run` does not adopt: on a PostgreSQL or MySQL store with a tip that
   is neither adopted nor an IndexerDB the node built itself, it refuses
   with `storageadopt.ErrServerAPINotAdopted`.
Steps 2 to 4 are the ledger-state migration (`nodestorage.ReleasedMigration`),
a phase of its own that runs before the ledger's database is opened. It runs
only for a block store v0.94.2 opened: one that holds the blob store identity
(`nodesettings/storeid`) and not the `chainstate/ledger_migrated` marker.
v0.94.2 mints the identity the first time it opens a database, before it
writes anything else; this build writes the marker the first time the ledger's
database opens a fresh block store, before it mints the identity, so a block
store with neither is fresh. The ledger's database refuses a block store with
the identity and no marker (`database.ErrLedgerNotMigrated`), so an opener
that does not run the phase fails closed. Every opener of the ledger's
database runs it first: `Node.Run` and the live reinitialization after a
restore or truncate, `dingo load`, the `serve` preflight checks and the offline
lifecycle service (`StorageDependencies.MigrateReleased`). The phase opens the
v0.94.2 metadata store on a plugin host of its own, with the configured
provider (on PostgreSQL or MySQL, the consensus namespace step 1 built), opens
the v0.94.2 database over it, the block store and the opener's ImmutableDB
provider (see "Storage provider ownership") as `database.RoleReleased`, and
closes the database and the metadata store when it finishes. Opening that
database is what moves the node settings into `dingo.dbinfo` and the chain
state into the block store (see below). Each step
resumes from the metadata store's `sync_state` rows or the set's own markers;
the set is synced before the marker is written, and the marker is written
last, so a stop at any step reruns the phase and every finished step finds its
work done.

2. The consensus metadata store reverted to the block `k` blocks below its
   tip, once, with every block kept (see "Reverting a released database below
   its tip"), and the reward stake inputs a deferred write left partial
   rebuilt from its UTxO and delegation history. The ledger applies the kept
   blocks again once the node starts, which gives the set the rollback
   journal of the last `k` blocks. For a PostgreSQL or MySQL store adopted in
   step 1 this is the consensus namespace; the adopted IndexerDB is not
   reverted.
3. UTxO rows from the metadata store into the live UTxO set
   (`utxoset.Set.MigrateFromSQL`): build, verify, mark. The set is synced
   before the build is recorded. It checks free space for the set and refuses
   with the figure otherwise. The phase leaves the rows in place: nothing
   reopens the metadata store after the migration.
4. Each ledger-state family from SQL into the set (`utxoset.Set.ReconcileReleased`
   over the v0.94.2 database), then a check that the set holds every family
   and stands at the metadata store's tip.
5. Block bodies from Badger into the ImmutableDB chunk files, in batches with
   a space check before each step. The check estimates the copy from the disk
   the blob directory occupies (allocated blocks), not the length of its files:
   Badger preallocates value logs far past what they hold.

Chain state the block store keeps moves when the ledger's database opens,
outside this order: every `sync_state` row whose value is now a `chainstate/`
or `dh` blob key (the `chainstate/` row of the blob key table names them) is
copied there, and each copy is synced. The rows stay. The move runs in the open, after the node settings
have their home in `dingo.dbinfo` and before they are checked, when those
settings' `blob_store_id` already names the blob store it is opened with, so
the check reads the tip from the block store. A database with no
`blob_store_id` recorded yet runs it at the end of
`Database.CheckNodeSettings`, after the gates that pair the two stores, and a
metadata store opened with another blob store keeps its rows. An open after
a stop before the migration finished finds each value already held and keeps
the block store's, except the deferred-header floor, which keeps the higher of
the two, and the history-expiry cursor, which is copied again.

The migration is one-way, and it changes its source. Opening the v0.94.2
metadata store with this release's provider upgrades its schema past the
last version v0.94.2 knows (68), and v0.94.2 then refuses the store with its
"metadata schema is newer than this binary" error
(`migrations.ErrNewerSchema`), so a downgrade cannot open the ledger the
rewind reverted. The rewind reverts the store `k` blocks below its tip, and
the move records its progress in `sync_state`. No row is deleted by the
copies: nothing opens the store once the marker is written.

Three import progress rows are copied and left in place
(`moveImportProgress`). `mithril_ledger_slot` and `mithril_ledger_hash` stay
because the metadata store's own block counts read the slot row to raise
their start past the op-cert counters an import recorded at the boundary
(`sqlstore.firstMintedBlockSlot`, `database.mithrilAnchorSlot`): the reward
block counts are loaded into the LedgerDB from those tables, and a store that
becomes an IndexerDB keeps serving them. They are copied only while the block
store records no boundary slot, so the row never replaces a boundary a later
import wrote. An import that completes, and a ledger-state re-import, rewrite
the rows to the new boundary before recording it in the block store
(`Database.FollowImportedLedgerStateBoundaryRow`), and write none where the
slot row is absent, so the counts of a store that later becomes an IndexerDB
still start past the boundary its counter rows were imported at. A slot row holding
nothing is copied as an empty value, which the strict boundary read still
refuses. A `sync_status` of `backfill` stays because adopting the API database
reads the row to refuse it.

The order is chosen so no step needs what a later one produces: the IndexerDB
copy needs the API rows the ledger still owns, the set needs core mode (the
consensus store is core once the IndexerDB exists), the revert needs the rows
the set and the family move take, the family move needs the set,
and promotion is bounded by the ledger's immutable point, which the set
anchors. Progress is logged by each step, and the promotion step publishes
`database.immutable_tip_advanced`.

A truncate or restore to a point below the live UTxO set's journal is served
from the set's checkpoints. `lifecycle.Truncate` accepts a target below the
journal when a checkpoint of the target's chain is at or below it, and leaves
the set as it is; the next start finds the ledger behind the set, restores the
newest checkpoint at or below the ledger's tip and has the ledger replay its
stored blocks from there. The truncate's own reads of the set (nonces and epochs
by slot) are answered by the set as it was, which is why the set is not
replaced first. A target below the journal and below every checkpoint of the
chain is refused before anything is removed, with the earliest slot that can be
reached: the older of the journal floor and the oldest checkpoint.

An older release refuses a moved database: the metadata schema version is
newer than it supports (`ErrNewerSchema`), which is checked when the
metadata store opens, before any store is modified. The IndexerDB is a new
store with the same schema version, and the `indexer_layout` gate records the
layout; the ImmutableDB state record (`im_state`) lives in the blob store the
same metadata check protects. Downgrade is not supported.

A remote (S3, GCS) blob store keeps its block bodies where they are, because the
chunk files sit beside a local Badger store. A node that enables history
expiry does not run the ImmutableDB.

## IndexerDB layout

In API storage mode on an on-disk database, API and history rows live in a
second metadata store opened in API mode, which records its own tip, and the
consensus store runs in core mode. Core storage mode has no IndexerDB. A node
with no `databasePath` is an in-memory fixture and keeps one store.

The layout is frozen in the `indexer_layout` node-settings gate (fill-once, not
override-eligible), recorded as `split` or `shared`; a caller that does not know
the layout, such as a bare database open, leaves the gate unchecked. With
`historyExpiry.enabled` the pruner never expires a block at or above the
IndexerDB tip, so the writer reads every body before it is tombstoned. A block
below the tip can expire; the payloads its rows name then read back as
`types.ErrHistoryExpired`, as the block itself does.

### Payload columns

The IndexerDB stores only what it indexes to serve the APIs. A payload that a
block already carries is never copied into a row: the column holds the 52-byte
`DOFF` offset (see [CBOR offsets](#blob-store-reference)) of the payload's bytes
in that block, and a reader gets the bytes by reading the block.

| Column | Payload |
|---|---|
| `datum.raw_datum` | the datum's CBOR, from an output's inline datum or a witness set |
| `script.content` | the script's raw bytes, from a witness set, a reference script or auxiliary data |
| `applied_transaction.metadata` | the transaction's metadata CBOR |
| `transaction_metadata_label.cbor_value` | one label's value CBOR |
| `pparam_update.cbor` | one genesis key's update proposal |
| `midnight_governance_datums.datum`, `midnight_ariadne_params.datum`, `midnight_ariadne_rollbacks.previous_datum`, `midnight_candidate_removals.datum`, `midnight_registrations.full_datum`, `midnight_deregistrations.full_datum` | a datum |
| `midnight_epoch_candidates.candidates_cbor` | the candidates, each with the offset of its datum |

A write names the payload by its bytes. The writer binds the block the
transaction was decoded from to the metadata transaction or batch accumulator
(`types.PayloadLocatorSetter`; the locator is `BlockIngestionResult.Payloads`),
and the store records the position of the first occurrence of those exact bytes
in that block, so the offset reads back the bytes it was given. A write with no
block bound, or a block that does not contain the bytes, fails: no row is
written with a copy. A row that copies an earlier row's payload, such as a
Midnight deregistration naming the registration's datum, carries that row's
offset and so points into the earlier block.

The transactions of a certified Leios closure are in no chain block, so the
payloads of their rows carry a `DLEB` offset instead: the same layout with the
endorser block's slot and hash, positioned in the CBOR encoding of its raw
transaction list in the LeiosDB (`Database.LeiosEndorserBacking`), which keeps
a certified endorser block permanently. The writer and the Midnight indexer
(`BlockPayloads`) use it for those transactions, and the IndexerDB reads the
ledger's LeiosDB (`database.Stores.LeiosPeer`, installed before `init` runs).

A read resolves the offset through the `types.PayloadResolver` that
`database.New` installs on the store (`Database.ResolvePayload`): the block
cache, then the block stores, which serve the VolatileDB within k of the tip
and the ImmutableDB below it, and finally the retained body of a block a
rollback removed from the chain. Every store reader returns the bytes the
column named before, so the API responses are unchanged; only SQL read
directly from the IndexerDB sees offsets. The MCP `sqlite_query` tool is such SQL: it returns the offset
bytes, and the db-sync cheatsheet resource says so; `resolve_datum_or_script`
reads the datum or script bytes through the resolver.

`ResolveUtxoCborBatch` reads the offsets of every cache miss from the IndexerDB's
`utxo.cbor_offset` column in one query per chunk of transaction hashes
(`GetUtxoCborOffsets`), not one per output, before grouping them by block. The
query reads every output row of the named transactions and keeps the requested
ones, and an output with no row or no entry is left out of the batch result.

When an offset names a block whose history has expired, an active output is
still readable: the node installs the ledger's live UTxO set on the IndexerDB's
`Database` as a read-only `types.LiveOutputReader` (`Database.SetLiveOutputs`).
`ResolveUtxoCbor` and `ResolveUtxoCborBatch` read the live output's CBOR from
it, and `ResolvePayload` reads a datum or reference script from the live output
of that block whose recorded range contains the offset, so the bytes equal
those in the expired block. A spent output, and a payload no live output of the
block contains (witness datums and scripts, metadata, protocol parameter
updates), still returns `ErrHistoryExpired`, or goes through the archive when
one is configured. A datum or script that a live output names only by hash and
that was located in another transaction's witness set is reachable because
history expiry does not expire its block: `Database.BlockHoldsActivePayloads`
(`ActivePayloadChecker`, implemented by the SQL store) reports a block as held
while a `datum` row added at its slot is named by a live `utxo.datum_hash`, a
`script` row created at its slot is the reference script of a live output, a
`pparam_update` row added at its slot targets an epoch not before the current
one (a classic proposal is enacted or discarded at the boundary into the epoch
after its target, `selectClassicPParamUpdate`), an unspent
`midnight_registrations` row carries its `block_hash` or a `full_datum` offset
naming it (the migration gives a registration the `datum` table's offset of
its datum, which can name another block), or the latest
`midnight_ariadne_params` row or the newest `midnight_governance_datums` row of
a type holds an offset naming it (bytes 13 to 44 of the stored offset are the
block hash). A block is also held while a rollback could need its bytes: a
`midnight_deregistrations` row within `metadata.MidnightRollbackDepth` blocks of
the IndexerDB tip names it (rolling back the spending block restores the
registration's datum from the registration's block), and so does any
`midnight_candidate_removals` or `midnight_ariadne_rollbacks` row, which the
indexer prunes once older than that depth. A rollback therefore never reads an
expired block.

A `datum` or `script` row names one block that carries its bytes, while any
number of canonical transactions may carry them. Its slot column follows the
block it names. The row keeps the first block that carried it until that block
expires: history expiry first calls `Database.PrepareBlockExpiry`
(`PayloadExpiryPreparer`, the pruner's `BeforeExpire`), which re-points each
row naming the block to the first other canonical carrier, found through
`plutus_data`, `utxo.datum_hash`, `witness_scripts` and
`utxo_reference_script`, whose block still holds the bytes, and leaves the rest
as a `DEXP` marker naming the block. An insert of the same hash replaces a row
holding a `DEXP` marker and keeps any other (`ON CONFLICT (hash) DO UPDATE ...
WHERE` the stored value starts with `DEXP`; MySQL assigns each column through
`IF`, slot first). A rollback settles the rows above its point, in the
transaction that deletes the transactions: a row whose bytes a surviving
transaction at or below the point carries was moved past that carrier because
its block had expired, so the row becomes a `DEXP` marker naming the newest
such carrier; any other row is deleted, so the same transaction applied in a
replacement block writes it afresh rather than leaving it naming an abandoned
body that is released later. A script carried only in auxiliary data or a
sub-transaction output has no indexed carrier, so neither step finds it.
Migration `active-payload-indexes` adds the indexes these lookups use, each a point
read at 1,000,000 `utxo` rows: `idx_utxo_datum_hash` (partial on rows
with a datum hash; MySQL keeps a `(datum_hash(32))` index),
`idx_script_created_slot` and `idx_midnight_registrations_block_hash`. Not
held: payment scripts of live outputs, which the scripts endpoint serves by
hash for any known script rather than for a live output, and the
transaction-metadata and per-label columns, which only serve historical
transactions. Inline datum, reference script and Midnight registration offsets
name the bytes inside their own output (`types.ContainedPayloadLocator`).
The lookup serves payload reads only; the writer reads no facts through it.

A ledger rollback keeps the bodies of the blocks it removes as rolled-back
bodies. `Database.ReleaseRolledBackBlocks` deletes them once no rollback intent
names them, except while the IndexerDB's tip is itself one of them: its rows
still name those blocks, so the node installs the IndexerDB's tip as the
database's `RolledBackBlockHold` and releases the bodies again after each pass
in which the writer moved its tip. Once the writer has rolled back past the abandoned blocks, its
tip is a chain block and every body is released.

`database/indexerdb` holds the IndexerDB's tip under the sync-state key
`indexer_tip` (`slot:blockNumber:hash`). It is written with the writer's own
SQL transaction so a crash cannot leave rows the tip does not cover. The tip
decoder rejects slots and block numbers outside the signed 64-bit range used by
SQL position columns and Mesh block indexes. History endpoints read only through the IndexerDB tip. Current-state endpoints
also require that tip to be within `indexer.maxReadyLagBlocks` of the ledger
tip.

The writer drops the deferred-index manifest when a pass starts more than
`indexer.DefaultDeferIndexLagBlocks` (200,000) blocks behind the ledger tip, as
on a replay from genesis, and rebuilds it once the lag is at most
`indexer.DefaultRebuildIndexLagBlocks` (10,000). Every spent output updates
each index resident on its row at a random position, so a long replay with the
manifest in place slows as the UTxO table grows; a rebuild costs one pass over
each table. The drop sets the `metadata_indexes_pending` marker before the
first `DROP`, and the rebuild clears it only after every entry exists. The
writer reads the marker once at its first pass, so a restart inside the cycle
continues the replay with the indexes dropped and rebuilds at the same lag
threshold, a restart after the replay but before the rebuild finished rebuilds
on its first pass, and a restart outside the cycle does neither. A resumed
cycle first recreates any retained index a prior binary had dropped, so the
replay never runs without them. A pass that
starts within the drop lag, as at the tip, never drops. A rollback during the
cycle runs its range deletes without the indexes. While the marker is set,
`Store.Ready` is false for current-state and history endpoints alike.

### IndexerDB stores

With an IndexerDB (`indexer_layout=split`) the ledger's own store opens in core mode and holds no API rows. A
second metadata plugin instance of the same provider is the IndexerDB, opened in
API mode. A SQLite IndexerDB lives in `<dataDir>/indexer/` and does not inherit
a `dataDir` override of the consensus store.

For PostgreSQL and MySQL, the configured connection settings continue to name
the API database, which is the IndexerDB. Consensus metadata lives in a
consensus namespace beside it, selected by every open of the node's own store
(`internalplugins.ConfiguredStorageSelections`):

- PostgreSQL: a schema in the same database, selected as the only schema of
  the connection's `search_path`, so a table missing from it is an error
  rather than a read of the IndexerDB's table. Creating it needs only CREATE
  on the database: no CREATEDB and no new `pg_hba.conf` entry.
- MySQL: a database on the same server, which needs CREATE and the table
  privileges on that database (`GRANT ALL PRIVILEGES ON <name>.* TO <user>`).

The namespace is named `dingo_core_` followed by the first 26 bytes of the
SHA-256 of the API database name, a zero byte and the API schema name (empty
on MySQL), hex-encoded: 63 characters, within both servers' identifier limits.
Adoption logs it as `namespace`. A refused connection or creation names the
role or user, the database and the namespace, and the GRANT it needs; the API
database is not modified first.

The stores share a PostgreSQL database, so a derived consensus or restricted
IndexerDB store's backups, restores, resets and restore-target checks cover only
its schema. The default IndexerDB's operations cover every non-system schema
except those named `dingo_core_*` or `dingo_indexer_*`. A derived-schema archive
creates its schema, so its restore drops the emptied target schema first, and
renames the restored schema to this database's derived namespace when the
archive was taken from a database or schema of another name.

The IndexerDB's `database.Database` (`Role: indexer`) reads blocks from the
ledger's blob store through `database.NewIndexerBlobStore`, which opens only
read transactions on it. Its UTxO and transaction CBOR entries are the
`cbor_offset` column of its own `utxo` and `applied_transaction` rows. A replay
writes an entry in the statement that writes its row: the block's offsets reach
the metadata transaction or batch accumulator (`types.CborOffsetSetter`) before
each transaction is applied, so an entry commits and rolls back with its row
and costs no statement of its own. The blob store reads the column of the row
(`GetUtxo`, `GetTx`) and writes it only for an entry that changes after its
row exists, such as one a read recovered from the block (`SetUtxo`, `SetTx`;
`DeleteUtxo` and `DeleteTx` clear it). The IndexerDB writes no key to the ledger's blob store: every
blob write is refused with `database.ErrIndexerBlocksReadOnly`, because blocks
and their indexes belong to the ledger. Its metrics register with
`role="indexer"` and an `indexer_` name prefix: one collector name cannot be
registered with two label sets. Closing the IndexerDB does not close the
ledger's blob store, and the IndexerDB closes before the ledger database does,
because it reads blocks from that store.

The writer follows the ledger's durable tip from its own IndexerDB tip. A pass
reads canonical blocks, derives the ledger facts at epoch boundaries with an
epoch engine over the IndexerDB's state, indexes each block, and commits the
rows with the new tip in one SQL transaction. It wakes at startup and when the
ledger tip advances. Failed passes retry after one second, doubling the delay
up to thirty seconds; a wake can retry sooner, and cancellation interrupts the
wait. `dingo_indexer_tip_slot`, `dingo_indexer_lag_blocks` and
`dingo_indexer_lag_seconds` report progress; lag in seconds uses the ledger's
slot clock, or one second per slot until that clock exists.

The deriver uses the configured genesis, era history and reward/governance
settings to advance the epoch engine over the IndexerDB's existing rows. It
processes each boundary before indexing the block that opens the new epoch, so
rollover facts and the boundary block commit together. Epoch, protocol
parameter, pool stake, reward, network pot and governance state are derived
from the replayed blocks. The writer does not copy those fact tables from the
consensus database. An empty IndexerDB is built by replay from chain origin; a
chain whose retained history cannot be replayed from origin cannot initialize
the derived facts.

Each commit also writes the metadata store's own `tip` row, the same position
as `indexer_tip`: the active-pool, live-stake and block-list queries read that
row, and no other writer sets it in the IndexerDB. The ledger's database keeps
its tip in the block store (`chainstate/tip`), which an IndexerDB store over
it neither reads nor writes: `Database.GetTip` and `SetTip` on an IndexerDB
address only its own `tip` row.

At each boundary the deriver applies the epoch transition against the rows
already committed to the IndexerDB, then the block indexer writes the boundary
block. The writer's transaction makes the derived boundary state, indexed
block rows and tip advance atomic. A failed batch rolls back its SQL writes and
resets the deriver's in-memory epoch state before retrying. A rollback removes
derived facts after its target in the same transaction that moves the tip.

The epoch transition reads the newest block the writer indexed in the batch,
not the batch-end tip row, as the tip when it decides whether the closing epoch
had a reward update; before the batch has indexed a block it reads the stored
tip, the previous batch's last block. It does not depend on `block_nonce` rows,
which the indexer writes only while it computes nonces. The reward round of the
closing epoch is computed while the epoch's blocks are indexed, as the ledger's
background precompute does. Once the indexed tip is past the epoch's
reward-update start window (`ShouldApplyStakeRewardUpdate`), every batch
computes one bounded chunk of pools through the epoch engine's per-pool
precompute and saves its pool and account outputs and its cursor in the batch's
transaction; a chunk is taken between two runs of blocks inside a batch too.
A catch-up batch spans many blocks, so those chunks cover only part of a round.
Before indexing a batch that crosses the boundary, the writer computes the
chunks left one per committed transaction, so the rollover transaction does not
write them all and the SQLite WAL can be checkpointed between them. Those
chunks judge the start window by the batch's last block before the boundary,
so a batch that both passes the window and crosses the boundary still runs
them.
The outputs carry the boundary slot as their captured slot, so a rollback below
the boundary deletes them with the rest of the round, and the cursor then
fails its output check and restarts. The boundary completes what is left of the
round, re-reads the eligibility of the credentials whose registration changed,
and registers the round as a credited round; it writes no account row. A round
the per-pool precompute does not take (the two rounds whose basis reaches into
Byron, a replayed round, a round before Allegra) is computed at the boundary.
On a network that starts in Byron, the first Shelley round has a Byron
performance epoch and the next one a Byron snapshot epoch, for which no stake
snapshot is ever captured; both run on an empty snapshot, as cardano-ledger
opens Shelley with empty snapshots, so they move the pots and pay no pool.

The credits stay unfolded, as in the ledger: every reader of an account's
reward adds the credits of the credited rounds that are not folded. Before a
valid transaction body debits a reward account, the deriver folds that
account's credits into its balance with the journal rows a boundary credit
writes. This follows replay order in ranking blocks and certified Leios
closures, including Dijkstra children. At the start of each batch it also
folds every credit of the credited rounds older than the newest two, 5000
credits per claim (`compactRewardCredits`), which bounds the unfolded set the
readers add to about two rounds. A batch can span most of an epoch where blocks
are near-empty, so folding one chunk per batch would fall behind the credits
each epoch adds. A round computed at the boundary is credited straight to the
accounts and records no `reward_credit_round` row, so that fold never reaches
its outputs; first, the same pass calls `FoldUncreditedRewardOutputsBefore`
with the newest credited round's epoch. Rounds are applied in epoch order and
recorded when applied, so an unrecorded epoch below a recorded one was
credited directly, and the round precomputed for the next boundary is above
every recorded one. For each such epoch it sets `folded` on the outputs and
deletes the epoch's `drep_pending_credit` and `drep_expiring_pending_credit`
rows, which no read adds; no balance changes. Without it those outputs stay
unfolded for the rest of the chain, and every read that collects the epochs
holding unfolded credits visits their epochs. A rollback clears the folded flags and removes the journal rows of the
rounds it passes.

`pparam_update`, certificates, transactions and UTxOs are derived by block
replay and not copied. An empty IndexerDB on a chain that starts at genesis is
seeded in its first transaction with the genesis transactions, UTxOs, pools,
delegations, governance, constitution and committee. A chain imported from a
Mithril snapshot can be seeded this way only when its complete block history
from the chain origin is available (see "Mithril bootstrap").

Rollback removes the rows of blocks above the target and the facts dated after
it, in the same transaction as the tip move. The target is the exact canonical
ancestor of the IndexerDB tip while the abandoned blocks are stored. The ledger
deletes their bodies, so each batch also records a tip checkpoint
(`indexer_cp:<block number>`, kept for `CheckpointRetainBlocks` blocks) and a
rollback with no stored ancestor uses the newest checkpoint on the chain, which
can be earlier but is never wrong.

A certifying ranking block carries no transactions of its own: the writer reads
the endorser block its parent announced (`ledger.LoadCertifiedClosure` over the
ledger's blob store, with the same manifest, count, hash and size checks as the
ledger) and applies its transactions in manifest order, skipping those already
stored. Offsets are written to the `cbor_offset` column of the IndexerDB's
`applied_transaction` and `utxo` rows and point into the endorser-block blob
the ledger stored. A closure whose ranking block starts an
epoch is applied with the previous epoch's parameters and dated by
`leios_transaction_context` at the parent's slot, as the ledger applies it ahead
of the boundary. A closure that cannot be read stops the writer.

A live database truncate works with an IndexerDB. The node stops the writer and the
API servers, rolls the IndexerDB back to the block the ledger keeps while the
ledger still stores the blocks being removed (so the writer finds exact
ancestors by parent links), removes the Midnight indexer's journals above that
block from the IndexerDB and winds its backfill checkpoint back
(`lifecycle.TruncateMidnightJournals`), truncates the ledger, then reopens both stores and
restarts the writer. A crash between the two steps leaves the IndexerDB tip at
or below the ledger tip, and the writer's canonical check and catch-up heal
the difference.

An API node's snapshot includes a provider-native `indexer.metadata` backup. The
snapshot captures it before the consensus snapshot and records its size,
SHA-256 digest and tip in the same manifest as the other store backups.
The snapshot trust key authenticates the IndexerDB fields along with the
consensus fields. Local and cloud snapshots use the same payload.

Restore checks the authenticated payload, compares the stored IndexerDB tip
with the manifest, and checks that its hash and slot are on the restored
ledger's canonical chain. An empty IndexerDB has no tip block to check.
SQLite restores the IndexerDB into the staging directory. A live restore
also retains compensation backups for server databases it replaces before
the local directory swap.

Released API snapshots contain a single metadata backup. SQLite restores it
inside the staging directory and adopts it into the IndexerDB layout before the
directory swap. An offline PostgreSQL or MySQL restore requires an empty
consensus namespace and restores the API database for adoption at startup. A
populated namespace is refused by name, with the statement that empties it
(`DROP SCHEMA "dingo_core_…" CASCADE` on PostgreSQL, ``DROP DATABASE
`dingo_core_…` `` on MySQL); the IndexerDB's own target check does not count
the consensus namespace's tables or any `dingo_indexer_*` profile schema. A
live server restore backs up both original databases before loading the API
backup and rebuilding consensus metadata; the reconcile that follows the
restore reverts the namespace below the restored tip and moves its ledger state
into the LedgerDB.

- `snapshot` backs up the IndexerDB before the ledger and refuses a
  directory without an IndexerDB or a backup whose tip is past the ledger.
- `restore` validates both stores before publishing them and requires the
  IndexerDB payload when restoring an IndexerDB snapshot.
- `truncate` rolls the IndexerDB back first through the writer, over the ledger
  database that still stores the blocks, and truncates the Midnight journals
  it holds, then truncates the ledger. A data
  directory that never created an IndexerDB has nothing to roll back.

In API storage mode the consensus store persists `storage_mode` core while the
configuration says api (the IndexerDB's mode); the persisted-settings check at
startup compares the store against the consensus mode, so a restart is
accepted.

### Migrating an API-mode database

A node that starts over an existing SQLite API-mode database, with no
`indexer_layout` latch, migrates it in place before any command opens the
consensus store; no resync or command is needed.
The metadata store is copied (`VACUUM INTO`) through
`<databasePath>/.indexer-migrate-*`; the copy gets the ledger tip as its tip
and checkpoint, the released store's UTxO and transaction offset entries in the
`cbor_offset` column of its `utxo` and `applied_transaction` rows, and the
`indexer_layout` latch,
and a rename publishes it as `<databasePath>/indexer`. The consensus store then latches `indexer_layout` and
moves from API to core, the one direction `storage_mode` allows. Its API rows
stay on disk and are never read or written again. Progress is logged.

Each step is resumable. A stop before the rename leaves the original store as
it was and the next start copies again, removing the work directory left
behind. A stop after the rename leaves a latched IndexerDB beside an unlatched
API-mode store, which the next start recognises and completes. Startup checks
that the volume has room for a second copy of the store (its size plus 64 MiB)
and refuses with the sizes if it does not.

SQLite needs no copy for a fresh data directory or one without chain state.
For PostgreSQL and MySQL, startup copies the consensus state, with the UTxO
rows and the ledger-state families, to the derived SQL database, committing
each batch with its cursor. Once the IndexerDB tip and offsets and the copy are
durable, a final transaction records the core layout and completion marker.
The node then reverts the derived database below the adopted tip and moves its
UTxO rows and families into the LedgerDB, as it does for a released SQLite
store. A restart after completion opens the derived database and does not copy
from the potentially lagging IndexerDB again. A database of another network or magic is refused.

### Mithril bootstrap

`mithril sync` imports ledger state and may retain block history that starts
after the chain origin. An empty IndexerDB derives its rows by replaying the
complete canonical block history from genesis; imported ledger state is not a
source of IndexerDB facts. The writer returns `indexer.ErrChainNotFromGenesis`
when the first retained block has both a nonzero block number and a non-null
previous-block hash. A first block numbered zero, or a first block without a
previous-block hash, is accepted as the chain origin. Complete block history
must be available before an empty IndexerDB can be built. An IndexerDB that
already contains indexed history continues from its own tip.

### Serving from the IndexerDB

Blockfrost and Kupo read the IndexerDB, as do Mesh, MCP, Midnight, off-chain
metadata, the token registry and the Koios parity observer's reward tables and
transaction sample; Kupo's checkpoints and health report the
IndexerDB tip, and health is `200` only once it has reached the ledger tip.
Current-state routes (accounts, addresses, assets, pools, governance, latest
epoch, Kupo matches) answer 503 with `Retry-After` while the IndexerDB is more
than `indexer.maxReadyLagBlocks` behind the ledger tip; history routes answer
from the indexed history and never beyond the IndexerDB tip. Every IndexerDB
route answers 503 while the writer's deferred-index cycle is open, until the
rebuild has finished.
Latest-block and epoch answers use the IndexerDB tip, and no history route
answers beyond it. Midnight hides blocks above that tip.
The Blockfrost network and network eras routes read the IndexerDB and are gated
as current state. Transaction submit and evaluation, the mempool and health
routes are served from the ledger and are never gated. Mesh reports the
IndexerDB tip, hides blocks above it, and gates its account, block and network
status routes the same way. The UTxO RPC query service reads UTxOs, datums and transactions from the
IndexerDB and answers `Unavailable` while it is not ready; sync, watch, submit
and evaluation read the ledger.

### Core plugin SDK indexes

The built-in UTxO RPC plugin always requests transaction-history fill in core
mode and requests `datum_index` only when `datumIndex` is enabled. The optional
datum feature opens a restricted IndexerDB metadata store over the consensus
block store. SQLite keeps it under `<dataDir>/indexer/datum_index`. PostgreSQL
uses a schema, and MySQL a database, named `dingo_indexer_` followed by the first
24 bytes of the SHA-256 of the configured database name, a zero byte, the
configured schema name (empty on MySQL), another zero byte and `datum_index`,
hex-encoded. Backups, restores, resets and restore-target checks for this store
cover only that derived namespace. Its schema contains only `datum`,
`datum_occurrence`, `backfill_checkpoint`, `sync_state`, the node-setting identity tables, and
migration bookkeeping. The `datum` table keeps only the unique `hash` index,
never the duplicate
`idx_datum_hash` that migration `v63` drops from the full schema. Its feature
worker writes datum progress and the
`storage_feature/datum_index/v1/floor` `sync_state` row. Datum payloads remain
offset references into retained block bytes. A block's datum rows, last block
ID/slot/hash, and earliest covered slot commit in one metadata transaction.
Witness-only and inline datums use the same extraction path as full API
ingestion. The profile keeps one occurrence per datum hash and block slot.
History expiry moves a datum lookup to its first remaining carrier, drops rows
with no retained carrier, and raises the earliest covered slot in one commit.
A rollback removes occurrences from the discarded suffix. The occurrence
schema upgrade replays the optional index from retained blocks to recover
carriers the original profile did not record. A lost lineage rewinds the index to the last
retained common block, and the index is rebuilt from the retained canonical
range only when no such block remains.

`tx_history_backfill` adds transaction locations for retained pre-anchor
blocks to the LedgerDB `3` family. Each batch skips hashes already indexed by
live ledger application, including a transaction repeated by a later Leios
closure, and keeps the first occurrence of a hash within the batch. The rows do
not enter the rollback journal. The version-one progress
record stores the next block ID, earliest covered slot, completion flag, and
last block ID/slot/hash. Rows and progress commit in one Badger transaction.
If that lineage no longer exists, the cursor moves back by the security
parameter. History expiry uses the recorded block occurrence to remove the
expiring block's owned rows. The earliest covered slot advances with the
pruning cursor, and expiry of an earlier held block keeps that floor. Only
when no covered block remains is completion cleared first so reads fail
closed, then rows owned by the
historical fill removed in bounded batches and rebuilt from the retained
canonical range. Rows already owned by live ledger application are
preserved. Transaction indexes use the same Dijkstra child-before-parent
expansion and validity rules as ordinary ledger application.

Each feature has its own readiness state. Enabling a feature on an existing
database starts or resumes its background fill; disabling it stops writes and
prevents stale feature rows from being read. Completion means complete from
the recorded retained-history floor, which is logged as `earliest_slot`.

## Retained API closure UTxO batches

SQLite can stage bounded windows of plain, valid payments in one metadata
transaction. Each window is bounded by 8,192 transactions, 8,192 consumed
inputs, 8,192 produced outputs and 8 MiB of output CBOR. Payments can split or
combine outputs; input references and output positions are checked before
staging. The preflight requires fresh transaction/output keys and live external
inputs. Staking credentials are supported; assets, pointers, datums, reference
scripts, collateral, certificates, withdrawals, mint, governance, script
witnesses and nested transactions remain excluded. Ineligible windows and other
providers use the ordinary ordered writer.

Transactions with Dijkstra direct deposits keep immediate UTxO writes because
reward-account credits update live stake outside the retained overlay.

Retained staking UTxOs queue one ordered stake segment per transaction that
produces stake deltas. Reads of live stake first materialize pending UTxOs and
replay those segments, preserving
credential zero crossings, stake row IDs and sequence advancement. Account state
stays constant inside eligible windows; external account writes abort the batch.

Transaction parents and execution contexts remain immediate. Every created UTxO,
including outputs spent inside the closure, retains its ordinary ID, spend
markers and address row. Exact known reads resolve from the staged models; other
UTxO readers first materialize pending UTxO and output-address rows. API indexes
such as `address_transaction` stay queued until an active-window or final
closure flush. Read-only CTEs use the shared `internal/sqlreadonly` validator,
also used by MCP. Unexpected writes to staged tables fail the batch rather than
leave cached state stale. Validation still runs in transaction order, and a
failure rolls back the outer metadata transaction.

## Sync-state reads

SQLite, PostgreSQL and MySQL reuse the prepared statement cache for sync-state
reads on a write transaction, including absent trust-boundary lookups during
genesis sync. Reads using a separate read pool keep their ordinary query path,
so a reader never waits for the single write connection it may already hold.
Values are read from the database each time, including changes made in the
same transaction.

## SQL Conventions

- Table and column names are the snake_case names declared by versioned SQL DDL.
- Byte columns store raw bytes, not hex strings. In Postgres use `encode(col,
  'hex')` and `decode($1, 'hex')`. In MySQL use `HEX(col)` and `UNHEX(?)`.
- `types.Uint64` values such as `amount`, `reward`, `pledge`, `cost`,
  treasury/reserves, and stake totals are persisted as unsigned decimal values
  through the Go SQL driver. Use numeric casts if your SQL client reports them
  as text in a specific backend.
- Every statement, sqlc-generated or hand-written, must carry a leading `--
  name: <PascalCaseName> :<verb>` comment in the constant text that is prepared
  and executed. `classifySQLStatement` reads it as the `query` label of
  `dingo_database_sql_query_duration_seconds`, so a statement without one is
  recorded as `unknown`. Statements on the block-apply path carry one;
  hand-written rollback, maintenance and API read statements that predate this
  rule do not yet, and are recorded as `unknown`. Hand-written names follow
  sqlc's PascalCase style (`InsertUtxoBatch`, `UpsertAccount`) and must not
  reuse a sqlc query name. A statement assembled at runtime (multi-row inserts,
  `IN` lists sized to the batch, per-table cleanups) uses one fixed name per
  builder and shape, never a name derived from data, table names from user
  input, or SQL text.
- Quote the `transaction` table in SQL examples because it is a keyword-adjacent
  identifier: `"transaction"` in Postgres, `` `transaction` `` in MySQL.
- `id` is the normal auto-increment primary key. Tables with ledger identifiers
  also have unique indexes such as `hash`, `(credential_tag, staking_key)`,
  `(tx_id, output_idx)`, or `(epoch, snapshot_type, pool_key_hash)`.
- Relationships declared by the versioned schema are enforced as SQLite
  foreign keys; startup enables `foreign_keys(1)`. Hash-based joins and
  polymorphic relationships remain logical joins rather than explicit foreign
  keys. Certificate rows have two logical pointers: each specialized
  certificate table has `certificate_id -> certs.id`, and
  `certs.certificate_id` is the polymorphic back-pointer to that specialized
  row chosen by `certs.cert_type`.
- Conway genesis delegations (`SetGenesisGovernance`) write slot-0
  registration and delegation history rows with `certificate_id = 0`, which
  matches no `certs` row. Historical stake reconstruction accepts such a row
  with block and certificate index 0 instead of requiring the `certs` and
  `applied_transaction` join, so a genesis-delegated credential counts at every
  later slot. Any other row whose `certs` or transaction row is missing is
  still ignored.
- Live UTxOs have no `utxo_spend` row. Governance/committee/constitution
  soft deletes use nullable `deleted_slot`; `NULL` means active.
- Certificate history ordering must use `added_slot DESC`, the producing
  transaction's `block_index DESC`, and `cert_index DESC`. `cert_index` resets
  per transaction. `block_index` is the transaction's position in ledger
  application order under its block's point, so writers must store it
  increasing in that order. A certifying Leios ranking block applies its
  endorser-block closure before its own transactions: closure transactions keep
  their endorser-block indexes, and the ranking block's own transactions start
  after the range the closure reserves, so every certificate type ranks
  closure-before-body without a reader-side exception.
- Storage mode is persisted as the `storage_mode` node setting: the ledger's
  in `dingo.dbinfo`, the IndexerDB's in its `node_settings_gate` (see "Node
  settings" below). `core` mode stores consensus and ledger state. `api` mode additionally
  populates address, witness, datum, redeemer, script, metadata-label indexes,
  and the best-effort `offchain_metadata` and `token_registry_entry` caches.
  API-only tables are still migrated in `core` mode but may be empty.

The ledger's database keeps no `utxo` rows: its UTxO set is the live UTxO
set, which prunes its own rollback journal one stability window behind its
tip. Nothing deletes spent `utxo` rows by age. An IndexerDB retains spent UTxO
metadata for historical transaction queries.

**Acquired-point pins.** A node-to-client Acquire of a specific point pins its
slot (`LedgerState.PinAcquiredPoint`, `ledger/acquired_point_pins.go`)
*before* `VerifyPointQueryable` checks it. Pool-snapshot pruning caps its
floor at the oldest pin and announces it before deleting (see the pool-stake
snapshot retention notes). The live UTxO set's journal is not held back by a
pin: `VerifyPointQueryable` opens the set's view of the point, and a point the
journal no longer reaches is refused at Acquire, where the protocol has a
clean `AcquireFailure`.

A pin lives in the connection's LocalStateQuery session and is released
wherever that session's ledger snapshot is closed: Release, an Acquire of the
volatile or immutable tip, a re-Acquire (which closes the previous session
before verifying the new point, so a rejected re-Acquire leaves no pin),
connection close, and the snapshot's lifetime expiry. A failed Acquire releases
its pin before replying, and a close that lands while the Acquire is still
verifying cancels it, so its pin is released too.

## ER Diagrams

### Transactions and UTxO

Consumed-input recovery uses `metadata.UtxoSpendStateReader` when available to
read only the deletion slot and spender hash, including unflushed retained
closure outputs. The SQL store reuses its `GetUtxoSpendState` SQL and prepared
statements on the write pool. Queries on a separate read pool execute the same
SQL directly.
Providers without this performance capability keep `GetUtxoIncludingSpent`;
the required metadata provider contract is unchanged. Missing-input recovery,
same-slot spender repair, and strict conflict detection retain their existing
semantics. The Mithril trust boundary is read once per recovery call only when
an input is absent from both stored and in-flight outputs.

Normal and batched SQLite transaction inserts use the captured
`ExecContext` result instead of `RETURNING id`. `RowsAffected` distinguishes a
fresh row from an ignored hash conflict before `LastInsertId` is read; SQLite retains the preceding insert ID
when a conflict inserts nothing. Replays still update the existing row and
look up its ID by hash. Batch accumulators retain the storage dialect across
reset, and non-SQLite providers do not prepare the SQLite result statement.

```mermaid
erDiagram
    TRANSACTION ||--o| APPLIED_TRANSACTION : "tx_id"
    TRANSACTION ||--o{ UTXO : "tx_id outputs"
    TRANSACTION ||--o| UTXO : "collateral_return_for_tx_id"
    TRANSACTION ||--o{ CERTS : "transaction_id"
    TRANSACTION ||--o{ ADDRESS_TRANSACTION : "transaction_id"
    TRANSACTION ||--o{ KEY_WITNESS : "transaction_id"
    TRANSACTION ||--o{ WITNESS_SCRIPTS : "transaction_id"
    TRANSACTION ||--o{ PLUTUS_DATA : "transaction_id"
    TRANSACTION ||--o{ REDEEMER : "transaction_id"
    TRANSACTION ||--o{ TRANSACTION_METADATA_LABEL : "transaction_id"
    UTXO ||--o{ ASSET_HOLDING : "utxo_id"
    ASSET_IDENTITY ||--o{ ASSET_HOLDING : "asset_id"
    DATUM ||..o{ UTXO : "hash = datum_hash"
    SCRIPT ||..o{ WITNESS_SCRIPTS : "hash = script_hash"
    UTXO ||--o| UTXO_SPEND : "utxo_id"
    TRANSACTION ||--o{ UTXO_SPEND : "spender_tx_id"
    TRANSACTION ||..o{ UTXO_REFERENCE_EDGE : "tx_id"
    TRANSACTION ||..o{ UTXO_COLLATERAL_EDGE : "tx_id"
    UTXO ||--o{ UTXO_REFERENCE_EDGE : "utxo_id"
    UTXO ||--o{ UTXO_COLLATERAL_EDGE : "utxo_id"
```

### Certificates, Accounts, and Pools

```mermaid
erDiagram
    REGISTRATION ||..|| CERTS : "certificate_id -> certs.id"
    DEREGISTRATION ||..|| CERTS : "certificate_id -> certs.id"
    STAKE_REGISTRATION ||..|| CERTS : "certificate_id -> certs.id"
    STAKE_DEREGISTRATION ||..|| CERTS : "certificate_id -> certs.id"
    STAKE_DELEGATION ||..|| CERTS : "certificate_id -> certs.id"
    STAKE_REGISTRATION_DELEGATION ||..|| CERTS : "certificate_id -> certs.id"
    STAKE_VOTE_DELEGATION ||..|| CERTS : "certificate_id -> certs.id"
    STAKE_VOTE_REGISTRATION_DELEGATION ||..|| CERTS : "certificate_id -> certs.id"
    VOTE_DELEGATION ||..|| CERTS : "certificate_id -> certs.id"
    VOTE_REGISTRATION_DELEGATION ||..|| CERTS : "certificate_id -> certs.id"
    MOVE_INSTANTANEOUS_REWARDS ||..|| CERTS : "certificate_id -> certs.id"
    GENESIS_DELEGATION ||..|| CERTS : "certificate_id -> certs.id"
    POOL_REGISTRATION ||..|| CERTS : "certificate_id -> certs.id"
    POOL_RETIREMENT ||..|| CERTS : "certificate_id -> certs.id"

    ACCOUNT ||..o{ REGISTRATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ DEREGISTRATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ STAKE_REGISTRATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ STAKE_DEREGISTRATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ STAKE_DELEGATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ STAKE_REGISTRATION_DELEGATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ STAKE_VOTE_DELEGATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ STAKE_VOTE_REGISTRATION_DELEGATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ VOTE_DELEGATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ VOTE_REGISTRATION_DELEGATION : "credential_tag + staking_key"
    ACCOUNT ||..o{ ACCOUNT_REWARD_DELTA : "credential_tag + staking_key"
    POOL ||--o{ POOL_REGISTRATION : "pool_id"
    POOL ||--o{ POOL_RETIREMENT : "pool_id"
    POOL_REGISTRATION ||--o{ POOL_REGISTRATION_OWNER : "pool_registration_id"
    POOL_REGISTRATION ||--o{ POOL_REGISTRATION_RELAY : "pool_registration_id"
    MOVE_INSTANTANEOUS_REWARDS ||--o{ MOVE_INSTANTANEOUS_REWARDS_REWARD : "mir_id"
    POOL ||..o{ POOL_OPCERT_SEQUENCE : "pool_key_hash"
    POOL ||..o{ STAKE_DELEGATION : "pool_key_hash"
    POOL ||..o{ STAKE_REGISTRATION_DELEGATION : "pool_key_hash"
    POOL ||..o{ STAKE_VOTE_DELEGATION : "pool_key_hash"
    POOL ||..o{ STAKE_VOTE_REGISTRATION_DELEGATION : "pool_key_hash"
```

### Governance, DReps, and Committee

```mermaid
erDiagram
    DREP ||..o{ REGISTRATION_DREP : "credential_tag + credential"
    DREP ||..o{ DEREGISTRATION_DREP : "credential_tag + credential"
    DREP ||..o{ UPDATE_DREP : "credential_tag + credential"
    DREP ||..o{ VOTE_DELEGATION : "drep_type + drep"
    DREP ||..o{ VOTE_REGISTRATION_DELEGATION : "drep_type + drep"
    DREP ||..o{ STAKE_VOTE_DELEGATION : "drep_type + drep"
    DREP ||..o{ STAKE_VOTE_REGISTRATION_DELEGATION : "drep_type + drep"
    REGISTRATION_DREP ||..|| CERTS : "certificate_id -> certs.id"
    DEREGISTRATION_DREP ||..|| CERTS : "certificate_id -> certs.id"
    UPDATE_DREP ||..|| CERTS : "certificate_id -> certs.id"
    AUTH_COMMITTEE_HOT ||..|| CERTS : "certificate_id -> certs.id"
    RESIGN_COMMITTEE_COLD ||..|| CERTS : "certificate_id -> certs.id"
    GOVERNANCE_PROPOSAL ||--o{ GOVERNANCE_VOTE : "proposal_id"
    COMMITTEE_MEMBER ||..o{ COMMITTEE_QUORUM : "slot state"
    CONSTITUTION ||..o{ GOVERNANCE_PROPOSAL : "enacted by action"
```

### Epochs, Snapshots, and Rewards

```mermaid
erDiagram
    EPOCH ||..o{ EPOCH_SUMMARY : "epoch_id = epoch"
    EPOCH ||..o{ POOL_STAKE_SNAPSHOT : "epoch_id = epoch"
    EPOCH ||..o{ REWARD_ADA_POTS : "epoch_id = epoch"
    EPOCH ||..o{ REWARD_SNAPSHOT : "epoch_id = epoch"
    EPOCH ||..o{ REWARD_POOL_INPUT : "epoch_id = epoch"
    EPOCH ||..o{ IMPORTED_POOL_BLOCK_COUNT : "epoch_id = epoch"
    EPOCH ||..o| IMPORTED_EPOCH_BLOCK_TOTAL : "epoch_id = epoch"
    EPOCH ||..o{ REWARD_STAKE_INPUT : "epoch_id = epoch"
    EPOCH ||..o{ REWARD_POOL_OUTPUT : "epoch_id = epoch"
    EPOCH ||..o{ REWARD_ACCOUNT_OUTPUT : "epoch_id = epoch"
    POOL ||..o{ POOL_STAKE_SNAPSHOT : "pool_key_hash"
    POOL ||..o{ REWARD_POOL_INPUT : "pool_key_hash"
    POOL ||..o{ IMPORTED_POOL_BLOCK_COUNT : "pool_key_hash"
    POOL ||..o{ REWARD_STAKE_INPUT : "pool_key_hash"
    POOL ||..o{ REWARD_POOL_OUTPUT : "pool_key_hash"
    POOL ||..o{ REWARD_ACCOUNT_OUTPUT : "pool_key_hash"
```

## Metadata Table Reference

### Operational and Chain State

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `commit_timestamp` | `id`, `timestamp` | PK `id`; singleton row `id = 1` | Not read or written; a v0.94.2 database wrote it. |
| `node_settings` | `id`, `storage_mode`, `network` | PK `id`; singleton row `id = 1` | An IndexerDB's compatibility mirror of its `storage_mode` and `network` gates, superseded by `node_settings_gate` below. The row is immutable after creation: `InsertNodeSettings` is `ON CONFLICT (id) DO NOTHING` on sqlite/postgres and a no-op `ON DUPLICATE KEY UPDATE` on mysql, and `BackfillNodeSettingsNetwork` only fills an empty `network` once. `metadataGateValues` reads it first and lets `node_settings_gate` override it. The ledger's database reads it once, in the move of a v0.94.2 database's settings into `dingo.dbinfo` (see "Node settings" below), and never writes it. |
| `node_settings_gate` | `name`, `value`, `recorded_epoch`, `recorded_slot` | PK `name` | An IndexerDB's node settings, one row per gate of `database/nodesettings.Gates()` plus the `alonzo_pparams_unit` marker, as encoded strings. `recorded_epoch`/`recorded_slot` stamp the write and are zero before the first block; every write path converts them with the `checkedInt64` guard. `SettingsStore.GetNodeSettingsGates` reads them as a `nodesettings.Values` map and `SetNodeSettingsGates` upserts one row per gate. Enforcement is `nodesettings.Evaluate`, not this table. A PostgreSQL or MySQL IndexerDB is shared across processes, so `evaluateAndPersistGates` reserves an IndexerDB's first-ever values in one `InsertNodeSettingsGatesIfAbsent` transaction (`ON CONFLICT (name) DO NOTHING` on sqlite/postgres, `INSERT IGNORE` on mysql), rolled back unless every name's insert wins, and a losing opener re-evaluates against the winner's values. On the ledger's database the table holds the per-family state mask, read and written only there, and a v0.94.2 database's settings, which the first open copies into `dingo.dbinfo` (see "Node settings" below); the ledger reads no other row. Migration `v20` seeds the `alonzo_pparams_unit` marker in every full-schema store; a restricted datum profile seeds `word-v1` in its own version-1 migration because it has no protocol-parameter table to classify. |
| `tip` | `id`, `hash`, `slot`, `block_number` | PK `id` | The point an IndexerDB's rows reach, written by its writer. The ledger's database does not use the table: its tip is block-store chain state (`chainstate/tip`). A v0.94.2 database holds the ledger tip here; the first open copies it into the block store and leaves the row, which adopting an API database as an IndexerDB still reads. Nothing advances the row afterwards; a revert of the metadata store (`Database.RevertStoredLedgerAfterSlot`) lowers a row that is above its target in the transaction that reverts the rows, so the row never names a block past the rows it sits beside. A database that never had a row is given none. |
| `epoch` | `id`, `epoch_id`, `start_slot`, `era_id`, `slot_length`, `length_in_slots`, `nonce`, `evolving_nonce`, `candidate_nonce`, `last_epoch_block_nonce` | PK `id`; unique `epoch_id`; index `start_slot` | Epoch nonce and era boundary state. Rows may be sparse: when the next applied block jumps over one or more empty epochs, Dingo writes only the target epoch row because consensus ticks once at that target and the ledger `NEWEPOCH` rule does not run for a non-successor signal, with one exception: a jump that crosses the Byron-to-Shelley boundary also writes the first Shelley row, because translation initializes the Shelley state at that epoch. The era history is built from the era geometry, not from the surviving rows alone: epochs between two rows are priced at their era's geometry, and an era change across a gap takes its boundary from the transition epoch (slot geometry when the epoch lengths differ, the scheduled epoch of a `TriggerAtEpoch` era, otherwise the successor of the ledger epoch label), so every era's end equals the next era's start. An era the gap crosses without a row of its own runs from that boundary to its scheduled `TriggerAtEpoch` transition, or is zero-length when it has none, and the next era with rows starts where it ends. The hard-fork summary, the node-to-client era-history and era-start queries and the hard-fork event all use that epoch. A numeric gap therefore preserves the ledger epoch label at the last contiguous row, except that Byron-to-Shelley translation resets it to the first Shelley row. `last_epoch_block_nonce` is the Praos lab carried at the boundary: the previous epoch's last block `PrevHash`, or the previously carried lab when that epoch had no blocks. Join snapshots and rewards with `epoch.epoch_id = ... .epoch`. `GetLatestEpoch` reads the row with the greatest `epoch_id` alone; the indexer deriver and the snapshot manager use it instead of listing every epoch when only the newest is needed. |
| `block_nonce` | `id`, `hash`, `slot`, `nonce`, `is_checkpoint` | PK `id`; unique `idx_block_nonce_slot_hash` `(slot, hash)` (schema version 56; replaces `hash_slot` `(hash, slot)`, which also left every slot read scanning the table) | Per-block nonce history (cumulative evolving nonce through each block) used by Praos nonce computation, and the durable record of applied block points. Block application writes a row for every applied block of every era; `nonce` is NULL for an era with no evolving nonce (Byron), so readers of applied points (`GetLatestBlockNonce`, `GetBlockNoncesInSlotRange`) must not filter on it. Databases written before every era recorded a point have no row for an applied Byron block. New Mithril imports retain the ledger cursor at the stable imported anchor, so ordinary replay creates subsequent nonce rows. For databases produced by older releases, `healMithrilGapBlockNonces` can reconstruct missing gap-block rows at startup (see below). |
| `network_state` | `id`, `treasury`, `reserves`, `slot` | PK `id`; unique `slot` | Treasury/reserves at a slot. Genesis sync writes the slot-0 baseline with treasury `0` and reserves equal to `maxLovelaceSupply` minus the combined Byron and Shelley genesis UTxO values. Startup also adds that baseline to an older matching-genesis database when this table is empty. It does not rewrite a non-empty pot history; operators of a pre-feature from-genesis database that already contains later `network_state` rows must resync to reconstruct the correct history. On a network that starts in Byron, the Byron-to-Shelley epoch rollover writes a row at the first Shelley slot whose reserves are `maxLovelaceSupply` minus the live UTxO balance (`GetLiveUtxoLovelace`), replacing the genesis baseline, so value that left circulation during Byron is counted as reserves. An empty live UTxO set means the table was not populated, so the rollover fails and nothing from it is committed. A database that crossed that boundary without this row keeps the genesis value and must resync. Mithril import instead writes the certified `NewEpochState.AccountState` treasury/reserves at the imported tip, to the LedgerDB set. `GetNetworkState` returns the latest row; `GetNetworkStateAsOfSlot` (`slot <= ?` ordered newest-first) resolves the row in effect at an arbitrary historical slot instead, which `ledger.totalCirculatingSupply` uses to answer a pinned `GetStakeDistribution` query's circulating-supply denominator as of that same pinned point rather than always the current one. |
| `network_donation` | `id`, `slot`, `epoch`, `amount` | PK `id`; unique `slot`; index `epoch` | Per-block Conway treasury donation, tagged with its epoch. `amount` is a plain integer column (not `types.Uint64`) so `SUM` aggregates directly across backends. All donation sources applied under the same block slot, including Leios endorser-block effects recorded under a ranking block, are accumulated before this per-slot row is written. Donations accumulate during an epoch and are moved into `network_state.treasury` at the next epoch boundary; rows are kept (not deleted on apply) so a rollback drops them by slot and re-application re-derives the same total. A ledger-state import (`seedImportedEpochDonations`) deletes the anchor epoch's donations in the LedgerDB set and, when the snapshot's `UTxOState.utxosDonation` is nonzero, writes one row at the anchor slot carrying it, so the next boundary's treasury credit and RATIFY seed include the donations collected before the anchor. That row replaces any rows local replay wrote for the anchor epoch before a catch-up import, since the snapshot total already covers them. `MetadataStore.ListNetworkDonations` returns every row in slot order, for loading the live UTxO set's copy. The IndexerDB derives its own epoch boundaries from its own rows, so its writer records each indexed block's donation the same way, and records the donation of each applied Leios closure at its certifying block. A closure certified by an epoch-opening block belongs to the ending epoch, as the ledger applies it before that boundary, so the writer records its donation before deriving the boundary (`BoundaryDonationRecorder`). Without those rows the IndexerDB treasury misses every donation. |
| `pparams` | `id`, `cbor`, `added_slot`, `epoch`, `era_id` | PK `id`; index `added_slot` | CBOR protocol parameters, encoded by gouroboros with the ledger's cost-model rule: a cost-model list longer than 23 items is indefinite-length. Rows written before gouroboros v0.225.2 hold definite-length lists; both forms decode to the same parameters and a database may hold both. Query by `epoch <= ?` and matching `era_id`. Alonzo rows written with gouroboros v0.205.7 or later retain the protocol's per-word minimum-UTxO value; Babbage and later rows use the post-hard-fork per-byte value. The `alonzo_pparams_unit` node setting records that provenance. In the full schema, migration `v20` seeds it in `node_settings_gate`: an unmarked database containing an Alonzo row is marked `legacy-byte-v0`, one without is marked `word-v1`. Restricted IndexerDB profiles do not contain this table and seed their `word-v1` marker directly. The ledger keeps it in `dingo.dbinfo`: a fresh data directory records `word-v1`, and a v0.94.2 database's marker moves there with its other settings. Phase-1 startup repairs a `legacy-byte-v0` database in place where the lost value is recomputable: every Alonzo row holding `lovelacePerUTxOWord / 8` is rewritten to the genesis word value under one transaction and the marker becomes `word-v1`. Rows already carrying the corrected value are accepted, so the repair converges after a crash between the row rewrites and the marker write, and a rewrite replaces only key 17's item in the stored array: the array head and every other item keep their stored bytes, so a codec change elsewhere (such as the cost-model list length form) neither blocks the repair nor reaches the row, and the rewritten row must decode to the stored parameters with only key 17 changed. A row holding any other value came from an Alonzo-era on-chain update to key 17, which was stored verbatim, so startup fails closed with a resync instruction naming the row; so do a missing Alonzo genesis value and a metadata store without `ListPParamsForEra`/`UpdatePParamsCbor`. Phase-1 startup may reclassify a conservative `legacy-byte-v0` marker as `word-v1` only when an exact era-only query finds no Alonzo row, which makes the repair idempotent across a crash after a rollback commits but before its marker write. Any surviving Alonzo row remains fail-closed. The marker is deliberately outside `sync_state`, which Mithril completion clears. Dijkstra's on-chain CBOR intentionally omits the genesis-only `CommitteeStakeCoverage` and `QuorumStakeThreshold` fields. Ledger reconstruction rehydrates any absent values from the configured Dijkstra genesis through `loadPersistedProtocolParameters` and validates the reconstructed pair before publishing it; an invalid configured pair therefore fails restart instead of entering consensus or Leios state. A Mithril ledger-state import writes the snapshot epoch's current parameters and any distinct previous parameters compatible with the preceding epoch's actual era in one metadata transaction, while reusing an already-satisfying row on re-entry. A translated new-era previous payload is never stored under the old era; the dependent imported reward basis and any stale provisional inputs are removed instead. |
| `pparam_update` | `id`, `genesis_hash`, `cbor`, `added_slot`, `epoch` | PK `id`; index `added_slot` | Proposed protocol-parameter updates from valid transactions, one row per genesis key per transaction. `cbor` is the 52-byte `DOFF` offset of the proposal's CBOR in the block that carried it (see [Payload columns](#payload-columns)). `epoch` is the epoch the proposal is for, carried by the on-chain `[proposed_updates, epoch]` structure (gouroboros `Update.Epoch`) and stored verbatim at ingest, including epoch 0. A proposal for epoch `e` is made during `e` before its slot of no return, or during `e-1` from that epoch's slot of no return on, and is enacted as epoch `e+1`'s parameters at the `e -> e+1` boundary; enactment (`ComputeAndApplyPParamUpdates`) therefore reads the rows for `e` while writing the resulting `pparams` row for `e+1`. Chain order among rows is (`added_slot`, `id`). |
| `sync_state` | `sync_key`, `value` | PK `sync_key` | Key/value state for sync/load work. The deferred-header floor and markers are not kept here: they are block-store chain state (the `chainstate/` and `dh` blob keys), and `Database.GetSyncState`, `SetSyncState` and `DeleteSyncState` refuse `deferred_header_validation_floor` and `deferred_header_validation:<slot>:<hash>` on the ledger's database with `ErrBlockStoreChainState`. A database from a release that kept them here has the rows copied into the block store, and kept, when it opens (`Database.CheckNodeSettings`, after the gates that pair the two stores): a marker row becomes an unattributed `dh` marker unless one already exists, the floor is kept at the higher of the two values, and a marker row with any value but the bare `true` fails the open. The import progress values this row goes on to describe (`sync_status`, the `mithril_` names and the `ledger.state_reimport.` marks) are block-store chain state on the ledger's database too, refused here the same way and copied at open; in this table they are rows only in a v0.94.2 database, and `mithril_ledger_slot` in an IndexerDB. `sync_status` (`in_progress`/`backfill`/cleared; unknown non-empty values are treated as incomplete) is ephemeral and cleared on completion. Mithril stores `mithril_ledger_slot` plus `mithril_ledger_hash` as the trusted replay/intersect boundary point. For new imports this is the selected ledger-state point at or below the certificate-backed ImmutableDB tip; the metadata `tip` remains at the same point so later raw blocks undergo ordinary ledger replay. Ancillary-only volatile state is never recorded as trusted. `mithril_immutable_max` persists the highest immutable file number a Mithril sync imported (written *after* the completion cleanup, which deletes every transient `sync_state` key) so a later `dingo mithril sync` catch-up can skip already-present immutable archives when the marker exists. In-node stream catch-up (`mithril.RunStreamCatchUp`) also advances it, after each committed batch, to the highest immutable file all of whose blocks are committed; it never writes `mithril_ledger_slot`/`mithril_ledger_hash`. Stream catch-up treats the marker as a hint only (it derives its start from the ledger tip), and lowers it to the last file the ledger holds in full, or deletes it on an empty ledger, when it finds it above the tip. `mithril_immutable_stream_only` (`"1"`, durable) is written just before stream catch-up creates the marker on a database that Mithril never bootstrapped; `mithril.WasBootstrapped` ignores a marker carrying it, since such a database replayed every block. A later snapshot import's completion clear removes it and records the trust boundary instead. `mithril_reward_repair_pending` marks a legacy Mithril-imported database whose reward-pot inputs need reconciliation against a certified artifact; it is cleared only after that in-place repair completes. `mithril_reward_repair_active` is set before the first repair write and identifies an interrupted `sync_status=in_progress` as this repair, allowing `serve` to resume it while still rejecting unrelated incomplete syncs. Both repair markers are cleared with sync state on successful completion. `mithril_snapshot_restore_active` is ephemeral on the same terms (written in one transaction with `mithril_pinned_artifact` and `sync_status=in_progress` at a node-managed snapshot restore's first write, wiped by the completion clear; its value is the restore's phase: `blocks`, then `ledger` once the ledger import begins, or `discard` while a re-pinned restore deletes the blocks it stored for the pruned artifact). `mithril_snapshot_import_key` is ephemeral on the same terms: written with the `ledger` phase, it names the ledger import's `import_checkpoint` row so the node can tell a failed attempt that advanced from one that did not: it identifies an interrupted `sync_status=in_progress` as the node's own restore, which the node resumes in snapshot mode and `serve` lets through, while any other interrupted sync is still refused. `mithril_catchup_active` is ephemeral (set when a catch-up import starts mutating, wiped on completion): it routes an interrupted catch-up back through catch-up semantics (reconcile) on the next run, which a markerless catch-up otherwise leaves no trace of. `mithril_pinned_artifact` is ephemeral on the same terms (written from `BootstrapConfig.OnArtifactSelected` before the first download, wiped by the completion clear): a JSON record (`backend`, `network`, `digest`, `epoch`, `immutable_file_number`, `certificate_hash`, `certified_tip_slot`) naming the artifact the in-flight run is importing. A resuming run (`sync_status` non-empty) resolves that exact artifact instead of the aggregator's latest. The live UTxO set keeps a stopped import's outputs only for an import of the same point, and is otherwise replaced whole (`badgerutxo.Store.BootstrapImport`). `certified_tip_slot` is filled in once the certified ImmutableDB is opened, so a resume that reuses an extraction cache no longer matching the pinned artifact is refused rather than imported. A missing pin on a non-catch-up resume, a pin for another backend or network, an aggregator that no longer serves the pinned artifact or serves it under a moved beacon, and a mismatched certified tip are all fail-closed with an explicit recovery instruction; an interrupted catch-up without a pin still proceeds, because its reconcile pass marks inactive every live row the newer snapshot lacks. The block producer's last-forged-slot fence is not kept here: it is block-store chain state, `chainstate/forge_fence:<poolid>` (`forging.NewChainStateForgeFenceStore`, `ledger/forging/store.go`), `Database.GetSyncState`, `SetSyncState` and `DeleteSyncState` refuse a `forge_fence:` or `leader_schedule:` key on the ledger's database with `ErrBlockStoreChainState` (a v0.94.2 database's `leader_schedule:` rows are copied into the block store at open the same way), and a database from a release that kept it here has each row copied into the block store when it opens, unless the block store already holds that pool's fence; the row stays. It is a JSON record (`format_version`, `pool_id`, `last_forged_slot`) written *before* the header for a slot is signed, so a crash between signing and adoption still leaves the slot recorded. The forger refuses any slot at or below it, which is the only duplicate-slot protection that survives a restart or a rolled-back tip. It is namespaced by pool id so a node re-keyed to different credentials is not gated by a fence it never signed under, it only ever moves forward (a lower slot leaves the stronger value in place), and a record that fails to decode or whose `pool_id`/`format_version` does not match is an error rather than "no fence", since reporting no fence would let a slot be signed twice. A chain rollback never lowers it: a rollback does not un-sign a block that may already have reached peers. Mithril import completion removes transient `sync_state` rows by key while leaving the deferred-index pending marker and the post-backfill planner-statistics marker untouched; it never touches the fence. No metadata store method clears `sync_state` wholesale; cleanup uses `ListSyncStateKeysByPrefix` and `DeleteSyncState` so persistent keys survive. `delegator_inactivity_activated` guards the CIP-0163 one-time activation stamp (`ledger.LedgerState.activateDelegatorInactivityIfNeeded`): its value is the activation epoch `A` (the entered epoch, stored as a decimal string), and any non-empty value means activation has run, so later rollovers skip it even after a restart. It is durable but not permanent: on a store whose accounts are still in SQL, a truncate to before epoch `A` clears it (`database.RecomputeAccountExpirationsAfterTruncate` calls `DeleteSyncState` alongside `ResetAccountExpirationActivation`), so a subsequent re-sync re-runs activation. Once the LedgerDB set holds the accounts, the marker is a set row journaled at its boundary slot, and a rollback restores it with the rest of the set. The stored epoch is read back (`epochengine.Engine.DelegatorInactivityActivationEpoch`) as the activation floor the truncate recompute clamps expirations up to, since the activation stamp writes `A + DelegatorInactivity` without leaving a witness. `synthetic_v2_cost_model` (`database.SyntheticV2CostModelSyncKey`) records whether the PlutusV2 cost model currently in force is still `HardForkBabbage`'s fabricated default (`"true"`) rather than real governance/protocol-update data (`"false"`); an absent value falls back to comparing the current cost model directly against the known fabricated default (`ledger.resolveSyntheticV2CostModel`), which is what makes a database that predates this key behave correctly instead of silently defaulting to "not synthetic." `synthetic_v2_cost_model_cleared_epoch` (`database.SyntheticV2CostModelClearedEpochSyncKey`) is the companion provenance marker: its value is the epoch at which real PlutusV2 cost-model data was last confirmed written (decimal string; absent means never confirmed), set alongside `synthetic_v2_cost_model` = `"false"` whenever CIP-1694 governance enactment or a pre-Conway Shelley-style protocol-parameter update explicitly writes the cost model (not merely carries an unchanged value forward). Like `delegator_inactivity_activated`, it is durable but not permanent: `database.RecomputeSyntheticV2CostModelMarkerAfterTruncate` (mirroring the CIP-0163 pattern, called only from the v0.94.2 migration's revert, `lifecycle.RewindMetadata`; the LedgerDB set keeps both markers and reverts them in its own rollback) deletes it and restores `synthetic_v2_cost_model` to `"true"` when a rollback or truncate crosses back before the confirming epoch, so a re-sync onto a fork that never re-enacts the write re-derives synthetic status instead of trusting a stale confirmation. `consumed_utxo_prune_floor` (`database.ConsumedUtxoPruneFloorSyncKey`) is a row only in a v0.94.2 database: the slot (decimal string) up to which that release had deleted spent `utxo` rows. The revert that precedes the move into the live UTxO set does not go below it. Nothing writes or deletes it. |
| `backfill_checkpoint` | `id`, `phase`, `last_slot`, `last_index_id`, `last_block_hash`, `total_slots`, `started_at`, `updated_at`, `completed` | PK `id`; unique `phase` | Durable application-level backfill progress keyed by `phase`; `metadata` binds its last committed slot to the exact canonical index ID and block hash so resume cannot derive a different position from a damaged index. Legacy incomplete metadata checkpoints without both identity fields restart from the beginning. `midnight` tracks the last slot the Midnight indexer committed (written by both its startup backfill and its live block-event path in the same transaction as the block's rows, so no row exists above it, and used as the resume point for the next startup sweep). Schema/data upgrade checkpoints belong to `schema_migrations` instead. |
| `import_checkpoint` | `id`, `import_key`, `phase` | PK `id`; unique `import_key` | Not read or written. A v0.94.2 database recorded the last phase of a Mithril snapshot import here; the block store's `chainstate/mithril_ledger_import_checkpoint` holds it now, and a resumed import runs every phase again whatever the row says. |

**Node settings** (`database/dbinfo`, not a SQL table). The ledger's node
settings live in `dingo.dbinfo`, a small JSON file directly in the data
directory, outside every store: `{"formatVersion":2,"gates":{...}}`, one
entry per gate `database/nodesettings` enforces, the `metadata_plugin` gate
and the `alonzo_pparams_unit` marker among them. Values are the gates'
encoded strings (plain values, `LatchOff`/`LatchOn`/`LatchOn:<carried>`, enum
members, `nodesettings.NoStartEra`); the file holds no credentials, DSN or
hostname. It is the only copy: `Database.persistedGateValues` reads it and
`writeLedgerGates` merges a write into it, so a metadata store or blob store
holds nothing that can disagree.

It lives outside the stores so `internal/settingsresolve.Apply` can read it
before anything opens. Resolving a metadata provider runs its migrations as a
side effect, so opening the wrong one would create an empty database beside
the real one; Badger takes a directory lock the real open needs; a GCS or S3
blob store needs credentials. The data directory is local for every blob
provider: the cloud providers keep their namespace marker in it too.
`dbinfo.Write` writes a temp file, renames it over the old one and fsyncs the
directory (`internal/fsyncdir`), the pattern `WriteManifest` uses for
`manifest.json`, so a reader sees the old file or the new one, never a mix, and
the rename survives a crash. It creates the data directory if needed and
rejects an empty one. The read-modify-write takes no lock across processes:
only the process holding the data directory opens the ledger, which Badger's
directory lock enforces for the local blob store. A ledger with no data
directory keeps its settings in memory, like the live UTxO set it then keeps
in a temporary directory.

`settleLedgerNodeSettings` runs first in the ledger's open:

- A file in format 2 holds the settings; nothing else is read.
- No file and no blob store identity (`nodesettings/storeid`) is a fresh data
  directory. The metadata store is not asked; the file is written with the
  `alonzo_pparams_unit` marker at `word-v1`, since this release writes
  per-word Alonzo values, and the settings check fills the rest.
- Otherwise the data directory is one v0.94.2 left, whose settings are in its
  metadata store beside a format 1 file `{"formatVersion":1,"metadataPlugin":
  "..."}`. v0.94.2 mints the blob store identity before it writes a gate, so
  an identity without a format 2 file means v0.94.2 settings.
  `copyReleasedNodeSettings` reads the `node_settings` row with
  `node_settings_gate` copied on top, adds the format 1 file's plugin if the
  `metadata_plugin` gate is missing (v0.94.2 writes the file first), keeps
  only the registered gates and the unit marker (other rows stay in the
  table), and writes the result to the file once.
  It refuses unless the copied `blob_store_id` names this blob store, the
  pairing that gate enforced in the metadata store; with no `blob_store_id`
  to copy, the file was lost and the open fails with
  `ErrNodeSettingsMissing` rather than refilling the settings from the
  current configuration. The SQL rows are left in place: the ledger never
  reads them again, and adopting an API store as the IndexerDB carries them
  into its own settings.

This is the only read of those tables on the ledger's database. A restore
writes the file from the manifest's `gates` before it opens the restored
store, since the metadata backup does not carry them; a manifest without
gates leaves the file to the open's move.

`dbinfo.Read` returns a zero `Info` for an absent file, and an error for an
unrecognised `FormatVersion` or for a format 1 file whose `metadataPlugin` is
missing, `null` or empty (`ErrIncompleteSidecar`), which
`internal/settingsresolve.checkMetadataPluginSidecar` refuses rather than
treating as absent. Its other read errors warn there, resolve nothing, and
leave the open to refuse the file.

An IndexerDB keeps its own settings in its own metadata store's
`node_settings_gate`, with the `node_settings` row mirror below: a PostgreSQL
or MySQL IndexerDB is shared across processes, and storage adoption copies a
v0.94.2 API store's rows into it with the rest of the store. It never touches
`dingo.dbinfo`, which belongs to the ledger even where the IndexerDB's
`Config.DataDir` names the same directory.

Mithril v2 catch-up reconcile: when `dingo mithril sync` advances an existing
core database to a newer v2 artifact, the new ledger-state snapshot is the
complete ledger state at its tip, so any live row of the LedgerDB set absent
from it is marked inactive rather than deleted: accounts and DReps turn
inactive (`ImportLedgerDB.DeactivateAccounts`, `DeactivateDreps`), a pool
retires at the current epoch, and a live governance proposal is soft-deleted.
An account's import baseline turns inactive with it, so a later rollback does
not restore the account. The set is first rolled back to the snapshot's point
through its journal, which undoes every reward credit, withdrawal and UTxO
change a block past the anchor made; the snapshot's rows are then written over
the set's, and the blocks after the anchor are replayed. Unclaimed credits of
the reward rounds at or below the anchor are folded, since the snapshot's
balances include them. Live-state rows are never deleted.

An imported output carries the anchor slot as `added_slot`, so a rollback
deletes it like any row created at the anchor and keeps no import-time state
of its own. Nothing can delete one that the producer's replay would not: a
replayed producer links an already-stored row without restamping it
(`repairConflictedUtxo` writes the collateral-return marker and the
creation position below, never `added_slot`), and
`hydrateImportedUtxo`, reached through `ImportUtxos` for a producer recovered
from the block store, restamps it with the producer's block slot, which is at
or before the anchor, so it only lowers `added_slot`. A row recovered from the
block store already carries that slot. Every rollback entry point keeps its
deletion slot at or above the anchor -- `ledger.LedgerState.rollback` and the
`database/lifecycle` truncate both refuse a target below `mithril_ledger_slot`
before mutating anything, the truncate also refuses while `sync_status` is
`in_progress` (a sync records that slot only when it completes, so an
unfinished one holds imported rows with no boundary recorded), and `Database.TruncateAfterSlot` floors the slot it
applies to UTxOs, transactions and spends -- so an imported output, linked or
not, and its assets survive a rollback of a block that replayed or re-confirmed
it. `TruncateAfterSlot` applies the target slot itself to its other deletions;
since both callers refuse a target below the anchor, those never reach an
imported governance proposal, whose `added_slot` is the start slot of the
epoch it was proposed in, at or before the anchor.

An output's creation position is its producer's `applied_transaction` slot
and block index, or its `added_slot` and `0` while the producer is unapplied.
`utxo.created_slot` and `utxo.created_block_index` store it, and every writer
keeps them equal to that value: an insert reads the position from the
producer's application row when one exists, and otherwise takes the position
the writer applies the producer at, which is `added_slot` and `0` for an
output written without its producer, the conflict repairs that link a
replayed producer to a stored output (`repairConflictedUtxo` and the single-row
repair in `insertUtxoModelCheckedWithRows`) restamp it from the application
row, `insertTransactionRows` restamps the outputs of a producer whose
identity row already existed when it writes the application row, which covers
ingestion that applies a producer without replaying its outputs (a replay
batch restamps them when it writes its queued application rows), and
`hydrateImportedUtxo`, which restamps `added_slot`, restamps the position with
it. Rollback removes an application row only above its target
slot, and an output whose producer sits there was added there too, so it is
removed with it. `GetUtxosWithHistory`, which serves Kupo matches, orders by
the stored position through `idx_utxo_created_position`, so a creation bound,
a page cursor and either direction read an index range in order and stop at
the page limit.

The Mithril sync cleanup of a rejected stored tail
(`deleteBlobBlocksAboveSlotExcept`) is a rollback entry point of another kind:
it cuts UTxOs, transactions, spends and governance proposals at the immutable
tip's slot, below the imported rows' slots, and it distinguishes rows only by
slot. The rows it must remove are those the rejected blocks' processing wrote
in `(immutable tip, ledger state slot]`, which a slot rule cannot tell from the
imported rows there (a producer's hydrated `added_slot`). So it never runs
after an import has written rows: `Sync` judges the stored blocks against the
selected ledger state (`checkStoredGap`, which reads blocks only) and cleans
between the immutable copy and the import (`cleanRejectedStoredGapBeforeImport`),
or before the copy in reward-state repair. A catch-up or repair import
reconciles every phase and never reads a checkpoint, so it rewrites whatever
the cleanup removed. A bootstrap resume skips its UTxO phase once the import
checkpoint for its key records it complete; there the cleanup is refused with
an error and nothing is deleted. A re-run meets the same blocks and checkpoint
and refuses again, so the only recovery is a fresh bootstrap into an empty data
directory. A rejection found after the import is an
error and deletes nothing. The cleanup cuts blocks, votes, UTxOs, transactions,
spends and proposals at the same raw slot.

`database.Config` carries the gate values a bare database open can supply,
independently of any parsed cardano config: `NetworkMagic`, `StartEra`,
`BlobPlugin`, and `MetadataPlugin`, alongside the pre-existing `StorageMode`
and `Network`. `Database.phase1GateValues` (`database/node_settings.go`)
maps these onto the matching gate names; genesis hashes and the ledger
feature-latch gates are not among them and are supplied later, once a node
has parsed its cardano config. `NetworkMagic`, `BlobPlugin`, and
`MetadataPlugin` are included only when non-zero/non-empty, so a caller that
does not know one of them (a tool path that never resolves plugin
selections, for instance) is skipped for that gate rather than compared
against a wrong default. `StorageMode` and `Network` are always included, since
their `LatchEnum`/`FrozenFillOnce` gates already treat their own zero value
as "not known on this path" rather than a real configuration. `start_era` is
included only when it can be established: an explicit `StartEra`, or the
`nodesettings.NoStartEra` sentinel when `MetadataPlugin` is set, which is the
signal that this caller resolved a full configuration and can vouch that "no
start era" is the real setting rather than a field it never populated. The
partial callers (`mithril/sync.go`, `database/lifecycle/restore.go`) supply
neither, so they leave the key absent and the gate is skipped rather than
compared -- the same treatment `NetworkMagic` and the plugin gates get.

`blob_store_id` (`Frozen`) is the one `phase1GateValues` gate with no
`database.Config` field: `Database.blobStoreID` (`database/blob_store_id.go`)
reads it from the blob store's own reserved key
(`nodesettings/storeid`, see below), minting and persisting a `uuid.NewString()`
value there the first time a given blob store is opened, so a metadata store
later paired with a *different* blob store it was never initialised with --
a swapped bucket, a restored-to-the-wrong-place backup, an empty replacement
-- fails `CheckNodeSettings` with a named mismatch instead of surfacing as
missing-block errors once the two stores' contents disagree. A read, write,
commit or sync failure of the identity fails the open closed rather than
omitting the pairing gate. `blobStoreID` calls the blob store's `Sync` after
committing the mint, before returning the id to be latched into the node
settings: Badger
is opened with `SyncWrites=false` (see `database/plugin/blob/badger`'s
`Sync` doc comment), so without this the mint's commit only guaranteed
survival across a process crash, not an unclean host shutdown, the same
durability gap `Txn.Commit`'s combined blob-then-metadata barrier closes
elsewhere in this package. Losing the unsynced key after the node settings
have latched it is permanent -- the next open mints a new id, which can never
match the `Frozen` gate again -- so `Sync` failing is itself treated as
`blobStoreID` failing.

For an IndexerDB, `node_settings_gate` is authoritative for every gate,
including `storage_mode` and `network`: `Database.metadataGateValues` loads
the `node_settings` row first and copies `node_settings_gate` on top of it,
and `Database.writeGateValues` writes every gate in a write set to
`node_settings_gate` unconditionally. The row is immutable after its first
insert (`InsertNodeSettings` is `ON CONFLICT DO NOTHING`, and the only other
query touching it fills an empty `network` once), so `writeGateValues` only
mirrors into it for older tooling that reads `node_settings` directly and
never relies on it. `evaluateAndPersistGates` reads every gate back after
writing it, for either role, and fails loudly if one did not persist.

No `bool`-derived gate lives in `phase1GateValues` at all, and
`database.Config` correspondingly has no field for one: a `bool` has no
"unknown" state distinct from its zero value, so a caller that never sets
the underlying setting cannot express "I don't know" the way an empty
string or a zero magic can. `mithril/sync.go`'s `openDatabase` and the
restored-database validation in `database/lifecycle/restore.go` both reopen
an existing database without the node's full configuration, so any
bool-driven gate would compute its zero value on those two paths and could
collide with a
database that legitimately has the setting on. This ruled out
`history_expiry_active` (`LatchBool`) and both validation taints
(`historical_validation_relaxed`/`strict_utxo_validation_relaxed`, `Taint`)
from `database.Config`/`phase1GateValues`; all three are Task 7's
responsibility instead, wired in `EnforceNodeSettings` once full node config
is always available. `Config.StrictUtxoValidation` is unrelated to any
gate; it only controls `ensureTransactionConsumedUtxos`'s
post-Mithril-boundary strictness (see below).

#### Import progress keys by Mithril mode

Import progress is block-store chain state on the ledger's database: every
name below is a `chainstate/` blob key (see the blob key table), not a
`sync_state` row, and the ledger's database refuses them through
`GetSyncState`, `SetSyncState` and `DeleteSyncState`
(`ErrBlockStoreChainState`). The group is `sync_status`, every `mithril_`
name and the `ledger.state_reimport.` marks (`database/import_progress.go`).
An IndexerDB keeps a `mithril_ledger_slot` row of its own in its `sync_state`.

`mithril_ledger_slot` and `mithril_ledger_hash` are the names released
databases hold the generic imported-ledger-state boundary under. Every loader records that boundary
through `database.SetImportedLedgerStateBoundary`; readers enforce the same
replay, rollback and query rules regardless of which loader supplied the state.

| Mode | Written while running | Left after completion |
|---|---|---|
| Manual (`dingo mithril sync`) | `mithril_pinned_artifact`, `sync_status` (`in_progress`; `backfill` is written by v0.94.2 API-mode syncs only), `mithril_catchup_active` on a catch-up, `mithril_reward_repair_active` on a repair | `mithril_ledger_slot`, `mithril_ledger_hash`, `mithril_immutable_max` |
| Stream (`mithril.enabled`, history expiry off) | `mithril_immutable_max` after each committed batch; `mithril_immutable_stream_only` first when it creates that marker on a database Mithril never bootstrapped | the same two; never `sync_status`, a pin or the trust boundary |
| Snapshot (`mithril.enabled`, history expiry on), startup restore | in one transaction at the first write: `mithril_pinned_artifact` (with `certified_tip_slot`), `mithril_snapshot_restore_active` (`blocks`), `sync_status=in_progress`; then `mithril_snapshot_restore_active` = `ledger` with `mithril_snapshot_import_key` before the ledger import; a re-pin (blocks phase only) rewrites the pin and sets the phase to `discard` in one transaction, deletes the stored blocks, and sets it back to `blocks` | `mithril_ledger_slot`, `mithril_ledger_hash`, then `mithril_immutable_max` (the certified immutable file) |
| Snapshot, runtime re-entry | as stream mode | as stream mode |

The completion clear removes every transient key, as the `sync_state` row
above describes. A snapshot restore writes nothing before the artifact, the
ancillary manifest signature, the ledger state and the probed immutable files
have all been verified, so a failure there leaves the database empty. The
three first keys share one block-store transaction, which is flushed
(`Database.SyncChainState`) before the restore changes anything else, so an
interruption never leaves an
in-progress restore without the artifact it must resume against, nor a
restore marker that would make a later manual sync's interruption read as
the node's own; a fresh database's restore also deletes stray copies of the
pin and the marker before it starts. When the aggregator prunes the pinned
artifact, a restore that stored only blocks deletes them all
(`lifecycle.DeleteBlocksAfter`, which removes each block's `bp`, `bi` and
`bh` keys) and starts afresh on the latest artifact. The restore runs in Core
storage mode, whose block copy writes no produced-UTxO offsets and leaves the
immutable-offset completion marker unset, so only the blocks have to go; the
ledger import writes the entry of every output it holds. A restore whose ledger
import had begun is not re-pinned: the catch-up reconcile pass does not
retire governance proposals, so rows of the pruned artifact could outlive
it. The node stops instead, and the database has to be removed.

A snapshot-restored database stores no block below the first block of the
immutable file holding `ledger slot − StabilityWindow`. Those blocks are
absent, not tombstoned: their `bi`, `bh` and `bp` keys were never written, and
the first stored block takes block index 1. History expiry then tombstones
the stored blocks as they age past the window, as it does on any node.

A tombstoned block keeps its `bi`, `bh` and `bp` metadata, so its slot, hash,
number, type and previous hash stay readable. `database.RetainedBlockBeforeSlot`,
`Database.RetainedBlockByIndex` and `Chain.RetainedBlockBeforeSlot` return such a
block with an empty `Cbor` instead of failing with `types.ErrHistoryExpired`,
reading local data only. A tombstoned synthetic blob keeps its ID 0 metadata
and is skipped like an unexpired one; a tombstone whose metadata is missing
still fails. The epoch nonce computation uses them because it needs the last
block's slot, hash and previous hash, and reads the nonce itself from
`block_nonce`. The body-reading lookups (`BlockBeforeSlot`, `BlockByIndex`,
`BlockByPoint`) still fail on an expired body.

### Transactions, UTxO, and API Indexes

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `transaction` | `id`, `hash` | PK `id` (`AUTOINCREMENT`); unique `hash` (`idx_transaction_hash`, `NOT NULL`) | Identity table: one row per transaction hash the store knows, either applied (it has an `applied_transaction` row) or named only by an imported or recovered output (it has none). Everything else about a transaction lives in `applied_transaction`; child tables (`certs`, `key_witness`, `plutus_data`, `redeemer`, `redeemer_data`, `redeemer_script`, `witness_scripts`, `leios_transaction_context`, `address_transaction`, `transaction_metadata_label`) keep their `transaction_id` column, which still names `transaction.id`. A Dijkstra batch has one row for each sub-transaction body followed by one for the enclosing body; each row uses that body's hash. |
| `block_identity` | `id`, `hash` | PK `id` (`AUTOINCREMENT`); unique `hash` | Dictionary of block hashes: one row per block hash ever written to `applied_transaction`. `applied_transaction.block_id` refers to `id`; there is no foreign key, because rows are never deleted. Rollback deletes the `applied_transaction` rows and leaves the block's row, which is invisible to every reader because reads start from `applied_transaction`, and which the block takes again if it is re-applied. A write resolves the id against the table, with the lookup and the insert in `hotStatements`. A batch accumulator keeps the ids it resolved for the rest of its SQL transaction, so a block is resolved once per batch however many transactions it holds, by its insert alone on SQLite and MySQL, whose drivers report the inserted id (a conflicting insert, the block applied again, falls back to the lookup); a historical replay batch resolves the blocks of a run of decoded blocks together (`ResolveBatchIdentities`). The accumulator keeps the ids across a flush and drops them with its prepared statement on every commit, rollback and reset, so a rolled-back insert leaves no stale id behind. |
| `applied_transaction` | `tx_id`, `block_id`, `slot`, `block_index`, `type`, `fee`, `collateral_fee`, `ttl`, `valid`, `metadata`, `cbor_offset` | PK and FK `tx_id -> transaction.id` `ON DELETE CASCADE`; indexes `idx_applied_transaction_block_id` (`block_id`, `block_index`), `idx_applied_transaction_slot` (`slot`) | One row per transaction applied to the chain, created when the transaction is applied and deleted by rollback; the position of a Dijkstra sub-transaction body is its consecutive `block_index` in ledger application order, and a certifying ranking block's own transactions follow the index range reserved for its endorser-block closure (the closure's transaction count plus its child bodies). `block_id` names the block through `block_identity.hash`, and the hash and `slot` point to the blob block. `fee` is the declared body fee; `collateral_fee` is the collateral consumed into the fee pot by a phase-2-invalid transaction (collateral inputs minus collateral return) and zero for valid transactions. The epoch fee pot sums `fee` for valid rows plus `collateral_fee` for invalid rows. `metadata` is populated only in API mode and is the `DOFF` offset of the transaction's metadata CBOR in its block (see [Payload columns](#payload-columns)). Mithril gap-closure writes the same body-level row shape while deliberately skipping input consumption. `cbor_offset` is IndexerDB only: the `DOFF` or `DTXP` CBOR offset of the transaction, written in the statement that writes the row, or NULL for a row the replay did not write; a replay of an applied row sets it when it carries one. |
| `leios_transaction_context` | `transaction_id`, `slot` | PK and FK `transaction_id -> transaction.id` `ON DELETE CASCADE`; index `idx_leios_transaction_context_slot` on `slot` | Records the parent-ledger execution slot for Musashi closure transactions whose physical transaction slot remains the certifying ranking block's slot. The cascade removes context during rollback with its transaction. |
| `utxo` | `id`, `tx_id`, `output_idx`, `collateral_return_for_tx_id`, `payment_key`, `staking_key`, `credential_tag`, `datum_hash`, `amount`, `payment_script`, `added_slot`, `created_slot`, `created_block_index`, `cbor_offset` | PK `id`; unique `(tx_id, output_idx)` (`idx_utxo_tx_id_output_idx`); `idx_utxo_created_position` (`created_slot`, `created_block_index`, `output_idx`, `tx_id`); unique `collateral_return_for_tx_id` (`idx_utxo_collateral_return_for_tx_id`, partial except on MySQL); `payment_key`, `staking_key` (partial), `added_slot`, `datum_hash` (`idx_utxo_datum_hash`, partial except on MySQL); composite `idx_utxo_staking_amount` (`credential_tag`, `staking_key`, `amount`; partial except on MySQL) and `idx_utxo_payment_script_amount` (`amount` of script outputs only, `WHERE payment_script = TRUE`; on MySQL `payment_script`, `amount`) | `tx_id` is `NOT NULL` and names the producing transaction for every output, a collateral return included, as `tx_id -> transaction.id`; `collateral_return_for_tx_id -> transaction.id` (equal to `tx_id`) marks the collateral return, so readers of regular outputs filter `collateral_return_for_tx_id IS NULL`. Reference and collateral inputs are rows of `utxo_reference_edge` and `utxo_collateral_edge` keyed by `(utxo_id, tx_id)`. The foreign keys carry no `ON DELETE` action: rollback deletes outputs explicitly. An imported output names its producer's identity row, which has no `applied_transaction` row until the producer is applied. The producer's hash is not stored on the row; readers project it from `transaction`. `credential_tag`: 0 key hash, 1 script hash for stake-bearing outputs. `created_slot` and `created_block_index` are the output's creation position, the order of Kupo match history. The spend of an output is not a column: an output is live while it has no `utxo_spend` row, and its `slot` and `spender_tx_id` identify a spent output and back Kupo's spent-output history. The `(credential_tag, staking_key, amount)` composite backs stake-credential live UTxO sums such as DRep voting-power tallying. `payment_script` is a bool set at index time from the output address type (true when the payment credential is a script hash); the `idx_utxo_payment_script_amount` index backs the network script-locked supply sum (blockfrost `/network` `supply.locked`). It is derived only at write time, so a database synced before this column existed reports script-locked supply only for UTxOs created after the upgrade until it is rebuilt from chain data. `cbor_offset` is IndexerDB only: the CBOR entry of the output, a 52-byte `DOFF` offset into a block or endorser block the ledger stored, or the output's raw CBOR once something rewrote it; it is written in the statement that writes the row, and a conflicting insert of an output an import stored first sets it when the replay carries one. NULL means no entry, and the read of the output then recovers its CBOR from the block. A row that is deleted takes its entry with it. The consensus namespace copy carries the column with the rest of the row. |
| `utxo_spend` | `utxo_id`, `spender_tx_id`, `slot` | PK `utxo_id`; FK `utxo_id -> utxo.id` `ON DELETE CASCADE`; FK `spender_tx_id -> transaction.id` with no `ON DELETE` action; indexes `idx_utxo_spend_spender_tx_id` (`spender_tx_id`) and `idx_utxo_spend_slot` (`slot`) | One row per spent output; an output with no row is live. Written once when the output is spent and deleted by the rollback of its spend slot, by the rollback or prune of its output (the cascade), or when a snapshot import declares the output live again. `spender_tx_id` is NULL for an output marked spent without a known spender. `idx_utxo_spend_spender_tx_id` is a critical deferred index. The primary key refuses a second spend of an output, which the writers report as `ErrUtxoConflict`. Spent outputs keep their `utxo` row and holdings for history. |
| `utxo_collateral_edge` | `utxo_id`, `tx_id` | PK `(utxo_id, tx_id)`; FK `utxo_id -> utxo.id` `ON DELETE CASCADE`; index `idx_utxo_collateral_edge_tx_id` (`tx_id`) | Authoritative many-to-many collateral relationship, keyed by the naming transaction's row id. Apply and rollback maintain edges independently; rollback deletes by transaction id. |
| `utxo_reference_edge` | `utxo_id`, `tx_id` | PK `(utxo_id, tx_id)`; FK `utxo_id -> utxo.id` `ON DELETE CASCADE`; index `idx_utxo_reference_edge_tx_id` (`tx_id`) | Authoritative many-to-many reference-input relationship, same shape as the collateral edge table. |
| `utxo_pointer` | `utxo_id`, `ptr_slot`, `ptr_tx_index`, `ptr_cert_index` | PK `utxo_id`; FK `utxo_id -> utxo.id` `ON DELETE CASCADE`; index `idx_utxo_pointer_target` (`ptr_slot`, `ptr_tx_index`, `ptr_cert_index`) | One row per output at a pointer address (address types 4 and 5). Such an address names the position of a stake registration certificate -- `(slot, transaction index in block, certificate index in transaction)` -- instead of carrying a stake credential, so the `utxo` row has no `staking_key` and the position is recorded here. The credential is resolved when stake is computed, not at write time, because it is a function of the certificate history at the slot being evaluated: a pointer may name a position no certificate occupies yet, de-registration removes the reference permanently, and Conway stops counting pointer stake altogether. The cascade is how rollback reaches these rows. Nothing validates an address's pointer payload, so a component above `int64` is dropped rather than stored or raised: no certificate can occupy such a position, and failing the write would stall ingestion of a block the network accepted. |
| `utxo_reference_script` | `utxo_id`, `script_hash` | PK `utxo_id`; FK `utxo_id -> utxo.id` `ON DELETE CASCADE`; index `idx_utxo_reference_script_hash` (`script_hash`) | API-mode index of the script an output carries as a reference script, written when the output is created from its decoded `script_ref`, and when it is imported from a ledger-state snapshot, recovered as a consumed input, or created through `CreateUtxo`. The script is a property of the output, so re-applying it overwrites the row. Spent outputs keep their row; listings keep the outputs with no `utxo_spend` row. The cascade is how rollback reaches these rows. Outputs created before migration `v45` have no row. |
| `asset_identity` | `id`, `policy_id`, `name` | PK `id` (`AUTOINCREMENT`); unique `(policy_id, name)`; index `idx_asset_identity_name` (`name`) | One row per distinct native asset. `policy_id` and `name` are `NOT NULL`; the empty name is a zero-length value. `id` is a node-local surrogate: it differs between nodes, is never reused, and is not part of any API. Identity rows are never deleted, by rollback or by pruning, so an identity may have no holdings; every read joins `asset_holding`, and an identity with none is invisible. The CIP-14 fingerprint is not stored; it is computed from `policy_id` and `name` where it is returned. |
| `asset_holding` | `utxo_id`, `asset_id`, `amount` | PK `(utxo_id, asset_id)`, `WITHOUT ROWID` on SQLite; FK `utxo_id -> utxo.id` `ON DELETE CASCADE`; FK `asset_id -> asset_identity.id`; index `idx_asset_holding_asset_id` (`asset_id`) | Quantity of one asset held by one output. `amount` is decimal text, nullable, copied verbatim from the legacy column. The primary key serves the cascade from `utxo` and keeps one output's holdings together; rows are written in ascending `utxo_id` order, so inserts append. Spending an output keeps its holdings, which back spent-output history; a holding is live while its output has no `utxo_spend` row, which a live read tests by the holding's `utxo_id` without reading `utxo`. `idx_asset_holding_asset_id` serves live holders, quantities and UTxO lookups by asset and full-history reads; it is a critical deferred index. Maintained in API storage mode only: core mode reads output values from the stored CBOR, so block apply, ledger-state import and `CreateUtxo` write no rows there. |
| `asset_mint_burn` | `id`, `tx_hash`, `policy_id`, `name`, `fingerprint`, `slot`, `quantity`, `tx_index` | PK `id`; unique `(tx_hash, policy_id, name)` (`idx_asset_mint_burn_unique`); composite `(policy_id, name, slot)` (`idx_asset_mint_burn_lookup`); indexes `fingerprint`, `slot` | API-mode-only mint/burn history: one row per `(transaction, asset)` for every tx that mints or burns the asset. Populated from `tx.AssetMint()` during indexing; `quantity` is a signed decimal string (negative for burns). The empty asset name is a zero-length value, never `NULL`: the reads bind a zero-length name, and `NULL` would also escape the unique key, so a replayed event could be stored twice. The `asset-mint-burn-empty-name` migration repairs rows earlier writers stored with a `NULL` name (see the migration notes). Unlike `asset_holding` (holdings of retained outputs), this preserves full history so Blockfrost `/assets/{asset}` can derive `initial_mint_tx_hash` (earliest event by `(slot, tx_index, id)`) and `mint_or_burn_count` (row count). The unique key makes re-applying a transaction after a rollback idempotent. The lookup and slot indexes are deferred during bulk import and restored before API or rollback traffic; the fingerprint index is rebuilt by background maintenance. Rows with `slot > rollback_slot` are deleted alongside `transaction` on rollback. |
| `minted_asset` | `policy_id`, `name`, `first_slot`, `first_tx_index` | PK `(policy_id, name)` (`WITHOUT ROWID` on SQLite); indexes `idx_minted_asset_first` (`first_slot`, `first_tx_index`, `policy_id`, `name`) and `idx_minted_asset_policy_first` (`policy_id`, `first_slot`, `first_tx_index`, `name`) | API-mode summary of `asset_mint_burn`: one row per distinct minted asset with the position of its first event, read by the Blockfrost asset listings and their counts. All four columns are `NOT NULL`; the empty asset name is a zero-length value. Maintained by the row writer alongside `asset_mint_burn` and by rollback (`first_slot > rollback_slot` rows are deleted); backfilled by the `minted-asset-summary` migration. |
| `address_transaction` | `id`, `payment_key`, `payment_script`, `credential_tag`, `staking_key`, `transaction_id`, `slot`, `tx_index` | PK `id`; indexes `transaction_id`, `slot`; composites `(credential_tag, staking_key, slot, tx_index, payment_key)` and `(payment_key, slot, tx_index, transaction_id)` | API-mode address-to-transaction index. Join to `transaction.id`. `payment_script` distinguishes key hashes from script hashes, which share one byte namespace. A transaction's rows are the addresses of its outputs (or, when phase-2 invalid, its collateral return), inputs and collateral inputs; a reference input adds none, since db-sync's address history leaves reference inputs out. The `address-transaction-reference-only` migration removes the rows earlier indexers wrote for reference inputs (see the migration notes). `credential_tag`: 0 key hash, 1 script hash for stake-bearing addresses. The stake composite index supports credential-scoped pagination and its leading columns cover simple credential lookups; the payment composite (`idx_addr_tx_payment_position`) pages a payment hash's transactions in chain order and serves every `payment_key` lookup. `GetAddressTransactionsByCredential` returns each row's `payment_script` with its `payment_key`, so the API builds a key or a script address from the row itself; it scans the stake composite in chain order and breaks ties within one transaction by each address's first row, then its lowest output index in that first transaction (an address being its `payment_key` with its `payment_script`, since a key and a script credential can share hash bytes), matching the db-sync address id Blockfrost orders by; each address's first row and the output index are computed once per address of the account, over its whole history (a range bound cannot change a retained row's first appearance, which is never later than the row): the first slot from one pass over the account's rows on the stake composite, the first row's `tx_index` and transaction by seeks on the stake composite at that slot, and the output index by a seek on `utxo(tx_id, output_idx)`, each matching the address inside the aggregate; a NULL `payment_key` or `payment_script` (rows written before the column existed) matches a NULL, as the account's rows group them. The page then reads the account's rows in `(slot, tx_index)` order on the stake composite and sorts only the rows of one transaction, so it stops after its offset plus its limit. On a Preprod IndexerDB, the first page of an account with 87,269 rows over 15 addresses takes about 0.08 s this way; ordering the whole history first took about 0.35 s. It never reads the payment composite, which for a script payment key holds every account staking under that script. The slot, stake-position, and payment query indexes are deferred during bulk import. The transaction-id index remains resident because SetTransaction clears address history by transaction_id on replays. Migration `v46` stages the old transaction inventory and reconstructs typed rows from retained blocks before API startup; startup fails if required block or input history is unavailable. The rebuild finds each transaction row by hash, not by `block_index`: a valid Dijkstra transaction stores each sub-transaction as its own row ahead of itself, so `block_index` counts those levels, and a certified Leios closure transaction is stored under its ranking block while its transaction offset names the endorser block's standalone blob, from which only its body is read, its stored `valid` deciding whether it produced its outputs or only its collateral return. |
| `transaction_metadata_label` | `id`, `transaction_id`, `label`, `slot`, `cbor_value`, `json_value` | PK `id`; unique `(transaction_id, label)`; indexes `label`, `slot`, `idx_transaction_metadata_label_label_slot` `(label, slot, transaction_id)` (schema version 58) | API-mode per-label metadata index. Join to `transaction.id`. `GetTransactionsByMetadataLabel` drives from the label rows through the `(label, slot, transaction_id)` index and joins `transaction` and `applied_transaction`, so a page reads its first rows in slot order and sorts only ties within a slot (by `block_index`, `id`) instead of every transaction carrying the label. `cbor_value` is the `DOFF` offset of the label's value CBOR in the transaction's block; no query reads it. A label row's `slot` equals its transaction's `slot`. The label, slot and label-slot indexes are deferred during bulk import and restored before API or rollback traffic; the unique key remains for idempotent inserts. |
| `key_witness` | `id`, `transaction_id`, `type`, `vkey`, `signature`, `public_key`, `chain_code`, `attributes` | PK `id`; indexes `transaction_id`, `type` | API-mode vkey/bootstrap witnesses. Join to `transaction.id`. The type index is deferred and rebuilt before API traffic; transaction_id remains resident because SetTransaction clears witness rows on replays. |
| `redeemer_script` | `transaction_id`, `tag`, `index`, `script_hash`, `slot`, `tx_index` | PK (`transaction_id`, `tag`, `index`); FK `transaction_id -> transaction.id` `ON DELETE CASCADE`; index `idx_redeemer_script_position` (`script_hash`, `slot`, `tx_index`, `tag`, `index`) | API-mode index of the script each redeemer executes, one row per attributed redeemer pointer, written by `storeRedeemerScripts` next to the `redeemer` rows. A redeemer pointer does not name its script: it resolves through the transaction body -- the spent input's address for a spend (the index points into the inputs sorted by transaction id and output index, not their body order; the address is read from the stored output's `payment_key` and `payment_script`), the sorted mint policy for a mint, the certificate or withdrawal credential, the voter, the proposal guardrail. A guarding redeemer resolves to the guard at its index in the body's guards set, in serialized order. A pointer that cannot be resolved (an input the index never saw, a spend of an output no script locks, a key-hash guard) has no row rather than failing the block. `slot` and `tx_index` repeat the transaction position so a script's redeemers page in chain order straight off the index; replaying a transaction deletes and rewrites its rows, and the cascade is how rollback reaches them. |
| `witness_scripts` | `id`, `transaction_id`, `script_hash`, `type` | PK `id`; indexes `transaction_id`, `script_hash`, `type` | API-mode witness-script references. Join `script_hash = script.hash`. The script-hash and type indexes are deferred and rebuilt before API traffic; transaction_id remains resident because SetTransaction clears witness rows on replays. |
| `script` | `id`, `hash`, `content`, `created_slot`, `type` | PK `id`; unique `hash` (`uni_script_hash`, which serves hash lookups and is the `ON CONFLICT (hash)` target); index `type` | API-mode de-duplicated scripts by hash. `content` is the `DOFF` offset of the script's raw bytes in a block that carries it, the first one until that block expires, or a `DEXP` marker (see "Payload columns"). The type index is unused by live query predicates and is rebuilt by background maintenance. A write queues the row with the transaction's other detail rows, and the batch writes them with multi-row inserts that keep the first row of a hash, as `datum` does. |
| `plutus_data` | `id`, `transaction_id`, `data` | PK `id`; index `transaction_id` | API-mode Plutus data from witness sets. Join to `transaction.id`. Its transaction-id index remains resident because SetTransaction clears Plutus data on replays. |
| `redeemer` | `id`, `transaction_id`, `tag`, `index`, `data`, `ex_units_memory`, `ex_units_cpu` | PK `id`; indexes `transaction_id`, `tag`, `index` | API-mode redeemers. Join to `transaction.id`. The tag and index filters are deferred and rebuilt before API traffic; transaction_id remains resident because SetTransaction clears redeemers on replays. |
| `redeemer_data` | `transaction_id`, `tag`, `index`, `hash` | PK (`transaction_id`, `tag`, `index`); FK `transaction_id -> transaction.id` `ON DELETE CASCADE`; index `idx_redeemer_data_hash` (`hash`; `hash(255)` on MySQL, which cannot index a `VARBINARY` column without a prefix length), deferred during bulk import and rebuilt before API traffic | API-mode index of each redeemer's data by its Blake2b-256 hash, one row per `redeemer` row, written beside it and joined back to it on (`transaction_id`, `tag`, `index`); the data itself stays in `redeemer.data`. Serves the Blockfrost datum lookup for data carried only as a redeemer argument. Replays and rollbacks delete its rows with the transaction's `redeemer` rows. |
| `datum` | `id`, `hash`, `raw_datum`, `added_slot` | PK `id`; unique `hash` (`uni_datum_hash`, which serves hash lookups and is the `ON CONFLICT (hash)` target); index `added_slot` | API-mode datum hash index. `raw_datum` is the `DOFF` offset of the datum's CBOR in a block that carries it, as an inline output datum or a witness-set datum: the first one until that block expires, or a `DEXP` marker (see "Payload columns"). UTxOs can reference it with `utxo.datum_hash = datum.hash`. The `added_slot` index is deferred and rebuilt by background maintenance. |
| `certs` | `id`, `transaction_id`, `cert_index`, `cert_type`, `certificate_id`, `slot`, `block_hash` | PK `id`; unique `(transaction_id, cert_index)`; indexes `transaction_id`, `certificate_id`, `cert_type`, `slot`, `block_hash` | Unified certificate index. `certificate_id` points to one specialized certificate table according to `cert_type`; this is logical, not DB-enforced. Normal and Mithril gap-closure transaction writes use the same idempotent certificate upsert, preserving `slot`, `block_hash`, `block_index` (through the transaction), and `cert_index` for position-ordered readers. The transaction-id index remains resident for import cleanup. The slot index is rebuilt before rollback; block-hash, certificate-id, and certificate-type indexes are rebuilt by background maintenance. |

Deferred-index bulk mode is shared by SQLite, PostgreSQL, and MySQL. InnoDB
requires indexes supporting foreign-key child columns and rejects their removal,
so the MySQL dialect keeps those specific indexes resident while dropping and
rebuilding the rest of the deferred manifest. The durable `sync_state` marker
still covers the complete cycle and is cleared only after all rebuildable
indexes are present.

The address- and script-hash-keyed API indexes `idx_utxo_address_order`
(`utxo_address(address, slot, block_index, output_idx, tx_id)`) and
`idx_redeemer_script_position`
(`redeemer_script(script_hash, ...)`) are deferred and critical. The order
index leads with `address`, so it serves every exact-address lookup; a separate
`utxo_address(address)` index is not kept. Their keys
arrive in random order, so maintaining them row by row dirties a random leaf per
insert during a backfill. None is a conflict target or read by the backfill's
write path, and all rebuild before the API reports ready. The reference- and collateral-input indexes are not deferred: the edge
tables key by integer transaction id, which grows with the chain, so their
inserts append.

SQLite commits each missing index in its own transaction so the WAL checkpointer
can backfill completed builds while later ones run. An interrupted rebuild
leaves completed indexes in place for the next run to skip; the marker is
cleared only after a final transaction confirms the requested set is present.
PostgreSQL and MySQL retain the single-transaction rebuild path.

The batched API import path skips replay-cleanup deletes when a transaction
hash inserts a fresh transaction row: its generated ID cannot yet have detail
rows. Replays still run the deletes to preserve idempotency. Transaction-detail
query-only API indexes are deferred during bulk import; the IndexerDB writer
rebuilds the whole manifest before the IndexerDB serves the API. The
transaction-id indexes used by
per-transaction cleanup remain resident, as do unique indexes used by
`ON CONFLICT`. `idx_utxo_staking_amount` also remains
resident because every IndexerDB writer batch uses it to refresh live stake;
without it those refreshes scan the growing UTxO table.
`idx_applied_transaction_slot` remains resident too: the epoch engine sums an
epoch's fees by slot range at each boundary of an IndexerDB replay, and its
slot-ordered keys append, so it costs no random page writes.
`idx_pool_opcert_sequence_slot` stays resident for the same reason: the epoch
engine counts an epoch's blocks per pool by slot range at each reward-update
boundary.

On the batched path (`SetTransactionBatched` and
`SetTransactionBatchedHistorical`, used by the IndexerDB writer), replay cleanup deletes
run at once while fresh transaction IDs skip them. The API-mode detail rows --
`key_witness`, `witness_scripts`, `redeemer`, `plutus_data`,
`address_transaction`, `transaction_metadata_label`, and `datum` -- wait in the
batch accumulator. `FlushBatch` writes them as multi-row INSERTs, each bounded
by the dialect's bind-parameter limit, inside the caller's transaction. Until
then a re-applied transaction's flushed rows are cleared but its replacement
rows are not yet visible; nothing reads these tables inside a batch window, and
the window commits only after the flush. A write that fails queues nothing, and
re-applying a transaction inside a window replaces its queued rows. Caller-owned
transaction rollback automatically restores the accumulator queue to its
pre-transaction checkpoint; rollback to a savepoint restores that savepoint's
queue. Rows queued by earlier committed transactions remain available. A failed
SQL commit also restores the initial queue. `SetTransaction` builds the same
rows and writes them before it returns. Indexer replay queues its `block_nonce`
rows the same way (`SetBlockNonceBatched`); `FlushBatch` writes them first, in
queue order, with the `SetBlockNonce` upsert semantics, so ids follow
application order. SQLite uses the multi-row `UpsertBlockNonceBatch`; other
dialects write one row per statement. Certificate rows stay per statement, and
so do UTxO spends outside a historical replay batch (which queues them in the
`replayQueue` described with the spend write): a later transaction in the same
window reads them for double-spend detection, live-stake deltas, and
certificate state.

Indexes used by per-transaction cleanup remain resident during import.
The IndexerDB writer rebuilds the whole manifest before the IndexerDB serves
traffic, including the mint/burn fingerprint, datum-slot, certificate-query,
and script-type indexes no API query uses. The separate
`idx_utxo_staking_amount` remains in `deferred.Retained`, and every
drop and rebuild path creates it if absent before touching the manifest.

The child column of an `ON DELETE CASCADE` foreign key whose parent rows the
rollback path deletes is classified critical rather than lazy, which is the
same rule at a different point in the cycle. The rollback sweep's
`DELETE FROM utxo WHERE tx_id IN (...)` and the foreign-key checks of the
identity delete look up `utxo` by transaction id, which the unique
`(tx_id, output_idx)` index serves; it is never deferred, so no rollback scans
the whole `utxo` table. Every column that names a transaction row id is
indexed for the same reason, and `TestTransactionForeignKeyChildColumnsAreIndexed`
checks that the critical manifest entries cover it after the deferred-index
drop.
InnoDB requires an index on every
foreign-key child column and refuses to drop it, so only the SQLite (and
PostgreSQL) dialects can reach the state where it is missing.

Excluding an index from the manifest does not restore it on databases already
on disk: a binary whose manifest still carried it dropped it at the start of a
bulk-load cycle and recreates it only in the full rebuild, and the
versioned migration that created it is recorded complete, so its
`CREATE INDEX IF NOT EXISTS` never runs again. Taking an index out of the
manifest therefore means adding it to `Retained`.

Snapshot restore validates the staged metadata store before it atomically
activates the restored directory. During that validation, stores that support
deferred indexes rebuild the complete manifest idempotently. This repairs a
backup made while a prior bulk-load cycle had removed indexes, even though its
recorded migrations are already complete.

That rebuild runs on the restore's own context where the store implements
`metadata.ContextDeferredIndexBuilder`, so a cancelled restore is not held for
the length of a full index build. Every repair path names the entries it is
about to build before starting, through `metadata.MissingDeferredIndexLister`,
and reports the elapsed time afterwards, because the build itself emits nothing
while it runs.

### Midnight Indexer

Block timestamps are resolved before indexing or checkpoint advancement.
A missing slot timer, conversion error, or negative timestamp fails the
block; backfill also fails on undecodable block data. The checkpoint remains
at the last successfully indexed block so restart can retry the failed block.
Synthetic storage blobs with ID zero are excluded from the chain-block scan.
Registration rebuilds and ordinary block indexing follow each transaction's
applied `Consumed()` inputs and `Produced()` UTxOs, not its declared body
inputs and outputs. For a phase-2-invalid transaction this means collateral
inputs and an optional collateral-return output; the produced UTxO's index is
used for the persisted registration identity.

When the mapping-validator auth-token policy fingerprint changes, startup
preflights the primary-chain block index from block number zero through the
applied tip. It checks decoded block metadata, previous-hash links, block-number
continuity (including Byron EBBs), and the exact tip before clearing
`midnight_registrations` and `midnight_deregistrations`. The clear and pending
marker commit together. A restart with a pending marker repeats the clear and
replay; completion is recorded only after replay reaches the validated tip.
Missing, expired, or discontinuous retained history fails before existing rows
are changed. This rebuild is scoped to registration state; other Midnight
tables are not cleared or replayed by the migration. It uses a dedicated
registration-rebuild checkpoint so the ordinary Midnight backfill checkpoint
is preserved.

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `midnight_asset_creates` | `id`, `address`, `quantity`, `tx_hash`, `output_index`, `block_number`, `block_hash`, `tx_index`, `block_timestamp_ms` | PK `id`; composite index `(block_number, tx_index)`; **unique** composite index `(tx_hash, output_index)` (`idx_midnight_asset_creates_utxo_lookup`) | cNIGHT UTxO creations. The unique index enforces one create row per UTxO and makes `Create*` idempotent (ON CONFLICT DO NOTHING) for safe backfill replay. |
| `midnight_asset_spends` | `id`, `address`, `quantity`, `spending_tx_hash`, `utxo_tx_hash`, `utxo_index`, `block_number`, `block_hash`, `tx_index`, `block_timestamp_ms` | PK `id`; composite index `(block_number, tx_index)`; **unique** composite index `(utxo_tx_hash, utxo_index)` (`idx_midnight_asset_spends_utxo_ref`) | cNIGHT UTxO spends. The unique index enforces one spend row per UTxO and enables idempotent replays. Accelerates the `NOT EXISTS` subquery in `FindUnspentMidnightAssetCreates`. |
| `midnight_registrations` | `id`, `full_datum`, `tx_hash`, `output_index`, `block_number`, `block_hash`, `tx_index`, `block_timestamp_ms` | PK `id`; composite index `(block_number, tx_index)`; **unique** composite index `(tx_hash, output_index)` (`idx_midnight_registrations_utxo_lookup`) | Mapping validator registration events. `full_datum` is the `DOFF` offset of the output's inline datum. The unique index enables idempotent replays and accelerates `FindUnspentMidnightRegistrations`. |
| `midnight_deregistrations` | `id`, `full_datum`, `tx_hash`, `utxo_tx_hash`, `utxo_index`, `block_number`, `block_hash`, `tx_index`, `block_timestamp_ms` | PK `id`; composite index `(block_number, tx_index)`; **unique** composite index `(utxo_tx_hash, utxo_index)` (`idx_midnight_deregistrations_utxo_ref`) | Mapping validator deregistration events. `full_datum` is the `DOFF` offset of the spent registration's datum, copied from the registration. The unique index enables idempotent replays and accelerates `FindUnspentMidnightRegistrations`. |
| `midnight_governance_datums` | `id`, `datum_type`, `tx_hash`, `output_index`, `datum`, `block_number` | PK `id`; composite index `(datum_type, block_number DESC)`; **unique** composite index `(datum_type, tx_hash, output_index)` (`idx_midnight_governance_datums_output`) | Latest Technical Committee and Council datum snapshots. `datum` is the `DOFF` offset of the output's inline datum. `datum_type` values are `technical_committee` and `council`; use the composite index for latest-at-or-before queries. The unique output key keeps restart/backfill replay idempotent while preserving distinct governance outputs as separate history rows. |
| `midnight_ariadne_params` | `id`, `epoch`, `datum` | PK `id`; unique `epoch` | Ariadne parameters per epoch when changed. `datum` is the `DOFF` offset of the datum. |
| `midnight_ariadne_rollbacks` | `id`, `block_number`, `epoch`, `previous_exists`, `previous_datum` | PK `id`; unique `(block_number, epoch)` | Durable rollback journal for Ariadne upserts. Before changing an epoch row, the indexer records the previous row (or absence) so an undo after restart can restore/delete the row. `previous_datum` is the `DOFF` offset of the previous row's datum, which lies in an earlier block. |
| `midnight_candidate_removals` | `id`, `block_number`, `tx_hash`, `output_index`, `datum` | PK `id`; unique `(block_number, tx_hash, output_index)` | Durable rollback journal for committee-candidate UTxOs spent by a block, written in the block's transaction so a rollback after restart can restore them. `datum` is the `DOFF` offset of the candidate's datum, which lies in the block that created it. Pruned past the rollback window. |
| `midnight_epoch_transitions` | `block_number`, `previous_epoch`, `previous_exists` | PK `block_number` | Durable rollback journal for the epoch and initialization state that preceded an epoch advance or cold start at a block, so a rollback after restart restores it. Pruned past the rollback window. |
| `midnight_epoch_candidates` | `id`, `epoch`, `block_number`, `candidates_cbor` | PK `id`; unique `epoch`; index `block_number` | Candidate snapshots captured at epoch boundaries. `block_number` records the block application that wrote the snapshot, so rollback deletes only snapshots created by the rolled-back block. `candidates_cbor` records only `(tx_hash, output_index, datum offset)` membership per candidate: a CBOR array of maps with keys `1` (transaction hash), `2` (output index) and `4` (the datum's `DOFF` offset), which the store returns with each datum resolved under key `3` — see `midnight_committee_candidate_registrations` for per-candidate provenance. |
| `midnight_committee_candidate_registrations` | `id`, `tx_hash`, `output_index`, `block_number`, `slot_number`, `tx_index`, `tx_inputs_cbor` | PK `id`; **unique** composite index `(tx_hash, output_index)` (`idx_midnight_committee_candidate_reg_utxo`); index `block_number` | Durable provenance for a committee-candidate UTxO, written once when it's first observed as a transaction output. `tx_inputs_cbor` is the creating transaction's inputs, CBOR-encoded as a list of `(tx_hash, index)` pairs. Exists because the in-memory candidate set is rebuilt on restart from the generic UTXO index (`GetMidnightCandidates`), which carries only `tx_hash`/`output_index`/`datum` and the datum's offset — this table is the only durable source for `tx_inputs`/`slot_number`/`tx_index`/`block_number`, which `MidnightState.GetEpochCandidates` joins in by `tx_hash`. |

#### Midnight MetadataStore API

`metadata.MetadataStore` exposes the following methods for the midnight_*
tables:

| Method | Description |
|---|---|
| `CreateMidnightAssetCreate(txn, *MidnightAssetCreate)` | Insert a cNIGHT UTxO creation row. Idempotent: silently ignores conflicts on `(tx_hash, output_index)`. |
| `CreateMidnightAssetSpend(txn, *MidnightAssetSpend)` | Insert a cNIGHT UTxO spend row. Idempotent: silently ignores conflicts on `(utxo_tx_hash, utxo_index)`. |
| `CreateMidnightRegistration(txn, *MidnightRegistration)` | Insert a mapping-validator registration row. Idempotent: silently ignores conflicts on `(tx_hash, output_index)`. |
| `CreateMidnightDeregistration(txn, *MidnightDeregistration)` | Insert a mapping-validator deregistration row. Idempotent: silently ignores conflicts on `(utxo_tx_hash, utxo_index)`. |
| `FindUnspentMidnightAssetCreates()` | Returns `midnight_asset_creates` rows with no matching `midnight_asset_spends` row (`NOT EXISTS` on `(utxo_tx_hash, utxo_index)`). Used on indexer startup to restore the in-memory cNIGHT UTxO set. Accelerated by `idx_midnight_asset_creates_utxo_lookup` and `idx_midnight_asset_spends_utxo_ref`. |
| `FindUnspentMidnightRegistrations()` | Returns `midnight_registrations` rows with no matching `midnight_deregistrations` row. Used on startup to restore the in-memory registration UTxO set. Accelerated by `idx_midnight_registrations_utxo_lookup` and `idx_midnight_deregistrations_utxo_ref`. |
| `DeleteMidnightAssetCreatesByBlock(txn, blockNumber)` | Deletes and returns all `midnight_asset_creates` rows for the given block. Used during chain rollback; caller removes the returned UTxOs from the in-memory set. |
| `DeleteMidnightAssetSpendsByBlock(txn, blockNumber)` | Deletes and returns all `midnight_asset_spends` rows for the given block. Used during chain rollback; caller restores the returned UTxOs to the in-memory set. |
| `DeleteMidnightRegistrationsByBlock(txn, blockNumber)` | Deletes and returns all `midnight_registrations` rows for the given block, with `FullDatum` resolved and the stored offset in `FullDatumOffset`. Used during chain rollback. |
| `DeleteMidnightDeregistrationsByBlock(txn, blockNumber)` | Deletes and returns all `midnight_deregistrations` rows for the given block, with `FullDatum` resolved and the stored offset in `FullDatumOffset`. Used during chain rollback; caller restores the returned reg UTxOs to the in-memory set. |
| `FindMidnightAssetCreatesFrom(startBlock, startTxIndex, limit, txn)` | Returns `midnight_asset_creates` rows with `(block_number, tx_index) > (startBlock, startTxIndex)`, ordered `block_number ASC, tx_index ASC`, capped at `limit` (`limit <= 0` means no SQL LIMIT). May return more than `limit` rows: `(block_number, tx_index)` is not a unique key (one tx can write several rows to the same table), so a page that would otherwise end mid-key is extended, via `pagination.ExtendPageToFullTxGroup`, to include the rest of that key's rows — keeping the cursor gap-free instead of silently dropping the remainder on the next call. Backs the MidnightState `GetAssetCreates` RPC. |
| `FindMidnightAssetSpendsFrom(startBlock, startTxIndex, limit, txn)` | Same cursor semantics as `FindMidnightAssetCreatesFrom`, over `midnight_asset_spends`. Backs `GetAssetSpends`. |
| `FindMidnightRegistrationsFrom(startBlock, startTxIndex, limit, txn)` | Same cursor semantics as `FindMidnightAssetCreatesFrom`, over `midnight_registrations`. Backs `GetRegistrations`. |
| `FindMidnightDeregistrationsFrom(startBlock, startTxIndex, limit, txn)` | Same cursor semantics as `FindMidnightAssetCreatesFrom`, over `midnight_deregistrations`. Backs `GetDeregistrations`. |
| `InsertMidnightGovernanceDatum(txn, *MidnightGovernanceDatum)` | Insert a governance datum row. Idempotent: silently ignores replay conflicts on `(datum_type, tx_hash, output_index)`; latest is found via `ORDER BY block_number DESC`. |
| `DeleteMidnightGovernanceDatumsByBlock(txn, blockNumber)` | Deletes governance datum rows written by a rolled-back block. |
| `GetLatestMidnightGovernanceDatum(datumType, blockNumber, txn)` | Returns the newest datum of `datumType` at or before `blockNumber`, or nil when none exist. |
| `GetLatestMidnightAriadneParams(txn)` | Returns the most recently stored Ariadne parameters row (ordered by `epoch DESC`), or nil. |
| `GetMidnightAriadneParamsByEpoch(epoch, txn)` | Returns the Ariadne params row for one epoch, or nil when none exists. Used to journal rollback state before an upsert. |
| `GetMidnightAriadneParamsAtOrBeforeEpoch(epoch, txn)` | Returns the newest Ariadne params row at or before `epoch` (`ORDER BY epoch DESC`), or nil when none exist. Backs `MidnightState.GetAriadneParameters`. |
| `UpsertMidnightAriadneParams(txn, *MidnightAriadneParams)` | Insert or update the Ariadne params row for the given epoch. |
| `DeleteMidnightAriadneParamsByEpoch(txn, epoch)` | Deletes the Ariadne params row for one epoch. Used when rolling back a block that created the row. |
| `CreateMidnightAriadneRollback(txn, *MidnightAriadneRollback)` | Insert an Ariadne rollback journal row, ignoring duplicate `(block_number, epoch)` rows for idempotent replay. |
| `FindMidnightAriadneRollbacksByBlock(txn, blockNumber)` | Returns Ariadne rollback journal rows for a rolled-back block. |
| `DeleteMidnightAriadneRollbacksByBlock(txn, blockNumber)` | Deletes Ariadne rollback journal rows after a successful rollback. |
| `DeleteMidnightAriadneRollbacksBeforeBlock(txn, blockNumber)` | Prunes Ariadne rollback journal rows older than the rollback window. |
| `CreateMidnightCandidateRemoval(txn, *MidnightCandidateRemoval)` | Insert a candidate-spend journal row, ignoring duplicate `(block_number, tx_hash, output_index)` rows for idempotent replay. |
| `FindMidnightCandidateRemovalsByBlock(txn, blockNumber)` | Returns the candidate-spend journal rows for a rolled-back block. |
| `DeleteMidnightCandidateRemovalsByBlock(txn, blockNumber)` | Deletes candidate-spend journal rows after a successful rollback. |
| `DeleteMidnightCandidateRemovalsBeforeBlock(txn, blockNumber)` | Prunes candidate-spend journal rows older than the rollback window. |
| `UpsertMidnightEpochTransition(txn, *MidnightEpochTransition)` | Insert the pre-advance epoch for a block, preserving the first journal row during replay. |
| `GetMidnightEpochTransitionByBlock(txn, blockNumber)` | Returns the epoch transition journal row for a rolled-back block, or nil. |
| `DeleteMidnightEpochTransitionsByBlock(txn, blockNumber)` | Deletes the epoch transition journal row after a successful rollback. |
| `DeleteMidnightEpochTransitionsBeforeBlock(txn, blockNumber)` | Prunes epoch transition journal rows older than the rollback window. |
| `UpsertMidnightEpochCandidates(txn, *MidnightEpochCandidates)` | Insert or replace the committee-candidate snapshot for the given epoch, including the block number that created it. |
| `DeleteMidnightEpochCandidatesByBlock(txn, blockNumber)` | Deletes candidate snapshots created while applying `blockNumber`. Used during candidate rollback so persisted snapshots cannot retain stale candidate sets. |
| `GetMidnightEpochCandidatesByEpoch(epoch, txn)` | Returns the candidate snapshot row for one epoch, or nil when none exists. Backs `MidnightState.GetEpochCandidates`; `CandidatesCbor` is decoded via `midnight/indexer.DecodeEpochCandidatesCbor`. |
| `InsertMidnightCommitteeCandidateRegistration(txn, *MidnightCommitteeCandidateRegistration)` | Insert a candidate UTxO provenance row. Idempotent: silently ignores conflicts on `(tx_hash, output_index)`. `TxInputsCbor` is encoded via `midnight/indexer.EncodeCandidateInputsCbor`. |
| `DeleteMidnightCommitteeCandidateRegistrationsByBlock(txn, blockNumber)` | Deletes candidate registration rows written while applying `blockNumber`. Used during candidate rollback. |
| `GetMidnightCommitteeCandidateRegistrationsByTxHashes(txHashes, txn)` | Returns every registration row whose `tx_hash` is in `txHashes` (single `IN` query). Backs `MidnightState.GetEpochCandidates`'s join from decoded snapshot entries to their `tx_inputs`/`slot_number`/`tx_index`/`block_number`; `TxInputsCbor` is decoded via `midnight/indexer.DecodeCandidateInputsCbor`. |

Governance datum reads filter by `datum_type` and
`block_number <= requested_block`, then order by `block_number DESC, id DESC`.
The `id` tie-break preserves insertion order when multiple matching outputs
occur in one block. Ariadne rows are written only when the datum differs from
the latest stored value; a later change in the same epoch replaces that
epoch's row. Candidate snapshots encode entries ordered by transaction hash
and output index so identical sets produce identical CBOR.
On startup, committee-candidate restoration reads live `utxo` rows and joins
`utxo.datum_hash` to `datum.raw_datum`, whose offsets it resolves through the
block stores. This restoration path rebuilds only the in-memory
`(tx_hash, output_index) -> datum` membership set used to write the next
epoch snapshot — it does not touch `midnight_committee_candidate_registrations`,
which is written once per candidate UTxO at creation time and never needs
rebuilding. `MidnightState.GetEpochCandidates` treats a missing registration
row for a decoded snapshot entry as a legitimate (if unexpected) partial
result: it returns that candidate's `full_datum`/`utxo_tx_hash`/`utxo_index`
with `block_number`/`slot_number`/`tx_index`/`tx_inputs` left at their zero
values, rather than failing the whole response.

The MidnightState `GetUtxoEvents` RPC has no dedicated store method: the
`midnight/server` handler calls the four `Find*From` methods above with the
same cursor window, then merge-sorts the results in Go by
`(block_number, tx_index, kind_order)` (create=0, spend=1, registration=2,
deregistration=3), applies `end_block_hash` truncation and the `tx_capacity`
limit, and returns the last emitted row's position as `next_position`.
Fetching each table's own top-`tx_capacity` rows is sufficient for a correct
merge, since a row beyond that position in its own table cannot be among the
global top `tx_capacity` results. Truncating to `tx_capacity` extends forward
while the next item shares the cutoff's `(block_number, tx_index)` key, for
the same reason the per-table `Find*From` methods extend a page: a single tx
can write rows of more than one kind (e.g. a create and a registration), and
cutting between them would silently drop the remainder. `end_block_hash` is
resolved to a block number via the handler's configured block-hash resolver
(`node.go` wires `database.BlockByHash`), not by scanning the fetched event
rows, so the boundary is honored even when the target block carries no
Midnight events of its own. Both `utxo_capacity` and `tx_capacity` default to
a bounded page size when omitted (proto3 zero value) and are clamped to a
maximum, rather than being forwarded to the store as an unbounded scan.

**Write-side atomicity.** All of one block's `midnight_*` writes — every
`Create*`/`InsertMidnightGovernanceDatum`/`UpsertMidnightAriadneParams`/
`UpsertMidnightEpochCandidates` call `processBlock` makes while scanning that
block's transactions — share a single write transaction
(`Metadata.Transaction()`), committed once at the end of `processBlock` and
rolled back on any error. The `midnight` checkpoint advance for that block joins
the same transaction. `(block_number, tx_index)` is not a unique key: one
transaction can write more than one row to the same table (for example
several cNIGHT outputs created in one tx, or a create and a registration in
the same tx). Without this, a live indexer using independent autocommit
writes could let a paginated reader observe one row for a key, advance its
`start_block`/`start_tx_index` cursor past it, and then permanently miss a
sibling row for that same key committed moments later — the per-table page
and merge extensions described above only close pagination-boundary gaps
*within* an already-fully-committed key, not gaps against a write still in
flight.

**Read-side consistency.** `GetUtxoEvents` opens one
`Metadata.ReadTransaction()` and passes it to all four `Find*From` calls, so
they observe a single consistent point in time instead of four independent
reads that could each land on a different side of a live block commit (which
would otherwise let the merged `next_position` cursor skip rows in whichever
table hadn't yet reflected that commit at the time of its read).
`ReadTransaction()` uses SQLite's WAL-mode snapshot semantics and
PostgreSQL/MySQL repeatable-read read-only transactions.

### Stake Accounts and Certificate Tables

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `account` | `id`, `staking_key`, `credential_tag`, `pool`, `drep`, `added_slot`, `created_slot`, `certificate_id`, `reward`, `drep_type`, `active`, `expiration_epoch` | PK `id`; unique (`credential_tag`, `staking_key`); indexes pool/DRep/active lookup combinations, including leftmost `active` coverage for reconcile scans; index on `expiration_epoch` | Current stake account state. `credential_tag`: 0 key hash, 1 script hash. Historical changes are in certificate-specific tables. `drep_type`: 0 key hash, 1 script hash, 2 AlwaysAbstain, 3 AlwaysNoConfidence. `created_slot` is the immutable slot the row was first created (0 for Shelley-genesis delegated accounts); unlike `added_slot`, later registration and delegation changes do not bump it. New rows resolve the `AccountCreatedSlotUnset` sentinel when saved, including phantom rows created by deregistration certificates. `RestoreAccountStateAtSlot` deletes an account row only when `created_slot` is strictly greater than the rollback slot, so nothing on the surviving chain created it. An account whose `created_slot` is at or before the rollback slot but which has no registration certificate at or before that slot is kept: that is the normal state for every reward account imported by a Mithril bootstrap, because `ImportAccount` writes the live account row and (unlike `ImportPool`, which synthesizes a `pool_registration`) creates no certificate history, so the real registration predates the snapshot and is absent from this database. Deleting such a row would discard live stake, reward balance, and DRep delegation that no replayed block restores, and would orphan its `account_reward_delta` rows. Such a row is restored from its `account_import_baseline` row instead (see below), which stands in for the registration certificate this database does not hold: `active`, `pool`, and `drep` come from the newest full-state baseline or certificate event. The baseline wins an equal-slot tie because it is the authoritative snapshot end state, so a rolled-away deregistration or delegation no longer survives the rollback. Before that, the retained row kept whatever `active`/`pool`/`drep` values a rolled-away certificate had written; a rolled-back deregistration left `active = 0` permanently, which makes `IsStakeCredentialRegistered` false forever and every replayed delegation or vote-delegation certificate for the credential fail Conway rule 45, and a rolled-back delegation kept feeding the stake distribution and the DRep tally. When no baseline row exists — an imported account the `v4` backfill deliberately skipped because it already had certificate history, a phantom row a deregistration certificate created, or a database whose backfill was lost — `active` is still derived from the certificate history: the virtual registration sits at the zero position, so any surviving deregistration outranks it, which is what keeps the node from wedging. `pool`/`drep` are left untouched because nothing can derive them. A derived `pool` is then dropped when that pool was reaped at an epoch boundary after the delegation certificate and at or before the rollback slot: POOLREAP removes the delegations pointing at a reaped pool (`ClearDelegationsToRetiredPool`) but writes no certificate, so without this check the pre-reap certificate — still the latest one surviving — would put the account back on the reaped pool and return the stake the reap removed to the pool distribution. The boundary is the first slot of the retirement certificate's epoch, subject to the same supersede-by-later-registration rule `GetActivePoolKeyHashesAtSlot` uses, so a rollback to before the reap leaves the certificate authoritative. `added_slot` becomes the latest surviving certificate or baseline slot, clamped to the rollback slot. Older certificate-created rows (`certificate_id != 0`) are backfilled once from the earliest registration certificate in bounded keyset pages; genesis rows remain at 0 even if later registration history exists. `GetAccountsActiveAtSlot` combines registration/deregistration certificate order with this immutable creation slot so pre-Babbage reward filtering can reconstruct whether each requested credential was active immediately before the RUPD cutoff. It reads only the slot of each certificate, and the block and certificate indexes only for a credential whose newest registration and deregistration share a slot, so it does not join `certs` and `applied_transaction` per certificate. It skips a certificate row with no certificate ID (null or 0, as genesis writes), so such a credential's state comes from its `account` row. A certificate row whose `certs` row is gone, as transaction rollback leaves, is not a certificate: only the certificates in a credential's newest slot are checked against `certs` in one batched read, and a credential left with none there is read again requiring the `certs` row. `expiration_epoch` (default 0, version-1 schema column mirroring `drep.expiry_epoch`) is the CIP-0163 reward-account inactivity expiry: 0 means unset/active; otherwise the account is treated as expired once the current epoch strictly exceeds it (`epochengine.AccountExpiredAtEpoch`). Mithril bootstrap does not import this column (it is absent from the cardano-ledger snapshot and cannot be reconstructed after import), so a node with the CIP-0163 gate enabled refuses Mithril bootstrap and must sync from genesis (see `cmd/dingo/mithril.go`). In-node stream catch-up is a sync from genesis in this sense: `ledger.LedgerState.ApplyTrustedBatch` applies each certified block through the same delta apply, so the renewal hook below sets the column exactly as live block application does. `MetadataStore.RenewAccountExpirations(refs, expirationEpoch, txn)` sets it for a batch of stake credentials with set-based `UPDATE`s — one statement per chunk of credentials over an OR-chain of `(credential_tag, staking_key)` equality predicates, using the same portable OR-predicate pattern as `MarkUtxosDeletedAtSlot`, rather than one `UPDATE` per credential — so a large truncate recompute does not hold the write transaction open across thousands of single-row round-trips; refs with no matching account row are silently ignored (an account must already be registered to have an expiration). Its only caller is the truncate recompute (`database.RecomputeAccountExpirationsAfterTruncate`). During block application the ledger's CIP-0163 renewal hook (`ledger.LedgerState.renewWitnessedAccountExpirations`, invoked from `LedgerDelta.applyWithDonationRecording` — the shared body of `apply` and `applyWithoutRecordingDonations` — after the block's account writes and in the same transaction) stages the same renewal in the LedgerDB set instead: when the delegator-inactivity gate is on, every reward-account credential witnessed by a block's phase-2-valid transactions (reward withdrawals plus stake/vote registration, deregistration, and delegation certificates) has its `expiration_epoch` set to `currentEpoch + DelegatorInactivity`; with the gate off the hook computes and writes nothing. `MetadataStore.StampAllActiveAccountExpirations(expirationEpoch, txn)` is the one-time CIP-0163 activation counterpart: it records the exact active credential set in `account_inactivity_activation`, then gives every active account the same full window from the activation epoch, overwriting any shorter expiration set by a pre-activation witness, and returns the row count. The ledger does not call it: `ledger.LedgerState.activateDelegatorInactivityIfNeeded` (`ledger/account_expiry_activate.go`) stages the activation stamp and its activation record in the LedgerDB set, exactly once, before inactivity-gated governance and snapshot calculations. On a truncate of a store whose accounts are still in SQL, `expiration_epoch` is recomputed for the affected reward accounts (once the LedgerDB set holds the accounts, a rollback restores it from the set's journal), because it is an epoch value the slot-oriented account restore (`RestoreAccountStateAtSlot`) cannot derive: `MetadataStore.AccountsWitnessedAfterSlot(slot, txn)` returns the distinct credentials with a stake-witnessing certificate or a reward withdrawal from `account_withdrawal_witness` (including zero-amount withdrawals) or legacy `account_reward_delta` withdrawal rows at `added_slot > slot` — the truncated-away witnesses, collected before the truncate deletes those rows — and `MetadataStore.AccountLastWitnessSlots(refs, maxSlot, txn)` returns, per credential, the greatest witnessing `added_slot <= maxSlot` across that same CIP-0163 witness set (the ten stake-witnessing certificate tables plus both withdrawal histories), keyed by `StakeCredentialRef.MapKey()` and absent when there is no surviving witness. `database.RecomputeAccountExpirationsAfterTruncate` (`database/account_expiry_truncate.go`, invoked by `database/lifecycle.Truncate` after `RestoreAccountStateAtSlot`) stamps each affected credential's `expiration_epoch` to the surviving witness slot's epoch + `DelegatorInactivity`, or resets it to 0 when no surviving witness remains. It also honors the one-time activation floor: when activation ran at or before the truncate target (the `delegator_inactivity_activated` marker epoch `A` is `<= SlotToEpoch(targetSlot)`), exactly the credentials recorded in `account_inactivity_activation` are clamped up to at least `A + DelegatorInactivity`, because the activation stamp left no witness for a witness-only recompute to recover. This explicit membership avoids flooring account rows that existed but were deregistered at activation. When the truncate crosses before `A`, `ResetAccountExpirationActivation` clears expiration for that exact membership, returns those credentials, and deletes the membership rows; the truncate unions the returned credentials into the affected set so a pre-activation witness expiration overwritten by activation is reconstructed rather than lost. With the gate off it does nothing. The stake-aggregation chokepoint enforces the gate for consensus: `GetStakeByPoolsAtSlot`, `GetPoolOwnerStakeAtSlot`, and `GetRewardStakeInputsForPools` all accept `slot`, `expiryEpoch`, and `inactivityPeriod` arguments (`expiryEpoch == 0` = gate off, byte-identical to pre-CIP). With the gate on they reconstruct each credential's expiration at `slot` from witness history (not the mutable live column) and exclude credentials expired before `expiryEpoch` from leader-election mark stake, the per-pool reward basis, and SPO vote power. `GetRewardStakeInputsForPools` sources the gated per-pool reward basis from the same historical `active_delegator_stake` CTE as `GetStakeByPoolsAtSlot`, so the reward-basis inputs agree with the leader-election pool totals by construction; only its gate-off path still reads the live reward aggregate. See `GetStakeByPoolsAtSlot` below. `GetDRepVotingPower`, `GetDRepVotingPowerBatch`, and `GetDRepVotingPowerByType` accept the identical `expiryEpoch` gate for the separate DRep governance voting-power denominator, applied at the epoch-boundary tally by `loadDRepVotingStateWithExpiries`; see `GetDRepVotingPower` below. None of the witness sources this reconstruction reads — the ten `accountWitnessTables` certificate tables, `account_reward_delta`, `account_withdrawal_witness` — is ever pruned by age, storage mode, or any configurable retention: the only deletes are the rollback/lifecycle-truncate `added_slot > slot` statements (`DeleteCertificatesAfterSlot` and the equivalent deletes in `database/plugin/metadata/sqlstore/account.go`), keyed on a consensus-derived target slot rather than wall-clock time or per-node config, so a row that is retained is retained identically across any nodes that rolled back or truncated to the same point. That is a guarantee about rows already written, not about whether a row is written at all: `account_withdrawal_witness` inserts are separately elided whenever `DelegatorInactivityEnabled` is off, which is the same network-wide setting the gate itself already requires to match, so it does not introduce new divergence; see `historicalExpirationSQL` in `database/plugin/metadata/sqlstore/historical_stake.go` for the retention invariant. `GetAccountsByCredential(refs, includeInactive, txn)` batches a caller-supplied credential list by grouping refs by `credential_tag` and querying each group as a single-column `staking_key IN (...)`, chunked over the dialect's parameter limit (minus one reserved for the tag) — matching the unique `(credential_tag, staking_key)` index so each chunk is one index range scan. A per-ref `(credential_tag = ? AND staking_key = ?) OR ...` predicate is drivable from that same index too, via SQLite's multi-index OR optimization, but only once `sqlite_stat1` exists; with the `includeInactive = false` conjunct `AND active = TRUE` and absent or stale statistics, the planner instead range-scans `idx_account_active_pool_staking_key (active=?)` and evaluates the whole OR chain per row, costing `O(active rows × refs)` per chunk. `ANALYZE` runs at Mithril sync and around metadata backfill, so a genesis-synced node is in exactly that state, which is why the grouped-IN form avoids depending on statistics existing at all. Callers include the empty `GetDRepState` local-state query (via `allDRepDelegators`) and `GetFilteredVoteDelegatees`. `GetActiveDelegatorCountsByPool(pools, txn)` counts the active accounts delegated to each requested pool with one `GROUP BY pool` query (`active = TRUE AND pool IN (...)`, chunked at 200 pools, served by `idx_account_active_pool_staking_key`), and `GetActiveDelegatorCredentialsByPool(pools, txn)` lists their credentials for the same pools in the ledger's credential order (script credentials, tag 1, before key credentials, then by hash, sorted in Go so every dialect agrees); `GetStakePoolState` reads them so its cost follows the requested pools rather than the account table. |
| `account_import_baseline` | `credential_tag`, `staking_key`, `pool`, `drep`, `drep_type`, `active`, `added_slot`, `deposit_amount` | composite PK (`credential_tag`, `staking_key`) | The complete account state a snapshot import or Shelley genesis stake delegation established, retained as the authoritative full-state event `RestoreAccountStateAtSlot` restores to. `ImportAccount` writes no certificate history. Written by the store's `ImportAccount` for the genesis stake delegations (`SetGenesisStakingWithDeposits`, which the IndexerDB writer's genesis seed calls); a snapshot import writes its baselines to the LedgerDB set (`B` rows) instead. `deposit_amount` preserves the historical stake deposit carried by a Mithril account so consensus can refund the amount actually locked instead of the current protocol parameter; migration `v7` leaves existing rows NULL because their discarded deposits cannot be reconstructed. `added_slot` is the slot the baseline was established at (the snapshot slot, or 0 for genesis). The baseline wins equal-slot ties; a later certificate supersedes it. Deleted together with the account row on the rollback delete path. Migration `v4` backfills it for existing databases from `account` rows with `created_slot = 0` that have no row in any of the ten `accountWitnessTables` certificate tables, recording `active` as true (both importers only import a registered account) and copying `pool`/`drep` from the live row, which for those rows is still exactly what the import wrote. An account that already carried certificate history is deliberately left without a baseline: its live `pool`, `drep`, and `added_slot` describe that certificate rather than the import, and the pre-certificate values are not recoverable from anything the database retains, so recording them would claim a provenance the row does not have. `staking_key` is `NOT NULL`, and a legacy `account` row with a NULL `staking_key` is skipped, because no credential equality can read such a baseline back. It is always considered at or after its slot and supersedes older or equal-slot certificate and boundary history. |
| `account_drep_clear` | `credential_tag`, `staking_key`, `added_slot` | composite PK (`credential_tag`, `staking_key`, `added_slot`); index `added_slot` | Rollback-aware history of account DRep delegation clears caused by the PV10 epoch-boundary rule or DRep deregistration. Historical reconstruction lets a certificate at the same slot win because clears are ordered by slot; an import baseline at the same slot wins as the authoritative snapshot end state. Rollback removes rows above its target. |
| `account_inactivity_activation` | `credential_tag`, `staking_key` | composite PK (`credential_tag`, `staking_key`); index `staking_key` | Exact active-account membership captured by the one-time CIP-0163 activation stamp, in a store the LedgerDB set has not taken the accounts family from. Historical expiry reconstruction and rollback use it instead of inferring membership from account creation time, because an account row may exist while deregistered. Startup marks the stamped accounts on the LedgerDB set's account rows and then deletes the rows from the store; the set is then the only copy. |
| `account_reward_delta` | `id`, `staking_key`, `credential_tag`, `tx_hash`, `amount`, `previous_reward`, `added_slot`, `withdrawal`, `post_snapshot` | PK `id`; index `added_slot`; unique (`credential_tag`, `staking_key`, `added_slot`, `withdrawal`, `tx_hash`), which also serves credential history and complete replay-key probes (migration 59 dropped the single-column `tx_hash` and `withdrawal` indexes; migration 72 replaced the source-leading unique and redundant credential indexes) | Rollback-aware reward-account change journal. `tx_hash` is non-null; credit writers use an empty blob only when no event discriminator exists. Credit rows add `amount`; positive withdrawal rows subtract `amount` from `account.reward`, store the pre-withdrawal balance in `previous_reward`, and use `tx_hash` plus the full stake credential identity as their slot-independent logical replay key. The physical unique key also includes `added_slot` so distinct per-epoch credits remain separate while same-boundary credit re-ingest is idempotent. Governance proposal credits store a 32-byte proposal-event discriminator derived from proposal `tx_hash` plus `action_index`, not the raw proposal transaction hash alone. `post_snapshot` marks POOLREAP and governance credits applied after SNAP; it is unindexed and read only with `added_slot`. POOLREAP deposit refunds store the retired pool's 28-byte key hash, which is the only 28-byte discriminator and how the account reward history finds them. Logical join to `account.(credential_tag, staking_key)`. This join is not enforced, so `DeleteAccountRewardsAfterSlot` treats a row whose account is missing as a no-op rather than an error: the balance it journals lives on the account row, so with that row gone there is nothing to restore. It logs a warning, drops the stale journal row, and refreshes the credential's `reward_live_stake` aggregate. Failing instead would abort the whole rollback, and because startup reconciliation rolls both stores back to their newest applied common ancestor through this path, a database holding even one such orphan could never finish booting. |
| `account_withdrawal_witness` | `id`, `staking_key`, `credential_tag`, `tx_hash`, `added_slot` | PK `id`; indexes `added_slot` and (`staking_key`, `credential_tag`, `added_slot`); unique (`tx_hash`, `credential_tag`, `staking_key`) | Rollback-aware CIP-0163 history for every valid withdrawal-map entry, including zero-amount withdrawals that create no reward delta. Rollback witness queries read this table (and legacy withdrawal delta rows), and rollback deletes rows after its target slot. The insert is elided entirely when the delegator-inactivity gate is off (`MetadataStore.SetTransaction`/`SetTransactionBatched`'s `skipWithdrawalWitness` argument, set from `BatchedTxIngestOpts.SkipWithdrawalWitnessWrite` as `!LedgerStateConfig.DelegatorInactivityEnabled` on the live-apply path): the table is only ever read by the gate's rollback/renewal queries below, so a gate-off node — the default — does the insert's write and index-maintenance work for nothing. `internal/node.Backfill`'s batched historical-replay path derives the same flag from its own `delegatorInactivityEnabled` field, which its caller, the IndexerDB writer (`internal/node/indexer_service.go`), sets through `SetDelegatorInactivityEnabled` from the node's `DelegatorInactivityEnabled` rather than relying on the zero-value default, since the gate can be on there. |
| `registration` | `id`, `staking_key`, `credential_tag`, `certificate_id`, `added_slot`, `deposit_amount` | PK `id`; indexes `(credential_tag, staking_key)`, `certificate_id`, `added_slot` | Conway-era stake registration certificate. Join `certificate_id -> certs.id`. |
| `deregistration` | `id`, `staking_key`, `credential_tag`, `certificate_id`, `added_slot`, `amount` | PK `id`; indexes `(credential_tag, staking_key)`, `certificate_id`, `added_slot` | Conway-era stake deregistration certificate. |
| `stake_registration` | `id`, `staking_key`, `credential_tag`, `certificate_id`, `added_slot`, `deposit_amount` | PK `id`; indexes `(credential_tag, staking_key)`, `certificate_id`, `added_slot` | Shelley-era stake registration certificate. |
| `stake_deregistration` | `id`, `staking_key`, `credential_tag`, `certificate_id`, `added_slot` | PK `id`; indexes `(credential_tag, staking_key)`, `certificate_id`, `added_slot` | Shelley-era stake deregistration certificate. |
| `stake_delegation` | `id`, `staking_key`, `credential_tag`, `pool_key_hash`, `certificate_id`, `added_slot` | PK `id`; indexes `(credential_tag, staking_key)`, `pool_key_hash`, `certificate_id`, `added_slot` | Stake delegation to pool. Logical joins to `account.(credential_tag, staking_key)` and `pool.pool_key_hash`. |
| `stake_registration_delegation` | `id`, `staking_key`, `credential_tag`, `pool_key_hash`, `certificate_id`, `added_slot`, `deposit_amount` | PK `id`; indexes `(credential_tag, staking_key)`, `pool_key_hash`, `certificate_id`, `added_slot` | Combined registration and pool delegation. |
| `stake_vote_delegation` | `id`, `staking_key`, `credential_tag`, `pool_key_hash`, `drep`, `drep_type`, `certificate_id`, `added_slot` | PK `id`; indexes `(credential_tag, staking_key)`, `pool_key_hash`, `drep`, `certificate_id`, `added_slot` | Combined pool and DRep delegation. |
| `stake_vote_registration_delegation` | `id`, `staking_key`, `credential_tag`, `pool_key_hash`, `drep`, `drep_type`, `certificate_id`, `added_slot`, `deposit_amount` | PK `id`; indexes `(credential_tag, staking_key)`, `pool_key_hash`, `drep`, `certificate_id`, `added_slot` | Combined registration, pool delegation, and DRep delegation. |
| `vote_delegation` | `id`, `staking_key`, `credential_tag`, `drep`, `drep_type`, `certificate_id`, `added_slot` | PK `id`; indexes `(credential_tag, staking_key)`, `drep`, `certificate_id`, `added_slot` | DRep-only vote delegation. |
| `vote_registration_delegation` | `id`, `staking_key`, `credential_tag`, `drep`, `drep_type`, `certificate_id`, `added_slot`, `deposit_amount` | PK `id`; indexes `(credential_tag, staking_key)`, `drep`, `certificate_id`, `added_slot` | Combined registration and DRep delegation. |
| `genesis_delegation` | `id`, `genesis_hash`, `genesis_delegate_hash`, `vrf_key_hash`, `added_slot`, `block_index`, `cert_index`, `certificate_id` | PK `id`; lookup index `(genesis_hash, added_slot, block_index, cert_index)`; index `genesis_delegate_hash`; unique index `certificate_id` | Shelley genesis-key delegation certificates. A delegation takes effect at `added_slot` plus the Shelley stability window, as the reference adopts a future genesis delegation. Header validation resolves the latest row with `added_slot + stability_window <= block_slot`, ordered by slot/block/certificate position, and falls back to Shelley genesis only when no on-chain update exists. |

| `move_instantaneous_rewards` | `id`, `pot`, `certificate_id`, `added_slot`, `other_pot` | PK `id`; indexes `pot`, `certificate_id`, `added_slot` | MIR certificate header. `pot`: 0 = Reserves, 1 = Treasury. `other_pot` is non-zero for pot-to-pot transfer certs (no child rows); zero for credential distribution certs (child rows in `move_instantaneous_rewards_reward`). Applied at each epoch boundary by the Shelley INSTANT rule. |
| `move_instantaneous_rewards_reward` | `id`, `mir_id`, `credential`, `credential_tag`, `amount` | PK `id`; index `mir_id`; composite index `(credential_tag, credential)` | MIR reward rows. Join `mir_id -> move_instantaneous_rewards.id`. `credential_tag` distinguishes key (0) vs script (1) stake credentials sharing a hash; `GetAccountSumsByCredential` filters on `(credential_tag, credential)` to attribute reserves/treasury totals to an account. `amount` is signed decimal text: the wire format types a MIR reward as `delta_coin`, so a certificate may reduce a reward scheduled earlier in the same epoch. `other_pot` on the parent row is `coin` and stays non-negative. |

#### Classic Shelley PPUP and MIR validation reads

`ledger.LedgerView` implements gouroboros' `GenesisDelegationState` and
`ClassicProtocolParameterUpdateWindowState` for Shelley through Babbage
validation. Active genesis delegates come from Shelley genesis configuration
overlaid by the latest `genesis_delegation` certificate whose stability window
has elapsed by the transaction slot; when validation holds a metadata
transaction, that same transaction is used for the certificate lookup. The MIR
quorum comes from Shelley genesis' `updateQuorum`, so it is configuration state
rather than a metadata row.

The PPUP voting window maps the transaction slot through the `epoch` table to
its current epoch, start slot, and length, then derives the slot of no return
from Shelley genesis' `securityParam` and `activeSlotsCoeff`. Proposals before
that boundary target the current epoch; proposals at or after it target the
next epoch. These lookups use the existing certificate and epoch data; they
do not add a schema migration.

#### Reward Withdrawal Persistence

Protocol validation reads the active account's current reward balance before
transaction ingestion. Before Dijkstra, a withdrawal must equal that balance
and drain the account. In Dijkstra, transactions that do not use Plutus V1-V3
may withdraw only part of the balance; transactions using those legacy Plutus
versions retain the exact-drain rule. No withdrawal may exceed the balance.

For every accepted positive withdrawal in a phase-2-valid transaction,
transaction ingestion independently checks the era-neutral upper bound,
subtracts the amount from `account.reward`, and inserts the matching
`account_reward_delta` row in the same metadata transaction. A zero withdrawal
in a phase-2-valid
transaction does not change the balance or create a reward-delta row; when
delegator inactivity tracking is enabled, it can still create an
`account_withdrawal_witness` row because witnessing and balance mutation are
separate concerns. Phase-2-invalid transactions persist neither the reward
debit nor the witness.

Re-ingesting an already-applied withdrawal checks for the existing logical
withdrawal row by transaction hash and full stake credential before changing
the balance, so replay cannot subtract the same amount twice. On a store whose
accounts are still in SQL, a truncate processes reward deltas after its target
in reverse slot and insertion order; once the LedgerDB set holds the accounts,
a rollback restores balances from the set's journal instead. A withdrawal
restores `account.reward` directly from its recorded `previous_reward`; a credit
subtracts its recorded amount from the then-current balance. The truncate then
deletes those delta and withdrawal-witness rows and refreshes
`reward_live_stake`. Replaying the selected chain after it therefore sees
no stale logical withdrawal row and deterministically applies the subtraction
again.

The IndexerDB writer's replay (`historicalBackfill`) applies
already-ledger-validated canonical withdrawals from genesis with
`DebitWithdrawals` enabled: each withdrawal debits `account.reward` as live
ingestion does, and one that exceeds the balance fails with
`ErrRewardWithdrawalExceedsBalance`. Without `DebitWithdrawals` a replayed
withdrawal is recorded but leaves the balance untouched and is not checked
against it. The withdrawal is still required to
resolve an *active* `account` row for the credential during live ingestion.
During historical replay an inactive row is accepted, but a missing one is
not:

- A row exists but is inactive. `applyTransactionCertificates` runs
  unconditionally regardless of `historicalBackfill`, so the replay's own
  certificate handling can transiently deactivate a row Mithril imported active,
  between a historical deregistration certificate and a later
  re-registration certificate for the same credential; a deregistration's
  account upsert never clears `reward`, so the row can still hold the
  credential's real balance while inactive. The replay falls back to an
  inactive-inclusive lookup and journals that real `reward` as
  `previous_reward` instead of discarding it as `0`, while still leaving the
  row itself untouched.
- No `account` row exists at all: the replay returns
  `models.ErrAccountNotFound` and the batch stops. A canonical withdrawal
  requires its reward account to have existed, so an absent row means the
  certificate replay that should have created it was skipped -- a block whose
  decode or offset computation failed, for instance. Journaling
  `previous_reward = 0` in that state would record a balance nothing
  established and hide the real defect, so the batch fails closed and rolls back.

The writer resolves each epoch's protocol parameters when its replay reaches
the epoch, after the proposals of the epoch before have been stored, and
follows the live rollover: the classic updates agreed for the boundary are
enacted under the era they were proposed in (`ComputeAndApplyPParamUpdates`),
and at an era boundary the hard fork then translates the updated parameters. A
row already recorded for exactly that epoch, such as one the Mithril import
wrote with governance-enacted changes derivation cannot reproduce, is kept;
`GetPParams` prefers the newest row for an epoch, so a derived row would
replace it.

##### Imported reward credit completion

A certified account balance already includes applied reward rounds at or before
the snapshot anchor, including rewards subsequently withdrawn. Account import
marks those rounds' spendable, unguarded outputs folded in the same transaction
as each balance replacement. It preserves applied-round markers, journals,
already folded outputs, and later rounds.

Before checkpointing cert state, import drains remaining covered outputs without
adding credits, including credentials absent from the certified account set.
The drain commits bounded batches and repeats after interruption. A resumed
cert-state checkpoint from an older importer also drains covered outputs; a
completed tip checkpoint leaves subsequent ledger activity unchanged.

### Pools

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `pool` | `id`, `pool_key_hash`, `vrf_key_hash`, `reward_account`, `reward_account_credential_tag`, `latest_op_cert_sequence`, `pledge`, `cost`, `margin`, `leios_key_public`, `leios_key_possession_proof` | PK `id`; unique `pool_key_hash` | Current pool state. Historical registrations and retirements are separate rows. `reward_account_credential_tag`: 0 key hash, 1 script hash for the pool reward account. `leios_key_public` is a compressed (96-byte) or uncompressed (192-byte) BLS12-381 G2 public key, and `leios_key_possession_proof` is a compressed (48-byte) or uncompressed (96-byte) G1 signature. They are the pool's registered Dijkstra/Leios voting key from an on-chain `leios_key` pool-cert field (migration `v2`); both are NULL only when the pool has no `leios_key`. Storage here never checks the proof -- a key with an invalid proof is still written as-is, so a value here means "seen on-chain," not "trusted." Committee verification does not read these mutable columns directly: SNAP copies the effective registration into the epoch's `pool_stake_snapshot`, and `ledger.LedgerView.GetLeiosKeys` reads that historical row. The actual proof-of-possession check happens one layer up, in `ledger/leios`'s `resolveOnChainKeys`, which uses `verifiedLeiosKey` with the configured proof domain and infers the key encoding from the registered byte length. This layer is allowed to depend on `ledger/leios`'s BLS primitives while this package is not (`internal/architecture/tests_test.go` forbids `database` importing `ledger`). |
| `pool_registration` | `id`, `pool_id`, `pool_key_hash`, `vrf_key_hash`, `reward_account`, `reward_account_credential_tag`, `pledge`, `cost`, `margin`, `metadata_url`, `metadata_hash`, `certificate_id`, `registration_index`, `added_slot`, `deposit_amount`, `deposit_held`, `leios_key_public`, `leios_key_possession_proof`, `leios_key_registration_age_unknown`, `leios_key_registration_epoch`, `metadata_present` | PK `id`; unique `(pool_id, added_slot, certificate_id, registration_index)`; indexes `pool_key_hash`, `certificate_id` | Pool registration certificate. Join `pool_id -> pool.id` and `certificate_id -> certs.id`. The identity keeps multiple registration certificates from one pool in one block while making replay of the same certificate idempotent. Live certificates use registration index zero because their certificate IDs identify them. Synthetic snapshot registrations use certificate ID zero and stable indexes zero for current parameters and one for staged parameters. Genesis pools with a BLS key are certificate ID zero at slot 0 with `leios_key_registration_epoch` 0. `reward_account_credential_tag`: 0 key hash, 1 script hash. `deposit_amount` is the protocol parameter in force for that certificate; nullable `deposit_held` is the amount actually retained for the registration cycle and refunded by POOLREAP. Migration `v12` reconstructs legacy rows from registration, retirement, and epoch history, carries deposits across re-registrations, starts a new cycle after a completed reap, preserves populated values on replay, and fails closed with a resync-required error when a reap cannot be placed safely. Live certificate ingestion cannot fail block application for missing epoch history, so it preserves the pre-migration charged-amount fallback in that case. An unknown retained amount remains NULL; refund queries then use `deposit_amount` as the legacy fallback. `MetadataStore.GetPoolDepositsHeld` reads the same amount for the latest registration of each requested pool (GetStakePoolState); `GetPoolDepositsHeldAtSlot` reads it over the registrations added at or before a slot (GetPoolState at an acquired point). `leios_key_public`/`leios_key_possession_proof` mirror `pool`'s columns of the same names for this specific registration (see above). Validation resolves active and deferred ownership by `leios_key_public`; a different proof for the same public key does not create a distinct claim. `leios_key_registration_age_unknown` marks Leios key material imported without its on-chain registration slot; the import slot must not restart the protocol TTL. `leios_key_registration_epoch` is the ledger's `BlsKeyState` registered-in epoch. A live registration carrying a `leios_key` writes it from cardano-ledger's POOL and POOLREAP rules, reading only the key state active in the transaction's epoch from rows already stored (the current parameters of the pool's latest snapshot import in that epoch when there is one, because an import replaces the pool state where it lands, and otherwise the pool's latest registration before the epoch, or the epoch's first registration when the pool was reaped before the epoch or is new in it) and the latest retirement. The read of the latest registration before the epoch is an index seek plus the rows one epoch-opening block's closure added, so it does not grow with the pool's registrations in the epoch; the lookups of the latest snapshot import in the epoch and of the latest retirement still read the pool's registrations since the epoch started and its retirements, because no index orders those by position. Nothing is kept outside the rows, so rollback has nothing to undo beyond the deleted rows: the transaction's epoch for a pool that is not registered, the original epoch for a re-registration with an identical key (public key and proof) as the active one, and the epoch after the transaction's for a different key or a key added to a keyless pool, or two epochs after it in Dijkstra, whose POOLUPDATE adopts the key after SNAP so its first Mark snapshot is one boundary later; a snapshot's staged key takes the same offset from the import's epoch. It stays NULL for registrations without a `leios_key`, and for a registration whose epoch cannot be placed in the epoch table; one that keeps an imported key of unknown age is written with NULL and `leios_key_registration_age_unknown` set. Migration `v27` marks existing imported registrations that have no source certificate (NULL or zero ID) and a nonzero synthetic slot. Genesis staking replay reuses the existing slot-0 row and replaces its owner/relay children from the immutable genesis configuration, making startup repair a partially-written genesis registration instead of inserting children against a missing parent. This behavior is covered by the SQLite metadata contract suite. Nullable `metadata_present` records whether the certificate carried pool metadata, which the ledger allows with an empty URL and an empty hash; it is NULL for rows written before migration `pool-relay-port-metadata-presence`, and `PoolRegistration.HasMetadata` then infers presence from a non-empty `metadata_url` or `metadata_hash`; with both empty the presence is unknown (see the migration note). |
| `pool_registration_owner` | `id`, `pool_registration_id`, `pool_id`, `key_hash` | PK `id`; indexes `pool_registration_id`, `pool_id` | Owners for a pool registration. Join `pool_registration_id -> pool_registration.id`; `pool_id -> pool.id`. `MetadataStore.HasPoolRegistrationByStakeCredential(credentialTag, stakingKey)` reports whether any retained pool registration names a stake credential: as its reward account (`pool_registration.reward_account` with a matching `reward_account_credential_tag`) or, for a key credential (tag 0), as an owner here; owners are always key hashes, so a script credential is checked against reward accounts only. Blockfrost serves an account for every stake address a pool registration names, even one never registered and never seen in an output, so the Blockfrost account endpoints ask this after an account and output lookup both miss. Neither `reward_account` nor `key_hash` is indexed: both tables hold one row per pool certificate, a few thousand rows on Preview and Preprod, where a miss reads them in under 10 ms. |
| `pool_registration_relay` | `id`, `pool_registration_id`, `pool_id`, `relay_type`, `ipv4`, `ipv6`, `hostname`, `port`, `port_present` | PK `id`; indexes `pool_registration_id`, `pool_id` | Relay addresses and their on-chain constructor for a pool registration. Chain certificates and ledger-state snapshot imports both record `relay_type`, and every read that rebuilds a ledger relay (pool registrations and current pool state, through `PoolRegistrationRelay.LedgerRelay`) takes the constructor from it, because a single-host name relay without a port has the same fields as a multi-host name relay. Ledger peer reads (`GetLedgerPeerSnapshot` and the pool relay provider) map the fields to access points without it: the reference node treats a host name without a port as an SRV domain under either constructor. It is NULL for pre-v38 rows and for relays imported from a ledger-state snapshot before imports recorded it; those rows retain field-based inference, which reads a host name without a port as a multi-host name. `GetActivePoolRelays` joins `pool` and returns each row with its pool's key hash in the transient `PoolRegistrationRelay.PoolKeyHash` field, which is not a stored column. `ipv4` and `ipv6` hold the address in standard network byte order. The ledger writes IPv6 as four little-endian 32-bit words, so decoding a chain certificate or importing a ledger-state snapshot swaps each word, and encoding a relay swaps it back; IPv4 needs no swap. Migration 62 (`pool-relay-ipv6-network-order`) applies that swap once to every `ipv6` value stored in wire order before it, skipping genesis registrations (certificate ID zero at slot zero), whose text-parsed addresses were already in network order. Nullable `port_present` records whether the relay carried a port, which the ledger allows to be 0; it is NULL for rows written before migration `pool-relay-port-metadata-presence`, and `PoolRegistrationRelay.HasPort` then infers presence from a non-zero `port`; a port-0 row that is not a multi-host name relay has an unknown presence (see the migration note). |
| `pool_retirement` | `id`, `pool_id`, `pool_key_hash`, `certificate_id`, `epoch`, `added_slot` | PK `id`; indexes `pool_id`, `pool_key_hash`, `certificate_id`, `added_slot`, `idx_pool_retirement_epoch` `(epoch)` (schema version 68; finds the pools whose retirement targets an epoch, so the retiring and retired lists rank only those pools) | Pool retirement certificate. Synthetic retirements written by a Mithril v2 catch-up (reconcile) or by the initial Mithril bootstrap import have `certificate_id = 0` and no `certs` row (`added_slot` is the catch-up or snapshot point; `epoch` is that same point except for the pending-retirement case below, where it is a future epoch); joins on `certificate_id` must be LEFT JOINs to keep them visible, and active-pool queries rank them ahead of certificate-backed rows at the same slot. The bootstrap case covers a pool that appears in the imported active pool distribution (`pool_stake_snapshot` `"actv"`) but is absent from the certified live pool params: it retired at the snapshot's epoch boundary yet still leads the current epoch's already-fixed schedule, so the import synthesizes a `pool`/`pool_registration` pair carrying only its pool key hash and pool-distr `vrf_key_hash` (pledge/cost/margin/reward-account left zero) plus this retirement tombstone. That keeps the producer resolvable via `GetPool(includeInactive=true)` for the header VRF-key binding check while the tombstone excludes it from active-pool and stake queries. Imported reward seeding separately intersects its shared registration fallback with each target snapshot's positive-stake delegated pool keys before the target snapshot's complete parameters overlay it. A synthesized pool that belongs only to another snapshot therefore cannot leak into this epoch's reward inputs, while an actually referenced pool remains subject to the all-or-nothing reconciliation gate if neither source supplies complete economics. This matches how a genesis-synced node retains a retired pool without treating it as active. The bootstrap import writes a second, distinct kind of `certificate_id = 0` row for a pool the snapshot shows as *pending* retirement: the PState `retiring` map schedules a live pool to retire at a later epoch, so the row carries that future `epoch` while the pool keeps its `pool_registration` economics and its `deposit_held`, and continues to earn rewards and lead slots until the boundary refunds it. Dropping these rows leaves the node holding a deposit the network has already refunded to the pool's reward account, so the two ledgers disagree about that account's balance. |
| `pool_current_state` | `pool_id`, `horizon_slot` | PK `pool_id`; FK `pool_id -> pool.id` ON DELETE CASCADE | One row per pool with certificate history. `horizon_slot` is the start of the epoch eight epochs before the newest epoch row when the pool's rows were last written (zero when the epoch table is shorter). Its events are in `pool_current_event`. |
| `pool_current_event` | `pool_id`, `kind`, `event_rank`, `event_id`, `effective_slot`, `added_slot`, `synthetic`, `block_index`, `cert_index`, `registration_index`, `epoch` | PK `(pool_id, kind, event_rank)`; FK `pool_id -> pool.id` ON DELETE CASCADE | The part of a pool's certificate history that answers `GetPoolRegistrationsEffectiveForEpoch`: every registration (`kind` 0) and retirement (`kind` 1) with `effective_slot >= horizon_slot` plus the newest of each kind below it, `event_rank` 0 being the newest of its kind under the history ranking: `effective_slot` (the Leios closure context slot of the certificate's transaction when there is one, else `added_slot`), `added_slot`, the synthetic-retirement flag `synthetic` (`certificate_id = 0`), `block_index`, `cert_index`, then `registration_index` and id. `event_id` is the `pool_registration` or `pool_retirement` id; `epoch` is a retirement's target epoch. The newest rows are Haskell's current parameters and their pending registration and retirement; the older ones serve a lookup for an epoch that began before the newest events. The lookup selects, over the stored events and with the history's comparisons, the newest registration before `epochStartSlot` against the newest retirement before it (a retirement counts only when its `epoch` is at most the ended epoch, and wins an equal position), then the earliest registration in `[epochStartSlot, snapshotSlot]` for a pool left with no registration or with the retirement ahead. That is exact for every `epochStartSlot >= horizon_slot`; an earlier start is ranked from `pool_registration` and `pool_retirement`, because the rows no longer hold the events between the horizon and it. Both tables are derived and maintained, never checked on read: every statement that adds or removes a `pool_registration` or `pool_retirement` row, or changes a key they are ranked by, recomputes the affected pools' rows from the history in the same transaction (certificate apply and replay, `ImportPool`, `RetirePools`, a Leios closure context write, and the rollback statements `DeleteCertificatesAfterSlot` and `DeleteTransactionsAfterSlot`; a pool a rollback deletes takes its rows with it through the foreign key). Recomputing, rather than patching, makes the rows independent of the order a rollback's statements run in. A write to the history tables that does not refresh the rows leaves them stale and the lookup does not notice; a pool without rows has no registration. Read paths are keyed lookups on `pool`, `pool_current_state` and `pool_current_event`, then `pool_registration` by id for the chosen registration's parameters, owners and relays. Without a caller transaction, `GetPoolRegistrationsEffectiveForEpoch`, `GetPoolRegistrationsAppliedEffectiveForEpoch`, `GetPoolRegistrationsAppliedAtSlot` and `GetPoolStatus` run their statements in one read transaction, so a rollback committing between the row lookup and a later statement cannot remove a pool the lookup selected or pair its events with a different tip. `GetPoolRegistrationsEffectiveForEpoch` answers from the rows for an `epochStartSlot >= horizon_slot`, and `GetPoolRegistrationsAppliedAtSlot` (the newest registration whose effective slot is at or before the slot and whose `added_slot` is at or before the applied slot, or of any `added_slot` without an applied bound) for a `slot >= horizon_slot`; when `GetPoolRegistrationsAppliedAtSlot` excludes the one registration a row keeps below its horizon, because a Leios closure added it after the slot, an older one the row dropped may be the answer, so that pool is ranked from history too, and `GetPoolRegistrationsAppliedEffectiveForEpoch` (the same selection over the certificates added at or before `snapshotSlot`) does the same for the registration or retirement a row keeps below its horizon; a pool whose horizon is later than the requested start or slot is ranked from `pool_registration` and `pool_retirement` instead, which only reward recovery, repair and import reach. `GetPoolStatus` reads the `pool` row and the `event_rank` 0 row of each kind, which every row keeps whatever its horizon, so it reads no history at all: the pool is active when it has a registration and its newest certificate is not a retirement whose epoch is at most the tip's epoch, and the pending retirement is that newest retirement's epoch unless a registration outranks it. The newest certificate in chain position wins, as in the POOL rule: a retirement replaces the pending one (`psRetiring` insert) whatever its epoch, and a registration deletes it. `LedgerView.PoolCurrentState` (and through it the BLS state overlay), `LatestOpCertSequence` and `PoolRegistrationVRFKeyHash` use these three queries and no other pool read. `LedgerView.PoolPendingParameters` pairs `GetPoolRegistrationsEffectiveForEpoch` with the newest registration `GetPool` returns, and reports that registration when it was added in the current epoch after the effective one; for registrations in one slot, whose effective row carries no certificate order, it reports the newest row only when its parameters differ from the effective row's. The reported certificate keeps the row's reward account credential type and Leios key. They read through the LedgerDB, which answers `GetPoolStatus` from the live UTxO set's pool events; the LedgerDB keeps no pool-history tables, so its writers skip the refresh. The ranking differs from the history-order `GetPool` only where position is defined differently: a certificate whose transaction has a Leios closure context ranks by the context slot, and a synthetic retirement outranks a registration of the same slot. Migration `v67` creates both tables and backfills them from history in pool-id pages. |
| `pool_opcert_sequence` | `id`, `pool_key_hash`, `slot`, `sequence` | PK `id`; unique `(pool_key_hash, slot)`; index `slot`; index `(pool_key_hash, sequence)` | Observed operational certificate sequence by slot. Writes are first-write-wins for `(pool_key_hash, slot)`: replaying the same counter succeeds, while a different counter returns an `opcert counter conflict` error and rolls back the block-apply transaction. Read before write inside the block-apply transaction to enforce inbound opcert counter monotonicity; per-slot rows let rollback drop entries past the rollback slot and recompute `pool.latest_op_cert_sequence`. Trusted replay queues these observations in its metadata accumulator, inserts them in parameter-bounded batches, checks every duplicate against the stored sequence, and advances each pool's denormalized maximum before commit. Its in-memory counter view stages reads and advances per database transaction, promoting them only after commit. Fresh bulk loads may defer the `(pool_key_hash, sequence)` index and rebuild it before success; the `slot` index stays resident because the epoch block counts read it during a replay, and ordinary writes keep both resident. A Mithril restore imports the certified HeaderState counter map at its trusted tip; validation selects observations strictly after that boundary, falls back to the certified row at the boundary, and ignores stale pre-boundary rows. A pool with neither is absent from the certified map and is validated against a zero baseline, but only when some row exists at the boundary slot (`PoolOpCertSequencesExistAtSlot`): a database restored before the map was persisted has none there, and the read fails with a rebootstrap error rather than treating an unknown counter as zero. Those imported rows are counters, not blocks — a bootstrap applies no block at or below its anchor, and one slot cannot hold a block from every pool — so `CountPoolBlocksInSlotRange` and `GetPoolBlockIssuersInSlotRange`, the two readers that mean "blocks minted", raise their start slot past the recorded `mithril_ledger_slot` before reading. Without that they credit every pool holding a certified counter with a block it never minted and inflate the epoch total by the size of the pool set, which reaches pool reward performance, the `reward_pool_input` counts seeded at the epoch boundary, and Blockfrost `blocks_minted`. `CountPoolBlocksByPoolInSlotRange` returns the same per-pool counts without the network-wide total, which over a pool's lifetime ranges the `slot` index across every block (140 ms warm on Preprod, 5.5 million rows); `database.CountPoolBlocksLifetime` uses it. `LatestPoolOpCertSequenceAtOrBefore` uses the same rows to provide Leios announcement validation with the highest issuer counter no later than the selected chain's immutable-tip slot; absence by that bound is distinct from counter zero and classifies the dangling announcement as stale. `LatestPoolOpCertSequenceInRange` reads inclusive slot bounds for a peer candidate fork; basing its counter state at the common ancestor excludes a later operational-certificate rotation on the selected chain. `LatestPoolOpCertSequenceAfter`, `LatestPoolOpCertSequenceAtOrBefore`, and `LatestPoolOpCertSequenceInRange` select a lone `MAX(sequence)` and write the slot bound as `+slot`, so SQLite descends `(pool_key_hash, sequence)` from the pool's highest counter and stops at the first row inside the bound instead of ranging over `(pool_key_hash, slot)`. Counters rise with slot, so the cost is the pool's rows above the bound: small for the near-tip, immutable-tip, and Mithril-boundary slots these callers pass, linear for a slot deep in history. PostgreSQL takes the same backward index scan; MySQL discards the unary plus and aggregates every row of the pool. Reward calculation can read the ordered raw issuer rows for an ended epoch and exclude TPraos overlay slots before deriving pool performance. Raising the start slot removes the imported counter rows, but it leaves no blocks at all for an epoch that ended below the anchor; `imported_pool_block_count` is the positive record of what those epochs actually minted. `LatestPoolOpCertSequences` reduces the whole table to one highest `sequence` per `pool_key_hash` (`GROUP BY pool_key_hash`) for the `GetChainDepState` query, and `LatestPoolOpCertSequencesAtOrBefore(slot)` answers the same question at an acquired point. A slot filter cannot use the `(pool_key_hash, sequence)` index, so it starts from the unbounded result and recomputes only the pools with a row after `slot` (`PoolOpCertSequencesChangedAfterSQL`, a range of the `slot` index; then `PoolOpCertSequenceAtOrBeforeSQL` per pool, a range of the unique `(pool_key_hash, slot)` index). For the unbounded read, because the table is keyed by issuer rather than joined to `pool`, that set includes cold keys whose pool has left the active set, which is what the chain still enforces against. That aggregate has no slot bound available to narrow it — the table takes a row per block minted, is pruned only by rollback, and holds nothing above the tip — so `(pool_key_hash, sequence)` exists to serve it from an index alone: SQLite and PostgreSQL fold it without reading a table row, and MySQL can skip through the index a pool at a time. It is declared by migration `v1alpha1`. The cost is one further index maintained per minted block. At the SQL boundary the store flips bit 63 of every counter. This order-preserving mapping sends `0` to `MinInt64` and `MaxUint64` to `MaxInt64`, so `MAX(sequence)`, the denormalized maximum guard, and the composite index preserve unsigned ledger ordering on signed database columns. Migration `v49` applies the same shift to legacy nonnegative rows. |

Migration v43 adds `registration_index` to pool registrations and includes
it in their unique identity alongside pool, slot, and certificate. MySQL
creates the replacement index before dropping the old index so the pool
foreign key remains indexed throughout the migration.

Pool validation reads `pool_registration` history in two views. The current
view selects the latest registration before the epoch boundary, or the pool's
first registration when the pool first appears during the epoch. The future
view selects the latest same-epoch re-registration and excludes that immediate
first registration. This keeps the effective and deferred VRF-key indexes
separate while using the same retirement precedence for both.

The `pool_opcert_sequence` row is also covered by rollback, which removes
observations after its target, then recomputes `pool.latest_op_cert_sequence` from the
remaining history. This lets replay record a new counter at a slot previously
written by discarded local state while preserving the first-write-wins rule
for a surviving `(pool_key_hash, slot)` row.

### DReps, Governance, and Committee

DRep deregistration journals and clears active accounts' current forward vote
delegations at protocol version 10 and later. The current account target is
authoritative even when historical API replay left a stale or missing reverse
membership; the deregistered DRep's reverse memberships are still closed at the
certificate slot. Protocol version 9 retains its reverse-membership-based
clearing behavior.

DRep activity updates reject epoch-plus-inactivity overflow before addition and
reject activity or expiry values outside the signed SQL integer domain. Rejected
updates preserve the previous activity and expiry epochs.

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `drep` | `id`, `credential_tag`, `credential`, `anchor_url`, `anchor_hash`, `added_slot`, `last_activity_epoch`, `expiry_epoch`, `active` | PK `id`; unique `(credential_tag, credential)`; indexes `added_slot`, `last_activity_epoch`, `expiry_epoch`, `active` | Current DRep state. `credential_tag`: 0 key-hash, 1 script-hash. The composite unique key distinguishes same-hash key and script DReps. The `active` index supports reconcile scans for live DReps. Activity updates set `last_activity_epoch` and `expiry_epoch` from the containing epoch and active protocol parameters; expiry changes and dormant-boundary extensions are rollbackable; a dormant boundary extends and journals every active non-zero expiry with one statement per table. PV9 registration uses accumulated dormant epochs. Mithril imports carry snapshot expiry and dormancy state but do not provide last-activity epochs; imported rows therefore retain `last_activity_epoch = 0`. `expiry_epoch = 0` means unset and is exempt from expiry by both `drepActiveAtEpoch` (`ledger/governance/epoch.go`) and the expiry sweep, whose predicate is `expiry_epoch > 0 AND expiry_epoch <= ?`; a Mithril import therefore carries `expiry_epoch` from the snapshot `DRepState` (`ledgerstate.importDReps`), since leaving it unset would hold every imported DRep in `countActiveDReps` and inflate the ratification quorum denominator. `last_activity_epoch` is not carried by the import and imported rows are written `active = 1`. `drep_expiry_history` journals activity/expiry values by effective slot; `drep_dormancy_state/history` tracks consecutive no-proposal epochs for PV9 registration, and proposal resets happen before certificates. `drep_delegator` tracks rollbackable stake-credential membership for each DRep, including snapshot-imported reverse sets.
| `drep_expiry_history` | `id`, `credential_tag`, `credential`, `added_slot`, `last_activity_epoch`, `expiry_epoch` | PK `id`; unique `(credential_tag, credential, added_slot)`; index `added_slot` | Canonical per-slot journal for activity and expiry values. Rollback and point-in-time DRep reads restore the latest surviving row. Migration v37 seeds the current value at the latest known DRep event. |
| `drep_expiry_epoch_event` | `added_slot` | PK `added_slot` | Idempotence marker for each dormant DRep expiry extension at an empty-proposal epoch boundary. |
| `drep_dormancy_state` | `id`, `dormant_epochs` | PK `id` (singleton row id 1) | Consecutive epoch count with no governance proposals, used for PV9 registration expiry. |
| `drep_dormancy_history` | `id`, `added_slot`, `previous_dormant_epochs` | PK `id`; index `added_slot` | Previous counter values for boundary increments and proposal resets, replayed in reverse during rollback. |
| `drep_delegator` | `id`, `drep_credential_tag`, `drep_credential`, `stake_credential_tag`, `stake_credential`, `added_slot`, `removed_slot` | PK `id`; indexes `(drep_credential_tag, drep_credential, removed_slot)`, `(added_slot, removed_slot)` | Rollbackable reverse membership from registered DReps to stake credentials, including the reverse set imported from cert-state snapshots. |
| `registration_drep` | `id`, `credential_tag`, `drep_credential`, `anchor_url`, `anchor_hash`, `certificate_id`, `added_slot`, `deposit_amount` | PK `id`; unique `(credential_tag, drep_credential, added_slot)`; index `certificate_id` | DRep registration certificate. `credential_tag` mirrors `drep.credential_tag` for the registered DRep. |
| `deregistration_drep` | `id`, `credential_tag`, `drep_credential`, `certificate_id`, `added_slot`, `deposit_amount` | PK `id`; indexes `(credential_tag, drep_credential)`, `certificate_id`, `added_slot` | DRep deregistration certificate. |
| `update_drep` | `id`, `credential_tag`, `credential`, `anchor_url`, `anchor_hash`, `certificate_id`, `added_slot` | PK `id`; indexes `(credential_tag, credential)`, `certificate_id`, `added_slot` | DRep update certificate. |
| `governance_proposal` | `id`, `tx_hash`, `action_index`, `action_type`, `proposed_epoch`, `expires_epoch`, `parent_tx_hash`, `parent_action_idx`, `enacted_epoch`, `enacted_slot`, `ratified_epoch`, `ratified_slot`, `policy_hash`, `anchor_url`, `anchor_hash`, `deposit`, `return_address`, `gov_action_cbor`, `expired_epoch`, `expired_slot`, `added_slot`, `deleted_slot` | PK `id`; unique `(tx_hash, action_index)`; composite `(parent_tx_hash, parent_action_idx)` (`idx_gov_proposal_parent`); indexes action type, epochs, lifecycle slots, `added_slot`, `deleted_slot` | Governance action lifecycle. The ledger writes a row only for a proposal that passes the era's proposal rule: its persistence re-applies that rule to a ParameterChange, so values rejected by the active era and protocol-version rule leave no row on the ledger's replay or gap-block processing, even where transaction validation is skipped. The IndexerDB replays from genesis with the ledger's expiry and drop boundaries; it does not re-apply the proposal rule to blocks the chain accepted, so it stores every proposal the chain holds. Ledger-state snapshot import writes the snapshot's proposal rows without running the rule. During a catch-up reconcile, a proposal still present in the local Conway proposal set but absent from the newer snapshot is soft-deleted at the snapshot tip so ratification, parent checks, and deposit refunds cannot consume stale state. Votes join by `governance_vote.proposal_id`. `gov_action_cbor` stores the era-specific GovAction CBOR used for enactment and transaction validation; replay may rewrite ratified parameter-change actions at an era boundary, such as Conway to Dijkstra, so old databases should be rebuilt from chain data when this encoding changes. A parameter change keeps its parameter update's submitted bytes, so an update that sets the cost models to the empty map stays distinct from one that leaves them unset; rows written before that rule lost such an update and need a rebuild to recover it. `expires_epoch` is inclusive; validation derives its final slot from the proposal epoch's start and epoch length. The ledger view exposes rows without `enacted_epoch` or a `governance_proposal_drop` row as members of the Conway proposals set -- an expired action stays a member, and may still be named as a parent or refused a vote by its expiry epoch, until the boundary that drops it -- while the latest enacted rows for the four CIP-1694 purposes are exposed separately as purpose roots. Same-boundary epoch replay reads proposals whose `enacted_epoch/enacted_slot` or `expired_epoch/expired_slot` already match the boundary to restore treasury/reward side effects after stake reward pot reset. `expired_epoch`/`expired_slot` mark a proposal ineligible; they do not by themselves refund its deposit -- see `governance_proposal_drop`. They mark every removed proposal, including a sibling or descendant of an enacted action and a descendant of an expired one; only a mark after `expires_epoch` records an expiry in the ledger's sense (`GovernanceProposal.LedgerExpiredEpoch`), which is what the Blockfrost `expired_epoch` reports. |
| `governance_proposal_order` | `proposal_id`, `tx_index` | PK `proposal_id` | Companion table recording a proposal's position in Conway submission order within its `added_slot`: the transaction's index in its block, or for a proposal imported from a ledger-state snapshot, its position in the snapshot's proposal sequence (all proposals of one epoch share that epoch's anchor slot). RATIFY and ENACT reads order equal-slot proposals by it, then by `action_index`. A companion table for the same reason as `governance_proposal_drop`. FK `proposal_id` references `governance_proposal.id` with cascade deletion, and `DeleteGovernanceProposalsAfterSlot` also deletes the rows of the proposals it removes explicitly. `SetGovernanceProposal` writes the row only when the caller supplies a position, so rewriting a loaded proposal without one keeps the stored position. The v33 migration backfills rows from each proposal's stored `transaction.block_index`; a proposal without a stored transaction (one imported before v33) has no row and keeps the pre-v33 `tx_hash` order until it leaves the proposal set, or until the database is rebuilt from a fresh import. |
| `governance_proposal_drop` | `proposal_id`, `dropped_epoch`, `dropped_slot` | PK `proposal_id`; indexes `dropped_epoch`, `dropped_slot` | Companion table recording when an expired proposal's deposit was actually returned and the proposal reached final consideration. cardano-ledger does not refund an expired action's deposit in the same epoch it is marked expired -- that happens one full epoch later, the same one-epoch delay ratification has before enactment. A separate table rather than columns on `governance_proposal` avoids widening a table v16 (`governance-proposal-optional-anchor`) already rebuilds via rename-and-recreate with an unqualified `SELECT *`, which cannot tolerate columns added after it. FK `proposal_id` references `governance_proposal.id` with cascade deletion. A row's absence means the proposal, if expired, is still awaiting its drop. The v17 backfill stamps every proposal an upgraded database had already expired, because the pre-v17 tick refunded at expiry; without it the new drop step would return each of those deposits a second time at the first boundary after the upgrade. |
| `governance_proposal_ratification_history` | `id`, `proposal_id`, `transition_slot`, `ratified_epoch`, `ratified_slot` | PK `id`; indexes `transition_slot`, `(proposal_id, transition_slot, id)` | Rollback journal for proposal ratification lifecycle. A paired epoch/slot records ratification; NULL marker values record an explicit return to pending. FK `proposal_id` references `governance_proposal.id` with cascade deletion. Rollback deletes transitions above the target and restores the latest remaining state, with `id` breaking ties between transitions at the same slot. |
| `governance_ratify_tally` | `id`, `epoch`, `boundary_slot`, `proposal_id`, `evaluation_order`, `evaluated`, `accepted`, `reason`, and for each of `drep`, `spo` and `cc`: `<group>_yes`, `<group>_no`, `<group>_abstain`, `<group>_denominator`, `<group>_threshold`, `<group>_met` | PK `id`; unique `(epoch, proposal_id)`; indexes `(proposal_id, epoch)`, `boundary_slot` | IndexerDB-only record of RATIFY at each boundary: one row per proposal active at the boundary that opens `epoch`, in RATIFY's priority order (`evaluation_order`). DRep and SPO columns are lovelace and `cc_*` count committee members; a group's `_denominator` is its active total less its abstentions, the divisor of its yes ratio. `evaluated` is whether RATIFY held the proposal to its thresholds. For one it did, `_threshold` is the reduced fraction the group's yes ratio was held to (`67/100`), NULL when the group does not gate the action (no threshold for the action type, the DRep threshold during bootstrap, the committee for NoConfidence and UpdateCommittee), and `_met` is the group's approval. RATIFY does not evaluate a proposal whose parent is not its purpose's enacted root, one whose action does not decode, or any proposal after an accepted delaying action; such a row carries the tally the votes give, NULL thresholds and `_met`, and the reason in `reason`. `accepted` is whether RATIFY accepted the proposal, which also needs its enactment precondition to hold; `reason` is empty when it did, and otherwise RATIFY's failure reason, the failed precondition, or why it was not evaluated. Written by the deriver for every Conway-or-later boundary, in the transaction that crosses it; deriving a boundary again replaces the epoch's rows. `proposal_id` is `governance_proposal.id`, without a foreign key: every boundary that tallied a proposal is after the proposal's `added_slot`, so a rollback that removes the proposal removes its tallies too. A rollback deletes the rows whose `boundary_slot` is after its target (`metadata.FactTables`). |
| `governance_vote` | `id`, `proposal_id`, `voter_type`, `voter_credential_tag`, `voter_credential`, `vote`, `anchor_url`, `anchor_hash`, `added_slot`, `vote_updated_slot`, `deleted_slot` | PK `id`; unique `(proposal_id, voter_type, voter_credential_tag, voter_credential)`; indexes proposal/voter/lifecycle slots | Vote on a governance proposal. `voter_type`: 0 committee, 1 DRep, 2 SPO. `voter_credential_tag`: 0 key hash, 1 script hash for committee/DRep voters; 0 for SPO key hashes. `vote`: 0 No, 1 Yes, 2 Abstain. `SetGovernanceVote` upserts by the unique voter/proposal key, so a replaced vote overwrites `vote`/`anchor_url`/`anchor_hash`/`vote_updated_slot` in place; `governance_vote_history` is what lets rollback recover the value that predated a replacement. Ledger-state snapshot import writes each proposal's votes from its `GovActionState`, without anchors, since the snapshot records none and no cast slot: a vote the DRep pulser's epoch-start snapshot holds with the same value is dated with its proposal's `added_slot`; one cast or changed within the imported epoch gets the epoch's start slot as `vote_updated_slot` (and as `added_slot` when it is new in that epoch); and a vote the epoch-start snapshot holds that the proposal no longer does is written with `deleted_slot` at the epoch's start. A catch-up import also soft-deletes each stored live vote on an imported proposal that neither the proposal nor the epoch-start snapshot holds, as a DRep deregistration leaves its votes: one whose last change precedes the imported epoch gets `deleted_slot` at the slot before the epoch's start, since a vote deleted at the start slot was still held at the boundary, and one changed within the epoch gets the snapshot tip. |
| `governance_vote_history` | `id`, `vote_id`, `transition_slot`, `vote`, `anchor_url`, `anchor_hash`, `tx_hash`, `cert_index`, `deleted` | PK `id`; indexes `transition_slot`, `(vote_id, transition_slot, id)` | Rollback journal for vote replacement, mirroring `governance_proposal_ratification_history`'s pattern. `SetGovernanceVote` appends a row here for every cast located by its transaction (`tx_hash`, and `cert_index`, the procedure's position among the voter's own procedures in it; migration v48), skipping one whose `(vote_id, tx_hash, cert_index)` is already recorded so a replayed block adds nothing, and for a write without that position only when the effective `vote`/`anchor_url`/`anchor_hash` changes, including a voter's first cast, keyed by the slot the new value took effect (`vote_updated_slot`, falling back to `added_slot` on a first cast). FK `vote_id` references `governance_vote.id` with cascade deletion, so a vote created after the rollback target is removed along with its own history. For a vote that existed before the rollback target but was later replaced, rollback restores `vote`/`anchor_url`/`anchor_hash`/`vote_updated_slot` from the latest surviving history entry (`transition_slot` at or before the target) rather than deleting the row outright -- the prior behavior lost the vote entirely when a rollback landed between two replacements, since the row itself carries only the current value. `deleted` marks a deletion entry written when a DRep deregistration soft-deletes the vote (migration v66). Migration `v22` backfills one history row per pre-existing vote from its current value; a replacement that happened before the upgrade cannot be reconstructed, matching `v6`'s ratification-history backfill limitation. A vote whose only surviving history is that single backfilled row, if a rollback deletes it, has no history left to restore from; rollback falls back to deleting that vote outright (the pre-history behavior) instead of writing `NULL` into `vote`'s `NOT NULL` column. |
| `constitution` | `id`, `anchor_url`, `anchor_hash`, `policy_hash`, `added_slot`, `deleted_slot` | PK `id`; unique `added_slot`; index `deleted_slot` | Current or historical constitution references. |
| `committee_member` | `id`, `cold_credential_tag`, `cold_cred_hash`, `expires_epoch`, `term_start_slot`, `term_start_slot_set`, `added_slot`, `deleted_slot` | PK `id`; unique `(cold_credential_tag, cold_cred_hash, added_slot)`; indexes `added_slot`, `deleted_slot` | Snapshot-imported and enacted committee state. Credential tag 0 is a key hash and 1 is a script hash. `term_start_slot` bounds the authorization and resignation certificates that apply to this membership term; `term_start_slot_set` preserves an explicit slot-zero start. An `UpdateCommittee` enactment preserves the existing `term_start_slot` of a credential that is already a seated member and stamps a fresh one only for a credential new to the committee or rejoining after removal: the later of the proposal's `added_slot` and the first slot of the epoch the enactment boundary closes, because cardano-ledger drops a non-member's committee state at each epoch boundary. Migration v44 repairs renewal rows written before this rule; a new or rejoining member's term written before the epoch-boundary rule still needs a resync. Re-election creates a new historical row; soft deletion and rollback match the full tagged identity and mutation slot. |
| `committee_quorum` | `id`, `quorum`, `added_slot` | PK `id`; unique `added_slot` | Enacted committee quorum threshold. `quorum` is stored through `types.Rat`; zero is a valid threshold, while SQL NULL marks a cleared quorum. Migration v23 converts legacy zero clear markers to NULL. |
| `auth_committee_hot` | `id`, `cold_credential_tag`, `cold_credential`, `hot_credential_tag`, `host_credential`, `certificate_id`, `added_slot` | PK `id`; indexes tagged cold identity and newest-first prune order, tagged hot identity, `certificate_id`, `added_slot` | Committee hot-credential authorization certificate. The SQL column is `host_credential` for backward compatibility. Resolution selects the latest authorization no earlier than the active member's `term_start_slot` and suppresses it after a resignation in that term. For a cold credential that is not seated, `GetCommitteeHotAuthorizationsSince` returns its latest authorization only when that row is at or after the given slot; the ledger passes the current epoch's first slot and suppresses the authorization after a later resignation. Superseded rows older than the rollback window are pruned on write outside API storage mode; see Committee Hot-Key Authorization Retention. |
| `resign_committee_cold` | `id`, `cold_credential_tag`, `cold_credential`, `anchor_url`, `anchor_hash`, `certificate_id`, `added_slot` | PK `id`; indexes tagged cold identity, `certificate_id`, `added_slot` | Committee cold-credential resignation certificate. A resignation is authoritative even when no earlier authorization row exists and is permanent for that membership term. Removal followed by re-election starts a new term; historical rows remain available for rollback. |

When an enacted treasury withdrawal credits a proposal return account that also
receives a deposit refund at the same boundary, `account_reward_delta` records
separate event discriminators for the withdrawal and refund so both credits
remain distinct and rollbackable.

Snapshot governance import preserves the completed pulser's expired action IDs
as `governance_proposal.expired_epoch` and `expired_slot` at the snapshot's epoch
anchor. Matching proposals remain members until the next boundary writes their
`governance_proposal_drop` row and refunds the deposit. The importer does not
infer the verdict epoch from the proposal's `expires_epoch`, and does not defer
an already-recorded verdict until another ratification pass. Invalid expired
sets reject the import before any phase writes; an empty set is valid.

### Off-chain Metadata Cache

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `offchain_metadata` | `id`, `source_type`, `url`, `hash`, `status`, `content_type`, `content`, `body_hash`, `last_error`, `last_http_status`, `fetch_attempts`, `fetched_at`, `next_fetch_after`, `created_at`, `updated_at` | PK `id`; unique `(source_type, url, hash)`; index `(status, next_fetch_after)` | Best-effort cache for documents referenced by pool metadata URLs and governance anchors. `url` keeps the original on-chain pointer, including HTTP(S) and `ipfs://` URLs; IPFS content is fetched through a gateway. `hash` is the on-chain Blake2b-256 hash. `body_hash` is the Blake2b-256 of the fetched bytes. Only rows with `status = 'fetched'` have hash-verified, schema-valid `content`; failed rows keep retry state and diagnostics. `content_type` is normalized to `application/json`, `application/ld+json`, or `text/plain`; any other response media type is stored as `application/octet-stream` (the header is not covered by the on-chain hash). |
| `token_registry_entry` | `id`, `subject`, `name`, `ticker`, `description`, `url`, `logo`, `decimals`, `created_at`, `updated_at` | PK `id`; unique `subject`; index `updated_at` | Best-effort cache of the CIP-26 off-chain token registry, populated only in `api` storage mode with `tokenRegistry.enabled`. `subject` is the lower-case hex policy ID followed by the hex-encoded asset name, matching how registry mappings are keyed; the API builds the same string from on-chain bytes to look a row up. Backs the `metadata` field of `GET /assets/{asset}`, which is distinct from `onchain_metadata` (CIP-25/CIP-68 mint metadata read from the chain). Every property column is overwritten on each sync, so a property the upstream registry drops stops being served. `logo` is NULL unless `tokenRegistry.storeLogos` is set: base64 logos are roughly 90% of registry bytes. `decimals` is NULL when the registry declares none — 0 is a meaningful declared value and is stored as 0. `updated_at` doubles as the snapshot reconciliation stamp: it holds the timestamp of the last snapshot that carried the subject, not the last time its properties changed, and the index on it serves the post-snapshot prune. The stamp is truncated to a whole second so it round-trips identically through MySQL's fractionless `datetime`; an unrounded stamp would be stored rounded and the prune would then delete the snapshot that had just written it. Never consulted by consensus or ledger validation. |

Token registry sync stores the archive ETag, source/configuration identity, and
snapshot timestamp in `sync_state` atomically with the registry rows. The
default public-registry path does not require a signed manifest. Optional signed
mirrors also persist their manifest sequence and archive digest.


`source_type` values are `pool`, `drep`, `drep_registration`, `drep_update`,
`gov_proposal`, `gov_vote`, `constitution`, and `committee_resign`. `status`
values are `pending`, `fetched`, and `failed`.

The DRep sources (`drep`, `drep_registration`, `drep_update`) queue the same
anchor once per table that holds it, so one document can be cached under any
of them. The Blockfrost DRep reads look an anchor up under all three, take a
`fetched` row first and otherwise prefer the order above; the anchor hash
authenticates the document, so every fetched copy is the same. They read a
whole page through `GetOffchainMetadataByPointers`, one query filtered by
`source_type IN`, `hash IN` and `url IN` on the unique `(source_type, url,
hash)` index, keeping only the exact requested pairs, so other versions
republished at the same URL are never read.
`GetDrepLastCertificateAnchors` returns, for a set of DReps in one query, the
anchor of each DRep's latest `registration_drep` or `update_drep` row by chain
position (`added_slot`, block index, `cert_index`; a registration wins a tie).
The ledger clears a retired DRep's `drep` anchor; these reads show that
certificate anchor for a retired DRep instead. A re-registration without an
anchor yields an empty anchor, as in the ledger.

`token_registry_entry` is reached through three `MetadataStore` methods.
`UpsertTokenRegistryEntries` writes a batch, stamping every row with the
timestamp of the snapshot being applied; it is the only writer, called by
`internal/offchainmetadata.TokenRegistrySync`.
`PruneTokenRegistryEntriesBefore` then deletes rows older than that stamp,
which is how a subject the upstream registry has dropped stops being served —
an upsert-only sync could never retire one. It runs only after a snapshot has
applied in full, since pruning against a partial snapshot would delete live
subjects the failed run never reached. The sync passes one metadata transaction
through the snapshot stamp, every upsert batch, the prune, and the authenticated
manifest sequence, digest, validator, and source-identity writes; a limit,
signature, rollback, digest, store, state, or commit failure therefore leaves
the previously served rows and authenticated manifest state unchanged on
SQLite, PostgreSQL, and MySQL. These values use the existing `sync_state` table,
so no schema migration is required. Archive ingestion and exact compressed-byte
hashing complete into a bounded temporary staging file before that transaction
begins, so download and parsing do not hold a backend writer lock.
`GetTokenRegistryEntry` looks a subject up for the API and returns `nil`
for an unknown subject rather than an error, so the endpoint serves a null
`metadata` field. Subjects are lower-cased on both write and read, so a registry
that publishes an upper-case subject still matches a lookup built from
on-chain bytes.

The API-mode off-chain metadata fetcher discovers pointers from
`pool_registration.metadata_url`, DRep anchor rows, governance proposal/vote
anchors, constitutions, and committee resignations. Each discovery pass reads
each source table by its increasing `id` through two `sync_state` cursors, in
pages of at most 64 rows, so memory stays bounded and restarts resume without
loading the complete pointer history. `offchain-metadata-discovery-high-water:<source
type>` holds the last ID read and only moves forward; each pass reads page after
page up to the newest row present when the pass starts, saving the cursor after
every page, so appended rows are read on the next pass however many arrived.
`offchain-metadata-discovery:<source type>` rescans rows at or below that ID,
one page per pass, and wraps to zero at the end, so rows whose anchor was updated
in place (same `id`) are re-read within about `ceil(source_rows / 64)` passes;
pointer inserts are idempotent. The cache is not consensus state: rollbacks may leave old cache rows
behind, and APIs should join/cache-hit by the current on-chain `(source_type,
url, hash)` pointer.

`source_type = 'pool'` rows carry stake-pool-specific content rules that no
other source type has: the fetcher caps the read at 512 bytes (independent of
the generic `maxBytes` configuration) and, once the hash matches, validates the
body against the Cardano stake-pool metadata schema
(`internal/offchainmetadata.ValidatePoolMetadata`: required `name` <=50
characters, `description` <=255 characters, `ticker` 3-5 characters,
`homepage`). A hash-valid pool document that is oversized or fails schema
validation is persisted with `status = 'failed'` rather than `'fetched'`, with
`last_error` prefixed `response body exceeds` or `metadata decode error`
respectively, so `content` never holds oversized or schema-invalid pool
documents. Rows fetched before this validation existed and left as `status =
'fetched'` are not retroactively rewritten in place;
`api/blockfrost.NodeAdapter.PoolMetadata` re-validates `content` for
`source_type = 'pool'` fetched rows on read as a defensive fallback so
already-cached invalid documents stop being served as valid, but does not mutate
the row.

A 2xx response whose body is within the size limit and matches the anchor hash
is fetched, whatever its status code or `Content-Type`: the hash authenticates
it. A response that fails is recorded with db-sync's error, checked in
db-sync's order: a status other than 200, then the `Content-Type` header
(absent, or containing `application/json`, `application/ld+json`,
`text/plain`, `binary/octet-stream`, `application/octet-stream` or
`application/binary`, matched case-sensitively; `text/html` only when the body
starts with `{`), then the size limit, then the hash. A rejected content type
is recorded with `last_error` set to `unexpected content type: ` followed by
the header, which the Blockfrost API reports as `HTTP_RESPONSE_ERROR`.
Redirects are followed, so a shortened URL that lands on an HTML page fails on
its content type rather than on the hash.

`metadata.MetadataStore` off-chain fetch methods accept a `context.Context`.
`GetOffchainMetadataFetchBatch` claims due rows before returning them by moving
`next_fetch_after` forward for a short lease, so concurrent fetchers do not
process the same pointer unless the claim expires before a result is recorded.
The lease runs from the time each row is claimed, never ending before the
requested cutoff, so a long pass does not claim rows with an expired lease.
Each fetcher pass requests batches until no row is due at the pass's start
time, so the whole due backlog is fetched in one pass rather than one batch per
interval.

### Stake Snapshots and Rewards

| Table | Columns | Keys / indexes | Relationships and notes |
|---|---|---|---|
| `pool_stake_snapshot` | `id`, `epoch`, `snapshot_type`, `pool_key_hash`, `total_stake`, `stake_denominator`, `delegator_count`, `captured_slot`, `vrf_key_hash`, `leios_key_public`, `leios_key_possession_proof`, `leios_key_registration_epoch`, `calculation_version`, `reward_account_auto_vote`, `reward_account_auto_vote_resolved` | PK `id`; unique `(epoch, snapshot_type, pool_key_hash)` | Per-pool stake snapshots. Authoritative `"mark"` rows aggregate the transactionally maintained `reward_live_stake` rows at the exact rollover SNAP point; a capture with no usable SNAP-point read reconstructs them at `captured_slot` from historical delegation, UTxO liveness, and reward deltas instead. Migration `v55` adds nullable `vrf_key_hash`; imported active rows preserve `IndividualPoolStake.individualPoolStakeVrf`, and imported Mark/Set/Go rows preserve the VRF key in their pool parameters, so header validation uses the key frozen with the electing stake rather than the current registration after a rotation. Existing rows remain NULL and use registration history. Migration `v5` adds nullable `leios_key_public` and `leios_key_possession_proof`: SNAP copies the registration effective during the ended epoch so a later key rotation cannot change that committee; legacy rows remain NULL/keyless rather than being backfilled from current pool state. Migration `v26` adds nullable `leios_key_registration_epoch`; SNAP records the effective registration epoch when retained epoch history can establish it. If the selected effective registration is known but its age predates available epoch history, or is a Mithril-imported registration without its source slot, the snapshot retains its key bytes with a NULL registration epoch. `ledger.LedgerView.GetLeiosKeys` does not expose unknown-age keys for voting or certificate validation because the protocol TTL cannot be verified without that epoch. Mithril import preserves key bytes carried by Mark/Set/Go pool parameters and the `"actv"` `NewEpochState.pool-distr` entry even when age is unavailable; this is distinct from an absent key, but does not make the key eligible. Values remain unverified in storage; `ledger/leios` verifies the proof before using an age-eligible key. `calculation_version` identifies the stake-accounting algorithm for Mark/Set/Go rows; zero denotes pre-provenance data. Mithril-imported `"actv"` rows store the stake fraction as `total_stake / stake_denominator` for the imported epoch, one row for every pool in `pool-distr`, so a pool whose delegators hold nothing is stored at zero stake. Imported Mark/Set/Go rows likewise cover every pool with a delegator: the UTxO-HD snapshot lists only credentials with nonzero stake, so `delegator_count` is taken from the snapshot record's delegator count, which includes zero-stake delegators, and a pool whose delegators all hold none gets a zero-stake row from it. A rollback deletes every snapshot row of an epoch above the newest surviving `epoch` row. Mark snapshot refreshes atomically replace all rows for the same `(epoch, snapshot_type)` before inserting the freshly captured set, so disappeared pools cannot remain in the snapshot. `GetPoolStakeSnapshotsForPools` reads a named subset for one `(epoch, snapshot_type)` via `pool_key_hash IN (...)` on the unique key, chunked over the dialect's parameter limit (999 on SQLite, 65535 on PostgreSQL/MySQL) so a long filter costs a bounded number of statements rather than one per pool; the callers include the Leios epoch-key provider, Blockfrost `/pools/extended`, and the pool filters of the node-to-client `GetPoolDistr2` query and UTxO RPC `v1beta QueryService.ReadState`. `GetPoolStakeSnapshotsByEpochBounded` adds an ordered SQL `LIMIT` for unfiltered callers that must reject oversized snapshots before loading every row. A named pool with no row is absent from the result rather than returned at zero stake. Logical joins to `epoch.epoch_id` and `pool.pool_key_hash`. |
| `drep_stake_snapshot` | `id`, `epoch`, `drep_type`, `drep`, `amount`, `boundary_slot` | PK `id`; unique `(epoch, drep_type, drep)`; indexes `(drep_type, drep, epoch)`, `boundary_slot` | IndexerDB-only DRep stake distribution per epoch: the distribution the boundary that opens `epoch` freezes for RATIFY (`GovernanceBoundarySnapshot.DRepDistribution`), before the DRep and delegator inactivity filters the tally applies. One row per DRep with delegators, a DRep whose delegators hold nothing included at zero; `drep_type` 0/1 is the credential tag and `drep` the credential, and the predefined AlwaysAbstain (2) and AlwaysNoConfidence (3) rows have an empty `drep`. Written by the deriver for every Conway-or-later boundary, in the transaction that crosses it; deriving a boundary again replaces the epoch's rows. `drep_voting_power` holds only the current value, so this is the table for DRep voting power over time. A rollback deletes the rows whose `boundary_slot` is after its target (`metadata.FactTables`). |
| `epoch_summary` | `id`, `epoch`, `total_active_stake`, `total_pool_count`, `total_delegators`, `epoch_nonce`, `boundary_slot`, `snapshot_ready` | PK `id`; unique `epoch` | Aggregate epoch snapshot state, written by the same transaction that captures the Mark snapshot. Retained for the life of the database (see the retention note below), so it is the durable record of every epoch boundary the node captured and a missing row means the boundary was never captured. A rollback deletes the rows of every epoch above the newest surviving `epoch` row (here and in `pool_stake_snapshot`), so an epoch the selected chain no longer reached has no summary or snapshot; re-crossing a boundary upserts the row, replacing the stake/pool/delegator totals, nonce, and boundary slot; `snapshot_ready` is sticky (`snapshot_ready OR excluded.snapshot_ready`) so a later partial write cannot clear it. `GetTotalActiveStake` reads `total_active_stake` from here for `"mark"` queries whenever `snapshot_ready` is set, which keeps historical epoch totals answerable after the per-pool rows are pruned. |
| `reward_live_stake` | `id`, `credential_tag`, `staking_key`, `pool_key_hash`, `utxo_stake`, `reward_stake`, `total_stake`, `registered`, `pool_delegation_slot`, `pool_delegation_block_index`, `pool_delegation_cert_index`, `updated_slot`, `calculation_version` | PK `id`; unique `(credential_tag, staking_key)`; index `(pool_key_hash, credential_tag, staking_key)` | Live per-stake-credential aggregate maintained transactionally with UTxO, account, delegation, and reward-balance writes. `calculation_version` is set on every rebuild and incremental update. An epoch-boundary capture that reads every credential reads all registered, delegated rows through `GetLiveStakeInputsForPools` (an incremental capture reads only the changed credentials; see `GetLiveStakeInputsForPools` below): zero-stake rows contribute to Mark delegator counts, while positive rows also become `reward_stake_input`. The pool/credential index supports this ordered boundary scan without retaining the legacy index on `total_stake`. `RebuildRewardLiveStake` rewrites the table in contiguous `(credential_tag, staking_key)` key-range batches inside the caller's single transaction. It reads stake-assignment history only for keys whose account is active with a pool, so its cost is linear in the live key count and independent of the history left by deregistered keys; it logs progress with an ETA. The ledger's database keeps no such table. `HealRewardLiveStake` is the IndexerDB's startup check (see "Per-pool live stake"): it compares rows with their accounts only, without the UTxO scan, and refreshes the rows that disagree. The `(credential_tag, staking_key)` uniqueness protects the invariant that each stake credential contributes to exactly one reward aggregate and pool input. `pool_key_hash` mirrors `account.pool`, but only when `refreshRewardLiveStakeAggregate` runs for the credential, which a POOLREAP does not trigger — so `ClearDelegationsToRetiredPool` nulls it here alongside the account row, resetting `pool_delegation_slot`/`pool_delegation_block_index`/`pool_delegation_cert_index` to zero and stamping `updated_slot` with the boundary slot. Since `GetLiveStakeInputsForPools` selects on this column, leaving it behind would keep the reaped pool's delegators in the stake distribution the boundary capture reads. `updated_slot` is written on every refresh and read by nothing, so migration 59 dropped its index. A refresh that leaves `pool_key_hash` unchanged omits it from the upsert's conflict branch (`rewardLiveStakeUpsertKeepPoolQuery`, and `BatchOverlayUpdateRewardLiveStakeKeepPool` on the batch overlay path) so the pool index is not rewritten. |
| `pool_live_stake` | `pool_key_hash`, `utxo_stake`, `reward_stake`, `pending_reward`, `delegators`, `funded` | PK `pool_key_hash` (SQLite `WITHOUT ROWID`; MySQL `VARBINARY(255)`); the amounts and counts are `BIGINT` | Per-pool sums over the `reward_live_stake` rows that delegate to the pool (`registered` and a non-empty `pool_key_hash`): their `utxo_stake`, their `reward_stake`, the pending reward credits of their credentials (spendable, unguarded, unfolded `reward_account_output` rows of a credited `reward_credit_round`), their count and, as `funded`, how many of them hold a positive `utxo_stake` plus `reward_stake`, which the epoch-boundary capture reads for the reward inputs' delegator count. An empty amount counts as zero. Written in the transaction of every write that changes those inputs (see "Per-pool live stake" below), so a committed row always equals the sums over the committed rows; a pool whose delegators all left keeps a row of zeros until a POOLREAP deletes it. Read by `GetActivePoolStakeTotal`, `GetActivePoolRewardBalanceTotal` and `GetPoolLiveStakes`. IndexerDB (API) data: the ledger never reads it. Logical join to `pool.pool_key_hash`. Migrations `pool-live-stake` and `pool-live-stake-funded` (adds and backfills `funded`). |
| `pool_expiring_stake` | `pool_key_hash`, `expiration_epoch`, `utxo_stake`, `reward_stake`, `delegators`, `funded` | PK `(pool_key_hash, expiration_epoch)` | The part of each `pool_live_stake` row, pending credits excepted, held by `reward_live_stake` rows whose account has that nonzero `expiration_epoch`. A stake capture gated at epoch E subtracts the rows below E from `pool_live_stake`; it reads the unfolded credits per credential, so they are not split. A writer of `reward_live_stake` that knows the account's expiration adds the row's change under it (`addShareChange`); `trackDRepPower`, which brackets every writer of `account`, compares each touched credential's live row and expiration before and after, so a renewal, a deregistration or a deleted account moves the row (a bracket nested in another brackets the credentials the outer one does not name, as a read barrier that flushes queued stake of every credential does); `StampAllActiveAccountExpirations`, `ResetAccountExpirationActivation` and the `pool_live_stake` rebuilds recompute it; a POOLREAP deletes the pool's rows. Rows that net to zero stay. The gated read has no pool filter, so an index on `expiration_epoch` serves it. Migration `pool-expiring-stake` creates and backfills it. |
| `drep_voting_power` | `drep_type`, `drep`, `power`, `missing` | PK `(drep_type, drep)` | Per-DRep sum over active delegating accounts of `reward_live_stake.utxo_stake` (current `calculation_version` only) plus `account.reward`, keyed by the account's `drep_type` and `drep`; `drep` is empty for the predefined types 2 and 3. `missing` counts those accounts that have no `reward_live_stake` row of the current version, for which `power` holds only the reward part. An empty amount counts as zero. Migration `drep-voting-power` creates and backfills it. Every writer of `account` or `reward_live_stake` keeps it equal to that sum from Go (`database/plugin/metadata/sqlstore/drep_power.go`): a refresh of a credential's live-stake row (`applyLiveStakeDRepPower`) and a reward credit batch add their difference to a per-call batch that is written as one multi-row upsert; writers that change delegation, registration, balance or deletion (`CreateAccount`, `ImportAccount`, certificate account upserts, genesis delegation, `DeactivateAccounts`, DRep delegator clears, reward withdrawal and single credit, `RestoreAccountStateAtSlot`, `DeleteAccountRewardsAfterSlot`, overlay stake replay) bracket their writes with `trackDRepPower`, which applies the difference between each touched credential's contribution before and after, reading the accounts, live-stake rows and pending credits of a chunk of credentials in one statement each (the pending credits only in the epochs that hold an unfolded credit, found first with one seek per epoch) and counting a credential listed twice once; the `reward_live_stake` rebuild recomputes the whole table. The `calculation_version` accepted by those writers is `migrations.DRepVotingPowerStakeVersion`; changing `models.RewardStakeCalculationVersion` requires a migration that rebuilds the table. Rows that net to zero are left in place. |
| `drep_pending_credit` | `epoch`, `drep_type`, `drep`, `amount` | PK `(epoch, drep_type, drep)` | Per reward round epoch and DRep, the sum of the spendable, unguarded, unfolded `reward_account_output` amounts of that epoch whose credential is an active account delegating to the DRep; `drep` is empty for the predefined types 2 and 3. An ungated DRep power read adds the rows of the credited rounds (`reward_credit_round`), so a credited round's credits reach their DRep without a lookup per delegator at the boundary. Migration `drep-pending-credit` creates and backfills it. The writers of `account` bracket their writes with `trackDRepPower`, which also compares each touched credential's pending amounts by epoch before and after; the writers of `reward_account_output` do the same for the credentials they touch (`FoldRewardAccountOutputs`, `FoldPendingRewardAccountOutputs`). `saveRewardAccountOutputChunk` and the fold of claimed credits (`ClaimUnfoldedRewardCredits`, `ClaimPendingRewardCreditsForCredential`, whose callers credit `account.reward` in their own bracketed write) write outputs only, which leave each account's DRep, power and pool split unchanged, so they bracket with `trackDRepPending`: it reads the DRep key of each touched credential from `account`, then compares the pending amounts of only those whose account contributes to a DRep; when none does, it reads no pending credits or live stake. A sweep over whole epochs recomputes those epochs from the outputs and accounts (`DeleteRewardStateAfterSlot`, the fact-row deletion of a rollback, the unfolding of rolled-back rounds, the prune, and `DeleteRewardOutputsForEpoch`, which drops the epoch's rows here and in `drep_expiring_pending_credit`). Rows that net to zero are deleted. A gated read (nonzero `expiryEpoch`) subtracts the `drep_expiring_pending_credit` rows of the credited rounds expired at its epoch. |
| `drep_expiring_power` | `drep_type`, `drep`, `expiration_epoch`, `power`, `missing` | PK `(drep_type, drep, expiration_epoch)` | The part of each `drep_voting_power` row contributed by accounts whose `expiration_epoch` is nonzero, split by that epoch (a NULL `expiration_epoch` counts as 0). A DRep power read gated at `expiryEpoch` subtracts the rows with `expiration_epoch < expiryEpoch`, the accounts CIP-0163 counts as expired, from `drep_voting_power`, both `power` and `missing`. The writers of `drep_voting_power` keep it in the same batch: the contribution key of an account carries its `expiration_epoch`, so `trackDRepPower` moves an account between rows when its expiration changes. `RenewAccountExpirations` brackets its update with `trackDRepPower`; `StampAllActiveAccountExpirations` and `ResetAccountExpirationActivation`, whose credentials are unbounded, recompute this table and `drep_expiring_pending_credit`, as do the full `drep_voting_power` rebuilds. Migration `drep-expiring-power` creates and backfills both. Rows that net to zero are left in place. |
| `drep_expiring_pending_credit` | `epoch`, `drep_type`, `drep`, `expiration_epoch`, `amount` | PK `(epoch, drep_type, drep, expiration_epoch)` | The part of each `drep_pending_credit` row contributed by accounts whose `expiration_epoch` is nonzero, split by that epoch, kept by the same writers and epoch rebuilds as `drep_pending_credit`. Rows that net to zero are deleted. |
| `reward_ada_pots` | `id`, `epoch`, `treasury`, `reserves`, `fees`, `rewards`, `captured_slot`, `imported_epoch_fees` | PK `id`; unique `epoch`; index `captured_slot` | Reward ADA pots captured at an epoch boundary, except epoch 0's, which is seeded from the slot-0 genesis baseline because epoch 0 has no rollover. Reward application reads the row for its pots epoch and skips the epoch when it is absent. `imported_epoch_fees` (nullable, migration `v24`) stores fees accumulated in a Mithril anchor's epoch up to and including the anchor block (`UTxOState.utxosFees` minus `SnapShots.ssFee`). For an imported row whose anchor lies within its epoch, `epochengine.RewardEpochFees` adds this value to locally stored fees after the anchor; it leaves the full-epoch local sum unchanged for live rows. Migrations `v24` and `v25` mark legacy Mithril databases for repair when the anchor has no imported fee basis, including databases whose older import path left no anchor reward-pot row. Before serving, Dingo automatically reconciles core- and API-mode databases in place from the latest certified Mithril v2 state after verifying chain ancestry; this does not clear the database. Repair imports roll back slot-scoped metadata after the selected ledger state. When the artifact trails the local tip, repair retains only the canonical block tail after that state for normal replay and removes other volatile blocks above that state. API mode also rebuilds historical metadata through the certified ledger anchor. If the selected state predates the recorded stable ledger point, startup waits and retries every five minutes with the database intact; cancelling startup leaves the repair marker pending. Retained for the life of the database (see the retention note below). |
| `reward_snapshot` | `id`, `epoch`, `snapshot_type`, `total_active_stake`, `total_pool_count`, `total_delegators`, `captured_slot`, `boundary_slot`, `epoch_nonce`, `protocol_version`, `authoritative`, `calculation_version`, `excluded_active_stake` | PK `id`; unique `(epoch, snapshot_type)`; indexes `captured_slot`, `boundary_slot` | Reward snapshot metadata recorded by the epoch rotation path. `authoritative` is `true` for a snapshot captured inside the ledger epoch-rollover write transaction (`CaptureEpochBoundarySnapshot`), which is the only capture of an epoch boundary: a capture that fails fails the rollover, and nothing captures that boundary afterwards. The rows `CaptureGenesisSnapshot` seeds at startup are `true` as well. It is `false` for a provisional row reconstructed from a Mithril-imported snapshot, which the capture of the same `(epoch, snapshot_type)` overwrites. `protocol_version` is the protocol major version the snapshot's new epoch runs at, taken from the post-enactment protocol parameters, so it matches the `EpochTransitionEvent` published for the same boundary; a boundary that crosses two eras in one block captures the snapshot after both hard-fork transitions so the recorded major is the final era's, not the source era's. Seeded and Mithril-imported rows leave it zero. `total_active_stake` is the reward calculation's sigma_a denominator: every registered, non-expired credential holding a delegation at the snapshot slot, counted independently of the stake-pool set, matching cardano-ledger's `ssTotalActiveStake`. It therefore covers both a credential whose pool was excluded from `reward_pool_input` for missing or malformed registration data and one whose pool has left the active pool set entirely (retired or de-registered), which earns nothing but still counts in the denominator. Enumerating it from the active pool set instead understated it by the second group, uniformly under-crediting every reward on the node. `total_pool_count` and `total_delegators` describe the `reward_pool_input` rows actually written. `excluded_active_stake` (nullable) is the exact portion of `total_active_stake` contributed by pools with no `reward_pool_input` row, of either kind; when set, reward calculation requires the `reward_pool_input` rows' delegated stake to sum to precisely `total_active_stake` minus this value, and a `NULL` row (captured before this column existed) falls back to the older, weaker check that the rows sum to no more than `total_active_stake`. `calculation_version` ties authoritative Mark metadata to the stake algorithm that produced its pool rows; version 2 carries that full denominator, while a version 1 row understates it for any epoch that excluded a pool. Retained for the life of the database. Guard claim/release require the same non-nil metadata transaction. |
| `reward_seed_failure` | `epoch`, `snapshot_type`, `failure_reason`, `captured_slot` | PK `(epoch, snapshot_type)` | Durable provenance for an imported reward basis that failed reconciliation or lacked historical protocol parameters. Ledgerstate writes or replaces it in the import transaction, the reward boundary includes the reason when the corresponding `reward_snapshot` is absent, and successful seeding clears it. Rollback removes markers above the rollback slot. |
| `imported_pool_block_count` | `epoch`, `pool_key_hash`, `blocks_produced`, `captured_slot` | PK `(epoch, pool_key_hash)` | Per-pool blocks minted during an epoch, taken from a bootstrap snapshot's `NewEpochState` `nesBprev` and `nesBcur` rather than counted from applied blocks. `nesBprev` fills the epoch before the snapshot's, which ended entirely below the anchor, and `nesBcur` the pre-anchor part of the snapshot's own epoch; those are exactly the performance epochs of the first two reward rounds a bootstrapped node crosses. A ledger-state import writes them to the LedgerDB set (`ledgerstate.importBlocksMade`, `ReplaceImportedBlockCounts`), replacing the epoch's rows so a catch-up import does not leave one epoch holding counts taken at two anchors; the IndexerDB derives counts from its full replayed block history instead of using these imported rows, and for a reward round it leaves out the blocks in TPraos overlay slots of an epoch whose persisted d is positive, as the reference's `incrBlocks` does, because the round's total is the denominator of every pool's apparent performance once d falls below 4/5. In the ledger database, `database.MergeImportedPoolBlockCounts` adds the imported counts to observed counts above the anchor, for `epochengine.Engine.RewardBlockCounts`, for the `reward_pool_input` capture at the epoch boundary (which leaves `blocks_produced` and `total_blocks_in_epoch` NULL for an epoch the anchor covers but the snapshot did not, rather than recording the post-anchor tail), and for the Blockfrost pool detail `blocks_epoch` (an error for such an epoch); Blockfrost `blocks_minted` adds the anchor epoch's and the preceding epoch's counts through `database.CountPoolBlocksLifetime`, and remains a lower bound for older epochs the node never held. The ledger keeps these imported counts in its LedgerDB set; the IndexerDB replays blocks from chain origin and derives its own full-chain counts. The observed and imported counts are disjoint in the ledger database because a bootstrap applies no block at or below its anchor and `CountPoolBlocksInSlotRange` raises its start slot past the recorded `mithril_ledger_slot`. Presence and the epoch total live in `imported_epoch_block_total`, not here, because a `BlocksMade` map with no entries writes no rows at all. Rollback removes rows above the rollback slot. Retained for the life of the database (see the retention note below). Logical join to `pool.pool_key_hash`. |
| `imported_epoch_block_total` | `epoch`, `total_blocks`, `captured_slot` | PK `epoch` | One row per epoch whose block counts came from a bootstrap snapshot, holding the total its `imported_pool_block_count` rows sum to (the reference's `Map.foldr (+) 0` over `BlocksMade`). Written to the LedgerDB set by `ledgerstate.importBlocksMade` unconditionally, including for a map with no entries: an epoch in which no pool minted a block is a state the certified snapshot asserts, and the per-pool rows alone cannot express it. The row's presence is what `epochengine.Engine.RewardBlockCounts` reads as "these counts are known"; its absence for an epoch the anchor covers means the counts are unknown, and the reward round is declined rather than distributed at zero performance. The total is checked against the per-pool rows on every read, so a set truncated by a partial write is an error rather than a smaller self-consistent epoch that would raise every surviving pool's share of the blocks. Rollback removes rows above the rollback slot. Retained for the life of the database (see the retention note below). |
| `reward_pool_input` | `id`, `epoch`, `pool_key_hash`, `reward_account`, `reward_account_credential_tag`, `pledge`, `delegated_stake`, `owner_stake`, `cost`, `margin`, `delegator_count`, `blocks_produced`, `total_blocks_in_epoch`, `captured_slot`, `boundary_slot` | PK `id`; unique `(epoch, pool_key_hash)`; indexes `captured_slot`, `boundary_slot` | Per-pool metadata captured by epoch rotation. Stake totals are aggregated from the captured `reward_stake_input` credentials, independently of leader-election Mark totals; pool parameters are selected as effective during the ended epoch. Owner stake counts captured key credentials named by the effective pool registration. Block counts are stored on the row at capture time. Pools with missing or invalid registration data are excluded from reward inputs without changing `pool_stake_snapshot` or `epoch_summary`. Retained for the life of the database (see the retention note below), so it is the durable per-pool reward basis for any closed epoch. Logical join to `pool.pool_key_hash`. |
| `reward_stake_input` | `id`, `epoch`, `pool_key_hash`, `credential_tag`, `staking_key`, `stake`, `owner`, `registered`, `captured_slot`, `boundary_slot` | PK `id`; unique `(epoch, pool_key_hash, credential_tag, staking_key)`; indexes `captured_slot`, `boundary_slot`, `(credential_tag, staking_key, epoch)` (migration v47, for per-account stake history), `idx_reward_stake_input_epoch_registered_id` `(epoch, registered, id)` (migration v64, for the epoch-wide stakes count: it reads only registered entries of the epoch; the key holds no blob column because MySQL keys those by a 255-byte prefix that cannot serve an `ORDER BY`; a single pool's count is served by the unique `(epoch, pool_key_hash, credential_tag, staking_key)` index; `GetEpochStakes` skips the page query when the offset is at or past the count) | Per-credential positive stake frozen by the reward snapshot capture in the epoch-rollover transaction or the startup seed of `CaptureGenesisSnapshot`, or reconstructed provisionally from a Mithril-imported snapshot. The capture copies from `reward_live_stake` for both gate states, applying the live account-expiration filter inside the exact SNAP-point transaction; with no usable SNAP-point read it reconstructs historical stake at the snapshot slot in that same transaction. Check the matching `reward_snapshot.authoritative` value to distinguish a captured or seeded row from an imported one. `owner` records whether the effective pool registration names the key credential as an owner. Capture defensively deduplicates by `(credential_tag, staking_key)` before deriving `reward_pool_input.delegated_stake` and `delegator_count`, so a corrupted credential cannot contribute to multiple pools and the persisted pool totals remain equal to the sum of their stake-input rows. **Delta sets.** The authoritative boundary capture goes through `SaveRewardStakeInputSet`, which writes only the credentials whose pool, stake, `owner` or `registered` differ from the set it replaces, so a capture costs the changed credentials rather than every delegator (see `reward_stake_input_span`). An epoch's inputs live either here or as a delta set, never both; every reader (`GetRewardStakeInputs`, its pool-range form, `GetEpochStakes`, `GetAccountStakeHistory`, `GetEarliestRewardStakeInputEpoch`) asks `reward_stake_input_epoch` first. A full-row write that names a delta epoch (`SaveRewardStakeInputs`: a repair, a Mithril import, a deferred save) first converts that epoch to full rows. `GetEpochStakes` pages both forms in db-sync's `epoch_stake` insertion order, which Blockfrost pages by: the epoch's rows ranked by credential (script credentials first, then hash bytes ascending), cut into slices of 2000, each slice listed in reverse; a pool's page keeps the epoch-wide slices. db-sync grows its slices to 1 + 5*N/(10*k) for N delegations once that exceeds 2000 (N above 1.728M on Preview, 8.64M on mainnet); this order does not model that, so it matches db-sync only below those sizes. An epoch-wide page with a limit ranks only the run of slices it touches (`epochStakeSlicesPage`); an unlimited one ranks every row of the epoch, and both read every row of the epoch. A pool's page of a snapshot captured at or before the settled slot (the lower of the ledger's immutable point and the IndexerDB tip) is read with `GetPoolEpochStakesInSlices` instead: the Blockfrost adapter keeps that snapshot's slice starts, the first row of each slice that `GetEpochStakeSliceStarts` finds with the same rank, and places only the pool's rows into slices. The order depends only on which credentials and pools the snapshot holds, so the starts are kept under the snapshot's `GetEpochStakeSet` identity (the delta set's `reward_stake_input_epoch` mark and the highest id of the spans it opened, or the full rows' registered count and highest id) and found again when storing the rows changes it. A later snapshot can still be rolled back and replaced under the same mark, so its pool pages keep the full rank. |
| `reward_stake_input_span` | `id`, `pool_key_hash`, `staking_key`, `credential_tag`, `first_epoch`, `last_epoch`, `stake`, `owner`, `registered` | PK `id`; unique `idx_reward_stake_input_span_cred_first` `(credential_tag, staking_key, first_epoch)`; indexes `idx_reward_stake_input_span_first` `(first_epoch)`, `idx_reward_stake_input_span_last_pool_first` `(last_epoch, pool_key_hash, first_epoch)`, `idx_reward_stake_input_span_pool_first_last` `(pool_key_hash, first_epoch, last_epoch)`; partial index `idx_reward_stake_input_span_open` `(credential_tag, staking_key)` over `last_epoch = 9223372036854775807` (SQLite and PostgreSQL; MySQL has no partial indexes) | One credential's stake input values for the epochs `first_epoch` through `last_epoch`; `last_epoch` is the largest signed 64-bit integer while the values are current. The set of a delta epoch `e` is the spans with `first_epoch <= e <= last_epoch`. A capture compares its distribution with the current spans, closes those whose values changed or whose credential left (`last_epoch` becomes the previous epoch) and inserts a span from the capture epoch for each changed or new credential. Rollback to a slot, and removal of the newest delta epoch, delete the spans starting at or after the first undone epoch and reopen the spans closed by those captures. Pruning below an epoch deletes the marks below it and the spans whose `last_epoch` is below it; a span still current is kept whatever epoch it started in. |
| `reward_stake_input_epoch` | `epoch`, `captured_slot`, `boundary_slot`, `row_count` | PK `epoch` | Marks an epoch whose stake inputs are a delta set, with the slot pair every credential of the capture shares and the number of credentials. An epoch with no mark is read from `reward_stake_input`. A capture that carries mixed slots, a repeated credential or no credential, or that lands below a later delta epoch, is written as full rows. Migration `reward-stake-input-delta` creates both tables; epochs already in `reward_stake_input` need no conversion. |
| `reward_stake_dirty` | `credential_tag`, `staking_key` | PK `(credential_tag, staking_key)` | The credentials whose `reward_live_stake` row changed pool, registration or stake since the last epoch-boundary capture began. Every writer of such a row records the credential where it moves the credential's `pool_live_stake` share (`addShareChange`, through the same `drep_voting_power` batch), and `ClearDelegationsToRetiredPool` records every credential of the pool. `BeginRewardStakeCapture` reads and empties it at the SNAP point, so a change after that read, a POOLREAP clear or a post-SNAP credit, belongs to the next capture. `FinalizeRewardStakeCapture` re-adds the credentials whose stake input was formed from pointer stake or unfolded reward credits, which change with no row write. Created by migration `reward-stake-capture`. |
| `reward_stake_capture_base` | `id`, `epoch`, `valid`, `base_epoch`, `expiry_epoch` | PK `id` (one row) | The capture that began last: its epoch, whether its stored stake inputs are complete (`valid`, set by `FinalizeRewardStakeCapture` for a capture of the live SNAP-point read), the earlier epoch its dirty set is measured against (`base_epoch`, -1 when it read every credential) and the CIP-0163 gate epoch it read under (`expiry_epoch`, 0 for off; added by migration `pool-expiring-stake`). A gated capture takes the pool totals less the `pool_expiring_stake` rows below its gate, leaves expired accounts out of the unfolded credits and of `GetLiveStakeInputsForCredentials`, and reads again the accounts whose `expiration_epoch` lies between the base's gate and its own (`idx_account_expiration_epoch`). `RenewAccountExpirations` marks its credentials in `reward_stake_dirty`; the activation stamp and its reset set `valid` false. The next capture reads only the changes when `valid` holds, `epoch` is the stored delta epoch just below it and no delta epoch at or above it exists; otherwise, and after a rebuild of `reward_live_stake` or any full write of a stake input set (both set `valid` false), it reads every credential and logs the reason. The incremental capture writes through `SaveRewardStakeInputDelta`: only the dirty, pointer, unfolded-credit and pool-owner credentials, and the delegators of a pool whose reward participation changed, are compared with their open spans. This includes a pool that remains active but returns to the reward inputs after its registration is repaired. A serving node stages the capture's inputs, with the delta's candidates and excluded pools, and writes them in the boundary transaction after the rest of the rollover (`DeferredRewardStakeInputs.Write`): through the same delta or set writer, then `FinalizeRewardStakeCapture`, so a deferred capture is the base of the next one like any other. A boundary with no usable previous capture leaves the read to the background snapshot job, which writes the inputs in its own transaction (`DeferredEpochBoundarySnapshot.Write`) and then calls `FinalizeRewardStakeCapture`. |
| `reward_pool_output` | `id`, `epoch`, `pool_key_hash`, `apparent_performance`, `optimal_reward`, `total_reward`, `leader_reward`, `member_reward_total`, `owner_stake`, `undistributed`, `unspendable`, `captured_slot`, `boundary_slot` | PK `id`; unique `(epoch, pool_key_hash)`; indexes `captured_slot`, `boundary_slot` | Persisted per-pool reward-calculation results. Replacing a provisional reward snapshot invalidates rows for the same epoch. The IndexerDB retains it for the life of the database, so it is the durable per-pool reward result for any closed epoch there; the ledger prunes it to the reward window with `reward_account_output` through the ledger's staging path, which also prunes the live set's derived reward rows; a SQL store's `DeleteRewardStateBeforeEpoch` deletes only `reward_stake_input` (with its `reward_stake_input_span` and `reward_stake_input_epoch` delta rows) and `reward_account_output` (see the retention note below). |
| `reward_account_output` | `id`, `epoch`, `credential_tag`, `staking_key`, `pool_key_hash`, `reward_type`, `amount`, `spendable`, `guarded`, `captured_slot`, `boundary_slot`, `folded` | PK `id`; unique `idx_reward_account_output_epoch_pool_cred_type` `(epoch, pool_key_hash, credential_tag, staking_key, reward_type)`; credential index `idx_reward_account_output_credential_epoch` `(credential_tag, staking_key, epoch, pool_key_hash, reward_type)`; pending index `(spendable, guarded, folded, epoch)`; index `captured_slot` (migration 57 replaced the epoch-leading unique, the two credential indexes with `spendable`/`guarded` in the key, the credential covering index of migration 54 and the `boundary_slot` index) | Persisted per-account reward-calculation results, invalidated together with pool outputs when snapshot inputs are replaced. `spendable = false` records deregistration; `guarded = true` records a CIP-0163 expiry guard. `folded = true` records that a credited round's row has been written to `account.reward` (see "Credited reward rounds"). Credential reads (reward history, count, pending credits, folds, claims) filter `spendable`, `guarded` and `folded` as boolean expressions on rows found through the credential index; written as equalities they match the pending index's flag prefix, which SQLite prefers and which walks every unfolded row. The flags are in no credential-keyed index key, so a fold or a flag change moves no entry of an index spanning the table's whole history, and the unique index is pool-ordered so the pool-at-a-time precompute appends to it. The account reward history (`GetRewardAccountOutputsByCredential` and its count) also returns the pool deposit refunds POOLREAP credited, which have no row here: they are the `account_reward_delta` credits with `post_snapshot` set and a 28-byte `tx_hash` (the retired pool's key hash), joined to `epoch` on `start_slot = added_slot` and returned as `reward_type` `refund` (`models.RewardTypePoolDepositRefund`) with the retirement epoch as `epoch`, db-sync's earned epoch for a refund. |
| `reward_credit_round` | `snapshot_epoch`, `boundary_slot` | PK `snapshot_epoch`; index `boundary_slot` | One row for a reward round applied at an epoch boundary while its per-account credits remain in `reward_account_output`. Bounded relational membership lets balance readers include all pending rounds without generating a growing SQL parameter list. Rollback removes rows by `boundary_slot`; migration 31 imports the previous `sync_state` JSON list. `Database.DeleteRewardStateAfterSlot` removes rows the same way (unfolding any already-folded `reward_account_output` row for the removed round first). |

For Mithril imports, the certified `NewEpochState.SnapShots` Mark/Set/Go
members are stored as Mark rows for their rotation epochs. Their
`captured_slot` is the SNAP slot immediately before each target epoch when the
imported era telescope can resolve that boundary, not the later ledger-state
export tip. If it cannot, the importer retains the exact certified import
anchor; databases created by the older importer carry that same anchor. Header
validation treats anchor provenance as equivalent to the certified boundary
provenance. Startup-reconstructed historical rows retain their post-boundary
capture slot so they remain distinguishable and are not used for hard
leader-threshold rejection.

#### Imported authoritative reward inputs

An authoritative reward snapshot records when the basis was captured; its stake
rows may be marked incomplete. Import preserves an existing
authoritative basis only when its expected stake-row count is present and its
matching pending marker is absent. An incomplete basis is completed from the
imported mark, set, or go distribution only after its aggregate totals and every
retained pool stake, owner stake, and delegator count reconcile. Repair
preserves the authoritative snapshot and pool rows, upserts missing or changed
stake rows, and invalidates only that uncredited epoch's precomputed outputs and
cursor in the same transaction. An already credited epoch cannot be repaired.


#### RewardStakeCalculationVersion and the Startup Provenance Gate

`models.RewardStakeCalculationVersion` (`database/models/reward_state.go`)
identifies the stake-accounting algorithm behind persisted `pool_stake_snapshot`
and `reward_snapshot` rows; it is bumped whenever that calculation changes so an
upgrade cannot silently trust an older value. Before any schema migration, the
metadata provider checks consensus snapshot provenance under the migration lock.
Version-2 snapshots can be certified as version 3 only when the loaded genesis
contains no initial staking, retained epoch and protocol-parameter history prove
that Dijkstra has not activated (including its transition boundary), and no
Leios transaction context exists. Certification changes only the version stamp;
the stake values remain identical. Missing provenance and affected calculations
refuse startup before schema changes, preserving the prior binary's schema.

`utxoset.Set.StaleStakeSnapshotEpochs` is a second gate before ledger startup,
read from LedgerDB once the rows of an earlier release have been loaded into
it: any Mark/Set/Go pool snapshot or Mark reward snapshot with an incompatible
version refuses startup and identifies the affected epochs. Historical stake
cannot be reconstructed from a pruned database without replay or a trusted
ledger-state import.

Migration `v15` (`reward-stake-calculation-version-restamp`) upgrades stale
pre-v2 pool snapshots unconditionally, and Mark reward snapshots only when their
sigma-denominator inputs can be verified. The startup preflight refuses pre-v2
snapshots before a pending v15 migration can run; v15 alone cannot certify
version 3. Dijkstra moves SNAP after POOLREAP and governance enactment, while surviving
pools adopt future parameters only after SNAP in POOLUPDATE. A rotated BLS
key is dated from its first Mark snapshot, two epochs after the registering
transaction. Nonempty genesis staking also changes the initial reward inputs. Snapshots outside
the verified unchanged case require replay or a trusted ledger-state import.

#### Incremental live-UTxO stake maintenance

`reward_live_stake.utxo_stake` is a per-credential running total, not just a
cached recomputation. Before this change, every touch (a UTxO gain or loss)
recomputed a credential's entire live-UTxO total from scratch with
`sumCredentialUtxoStake`'s `SELECT SUM(...) FROM utxo WHERE ... AND` the
output has no spend row -- correct, and self-healing by construction (the `utxo`
table is always the source of truth), but O(live UTxOs held by that
credential) on every single touch. One real credential already held 20,003
live UTxOs during from-genesis Preview sync, and this function alone
accounted for 26-28% of total process CPU.

The block-application hot path (`setTransactionWithAccumulator`, which
`SetTransaction`, `SetTransactionBatched`, `SetTransactionBatchedHistorical`,
and `SetTransactionLeiosClosure` all funnel through, plus
`SetGapBlockTransaction`) now computes the exact signed lovelace delta its own
UTxO mutations make to each touched credential -- a produced output's amount,
the negative of a consumed input's amount, 0 for a certificate-only touch --
merges same-credential deltas within one transaction
(`mergeStakeCredentialDeltas`), and applies the net delta to the stored
running total (`refreshRewardLiveStakeAggregateDelta`, an indexed
`(credential_tag, staking_key)` point read plus checked arithmetic) instead of
rescanning. Every other caller (rollback sweeps, `DeleteUtxos`,
`SetGenesisTransaction`, certificate/account-only refreshes such as pool
retirement and expiry) is unchanged and still calls the original full-scan
`refreshRewardLiveStakeAggregate`/`refreshRewardLiveStakeRefs`.

A batch accumulator (`SetTransactionBatched`) writes each transaction's
`utxo` rows immediately but queues its stake delta until
`FlushBatchStakeDeltas` or `FlushBatch`, so between the two the `utxo` table is
ahead of the stored running total by exactly the queued delta. A full-scan
refresh that runs in that window -- a non-zero reward withdrawal
(`applyTransactionWithdrawals`) or a direct reward credit
(`AddAccountRewardByCredential`) -- therefore stores the scanned total less
the credential's queued delta (`refreshRewardLiveStakeAggregateNetOfPending`),
summed over the accumulators bound to the write transaction and the
accumulator of the write itself. A pending reward-round fold
(`AddAccountRewardsByCredential`) moves no UTxO, so it keeps a credential's
stored running total, which already excludes the queued delta, and rescans
only a credential that has none (`refreshRewardLiveStakeAfterCredit`). A
batch of up to 200 credits writes its account balances with one `UPDATE`,
reads the stored rows with one `SELECT` per credential tag, and upserts the
rows of credentials that have a total as multi-row inserts, so its statement
count does not grow with its accounts (`applyRewardCreditUpdates`). The flush then adds the delta once, and the
result equals the per-transaction path for any order of stake changes and
reward writes within a block. Queued deltas live in the accumulator, which
savepoint and transaction rollback restore together with the `utxo` rows.

This trades away the full-scan path's self-healing property for the
credentials it accelerates, so the design leans on three layers instead of
one:

1. **Crash atomicity.** The delta is applied inside the same write
   transaction as the UTxO row mutation it accounts for (the same
   `withWriteTransaction` scope every other write in this package already
   uses), so a crash mid-apply rolls both back together. There is no committed
   window where the UTxO table changes but the running total does not, or vice
   versa. The mismatch between a batch accumulator's UTxO writes and its queued
   delta exists only inside the open write transaction and is rolled back if it
   fails.
2. **Every full-scan touch re-syncs.** A rollback sweep, `DeleteUtxos`, or any
   other caller still on the authoritative path recomputes and overwrites
   `utxo_stake` from scratch for whatever credentials it touches, healing any
   drift the incremental path may have introduced for those credentials as a
   side effect of running at all.
3. **A rebuild is the explicit backstop.** `RebuildRewardLiveStake` rewrites
   the whole table from canonical account and live-UTxO metadata. The ledger's
   database keeps no such table; the IndexerDB runs the narrower
   `HealRewardLiveStake` at startup (see "Per-pool live stake").

The invariant every incremental caller must hold is narrower than "knows the
amount": **a delta states the change this write actually made to the `utxo`
table, not the change the transaction describes.** Two write outcomes look
like a mutation and are not, and both are ordinary rather than exceptional:

- A produced output whose row already exists. `insertUtxoModel`'s
  conflict-tolerant form is `ON CONFLICT (tx_id, output_idx) DO NOTHING`, and
  a snapshot import creates outputs before their producing transaction is
  replayed, so gap closure and any re-application collide with a row that is
  already counted. It contributes 0, not its amount
  (`insertUtxoModelChecked` reports which happened).
- A consumed input whose output already has a `utxo_spend` row, because an
  earlier certified endorser-block transaction (the Leios closure path) or an
  earlier application of this same transaction already spent it. It contributes
  0, not its negative amount; only inputs the write itself spent return a
  delta from `spendUtxos`.

Both are still refreshed at zero delta, so the set of credentials a write
touches is identical to the full-scan path's.

The read of the running total and the upsert that replaces it are separate
statements, as they always were on the full-scan path. What makes that safe is
that block application is the only writer of a credential's `reward_live_stake`
row and applies one block at a time; SQLite reinforces it with `writeDB`'s
`SetMaxOpenConns(1)`, while the Postgres and MySQL providers share one pool of
up to 100 connections and rely on the apply loop alone. The consequence of
breaking that property is worse for the incremental path than for the full-scan
one -- a lost update there is recomputed from the `utxo` table on the next
touch, and here it persists until the startup comparison runs -- so a writer
added off the apply loop needs an atomic read-and-write, not a reuse of
`refreshRewardLiveStakeAggregateDelta`. Counting either one drifts the
credential permanently, and an over-large loss additionally fails
`applyUtxoStakeDelta`'s underflow guard, which aborts block application rather
than merely reporting wrong stake.
`TestSetTransactionReapplyAppliesNoSecondDelta` and
`TestSetTransactionLeiosClosureSkippedInputAppliesNoDelta` cover them.

A credential's first-ever touch (no `reward_live_stake` row yet) always falls
back to the authoritative scan to establish a baseline rather than trusting a
delta against an unknown prior value; this is cheap specifically because such
a credential has, by construction, few live UTxOs at that point.

#### Per-pool live stake

`pool_live_stake` lets the network live stake read one row per active pool
instead of every delegator. Its invariant: at every commit, each pool's row
equals the sums over the committed `reward_live_stake` rows delegating to it
and their credentials' pending credits. It follows `reward_live_stake`, not
`account`, so it equals the account scans `GetStakeByPools` and
`GetRewardBalanceByPools` while `reward_live_stake` mirrors its accounts, which
the refresh on every account write maintains. Every writer updates the row in
its own transaction:

| Writer | Change |
|---|---|
| `applyRewardLiveStakeAggregateWithPrior` (every per-credential refresh: block application, deltas, rewards, withdrawals, folds into `account.reward`, account restore and rollback sweeps, genesis) | Reads the stored row's share (pool, `utxo_stake`, `reward_stake`, registration) with its running total, then adds the difference to the new share. A credential that leaves or joins a pool moves its count and its pending credits, summed for that credential, with it. |
| `DeactivateAccounts` | Reads the credentials its bulk account update changes (a deactivated active account), then refreshes each one's row as above, keeping its stored running UTxO total. |
| The reward credit batch (`refreshRewardLiveStakeAfterCredits`) | The same move for each credited credential whose row it rewrites in one multi-row upsert, with the differences applied in one multi-row write. |
| The Leios closure overlay's `writeStakeRowStates` | The same move, from each credential's stored row to the row it writes. |
| `ClearDelegationsToRetiredPool` | Deletes the reaped pool's row; no row delegates to it any more. |
| `HealRewardLiveStake` (IndexerDB startup) | Refreshes each credential whose row disagrees with its account, moving its share as the per-credential refresh does. |
| `RebuildRewardLiveStake` | Clears every row and rebuilds the per-pool sums from the cleared table, then recomputes the rows in key ranges, each moving its pools' sums from the rows it replaces to the rows it writes. |
| `AddAppliedRewardCreditRound` | Crediting a round not yet credited adds the pending credits of that round's outputs, per pool, read through the `epoch`-leading unique index; the cost follows that round's outputs, every one of which becomes pending. Re-crediting a credited round changes nothing. |
| `SetPendingRewardCreditRounds` | Recomputes every `pending_reward`: it replaces the whole credited set. No production path calls it. |
| `DeleteRewardStateAfterSlot` | Recomputes every `pending_reward` when the rollback drops a credited round or an output of one; the check probes `reward_credit_round.boundary_slot` and `idx_reward_account_output_captured_slot`, so a rollback that changes no pending credit visits only the rows it deletes. |
| `SaveRewardAccountOutputs`, `DeleteRewardOutputsForEpoch` | Recompute every `pending_reward` when the outputs belong to a credited round; outputs saved before their round is credited change nothing. |
| `FoldRewardAccountOutputs`, `FoldPendingRewardAccountOutputs`, `ClaimPendingRewardCreditsForCredential`, `ClaimUnfoldedRewardCredits` | Subtract the credits they fold from the pool each credential's row delegates to. On PostgreSQL and MySQL each reads the pending outputs it folds with `FOR UPDATE` before marking them, so a concurrent fold or claim of the same outputs waits, re-reads them as folded and subtracts nothing. |

`funded` counts the pool's delegators whose `utxo_stake` plus `reward_stake` is
positive; the epoch-boundary capture reads it, with the other columns, for the
reward inputs' delegator count. Every change a per-credential writer makes to a
share also records the credential in `reward_stake_dirty` (`addShareChange`),
so the capture reads the credentials that changed and not every credential.

A block's writes therefore add one upsert of a small row per touched delegated
credential whose stake or reward changed (`AddPoolLiveStake`, a prepared hot
statement), plus a pending-credit lookup when a credential changes pool. The amounts are signed `BIGINT`: every lovelace amount
fits, and a stored amount past `int64` fails the write rather than wrapping.
`TestPoolLiveStakeMatchesAccountScan` drives every writer above except the two
import-baseline writers, which `TestPoolLiveStakeFollowsImportedAccountWriters`
covers, and compares each row and both network totals with the account scans
after every step;
`TestPoolLiveStakeRangeRebuildMovesShares` checks each committed range of the
batched rebuild, and `TestLeiosRetainedStakeMatchesPerTransactionState` the
overlay against the per-transaction path. The table is not a deferred index
and the far-behind catch-up drops nothing it uses.

Migration `pool-live-stake` (identifier derived from its name, after
`asset-holding-deleted-slot`, declared in `migration-manifests/`, with native
PostgreSQL and MySQL SQL) creates `pool_live_stake` and fills it with a batched
backfill: each batch takes the next pools in key order that a registered
`reward_live_stake` row delegates to (cursor: hex of the last pool key hash,
200 pools per batch), sums their rows and their credentials' pending credits in
Go, and replaces each pool's row, so a repeated batch is idempotent. A batch's
cost follows its pools' delegators. The pending credits are read only for the
credited rounds that still hold an unfolded credit (on SQLite one seek per
`reward_credit_round` row on `idx_reward_account_output_pending_round`); each
such round drives a search of `idx_reward_account_output_credential_epoch` on
`(credential, epoch)`, so a batch does not read its delegators' folded reward
history. `TestPoolLiveStakeBackfillSumsExistingRows` pins the backfill,
`TestPoolLiveStakeBackfillPendingRewardSeeksCreditedEpochs` its plan and
`TestPoolLiveStakeBackfillPendingRewardSkipsFoldedRounds` its round set. Migration `pool-live-stake-funded` (after `pool-live-stake`)
adds `funded` and fills it with a batched backfill over the same pool ranges,
writing each pool's count so a repeated batch is idempotent. The backfill sums `reward_live_stake` as it stands, so the
table keeps its invariant, but on a database written before every account
writer refreshed its credential's row, that row can disagree with its account:
missing for an active account, or still registered to a pool after
`DeactivateAccounts` changed the account.
Building the IndexerDB writer therefore runs `HealRewardLiveStake` once, before
the writer or an API reads the store. One query selects the active accounts
whose row is missing, has no UTxO stake, is unregistered or names another pool,
and the registered rows whose account is inactive or gone; each selected
credential then gets the per-credential refresh (its UTxO stake summed from
`utxo`, its share moved between pools), in one transaction stamped with the
metadata tip slot. A store with no drift pays only that query: a range of
`idx_account_active_pool_staking_key` over the active accounts and a full scan
of `reward_live_stake` (no index covers `registered`), each with one probe of
the other table's credential index, which SQLite is held to with `INDEXED BY`
since stale planner statistics otherwise choose a full inner scan per row. A
row of another calculation version is not drift: its pool share is unchanged,
and a version bump rewrites every row, which needs
`RebuildRewardLiveStake`, not a per-credential refresh at startup. No startup
path runs that rebuild on a version change today, so a bump must ship its own. Filtering the backfill on `account.active` instead would break
the invariant: the next refresh of such a credential subtracts the share its
stored row holds. `TestIndexerServiceHealsMissingLiveStakeRow` and
`TestIndexerServiceHealsDeactivatedLiveStakeRow` cover both directions.

#### Stake bookkeeping index set

SQLite rewrites every index over a column named in an `UPDATE` or an
`ON CONFLICT ... DO UPDATE SET` list, whether or not the value changed, and
dirties one leaf per index entry for credential-hash-keyed indexes. Measured
on a Shelley-era sync, the stake and reward bookkeeping b-trees were 20-30% of
all WAL frames. Migration 59 drops four indexes and the write paths stop
naming columns they do not change.

| Index | Verdict | Reason |
|---|---|---|
| `idx_reward_live_stake_updated_slot` | dropped | `updated_slot` is never filtered, joined or ordered on; only tests read the column. |
| `idx_reward_live_stake_pool_order` | kept | `GetLiveStakeInputsForPools`, `GetDelegatedPoolKeyHashes` and the retired-pool clear seek by pool. Written only when `pool_key_hash` changes. |
| `idx_reward_live_stake_cred` | kept | Unique conflict target and per-credential point read. |
| `idx_reward_stake_input_epoch_pool_cred` | kept | Unique key; epoch and pool-range reads. Rows are written once per epoch in key order. |
| `idx_reward_stake_input_cred_epoch` | kept | The only index for per-account stake history (`registered` and `epoch < ?` ordered by `epoch`). |
| `idx_reward_stake_input_span_cred_first` | kept | Unique key and per-account stake history of delta epochs. |
| `idx_reward_stake_input_span_owner_last` `(owner, last_epoch)` | kept | The credentials the stored set marks as pool owners, which the incremental capture re-reads. |
| `idx_reward_stake_input_span_first`, `idx_reward_stake_input_span_last_pool_first` | kept | Removal of the epochs from some epoch up, reopening closed spans, the spans covering one epoch, and one pool-key-hash range of them. |
| `idx_reward_stake_input_span_pool_first_last` | kept | One pool's spans covering an epoch, which `GetEpochStakes` counts for the pool history and the pool's epoch stakes, and `GetPoolEpochStakesInSlices` reads for a pool's page of a settled delta epoch. Spans are written only when a capture closes or opens them. |
| `idx_reward_stake_input_span_open` | added (SQLite and PostgreSQL) | The open spans of the credentials the incremental capture re-reads, without the closed history of each credential. |
| `idx_account_reward_delta_tx_hash`, `idx_account_reward_delta_withdrawal` | dropped | Complete-key credit probes need neither single-column index. |
| `idx_account_reward_delta_w_tx_s_slot`, `idx_account_reward_delta_credential` | dropped | Migration 72 replaces both with one credential-leading unique index, so replay does not maintain the same random credential entry twice. |
| `idx_account_reward_delta_credential_slot_kind_source` | kept | Unique replay key and credential-history reader. Indexer replay orders each bounded source page by this key before writing. |
| `idx_account_reward_delta_added_slot` | kept | Rollback and post-snapshot readers. |
| `idx_account_drep` | dropped | Prefix of `idx_account_drep_active_staking_key`. |
| `idx_account_drep_active_staking_key`, `idx_account_drep_type_active_staking_key`, `idx_account_active_pool_staking_key` | kept | DRep power, delegator and pool-delegator readers. Written only when drep, drep type, active or pool change. |

Account lookups by one DRep credential (`GetDRepDelegators`, `GetDRepDelegatorsAtSlot`, the protocol-version-10 delegator clear in `removeAllDrepDelegators`, and the voting-power presence probe in `keepDelegatedDReps`) match `drep_type` as `+drep_type = ?`. When the sampled planner statistics hold no account with the requested DRep type, as after an `ANALYZE` taken before any script-hash DRep delegation, SQLite rates `idx_account_drep_type_active_staking_key` as selective as `idx_account_drep_active_staking_key` and can choose it, although it matches every account delegated to a DRep of that type. The unary plus keeps `drep_type` out of index selection; PostgreSQL and MySQL accept it on an integer column, and dialect translation leaves it unchanged.

`updateCertificateAccount` reads the stored `active`, `pool`, `drep` and
`drep_type` and names only the changed ones in the conflict branch of the
account upsert; `added_slot` and `created_slot` are restated as before. Its
sixteen changed-column variants (`upsertAccountChangedSQLs`) are fixed texts in
`hotStatements`, so each is prepared at `Start` rather than per call. The
live-stake refresh reads the stored `pool_key_hash` with the running total and
uses the pool-preserving upsert when it is unchanged. Both stay
`INSERT ... ON CONFLICT` statements, not `UPDATE`s, because each call reserves
an `AUTOINCREMENT` id and the batch overlay replays those reservations; stored
rows, ids and `sqlite_sequence` are identical to the full upsert.
`TestStakeBookkeepingWALFrames` attributes WAL frames to b-trees through
`dbstat`, `TestStakeBookkeepingReadersUseAnIndex` plans every reader before and
after `ANALYZE`, and `TestStakeBookkeepingIndexDropKeepsRows` upgrades a v58
database.

Migration `v63` (`datum-hash-duplicate-index-drop`, integer version 63) drops
`idx_datum_hash` on SQLite, PostgreSQL and MySQL. It indexed `datum.hash`, which
`uni_datum_hash` already indexes; the unique index serves every lookup by hash
and is the `ON CONFLICT (hash)` target of the datum insert, so the duplicate
only added a random-position write per insert. Nothing names it
(`INDEXED BY`), and a fresh database, which replays every migration, ends
without it. MySQL uses the translated `DROP INDEX <name> ON <table>` form, which
the runner's already-applied guard makes replay-safe.
`TestDatumHashDuplicateIndexDrop` upgrades a v62 database, plans the hash
lookups on the unique index and replays the migration; the PostgreSQL and MySQL
engine tests check the drop against a real server when one is configured.

Migration `v65` (`script-hash-duplicate-index-drop`, integer version 65) drops
`idx_script_hash` on SQLite, PostgreSQL and MySQL. It indexed `script.hash`,
which `uni_script_hash` already indexes; the unique index serves every lookup by
hash and is the `ON CONFLICT (hash)` target of the script insert, so the
duplicate only added a random-position write per insert. Nothing names it
(`INDEXED BY`), and a fresh database, which replays every migration, ends
without it. MySQL uses the translated `DROP INDEX <name> ON <table>` form, which
the runner's already-applied guard makes replay-safe.
`TestScriptHashDuplicateIndexDrop` upgrades a v64 database, plans the hash
lookup on the unique index and replays the migration; the PostgreSQL and MySQL
engine tests check the drop against a real server when one is configured.

Migration `v66` (`governance-vote-tombstone`, integer version 66) adds
`governance_vote_history.deleted`, a boolean defaulting to false, and backfills
one deletion entry per `governance_vote` row whose `deleted_slot` is set: its
`transition_slot` is that `deleted_slot` and it repeats the row's `vote` and
anchor. A vote that was deleted and then cast again before this version has
already lost its `deleted_slot` (the recast clears it), so no deletion entry
can be reconstructed for it; its reads at slots inside the deleted window keep
returning the vote.
`TestGovernanceVoteTombstoneBackfill` upgrades a v65 database and replays the
migration.

Migration `v67` (`pool-current-state`, integer version 67) creates
`pool_current_state` and `pool_current_event` on SQLite, PostgreSQL and MySQL (the MySQL and PostgreSQL
DDL is translated from the SQLite resource) and fills it from
`pool_registration` and `pool_retirement` with a resumable Go backfill that
ranks 200 pools per batch by pool id. The backfill carries its own copy of the
ranking and of the horizon the store applies on every certificate write;
`TestPoolCurrentStateBackfillMatchesStore` checks the two agree on a history
with re-registrations, retirements, replays, Leios contexts, imports and
rollbacks. `TestPoolCurrentStateMatchesCertificateHistory` checks after every
step of a seeded workload (certificates, Leios certificates, replays,
rollbacks, transaction-only rollbacks, Leios context writes and synthetic
retirements) that the table equals its recomputation from history, that
`GetPoolRegistrationsEffectiveForEpoch`,
`GetPoolRegistrationsAppliedEffectiveForEpoch` and
`GetPoolRegistrationsAppliedAtSlot`, with and without an applied bound, equal
the history ranking on both sides
of the horizon, and that `GetPoolStatus`
equals the `GetPool`-based computation `LedgerView.PoolCurrentState` made
before it read the rows, for every pool whose newest registration and
retirement that computation orders by chain position (it excludes a Leios
context, a synthetic retirement tied with a registration, and a certificate id
out of position order). `TestPoolStatusPendingRetirementFollowsChainOrder` pins
those orders. `TestPoolCurrentStateWritersRefresh` lists every statement that
writes a table the rows derive from.

Migration `v69` (`ledger-state-drain-latch`, integer version 69) has no
statements. It raises the schema version so that an older binary stops with
`ErrNewerSchema` instead of opening a database whose ledger state has moved
out of SQL and reading it as empty.
`TestLedgerStateDrainSchemaStopsAnOlderBinary` migrates a v68 database and
requires a runner holding the v68 registry to refuse it.

Migration `v70` (`immutable-db`, integer version 70) has no statements. It
raises the schema version so that a binary without the ImmutableDB read path
stops with `ErrNewerSchema` instead of reading promoted block markers as block
bodies. `TestImmutableDBSchemaReleaseStopsOlderBinaries` requires a runner
holding the registry without it to refuse a database migrated through it.

Migration `v71` (`utxo-address-order-index`, integer version 71) adds the
nullable `tx_id`, `output_idx`, `slot` and `block_index` columns to
`utxo_address` and the `idx_utxo_address_order` index
`(address, slot, block_index, output_idx, tx_id)`. The columns hold the
position the output takes in an address page: the producing transaction's
`applied_transaction.slot` and `block_index`, or the output's `added_slot` and
`0` while its producer has no application row. A batched backfill (cursor: last
`utxo_address.utxo_id`) fills existing rows before the index is built. The
row batch writes the position with the row when the output carries its
producing transaction's row id and block index, as outputs produced by
`setTransactionWithAccumulator` do: the transaction's application slot, which
is the output's `added_slot`, and its block index, the values the fill would
derive. Every other writer of `utxo_address` (single-row upserts, the row batch
for outputs without those values, the overlay flush, `SetUtxoAddress`) inserts
the address and then fills the position from the stored `utxo` and
`applied_transaction` rows. Writing or replaying an application row refreshes
the outputs of that transaction, so an output stored before its producer was
applied moves to the applied position.
`TestUtxoAddressOrderBackfillCopiesPagePosition` pins the backfill.

Migration `v74` (`utxo-address-prefix-index-drop`, integer version 74) drops
`idx_utxo_address_address` (`utxo_address(address)`). It is a strict prefix of
`idx_utxo_address_order`, which serves every exact-address lookup.
`TestUtxoAddressPrefixIndexDropMigration` pins the drop.

Migration `active-payload-indexes` (identifier derived from its name,
after `indexer-cbor-offsets`) adds
`idx_utxo_live_datum_hash` (`utxo(datum_hash)` over live rows with a datum hash;
MySQL, with no partial indexes, indexes `(datum_hash(32), deleted_slot)`;
migration `utxo-spend-rows` replaces it with `idx_utxo_datum_hash`),
`idx_script_created_slot` and `idx_midnight_registrations_block_hash`, the
indexes behind `BlockHoldsActivePayloads`. `TestActivePayloadQueriesUseIndexes`
pins the plans.

Migration `epoch-start-slot-index` (identifier derived from its name, after
`active-payload-indexes`, declared in `migration-manifests/`) adds
`idx_epoch_start_slot` (`epoch(start_slot)`), which serves the newest epoch
starting at or before a slot. `TestDrepPageResolvesRegistrationEpochBySeek`
pins the DRep page's use of it.

Migration `boundary-read-partial-indexes` (identifier derived from its name,
after `reward-stake-capture`, declared in `migration-manifests/`; no MySQL SQL,
since MySQL has no partial indexes) adds `idx_reward_stake_input_span_open`
`(credential_tag, staking_key)` over `last_epoch = 9223372036854775807`, which
serves the open-span read of the incremental stake capture without visiting a
credential's closed spans. That read states the sentinel as a literal and names
the index with `INDEXED BY`, because a bound value does not match a partial
index and the planner could otherwise scan every open span through
`idx_reward_stake_input_span_last_pool_first`. It is not a deferred index: the
read runs during catch-up. `TestOpenSpanReadUsesTheOpenSpanIndex` pins the plan.

Migration `reward-stake-input-span-pool-range-index` (identifier derived from
its name, after `redeemer-data-hash-index`, declared in `migration-manifests/`)
replaces `idx_reward_stake_input_span_last_first` `(last_epoch, first_epoch)`
with `idx_reward_stake_input_span_last_pool_first`
`(last_epoch, pool_key_hash, first_epoch)`. The reward precompute reads a delta
epoch's stake inputs one pool-key-hash range per chunk
(`GetRewardStakeInputsInPoolKeyHashRange`). A range on `last_epoch` leaves the
pool key unseekable, so each chunk walked every span still current at the
epoch. The range read instead names each `last_epoch` value a span covering the
epoch can hold, the open sentinel and every closure epoch from the read epoch to
the newest closed span (`spanLastEpochsFrom`), so the index seeks the pool
range under each. More than 64 such values, the sentinel included, fall back to
the `last_epoch` range.
Every other span read constrains `last_epoch` first and finds `first_epoch` in
the same index. `TestStakeInputPoolRangeReadSeeksThePoolRange` pins the plan.

An epoch-wide `GetEpochStakes` page of a delta epoch adds no index. No index
orders spans by the epochs they cover, so the read walks either the spans
opened at or before the epoch (`idx_reward_stake_input_span_first`, fetching
each row to test `last_epoch`) or the spans ending at or after it
(`idx_reward_stake_input_span_last_pool_first`, testing `first_epoch` in the
index). SQLite cannot size either side and skip-scanned
`idx_reward_stake_input_span_cred_first` instead, fetching every span. On
SQLite only, the read names the side with `INDEXED BY`, sizing each from the
span ids, which captures allocate in epoch order: the first side is the spans
opened at or before the epoch, the last side the spans opened after it plus
the epoch's covering spans (the mark's `row_count`). A wrong guess costs time,
not rows. PostgreSQL and MySQL keep the unhinted query and their planners'
choice.
The page then ranks only the slices it touches: the rows up to the end of its
last slice are taken in rank order with `LIMIT`/`OFFSET` and only that run of
whole slices is ranked and reversed. On Preview (11.6 million spans) the count
and a 100-row page of epoch 1500 (79,802 delegators) fell from 42 s to about
0.3 s for the first page and 0.7 s for the last, and of epoch 520 from about
2.3 s to 0.3-0.7 s. Epochs in the middle of the history, where both sides
hold millions of spans, still take about 1-2 s.
`TestEpochStakesSpanReadChoosesTheSmallerSide` and
`TestEpochStakesSpanReadCountsLongLivedSpans` pin the index the read names and
`TestGetEpochStakesSlicedPagesKeepTheOrder` the order.

Migration `reward-stake-input-span-pool-epoch-index` (identifier derived from
its name, after `reward-stake-input-span-pool-range-index`, declared in
`migration-manifests/`) adds `idx_reward_stake_input_span_pool_first_last`
`(pool_key_hash, first_epoch, last_epoch)`. `GetEpochStakes` counts one pool's
registered spans covering a delta epoch for every row of the pool history
(`poolEpochDelegators`) and for the pool's epoch stakes. The `last_epoch`
indexes cannot seek the pool under a `last_epoch` range, and the span-range
read's list of `last_epoch` values stops 64 epochs behind the newest closure,
so the count walked every span still current at the epoch: about 0.58 s per
count on Preview, where some 10.7 million spans are open and 4,619 cover epoch
518. Leading with the pool bounds the count to the pool's own spans for any
epoch (0.002 s on the same data). `TestEpochStakesPoolCountSeeksThePool` pins
the plan.
For a delta epoch the same index serves `GetPoolEpochStakesInSlices`, which
reads only the pool's spans covering the epoch and places them into slices from the kept
slice starts: on Preview a pool's page of epoch 520 fell from about 1.4 s to
0.002 s, and of epoch 1500 (79,802 delegators) to about 0.1 s.

The per-epoch pending-credit read of the DRep power batch
(`readPendingByEpoch`) adds no index. It first finds the epochs holding an
unfolded credit with one `MIN(epoch) ... AND epoch > ?` seek per epoch on
`idx_reward_account_output_pending_round` (the flags as equalities, so they are
the index prefix), and then names those epochs, so
`idx_reward_account_output_credential_epoch` is searched on
`(credential, epoch)` instead of returning each credential's folded history.
Statistics taken early in a sync count a few rows a credential, and with an
`epoch IN (...)` predicate SQLite then searches on the credential alone or
walks the pending round. On SQLite the epochs are therefore a `VALUES` list
cross-joined ahead of `reward_account_output INDEXED BY
idx_reward_account_output_credential_epoch`, so each search matches an epoch;
PostgreSQL and MySQL keep `epoch IN (...)`. More than 64 such epochs means
compaction is behind, and the read then names no epoch: it reads every
unfolded credit of the credentials, in all epochs.
`TestPendingCreditsByEpochSeekTheUnfoldedEpochs`,
`TestPendingCreditsByEpochSeekTheEpochsUnderStaleStatistics` and
`TestUnfoldedCreditEpochsSeekThePendingRoundIndex` pin the plans.

Migration `utxo-created-position` (identifier derived from its name, after
`epoch-start-slot-index`, declared in `migration-manifests/`; it shares that
predecessor with `applied-transaction-block-identity`, which runs first by
stable version, and reads only `applied_transaction` columns that migration
keeps) adds the nullable
`created_slot` and `created_block_index` columns to `utxo` and the
`idx_utxo_created_position` index
`(created_slot, created_block_index, output_idx, tx_id)`. The columns hold the
output's creation position described under the imported-output invariants: the
producer's `applied_transaction.slot` and `block_index`, or `added_slot` and `0`
while the producer has no application row. A batched backfill (cursor: last
`utxo.id`) fills existing rows before the index is built, on every engine:
PostgreSQL and MySQL run native expand and contract SQL, and a migration with
native SQL keeps the backfill the registry assigns it.
`TestUtxoCreatedPositionBackfillStampsCreationPosition` pins the backfill,
`TestNativeSQLMigrationsKeepTheirBackfill` its registration on the native
engines, `TestUtxoCreatedPositionFollowsProducerApplication` and
`TestUtxoCreatedPositionFollowsApplicationWithoutOutputs` the writers and
`TestUtxoHistoryReadsCreationPositionIndex` the history read's plans.

Migration `asset-holding-deleted-slot` (identifier derived from its name, after
`utxo-created-position`, declared in `migration-manifests/`) adds
`asset_holding.deleted_slot` (nullable, default 0, so every existing holding
starts live). A resumable backfill reads `asset_holding` in `utxo_id` ranges
of 50,000 rows and copies `utxo.deleted_slot` onto the holdings of outputs
whose value is not 0, committing each range with its cursor (the last
`utxo_id`). The contract phase creates `idx_asset_holding_asset_deleted`
(`asset_id`, `deleted_slot`, `utxo_id`) and drops `idx_asset_holding_asset_id`,
which it replaces; on MySQL the drop is translated to `DROP INDEX ... ON
asset_holding`, the new index's `asset_id` prefix serving the foreign key.
The SQL is the translated SQLite form on every engine, so the backfill runs on
all three. The deferred-index manifest names the new index. While a bulk load's
`metadata_indexes_pending` marker is set the contract phase still builds it,
once. `TestAssetHoldingDeletedSlotBackfillCopiesSpendState` pins the backfill
and the index. Migration `utxo-spend-rows` removes the column and the index
again.

Migration `indexer-cbor-offset-columns` (identifier derived from its name, after
`drep-pending-credit`, declared in `migration-manifests/`) adds the nullable
`cbor_offset` column to `utxo` and `applied_transaction` on all three engines.
A resumable backfill copies the entries of `utxo_offset` (through the producer's
`transaction.hash` and `tx_id`) and of `transaction_offset` (through
`transaction.hash`) into the column of the row each describes, in ranges of
50,000 rows with the cursor `<phase>:<last key>`; a row without an entry stays
NULL and an entry without a row is not copied. The contract phase drops
`utxo_offset` and `transaction_offset`. The SQL is native on every engine.
`TestIndexerCborOffsetColumnsMoveEntriesIntoRows` pins the backfill on SQLite
and `TestIndexerDBRowsCarryTheirCborOffsets` the rows a replay writes.

Migration `utxo-spend-rows` (identifier derived from its name, after
`indexer-cbor-offset-columns`, declared in `migration-manifests/`) moves the spend of an
output out of `utxo` into `utxo_spend`. The expand phase creates `utxo_spend`
and, on SQLite, `utxo_rebuild`, the shape `utxo` takes without the spend
columns. A resumable backfill reads `utxo` in `id` ranges of 50,000 rows and
commits each range with its cursor (the last `utxo.id`): for every output
with `deleted_slot > 0` or a NULL deletion slot it inserts a `utxo_spend` row whose `utxo_id`,
`spender_tx_id` and `slot` are the output's `id`, `spent_at_tx_id` and
`deleted_slot`, in id order. An output without a recorded spender keeps a
NULL spender. An output of unknown availability keeps a NULL slot. On
SQLite the backfill copies the same range into
`utxo_rebuild`. SQLite cannot drop `spent_at_tx_id`, which a foreign key names,
so a final batch checks the row counts, carries the `AUTOINCREMENT` high-water
mark over and replaces `utxo` with `utxo_rebuild` (`DROP TABLE`, then
`ALTER TABLE ... RENAME`). The runner turns SQLite foreign keys off for the
whole migration, so the children of `utxo` (`asset_holding`, `utxo_address`,
`utxo_pointer`, the edge tables) keep their rows and resolve to the new table by
name. The copy names the surviving columns explicitly; a later migration that
adds a `utxo` column must carry it through, as `cbor_offset` is. The contract phase builds the
indexes of the rebuilt table and of `utxo_spend` (idempotent
`CREATE INDEX IF NOT EXISTS`), drops `asset_holding.deleted_slot` with
`idx_asset_holding_asset_deleted`, and recreates `idx_asset_holding_asset_id`.
PostgreSQL and MySQL instead drop `utxo.spent_at_tx_id` and `utxo.deleted_slot`
(on MySQL, the foreign key and the indexes naming them first, because MySQL
keeps the remaining columns of an index when one is dropped). The indexes
`idx_utxo_spent_at_tx_id`, `idx_utxo_deleted_staking_amount`,
`idx_utxo_staking_deleted_amount`, `idx_utxo_deleted_payment_script` and
`idx_utxo_live_datum_hash` are replaced by `idx_utxo_spend_spender_tx_id`,
`idx_utxo_spend_slot`, `idx_utxo_staking_amount`,
`idx_utxo_payment_script_amount` and `idx_utxo_datum_hash`.
`TestUtxoSpendRowsMigrationMovesSpentState` pins the SQLite upgrade and
`TestUtxoSpendRowsMigrationCarriesCborOffsets` the upgrade of a database that
still holds `utxo_offset` entries and spent outputs.

Migration `address-transaction-payment-position-index` (identifier derived from
its name, after `minted-asset-summary`, declared in `migration-manifests/`)
creates `idx_addr_tx_payment_position`
(`address_transaction(payment_key, slot, tx_index, transaction_id)`) and drops
`idx_addr_tx_payment` (`payment_key`), whose lookups the new index's leading
column serves. It builds the index from the existing rows and needs no
backfill; the translated SQLite SQL runs on every engine, and MySQL indexes the
`payment_key` prefix. The deferred-index manifest names the new index. While a
bulk load's `metadata_indexes_pending` marker is set the index may be absent
until the rebuild, as the one it replaces was.

Migration `asset-identity-name-index` (identifier derived from its name, after
`address-transaction-reference-only`, declared in `migration-manifests/`) adds
`idx_asset_identity_name` (`asset_identity(name)`; on MySQL the translated
`name(255)` prefix). The unique key leads with `policy_id`, so a search for an
asset name under every policy otherwise reads every identity. The SQL is the
translated SQLite form on every engine, with no backfill; the index is not
deferred during bulk loads, since identities are written once per distinct
asset. `TestUtxoOrderingAssetWithoutPolicyDrivesFromAsset` pins the plan.

Migration `asset-mint-burn-empty-name` (identifier derived from its name,
after `asset-identity-name-index`, declared in
`migration-manifests/`) has no DDL. Earlier writers stored the empty asset
name of an `asset_mint_burn` row as `NULL`, which `GetAssetMintBurnInfo` and
the history reads (`name = ?` with a zero-length name) never match, so such an
asset reported no `initial_mint_tx_hash`, a zero `mint_or_burn_count` and no
on-chain metadata. The backfill walks the `NULL`-named rows in batches of 1000
(cursor: last `id`). For each, it reads the rows holding the same
`(tx_hash, policy_id)` event under a `NULL` or zero-length name, keeps the
lowest `id`, deletes the others, and sets the kept row's name to the
zero-length value; deleting first keeps the update clear of the unique key.
Rerunning it finds no `NULL` names. `minted_asset` needs no repair: its writers
already stored the empty name as a zero-length value. On a Preview IndexerDB
(1.43M `asset_mint_burn` rows, 117,296 with a `NULL` name and no duplicates)
the backfill took about 10 s on SQLite.

Migration `redeemer-data-hash-index` (identifier derived from its name, after
`asset-mint-burn-empty-name`, declared in `migration-manifests/`) creates
`redeemer_data`. The backfill walks `redeemer` in batches of 5000 (cursor: last
`id`), hashes each row's `data` and inserts its `redeemer_data` row, skipping
one a writer already stored. The contract phase then builds
`idx_redeemer_data_hash`, after the backfill rather than during it.

Migration `drep-stake-snapshot` (identifier derived from its name, after
`reward-stake-input-span-pool-range-index`, declared in `migration-manifests/`)
creates `drep_stake_snapshot` and its indexes, with no backfill: an existing
IndexerDB has no record of earlier boundaries' distributions, so its rows start
at the next boundary it derives. The SQL is the translated SQLite form on every
engine.

Migration `governance-ratify-tally` (identifier derived from its name, after
`drep-stake-snapshot`, declared in `migration-manifests/`) creates
`governance_ratify_tally` and its indexes, with no backfill: RATIFY's tallies
of earlier boundaries were not kept, so an existing IndexerDB's rows start at
the next boundary it derives. The SQL is the translated SQLite form on every
engine; its `numeric` columns are `BOOLEAN` on Postgres and MySQL.

Migration `pool-relay-port-metadata-presence` (identifier derived from its
name, after `asset-mint-burn-empty-name`, declared in `migration-manifests/`)
adds the nullable boolean columns `pool_registration_relay.port_present` and
`pool_registration.metadata_present`, with no backfill. The ledger allows a
relay port of 0 (`port = uint .le 65535` inside `port / nil`) and pool
metadata with an empty URL and an empty hash, so the stored values alone
cannot tell them from an absent port or absent metadata, and the
owner-witness rule compares that presence. Rows written before it keep NULL.
Their presence is known when the values establish it (a non-zero port, a
multi-host name relay, which has no port, or a non-empty metadata URL or hash,
as only present metadata was stored) and unknown otherwise
(`PoolRegistration.PresenceKnown`). Queries and the rebuilt parameters infer
an unknown presence as absent, as before. The owner-witness rule cannot
compare with such parameters: `LedgerView.PoolPendingParameters` returns an
error, not a storage fault, when the parameters the rule compares with have an
unknown presence, and gouroboros then requires the owner witnesses. A row's
true presence is only recorded when it is written again, by a replay or a
fresh sync; an import or certificate replay that hits the existing row sets
`metadata_present` only where it is NULL. The live UTxO set's pool encodings carry the same flags, and
records written before them decode with the flags unknown.

#### Spend rows

A holding is live while its output has no `utxo_spend` row, so no writer keeps
a copy of the spend on the holdings: every writer of a spend writes one
`utxo_spend` row (or deletes it) and every live asset read tests the holding's
`utxo_id` against the spend table's primary key.

| Writer | Spend row |
| --- | --- |
| Block apply, every engine: `spendUtxos` | One batched insert per transaction's inputs, after the `spendLookup` read |
| Batched historical replay overlay | `insertUtxoSpends` over the outputs the overlay marked spent, and the outputs created and spent inside one batch, which are inserted with their spend |
| `SetUtxoDeletedAtSlot` | Inserts the row, or names the spender of a row an earlier write left without one |
| `MarkUtxosDeletedAtSlot` | Inserts rows with a NULL spender for the live outputs it names |
| Import or restore of an output with a `DeletedSlot` | Inserts the row when the output is new; a live re-import of a spent output deletes it |
| `SetUtxosNotDeletedAfterSlot`, `DeleteTransactionsAfterSlot` (spends undone) | `DELETE FROM utxo_spend` by slot, or by `spender_tx_id` |
| `DeleteUtxosAfterSlot`, genesis removal, prune | The `utxo` delete cascades to the row and to the holdings |

Core storage mode writes no holdings; its spend rows are the same. The holdings
of an output created and spent inside one batch overlay are never written.
`TestAssetHoldingSpendStateFollowsSpendRows` checks the holdings after
each writer. A spend costs one insert at the end of `utxo_spend`; the holdings
of the spent output are not touched.

#### Reward-live-stake running totals in replay

`SetTransactionBatchedHistorical` applies net deltas to the
`reward_live_stake.utxo_stake` running totals for outputs it actually inserts
and inputs it actually spends; a first touch without an existing running-total
row establishes its total from the live UTxOs. A replay that also debits
withdrawals (the indexer's block replay, which derives account state itself
and has no finalizer before the epoch boundaries it crosses) also refreshes the
row of every credential a registration, delegation or deregistration
certificate touches, so `pool_key_hash` and `registered` are current when a
boundary reads the aggregate.

#### Snapshot and Reward-State Retention

Every epoch transition runs `cleanupOldSnapshots`. The LedgerDB applies the
same bounded retention in every storage mode: it keeps the four epochs the
Shelley rotation and delayed reward model need (current through current-3) and
prunes older reward inputs and outputs. Pool snapshots use the same default
window, subject to the deferred-header and acquired-point retention pins below;
those pins can retain at most 24 epochs.

Historical API data is a separate IndexerDB responsibility. Its writer derives
and retains `reward_stake_input`, `reward_pool_output`,
`reward_account_output`, and `pool_stake_snapshot` for historical Blockfrost,
Koios, and point-query reads. A core node has no such historical copy and
reports data below the LedgerDB window as not retained. The Koios parity
observer does not alter either store's retention.

Pruned from the LedgerDB at `epoch < current-3`:

| Table | Scales with | Pruned by |
|---|---|---|
| `pool_stake_snapshot` | pools per epoch | `DeletePoolStakeSnapshotsBeforeEpoch`, through the retention guard |
| `reward_stake_input` | delegators per epoch | `DeleteRewardStateBeforeEpoch` |
| `reward_stake_input_span`, `reward_stake_input_epoch` | credentials changed per epoch | `DeleteRewardStateBeforeEpoch` (single statements) |
| `reward_pool_output` | pools per epoch | the ledger staging path of `DeleteRewardStateBeforeEpoch` |
| `reward_account_output` | delegators per epoch | `DeleteRewardStateBeforeEpoch` |

`cleanupOldSnapshots` calls both reward prunes with no transaction, so the
store deletes by primary key in batches, each in its own write transaction,
walking the table forward from the last key removed. A batch is sized from how
long the previous full batch held the write connection, aiming at 750ms, and
each table's settled size carries to the next prune. Block application can take
the connection between batches. Cancelling the caller's context stops the prune
before its next batch; the predicate is monotone in epoch and every batch is
idempotent, so an interrupted prune is completed at the next boundary. Inside a
caller-supplied transaction the prune is a single statement.

Retained for the life of the database: `epoch`, `epoch_summary`,
`reward_ada_pots`, `reward_snapshot`, `reward_seed_failure`,
`imported_pool_block_count`, `imported_epoch_block_total`, and
`reward_pool_input`. The IndexerDB also retains `reward_pool_output` for every
epoch; the LedgerDB prunes it to the window together with
`reward_account_output`. `epoch`, `epoch_summary`, and `reward_ada_pots` have
one row per epoch; `reward_snapshot` and `reward_seed_failure` can have one row
per snapshot type per epoch; and `reward_pool_input` and `reward_pool_output`
are roughly one row per pool per epoch, so full history is on the order of a few hundred thousand rows on a test
network and a few million on mainnet. Only the two per-credential tables scale
with delegator count — about 5k rows per epoch on preview and 1.3M on mainnet —
which is why they alone stay windowed. No before-epoch delete method exists for
any retained table on `metadata.MetadataStore`.

**Deferred-header retention pin.** `pool_stake_snapshot` has one
extra retention rule the two windowed reward tables do not: it is the
leader-eligibility basis a *queued/deferred header* validates against. If the
mark snapshot such a header needs (`StakeSnapshotEpoch(epoch) = epoch-1`) were
pruned out from under it, `resolveElectingSnapshotAtSlot`
(`ledger/verify_header.go`) would find no pool snapshot row for the header.
`cleanupOldSnapshots`
therefore prunes `pool_stake_snapshot` *through a retention guard*
(`Manager.SetPoolSnapshotRetentionGuard`, wired at node start to
`LedgerState.PrunePoolSnapshotsWithRetentionFloor`). Under one dedicated lock
(`deferredHeaderValidationMu`), held across the eviction and the floor read but
**not** across the pool-snapshot delete, the guard:

1. **Evicts abandoned headers.** A deferred header beyond the *rollback horizon*
   — below `tip - calculateStabilityWindow()` (3k/f slots, 2k in Byron) — is
   abandoned: a canonical one is consumed at apply, and chain selection can no
   longer re-adopt a fork that deep. It is dropped from the set and its
   persisted marker deleted instead of pinning its snapshot forever. This is
   what bounds retention in practice. Eviction is gated on the horizon rather
   than on the bare tip because it deletes the durable marker too, and that
   marker is the only thing that makes `deferredHeaderValidationRequired` return
   true at apply: a point evicted while a rollback could still re-adopt its fork
   would apply with `required == false`, so `verifyDeferredBlockHeaderState`
   returns nil and the block is adopted with its stateful leader-eligibility
   check never run. Keys whose slot cannot be parsed are evicted regardless —
   they can never be validated.
2. **Computes the floor** as the minimum of the leader snapshot epoch
   (`StakeSnapshotEpoch` of the ledger epoch label when the slot lies beyond an
   empty epoch, else of `epochOf(slot)`) over the surviving deferred headers and lowers the pool-snapshot delete
   boundary to it when it is below `current-3` (reward-table retention is
   untouched at `current-3`). While ANY surviving deferred slot is not yet
   mappable to an epoch, the floor is **0** (retain everything) so the snapshot
   the header will need once the epoch cache advances is not pruned meanwhile.
   After an empty epoch the guard additionally lowers the boundary to the
   snapshot the frozen leader distribution reads (`StakeSnapshotEpoch(label)`),
   and that bound is not subject to the depth cap: no later boundary captures a
   replacement.
3. **Clamps to a depth cap.** The boundary is clamped up to
   `current - poolSnapshotRetentionMaxDepth` (24), a hard backstop so even a
   stuck header can never pin more than a bounded number of epochs of pool
   snapshots (~1.3M rows/epoch on mainnet). It never rises above the default
   window.

Eviction and the floor read share one lock acquisition, so `prune` receives a
coherent view of the deferred set. Pruning runs after the lock is released.
Block apply already holds the SQLite write connection when it takes
`deferredHeaderValidationMu` in `deferredHeaderValidationRequiredWithMode`.
Holding that lock during pruning would reverse their order and risk deadlock.

Evicted-marker cleanup checks membership under the same lock and releases it
before each blob-store delete. If a key returns to the set during a delete,
`deleteDeferredMarkerUnlessReadmitted` restores the marker with its source
value. This keeps the marker available for startup recovery.

Each fetched copy that defers header validation owns a separate in-memory
claim on the point's durable marker. Discarding a copy releases its claim.
Accepting a copy transfers its claim to the point. Markers retained this way
or recovered at startup remain pinned independently of new fetches.
Cleanup deletes an unretained marker after its last claim is released and
serializes the delete with the write required before a new deferred copy can
enter the chain. Apply resolves the marker for the point and removes it
after commit.

**Acquired-point retention pin.** `pool_stake_snapshot` is also held for
LocalStateQuery points that clients currently hold, since a pinned
`GetStakeDistribution`/`GetPoolDistr2` reads the mark snapshot of the point's
epoch (`StakeSnapshotEpoch(epochOf(slot))`). After the deferred-header lock is
released and before `prune` runs, `PrunePoolSnapshotsWithRetentionFloor` passes
the boundary through `capPoolSnapshotPruneBefore`, which lowers it to the
oldest acquired point's mark-snapshot epoch and announces the result under the
pin registry's lock (`ledger/acquired_point_pins.go`); slots are mapped against
one epoch-cache snapshot, which takes no lock. The same
`current - poolSnapshotRetentionMaxDepth` (24) depth cap clamps it, so an
acquired point holds pool snapshots back no further than a deferred header
can, and a slot that cannot be mapped retains down to that cap rather than
everything. Reward-table retention is unaffected.

Unlike a deferred header, an acquired point cannot recover from a snapshot
pruned in the narrow window around the floor read: a deferred header is
re-checked on a later pass, but a pinned query against a missing snapshot
simply fails, and the LocalStateQuery protocol has no failure reply mid-query,
so the connection drops. That is why the floor is announced before the delete
and Acquire's verify also refuses a point below an announced floor. The pin is
released on the lifecycle described under SQL Conventions. The guard applies
to the LedgerDB in every storage mode; the IndexerDB's historical copy does
not change this consensus-state retention rule.

Releasing the lock before `prune` means a header admitted after the release is
not pinned by the pass in flight. This is safe because the retention floor is a
*lower-watermark recomputed every cleanup pass*: such a header needs a
below-`current-3` snapshot only if it is deeply lagged, and the next pass pins
the lower floor and the header resolves then. The pin never prunes more than the
default window, releases as headers resolve (the set shrinks) or are evicted,
and with no guard set is byte-identical to the original behavior. At startup,
`repopulateDeferredHeaderValidation` reads the blob-store markers with
`ListDeferredHeaderMarkerValues` before the first cleanup, so the pin covers
headers still awaiting apply from before the restart.

The pin is what makes a deferred header *resolve* (its snapshot is retained
until the cursor reaches it). The classification in `verifyBlockHeaderStateWithAuthorization` is
deliberately narrow and consensus-safe: a leader-stake snapshot reported
unavailable is deferred ONLY while the apply cursor is still behind the header's
slot (the snapshot is not yet produced — recoverable). Once the cursor has
caught up, a still-empty distribution is a genuine, permanent gap for that epoch
and stays a hard rejection, exactly as before — deferring it forever would adopt
a block whose leader eligibility is never checked. A producer absent from a
*populated* snapshot is authoritative ineligibility and always hard-rejects.

Together the retained tables are the full per-epoch reward record a historical
closed-epoch comparison needs: the pots the epoch was paid from, both sets of
aggregates (leader-election totals in `epoch_summary` and reward-basis totals in
`reward_snapshot`, which differ because the reward basis is derived from
`reward_live_stake` and excludes pools with degraded registration data), each
pool's inputs (delegated and owner stake, pledge, cost, margin, reward account,
block counts), and each pool's results (apparent performance, optimal and total
reward, leader reward, member reward total). What is not answerable outside the
window is anything per-delegator: which credentials backed a pool's stake, and
what each account was paid.

When a retained `reward_snapshot` and `reward_pool_input` set has lost its
windowed `reward_stake_input` rows, reward calculation reconstructs the
per-credential rows from historical delegation, UTxO, reward-delta, and pool
registration state at the retained snapshot slots. The result is accepted only
when every pool's delegated stake, owner stake, and delegator count reconcile
with its retained pool input; a small bounded rounding difference is assigned
with a total order over stake, pool key hash, credential tag, and staking key,
so database and query iteration order cannot change which credential receives
the adjustment. An incomplete or materially mismatched reconstruction is
logged and skipped instead of reaching `ValidateRewardCalculatorInputs` with a
bad bundle and aborting the epoch rollover.

Reconstruction itself performs reads only. A synchronous boundary calculation
carries the rows into `ApplyStakeRewardApplication` and saves them in the same
metadata write transaction as the reward application. Async precompute carries
the same rows in `StakeRewardApplication`; after its rollback-generation and
snapshot-content guard succeeds, the short write phase saves the rows together
with the outputs and updated ADA pots. A failed save therefore rolls the owning
transaction back instead of exposing a partial reconstructed credential set.

Rollback is separate from retention and unaffected by it. Retention only ever
deletes rows below the window, so it never competes with a rewind. The set
rolls its reward rows back through its journal. The v0.94.2 revert
(`Database.RevertStoredLedgerAfterSlot`) deletes a metadata store's
rolled-back reward state through `DeleteRewardStateAfterSlot`, which
removes reward inputs, snapshots and pots captured or bounded after the
rollback slot, and reward outputs captured after it: an output's
`boundary_slot` is the boundary that applies it, which a rollback in the
epoch before that boundary does not reach. The revert also deletes the
metadata store's `pool_stake_snapshot` rows of every epoch after the newest
one the rollback leaves (`DeletePoolStakeSnapshotsAfterEpoch`), and its
`epoch_summary` rows of those epochs (`DeleteEpochSummariesAfterEpoch`).

Historical reward credits and
withdrawals remain in account_reward_delta, and certificate/registration history
is retained independently; reward_account_output retention is not an input to
this reconstruction.

#### Committee Hot-Key Authorization Retention

`auth_committee_hot` records one row per `AuthCommitteeHot` certificate and
never overwrites, but only the newest authorization per cold credential is ever
read back (`GetActiveCommitteeMembers`, `GetCommitteeMember`). On preprod at
slot ~79.48M the table held 648,758 rows for 35 distinct cold credentials. The
certificate write path therefore prunes superseded rows for the credential it
just wrote, in batches bounded per certificate so no single applied block turns
into a large delete. Every 24 hours, store-level maintenance finds candidate
credentials on the read connection, closes that cursor, and applies the same
bounded deletes one credential at a time until no superseded rows remain. Each
selected row is deleted by its integer primary key, so delete planning does not
depend on table cardinality statistics staying current while imports grow the
table. Closing the discovery cursor before deleting prevents the maintenance
sweep from holding a read snapshot while it drains the history. This second
path is required for a credential that stops re-authorizing: its old rows must
drain even though no later certificate will revisit that partition.

API storage mode runs neither path and keeps every authorization: the
Blockfrost committee vote endpoints select a cold credential's votes through
every hot credential it has authorized, and a pruned superseded row would drop
the votes its hot key cast. The table then grows by one row per certificate
(648,758 rows on preprod at the slot above). A database that pruned the table
before this rule applied can hold votes whose hot key no row maps to a cold
credential (`HasUnattributedCommitteeVotes`); while one exists the
cold-credential vote list answers "not retained" rather than omit them. The
check on SQLite is an `EXCEPT` of the committee voters and the authorized
hot credentials, merged from the covering indexes `idx_vote_voter` and
`idx_auth_committee_hot_hot_credential_identity`; PostgreSQL and MySQL keep
the correlated `NOT EXISTS`, since MySQL has `EXCEPT` only from 8.0.31. On
SQLite the `NOT EXISTS` probed the authorization index once per vote (3,243,798
preprod committee votes: 2.3 s, against 0.48 s merged, through the Go driver).

Retention rule, applied per `(cold_credential_tag, cold_credential)`: keep every
row with `added_slot` above the horizon, plus the single newest row at or below
it, where the horizon is `min(tipSlot - retentionSlots, liveImmutableSlot)`.

`retentionSlots` is `sqlstore.DefaultCommitteeAuthRetentionSlots` (129600 slots
= 3k/f for k=2160, f=0.05 — the Shelley stability window, and the same
immutability bound `internal/historyexpiry` uses to expire block history),
overridable with `sqlstore.Config.CommitteeAuthRetentionSlots`. It only
approximates the rollback bound: Ouroboros bounds a legal rollback in *blocks*
(`securityParam`), not slots, and the chain enforces exactly that block count
(`Chain.rollbackExceedsSecurityParam`, measured from the highest block index the
persistent chain has held, its rollback anchor), so a chain sparser than the 3k/f assumption — a devnet with a
low active-slot coefficient, or an occasional sparse span of an otherwise
healthy chain — can have a legal rollback target below `tipSlot -
retentionSlots`. Pruning to that slot-only horizon
would then permanently delete the authorization the rollback needs to restore.

`liveImmutableSlot` is the actual bound when it is fresh: the slot of the block
`securityParam` blocks behind the tip, as `Chain.PointAtDepth` resolves it.
`sqlstore` cannot compute this itself (`chain` already imports `database`, so
the reverse import would cycle), so `internal/committeeauth.Syncer` resolves it
periodically from the live `Chain` and `LedgerState` the node holds and pushes
it in through `Store.SetCommitteeAuthImmutableSlot` (wired in
`node.go`/`node_lifecycle.go`, independent of `historyExpiry`). A fresh
`liveImmutableSlot` is at or below every legal rollback target S — the node's
own rollback check forbids a target shallower than `securityParam` blocks from
the tip it was resolved against — but nothing is claimed about `tipSlot -
retentionSlots` relative to S beyond the density assumption above: the minimum
is safe because `liveImmutableSlot` alone is, not because both candidates are.
Retention is per credential, not a global row cap, and it only ever deletes
below the horizon.

**Suspension.** A cached `liveImmutableSlot` can be safe when resolved and
still be wrong by the time it is used, because "at most `securityParam` blocks
behind the tip" describes one instant, not a ratchet. Peer-initiated rollbacks
are held to a ratchet: the chain measures them from its rollback anchor, the
highest block index it has held, which it persists as the block-store value
`chainstate/chain_rollback_high_water` (`database.RollbackHighWaterKey`) before
any rollback removes blocks and restores on load, so successive rollbacks cannot
undercut the cached value.
An operator truncate removes the blocks above its target and then caps the value
at the target's block index (`Database.LowerRollbackHighWater`) before the
transaction that truncates metadata. The pending-truncate marker is cleared
after that transaction commits, so a stop anywhere before leaves the marker and
the resumed truncate repeats the steps, and a restart does not measure
rollbacks from blocks that no longer exist.
Local recovery that deliberately descends past K one K-bounded step at a time
lowers the anchor to the tip first (`Chain.ResetRollbackAnchorToTip`) and so can
land *before* a value cached earlier. `DeleteCertificatesAfterSlot` therefore
invalidates the cached value on every rollback, and `committeeAuthHorizon`
treats "a live syncer is wired (`SetCommitteeAuthImmutableSlot` has been called
at least once) but currently has no value" — bootstrap before the first
resolution, a resolution failure, or a post-rollback invalidation awaiting the
next sync — as a reason to suspend pruning entirely rather than fall back to
the slot-window assumption alone. A `Store` nothing has ever pushed a live
value to (every existing test, and any non-node caller such as a backfill or
inspection tool) keeps the pre-live-sync slot-window-only behavior unchanged.

Rollback safety: `DeleteCertificatesAfterSlot` deletes `auth_committee_hot` rows
with `added_slot` above the rollback target S. Whenever pruning runs at all
(not suspended), the horizon is at or below S. If a row exists between the
horizon and S it is retained (everything above the horizon is) and dominates
every older row; if none does, the correct answer is the one pre-horizon row
the rule retains. The post-rollback query result is therefore identical
whether or not pruning ran, and a credential's last row is never removed, so a
credential that has an authorization can never become one that has none.

Pruning and rollback acquire the write connection before the immutable-slot
mutex. Certificate writes pass their existing transaction to the prune; the
maintenance sweep opens a write transaction before it calls the same helper.
Rollback already owns that connection before it takes the mutex exclusively to
invalidate the cached slot. The prune holds its read lock across the delete, so
horizon selection and deletion stay ordered without a lock cycle.

SQLite deletes the selected authorization IDs individually using cached
primary-key statements, avoiding stale-statistics table scans. PostgreSQL and
MySQL delete the selected IDs in one bounded batch to avoid one network round
trip per row.

The partition is the tagged credential, so a script-hash credential never prunes
a key-hash credential sharing its 28 bytes. `committee_member` is not pruned:
`CommitteeStateAvailable` reads it including soft-deleted rows to tell an
authoritatively empty committee from an unpopulated one, and pruning it would
destroy that distinction.

`resign_committee_cold`, `update_drep`, `registration_drep`, and
`pool_registration` keep full history and are not pruned. The same rule would be
sound for `resign_committee_cold` (its readers take `MAX(added_slot)` per
credential), but it grows at most once per member per term rather than per
re-authorization, so it has no observed growth problem. The DRep and pool
tables are read by first-seen/`MIN(added_slot)` aggregates as well as latest-row
lookups, so a latest-plus-window rule would change their answers and they need
a different analysis.

## Blob Store Reference

All blob plugins expose the same logical keys. Badger stores these binary keys
directly. GCS and S3 hex-encode the logical key bytes into object names; S3 may
prepend the configured object prefix. After an isolated cloud restore, both
cloud providers insert `.dingo-namespaces/<id>/` between that configured prefix
and the encoded logical key. The selected ID is stored in
`.dingo-blob-namespace` beside the local metadata store, so the data-directory
activation also selects the matching blob generation. A missing marker preserves
the original object-key layout for existing databases; legacy S3/GCS iteration
excludes nested namespace objects so backup and reset continue to see only
legacy keys. A later successful restore reclaims the superseded namespaced
generation. The first restore from the marker-free layout retains its legacy
objects because deleting their prefix would also delete the nested active
namespace. Durable cleanup state is retried before a later live restore creates
its own record, and an incomplete recovery directory without a record is removed
consistently during retry and startup cleanup.

S3 and GCS reserve the logical keys `immutable/<NNNNN>.chunk`,
`immutable/<NNNNN>.primary` and `immutable/<NNNNN>.secondary` for the
ImmutableDB chunk files of the object-backed `storage.immutable` providers
(`database/plugin/blob/{aws,gcs}/immutable_files.go`). They are hex-encoded
into object names under the same prefix and restore namespace as every other
key, so the object name is the hex of the whole key, not a readable
`immutable/` path. They are not blob values: blob iteration skips them, so the
logical blob backup does not contain them and the blob store's `Reset` does
not delete them. Only the ImmutableDB provider reads, writes, lists and
deletes them, through `blob.ImmutableObjects`.

### Sync and Leios value placement

Mithril sync (run mode `sync`) uses a 1 KiB Badger value threshold by default
in both Core and API storage modes. Larger block CBOR values go to the value
log instead of being rewritten through LSM compactions during import. Badger
compresses only SST blocks, so in API mode those values are stored
uncompressed: the store is larger than with inline ZSTD values (about 26% on a
Preview import, where the copy wrote 54% fewer bytes and finished 34% sooner).
Core Leios uses the same 1 KiB threshold so large endorser transaction closures
live in the value log rather than being copied through the inline-value read
path and rewritten through LSM compactions. API Leios and the other run modes
retain the 1 MiB default. The blob provider's `valueThreshold` setting
overrides either default. Badger records the placement with each value, so
changing the threshold does not require rewriting existing records and both
placements remain readable. Badger fixes the threshold when the store opens, so
node-managed Mithril restores and stream catch-up, which run inside `serve` on
the store `serve` opened, keep the serve default.

Core sync mode uses a 1 GiB Badger memtable by default to improve bulk-import
throughput. Other storage modes and run modes retain the 128 MiB default. The
blob provider's `memTableSize` setting overrides the selected default.

### Badger Close and the Directory Lock

Badger holds an exclusive `flock` on its directory and releases it only by
closing the descriptor. A child process forked while that descriptor is open
holds a copy until its exec completes, so on Unix a concurrent `os/exec` call
can keep the directory locked briefly after `badger.DB.Close` returns. Restore,
truncate, and startup preflight reopen the `blob` directory in process, and
restore reopens the UTxO set directory, so each close that closes the
database waits in `dirlock.WaitRelease` (`database/internal/dirlock`):

- `badgerutxo.Store.Close` on an owning store returns only after the wait,
  including when `badger.DB.Close` fails. Closing a snapshot store leaves the
  database open and does not wait.
- `BlobStoreBadger.Closed` is closed only after the wait, which runs after a
  successful `badger.DB.Close`. `CloseContext` returns early if its context
  ends first, so a caller that reopens the directory waits on `Closed`.
- `badgerutxo.Open` waits the same way after closing a store it failed to
  open, and `badgermem.Open` before retrying an empty memtable.

The wait ends when the probe has acquired and explicitly unlocked the directory,
at its five-second bound, or at once when the directory cannot be opened or
`flock` fails with an error other than "would block" or an interrupt. The two
close paths log the bound; the badgermem.Open retry wait logs nothing.
Completion therefore does not guarantee a free lock: one held past the bound
most likely belongs to another process, so the close logs a warning and returns
without an error, and the next open reports the lock. Windows children do not
inherit the handle, so the wait is a no-op there.

### Empty Memtable Files After a Hard Kill

A process killed while badger creates a new memtable write-ahead file leaves a
zero-length `*.mem` file, and badger's own open (`openMemTables`) then fails
with `while opening fid: N err: Create a new file`. That failed open has
already extended the file to its working size, so the on-disk blob store and
the live UTxO set (`badgerutxo.Open`) open such a store through
`database/internal/badgermem.Open`, which retries exactly that failure once.
Nothing is deleted or rewritten outside badger: the repair happens inside
badger while it holds its directory lock, so a directory another process has
open is left alone. The blob store logs the retry as a warning.

### Cross-Store Durability Contract

The ledger's tip (`chainstate/tip`, written by `Database.SetTip`) names the
last block whose effects are committed. A transaction that sets it and holds a
metadata handle does not write it with its other blob writes: `Txn.Commit`
writes it through a blob transaction of its own, on the side of the metadata
commit that keeps the stored tip at or below the block the committed metadata
reaches. A tip that advances is written after the metadata commit succeeds, so
it never names a block whose metadata writes were lost. A tip that retreats (a
lower slot, or another block at the same slot) is written and flushed with
`BlobStore.Sync` before the blob and metadata commits of the revert, so it
never names a block whose metadata rows are gone. Either write precedes the
after-commit callbacks, the LedgerDB update among them. A stop between the two
writes therefore leaves the tip at the lower block: the ledger applies the
blocks above it again, an interrupted truncate repeats its revert from its
pending marker, and the rewind of a v0.94.2 database, whose completion mark
commits with the revert, runs again from the lower tip. A failed tip write
fails the commit.

A retreating tip is written together with `chainstate/tip_revert_pending`
(`database.TipRevertPendingKey`), which holds the same tip. Once the metadata
commit has succeeded, `Txn.Commit` deletes it; the commit of a later
`TruncateAfterSlot` deletes it as well, whether or not the stored tip had to
move, since that is the revert run again. No other tip write removes it. The delete is not flushed: losing it repeats a revert
that already happened. A stop between the tip write and the metadata commit
therefore leaves the mark, and it is the only record that the metadata rows
above the tip are still there: the tip already names the target, and a
rollback with no undo subscriber writes no outbox record. At start the ledger
reads it (`Database.TipRevertPending`). When it names the stored tip, the
ledger runs `TruncateAfterSlot` at that tip again
(`LedgerState.repeatInterruptedTipRevert`), and a rollback or outbox recovery
whose target is the tip the ledger already has does the same instead of
returning early. A mark naming any other point belongs to a revert the ledger
has moved past and is removed (`Database.ClearTipRevertPending`). `Database.GetTip` returns what the transaction itself set,
the tip of a read-only transaction's blob snapshot, or otherwise the committed
tip. It never reads through a read-write blob transaction, because the block
store would then refuse that transaction's commit whenever the ledger moved
the tip meanwhile. The text below calls this value the metadata tip where it
describes its order against metadata commits.

The metadata rows a commit writes and the block bytes they reference live in
two independently
durable stores, so their commit order and their *durability* order both matter.
`database.Txn.Commit` commits the blob transaction first, then calls
`BlobStore.Sync`, then commits the metadata transaction. Only transactions that
span both stores pay the sync; blob-only bulk paths (for example
`chain.addRawBlocks`, which batches 50 blocks per blob transaction) sync at
their own barriers, and `Sync` is a store-wide flush, so the next combined
commit also makes those earlier batches durable.

Metadata operations follow the caller's context until a write transaction
begins committing. A caller already canceled at that boundary causes rollback
before any blob commit. Once commit begins, cancellation and deadlines no
longer abort the metadata transaction: both stores must finish even if the
caller cancels during blob sync. Provider or sync failures still report the
existing partial-commit errors and require recovery. Read-only transactions
remain cancelable throughout their lifetime.

The ordering exists because the two stores fail asymmetrically. SQLite runs
`journal_mode=WAL` with `synchronous=NORMAL` (WAL is set once at open by
`ensureWALJournalMode` rather than as a per-connection `_pragma`: SQLite takes
the rollback-to-WAL transition's exclusive lock without consulting the busy
handler, so running it on every connection makes a concurrent open fail outright
with `SQLITE_BUSY` instead of waiting, and journal mode is persistent in the
database header so once is enough; `busy_timeout` leads the remaining pragma
list, because the driver applies `busy_timeout` before every other `_pragma`
directive and anything ahead of it would run with no busy handler installed), so
committed metadata reaches disk at WAL checkpoints. The write connection never
checkpoints at commit (`sqliteWritePragmas` sets `wal_autocheckpoint(0)`, and
the bulk and restore pragmas keep 0), because the copy and fsync inside `COMMIT`
stalled the single writer; `checkpointWAL` runs a PASSIVE checkpoint every two
seconds on its own connection instead, so several commits' worth of touches to a
hot B-tree page coalesce into one checkpoint write. The read pool keeps
`wal_autocheckpoint(10000)` via `sqliteReadPragmas`. `modernc.org/sqlite`
applies the remaining `_pragma` values in sorted order, not DSN order, so each
DSN carries the pragma exactly once. Badger is opened with its default
`SyncWrites=false` and a 128MiB memtable, so committed blob writes can sit
unflushed far longer — at chain tip dingo writes only a few MiB of blocks per
hour, so the memtable may not rotate for hours. Without the sync barrier an
unclean host shutdown leaves a durable metadata tip pointing at blocks the blob
store discarded, which is the inverse of the invariant the rest of the system is
built on: blocks *ahead* of the metadata tip are indexed again, but blocks
missing *beneath* it cannot be rebuilt.

Each SQLite connection in the read and write pools also sets
`journal_size_limit=67108864` (64 MiB).
After a checkpoint resets the WAL, SQLite can shrink the retained file to this
limit instead of preserving a larger burst indefinitely. This is not a ceiling
on an active WAL: a transaction can grow it beyond 64 MiB, and a reader holding
an older snapshot can prevent reset and leave the file larger. The periodic
TRUNCATE checkpoint below remains the operation that can reduce an idle WAL to
zero.

Each connection in both pools also sets `threads=4`, which lets SQLite use up
to four helper threads for large sorts during normal operation.

The write connection (not the read pool) also sets `temp_store=MEMORY`
(`sqliteWritePragmas`). Inside a write transaction, a multi-row
`INSERT ... RETURNING` keeps a statement journal of the pages it modifies, and
SQLite moves that journal to an anonymous temp file once it exceeds its
64 KiB in-memory threshold; with `temp_store=MEMORY` it stays in RAM, bounded
by the pages one statement touches. Sorter and materialised-subquery
temporaries stay in memory on this connection too. A single writer keeps that
memory to one connection.

Pending schema migrations, deferred index builds, and retained index repairs
use file-backed temporary storage on their pinned SQLite writer connection.
They request a page cache of at most 16 MiB and temporarily disable memory
mapping and sorter helpers. SQLite can then spill sorted runs to disk as the
index grows. SQLite chooses its temp directory using `SQLITE_TMPDIR`, `TMPDIR`,
and platform defaults. On memory-constrained deployments that directory needs
disk-backed space for the sorter runs and any temporary statement journals.
The cache setting bounds the requested SQLite page cache. The process still
uses memory for other connections, and the OS can cache the temporary files.
These bulk operations restore the connection settings before ordinary writes
resume, including after cancellation. If a setting cannot be restored, the
operation returns an error naming the restore and the writer connection is
dropped from the pool. They leave `synchronous` and `journal_mode` unchanged.

**Periodic forced WAL checkpoint (`checkpointWAL`,
`database/plugin/metadata/sqlite/shared_sqlstore.go`).** Moving the checkpoint
off the commit path (above) fixed the write-amplification problem but surfaced a
second one: `dingo_database_sql_wal_bytes` (below) never showed a single
decrease, on any of four live instances, one of which had no other change
applied at all. `wal_autocheckpoint` only ever invokes a PASSIVE checkpoint, and
PASSIVE — like FULL and RESTART — backfills WAL frames into `metadata.sqlite`
and lets future commits reuse that reclaimed space, but does not shrink the
`-wal` file itself. The `journal_size_limit` above can shrink it when SQLite
resets the WAL, while `SQLITE_CHECKPOINT_TRUNCATE` can reduce it to zero.
Verified directly against a copy of a live, actively-growing `metadata.sqlite`:
with zero readers blocking it (every attempt reported `busy=0` with
`checkpointed==log`, i.e. a fully successful checkpoint), PASSIVE, FULL, and
RESTART each left a 68062432-byte `-wal` file at exactly 68062432 bytes, while
TRUNCATE alone dropped it to 0. So the gauge — a plain `os.Stat` of that file —
could never show reclaim under PASSIVE checkpoints alone, no matter how well
passive checkpointing was working underneath; the file's on-disk footprint is a
high-water mark under PASSIVE checkpoints alone. With `journal_size_limit`
configured, reset WALs can be capped at 64 MiB, while `checkpointWAL` is the
operation that can reduce the file to zero: a `Store.Checkpoint` callback (a
hook alongside `Store.Maintenance`, on its own two-second ticker independent of
the `Maintenance` and `Vacuum` cadences — see `sqlstore.Config.Checkpoint`) runs
`PRAGMA wal_checkpoint(PASSIVE)` every two seconds and attempts
`PRAGMA wal_checkpoint(TRUNCATE)` on every 60th tick (two minutes). Before truncating,
`checkpointWAL` runs PASSIVE and proceeds to TRUNCATE only when PASSIVE reports
every WAL frame checkpointed. If a reader or writer prevents PASSIVE from
draining the WAL, the truncation attempt is skipped. A reader at the WAL tip can
still make TRUNCATE return `busy` even after PASSIVE drains the frames. In
either case the file stays at its current size until a WAL reset or later
TRUNCATE succeeds.

Mithril bootstrap completes its final ImmutableDB copy before ledger-state
import. The copy writes block and transaction metadata in addition to blob
data, so running it beside the ledger import would create two independent
SQLite metadata writers. Both phases retain idempotent resume behavior; an
interruption retries incomplete work without requiring their metadata
transactions to overlap.

Startup migrations commit on the write connection before `Store.Start` marks
the store ready and starts the scheduled ticker. `Store.Start` therefore runs
`BulkCheckpoint` on the checkpoint cadence for the duration of the upgrade, so
each committed backfill batch and index build can be backfilled while the next
one runs, and stops it before the scheduled ticker takes over.

The checkpoint runs on a dedicated connection opened fresh for each attempt
and closed immediately after — never against `writeDB` or `readDB`. An
earlier version issued it against `writeDB` on the theory that
`SetMaxOpenConns(1)` would just serialize the checkpoint query behind any
write transaction already using that sole connection. Measured, that
serialization was the bug: `PRAGMA wal_checkpoint(TRUNCATE)` invokes the
driver's busy handler synchronously, and once a reader's open `readDB`
snapshot makes the truncate impossible, the call blocks for the full
`busy_timeout(30000)` before giving up — 30.04s measured — holding
`writeDB`'s only connection the entire time and blocking a concurrent
`writeDB` insert for 29.99s of that, for a result that was still `busy=1`
with nothing truncated. Neither Go context cancellation nor a shorter select
loop around the call can shorten that wait once it has entered the driver.
A dedicated connection with `busy_timeout(0)` (see `checkpointBusyTimeout`)
does not wait for SQLite locks. The current code first runs PASSIVE, which
does not wait for readers, and attempts TRUNCATE only after PASSIVE reports
the WAL fully drained. If a reader at the WAL tip still prevents truncation,
SQLite returns `busy=1` immediately; the result is logged at `Warn`, and the
next tick retries. The checkpoint statements never run on `writeDB`, so a
checkpoint blocked by a reader never waits out a busy timeout while holding
the write pool's sole connection. The truncate attempt does hold that
connection while it runs (described below), so writes wait for the attempt:
briefly when a reader makes it busy, and for the copy of the frames committed
since PASSIVE plus the database fsync when it succeeds. SQLite
tracks WAL locks at the shared-memory and file level rather than per
`database/sql` connection, so the dedicated connection still observes a
snapshot held open through `readDB`.

TRUNCATE also needs an instant with no write transaction open. The IndexerDB
catch-up writer runs one write transaction after another, and a
planner-statistics ANALYZE keeps `writeDB`'s connection for minutes, so a
truncate that only tried found the writer lock held at every tick: PASSIVE
copied every frame (`checkpointed_frames` equal to `wal_frames`), the truncate
reported busy, and the WAL grew for the whole catch-up. The truncate attempt
therefore takes `writeDB`'s connection (`holdWriteConnection`) before it runs
and gives it back as soon as the attempt returns. While it holds the
connection no transaction is open on it, and the writer's next transaction
begins after the attempt. The pool hands a released connection to a randomly
chosen waiter, so the attempt is granted after a few transactions, or when
ANALYZE ends, rather than waiting for a gap. PASSIVE still runs before the
hold, so the hold covers only the frames committed since. A reader that uses
the WAL at that instant still makes the attempt busy, and a busy attempt is
retried at the next truncate tick.
TRUNCATE, not the safer-sounding RESTART, is deliberate: as shown above,
RESTART does not shrink the file, so it cannot make the gauge move.

**SQL-side metrics.** Badger's own write/read/cache/GC counters
(`database_blob_*`, `database/plugin/blob/badger/metrics.go`) have existed for a
while but were never on a dashboard; the metadata store had no equivalent
instrumentation at all until the write-amplification investigation above added
it. `dingo_database_sql_operations_total{op}` (counter,
`database/plugin/metadata/sqlstore/metrics.go`) is incremented once per SQL
statement at Store's single query chokepoint (`instrumentedQueryer`), classified
by leading keyword (insert/update/delete/select/other) parsed past each query's
sqlc-generated `-- name: X :verb` comment; it is a no-op unless
`Config.PromRegistry` is set. `dingo_database_sql_query_duration_seconds{op,
query}` (histogram, same file and chokepoint, added alongside this section)
observes each statement's wall-clock duration at the same point, labeled by that
op classification plus the statement's query name itself
(`classifySQLStatement`, read from the leading `-- name: X :verb` comment;
`"unknown"` for a statement with no such comment, such as a PRAGMA or an unnamed
rollback, maintenance or API read statement). The query name is safe as a label
because it is a literal in the source, not user input or raw SQL text; a
runtime-built statement carries one fixed name per builder and shape. Both the
counter and the histogram cover every call site through `instrumentedQueryer` —
domain queries, committee pruning, deferred-index maintenance — including the
hot-statement cache's cached calls and
`transactionBatchAccumulator.insertTransaction`'s prepared batch-insert path
(`transaction_write.go`), both of which bypass `instrumentedQueryer`'s wrapper
entirely by calling their cached `*sql.Stmt` directly and are counted/timed
explicitly instead in `queryRowCached`/`execCached` (`prepared_stmt.go`) or
their own call site. For a multi-row SELECT issued through `QueryContext`, the
histogram observation is dispatch latency only: `database/sql` returns
`*sql.Rows` before the driver produces any rows, so the observation is recorded
before the caller's own `Next()`/`Scan()` loop — where a `:many` query's real
cost lives — does any work. `ExecContext`, `QueryRowContext`, and the
cached-statement path all block until the statement completes, so their
observations do reflect completion; see `countingQueryer.QueryContext`'s doc
comment (`metrics.go`) for the measured gap and why timing through `Close()`
instead is not available given the `*sql.Rows`-typed `queryer`/sqlc `DBTX`
interfaces this wraps. `dingo_database_sql_wal_bytes` and
`dingo_database_sql_disk_bytes` (`database/plugin/metadata/sqlite/metrics.go`)
are pull-based gauges sampled at scrape time — a plain `os.Stat` of
`metadata.sqlite-wal` and `Store.DiskSize()` respectively — the same pattern
Badger's own cache gauges already use rather than a background ticker.
`Store.DiskSize()`'s two `PRAGMA page_count`/`page_size` reads
(`sqliteDiskSize`, `shared_sqlstore.go`) run on a connection opened fresh for
the call and closed immediately after, mirroring `checkpointWAL` above rather
than using `writeDB` or `readDB`. An earlier version queried through `readDB`
directly, and one gauge read left a connection idled back into that pool
indefinitely (neither pool sets `SetConnMaxIdleTime`/`SetConnMaxLifetime`); from
that point on, `checkpointWAL`'s `PRAGMA wal_checkpoint(TRUNCATE)` logged "a
reader is still holding an old snapshot" on essentially every tick, rather than
only occasionally, for the rest of the process's life. Reproduced against a live
affected instance: an external, independently-opened `sqlite3 metadata.sqlite
"PRAGMA wal_checkpoint(TRUNCATE)"` returned the same `busy=1` result the
process's own `checkpointWAL` was logging, and moving this gauge to its own
dedicated connection (this change) made the warnings stop and the `-wal` file
shrink (observed ~130MB down to ~55MB on the affected instance) -- so the
correlation and the fix are real. What the mechanism is *not*, however, is "any
connection merely attached to the pool blocks TRUNCATE": SQLite's own
documentation for `wal_checkpoint` states that RESTART/TRUNCATE block only on an
active writer or a reader still reading an old snapshot, not on a connection
that is idle, and a direct reproduction confirms this for this exact driver and
DSN: an actual held, uncommitted read transaction blocks `TRUNCATE`
(`busy=1`), while a connection that merely ran `sqliteDiskSize`'s pre-fix query
pattern (two `QueryRowContext(...).Scan(...)` calls against `readDB`) and was
left open in the pool does not. So the specific, isolatable cause of the
production symptom is not "the idle connection's mere presence in the pool"; it
is left open here rather than
asserted, and the dedicated-connection fix stands on the production before/after
evidence and on matching `checkpointWAL`'s already-established pattern,
independent of a fully isolated microscopic explanation.
`dingo_database_sql_wal_bytes` is not a checkpoint-health signal on its own:
SQLite's PASSIVE/FULL/RESTART checkpoints backfill WAL frames into
`metadata.sqlite` but never `ftruncate` the `-wal` file, so between
`checkpointWAL`'s TRUNCATE attempts (see above) the gauge only grows. It is not
strictly monotonic, though: a successful periodic TRUNCATE attempt can drop it
back toward zero, while a persistently held reader snapshot can leave it at its
current size until a later attempt succeeds.

**Write/read connection-pool metrics.** A live goroutine-dump/`pprof`
investigation found contention on `writeDB`, which uses
`SetMaxOpenConns(1)` to match SQLite's single writer. Deferred-header
marker writes now use the blob store. `newSQLPoolMetrics`
(`database/plugin/metadata/sqlstore/metrics.go`, wired from `sqlstore.New`)
registers it directly, for both pools:
`dingo_database_sql_pool_wait_count_total` and
`dingo_database_sql_pool_wait_duration_seconds_total` (counters, from
`sql.DBStats`' cumulative `WaitCount`/`WaitDuration`), and
`dingo_database_sql_pool_open_connections`, `..._in_use_connections`,
`..._idle_connections`, and `..._max_open_connections` (gauges, from the
matching point-in-time `DBStats` fields). All six are labeled
`pool="write"|"read"` and sampled live at scrape time via `GaugeFunc`/
`CounterFunc` — the same pull-based pattern
`dingo_database_sql_wal_bytes`/`disk_bytes` already use, rather than a
background ticker. `pool="write"` is the one this exists for
(`pool_max_open_connections` reads `1` there on every current provider):
`rate()` of its `wait_duration_seconds_total` over a window is the average
number of callers waiting concurrently, not a value capped at `1.0` — a
sustained value near `1.0` already means a caller is waiting essentially
continuously, and concurrent waiters each accrue wait time independently, so
real contention can push it well above `1.0`. `pool="read"` is registered
identically for consistency and as a future comparison point.

A failed `Sync` is reported as `PartialCommitError`, because at that point the
blob transaction is committed while metadata is not — the same inconsistency a
failed metadata commit leaves.

Every terminal path out of `Txn.Commit` — including that failed-`Sync` partial
commit — releases the commit barrier hold exactly once, via `Txn.finishLocked`.
It has to be the same step that sets `finished`, because `finished` is also what
makes a subsequent `Rollback`/`Release` a no-op: a path that marked the
transaction finished without releasing would strand the shared hold for the
process's lifetime, with no later call able to repair it, and the next
`PauseCommits`/`PauseCommitsContext` would then wait on a reader that never
releases while the barrier's writer preference blocked every read-write `Txn`
constructed behind it.

Coordinated read snapshots (`NewReadSnapshotContext`) do not take that
barrier's exclusive side. A read-write `Txn` holding the shared side also holds
a narrower commit-phase barrier's shared side for the duration of `Commit`
alone -- both store commits -- and snapshot
construction takes the commit phase exclusively while it opens the metadata
and then the blob view. Uncommitted writes are invisible to both views, so the
pair still shares one commit boundary, while construction waits only for a
commit in progress rather than for every open read-write `Txn` to finish.
`lifecycle.Snapshot` keeps `PauseCommits`, because its metadata backup needs
the write connection an open read-write `Txn` holds.

`Txn.OnFinish` exposes that same terminal transition to callers. It registers a
callback that runs exactly once when the transaction reaches its terminal state
on any path -- a successful commit, a failed commit, an explicit `Rollback`, a
`Release`, and the rollback `Commit` performs for a read-only transaction --
dispatched by the terminal paths after the transaction lock is released, so a
callback may take locks of its own. It is deliberately weaker than
`AfterCommit`: `AfterCommit` carries a durability claim and so does not fire on
rollback, which makes it the wrong hook for anything acquired for the
transaction's *lifetime* -- a lock, a lease, a barrier hold -- because releasing
such a hold from `AfterCommit` strands it for good on every rollback.
Registration against an already-finished transaction runs the callback
immediately rather than dropping it, so an acquire-then-register sequence cannot
lose its release to a transaction that concluded in between. That includes
nested registration from an `OnFinish` callback: the nested callback runs
immediately and can precede callbacks queued before the transaction finished. A
panicking callback is recovered and logged so one caller's bug cannot strand
another caller's hold. `Chain.pendingAdds` in `chain/chain.go` is the in-tree
consumer.

Plugins whose writes are already durable on commit implement `Sync` as a no-op:
an S3 object is durable once `PutObject` is acknowledged, and a GCS object once
its writer closes successfully.

GCS and S3 blob transactions stage object mutations in memory until `Commit`;
`Rollback` discards all staged writes and deletes with no bucket I/O, so these
transactions are reversible and report `RollbackIsNoop() == false` — they
reported true when `Set`/`Delete` wrote through immediately. Callers must not
infer "the bucket was mutated" from a failed transaction; only a commit that
wraps `types.ErrPartialCommit` left it partially applied. Staged changes are
visible to reads within the same transaction: `Get` and every typed getter
(`GetBlock`, `GetUtxo`, `GetTx`) resolve through the staging map first, so a
read-after-write matches badger instead of returning pre-transaction state, and
a staged delete reads as `ErrBlobKeyNotFound`. `GetBlockURL` is the exception —
a signed URL names a bucket object, so a block staged but not yet committed is
reported as not found rather than signed into a URL that would 404. Cloud
iterators enumerate bucket keys and skip keys the transaction has staged for
deletion; keys staged for writing are not listed until commit. Enumeration is
not a point-in-time snapshot in either direction: forward iterators page the
listing lazily, so a later page reflects the bucket when that page is fetched,
while reverse iterators spool their key records up front and so do reflect
iterator-creation time. Item values still resolve through the transaction, so a
value read after the listing observes staged changes regardless of when the key
was enumerated.

Both cloud reverse iterators use `database/plugin/blob/internal/reversekey`
for their temporary key spools. Each key has a big-endian 32-bit length
prefix and matching trailer. The shared reader accepts empty and binary keys
and rejects truncated, oversized, or mismatched frames before allocating the
payload. Rewinding resets the cursor; closing removes the temporary spool.

A staged zero-length write is a value, not a deletion: `Set` with an empty slice
reads back as an empty blob inside the transaction. This matters most for a key
that already exists in the bucket: staging it to an empty value must not make an
iterator's staged-delete filtering mistake it for a deletion and skip it, the
way collapsing "staged empty value" and "staged delete" onto the same nil-value
sentinel would. It does not override the "not listed until commit" rule above
for a key with no committed existence at all — enumerating a brand-new key the
bucket does not have yet would require the iterator to merge the transaction's
staged writes into the bucket listing, which it does not do.

Commit applies changes in a stable key order, with one exception: a block expiry
marker (`TombstoneBlock`'s `DBT1` value at a `bp` key) is applied last.
`Database.PruneBlock` stages the UTxO rewrites and the marker in one
transaction, and the sequential applies are visible to readers and snapshot
iterators one request at a time, so applying the marker last means a reader
never finds an expired block while a UTxO still holds an offset into it, whether
the commit finishes, fails, or fails with compensation. Before applying anything
it builds a compensation log recording each key's prior state, probing existence
with `HeadObject`/`Attrs` and downloading a prior value only for the keys the
commit overwrites or deletes. Retained prior values are streamed straight to a
temporary file, and streamed back out of it when compensation restores them, so
neither capturing nor restoring a prior value holds an object payload in memory.
That streaming path deliberately bypasses the 256 MiB read cap — the cap bounds
memory for ordinary reads, and applying it to compensation would make an object
larger than the cap impossible to overwrite or delete inside a transaction.
Spool disk use is therefore bounded by the total size of the objects a single
commit replaces. If a cloud operation fails partway, the already-applied changes
are reversed on a fresh context. The failed operation is reversed with them: an
object-store request can take effect and still report an error, so its outcome
is unknown and restoring that key is part of the compensation, including when it
was the first or only operation (reusing the commit context would make every
restore fail instantly when the commit failed because that context expired).
Every entry is attempted even after an individual failure. When compensation
itself fails the bucket is left partially applied and `Commit` returns an error
wrapping `types.ErrPartialCommit`, so callers do not treat it as a clean abort.

Cloud object reads are capped at 256 MiB. Existence checks use object metadata
rather than a bounded read, and commit compensation streams prior values to disk
uncapped, so an oversized blob can be both staged for deletion and committed —
only reading its value back through `Get` hits the cap.
Forward cloud iterators page keys directly; reverse iterators spool only their
key records to a temporary file so bucket size does not determine iterator heap
usage. Reverse readers validate that each record fits the remaining spool and
that its prefix and trailer lengths agree before allocating the key. Malformed
spool records terminate iteration with an error instead of yielding a key.

S3 has two prefix input forms with deliberately different compatibility
contracts. `New` normalizes a non-empty prefix parsed from
`s3://<bucket>/<prefix>` to end in `/`, so `s3://bucket/foo` produces object
names such as `foo/<hex-key>`. `WithPrefix`, used by the `plugins.storage`
config `prefix` field, preserves the configured value verbatim: `foo` produces
`foo<hex-key>`, while `foo/` produces `foo/<hex-key>`. An empty prefix in either
form adds nothing. Keeping the option form literal preserves the object-key
layout of existing deployments.

```mermaid
flowchart LR
    BlockKey["bp + slot + block hash<br/>block CBOR or DBT1"]
    BlockMeta["bp..._metadata<br/>BlockMetadata"]
    BlockIndex["bi + internal block id"]
    BlockHash["bh + block hash"]
    UtxoKey["u + tx hash + output index<br/>UTxO CBOR or DOFF"]
    TxKey["t + tx hash<br/>DOFF or DTXP"]
    Offset["DOFF / DTXP<br/>slot + block hash + byte ranges"]
    EbManifest["leios/: d + slot + EB hash + m<br/>raw EB manifest CBOR"]
    EbTxs["leios/: d + slot + EB hash + t<br/>CBOR list of transactions"]
    EbBacking["leios/: d + slot + EB hash + a<br/>marker: offsets use the t record"]
    EbBlob["leios/: d + slot + EB hash + c<br/>legacy standalone closure blob"]

    BlockIndex --> BlockKey
    BlockHash --> BlockKey
    BlockKey --> BlockMeta
    UtxoKey --> Offset
    TxKey --> Offset
    Offset --> BlockKey
    EbManifest -. "body hashes and sizes" .-> EbTxs
    EbTxs -. "ledger apply marks as backing" .-> EbBacking
    Offset -. "or, for a legacy occurrence" .-> EbBlob
```

Endorser blocks do not live in this store. The LeiosDB (below) holds their
manifest and transaction list, with either the transaction list itself or a
legacy standalone closure as certified-offset backing. The shared store holds
only the legacy `em`/`et`/`ec` keys of a database that has not yet migrated.

| Logical key | Value | Used by |
|---|---|---|
| `bp` + big-endian slot `uint64` + block hash bytes | Raw block CBOR, or expired-history marker `DBT1` | `BlobStore.SetBlock`, `GetBlock`, `TombstoneBlock`, block iterators |
| `bp..._metadata` | `types.BlockMetadata`: `id`, `type`, `height`, `prev_hash` encoded as CBOR; Badger can use compact `DBM1` binary metadata (run mode `serve`/`leios` with storage mode `core`). Which encoding is present depends on the configuration of the node that wrote the block, so decode with `types.UnmarshalBlockMetadata` rather than as CBOR — code outside the plugins reads this key directly. | `GetBlock`, the block-number search, FindIntersect point membership, and archive-proxy/history-expiry paths |
| `bi` + big-endian internal block ID `uint64` | The corresponding `bp...` block key | Block iteration and block-by-index lookup |
| `bh` + block hash bytes | The corresponding `bp...` block key | Fast block-by-hash lookup |
| `u` + tx hash bytes + big-endian output index `uint32` | UTxO CBOR or a 52-byte `DOFF` CBOR-offset reference into a block | UTxO resolution and history expiry |
| `t` + tx hash bytes | Transaction CBOR offset bytes. Current writers store 52-byte `DOFF`; readers also support 69-byte `DTXP` tx-part offsets. | Transaction CBOR lookup |
| `dh` + `<slot>:<hash hex>` (ASCII) | A single byte; presence is the signal | Deferred-header validation in `ledger`: written by `Database.SetDeferredHeaderMarker` when blockfetch defers stateful header checks to ledger apply, before the block is added to the chain. It lives in the blob store rather than `sync_state` because the blockfetch handler writes it, and a `sync_state` write needs the single SQLite write connection that a block-apply transaction (an epoch-rollover snapshot, a hard-fork boundary transition) holds for its whole length. Apply deletes it through `Txn.AfterCommit`, so a crash between the blob and metadata commits leaves a harmless stale marker rather than an unapplied block with no marker. Repopulated into the in-memory deferred set at startup. The value may include the supplying peer address; a one-byte payload is unattributed and a malformed attributed value fails closed. |
| `chainstate/` + name (ASCII) | The value as ASCII text | Chain state kept with the blocks it describes (`Database.GetChainState`, `SetChainState`, `DeleteChainState`). A call given a transaction with a blob handle shares it; otherwise it commits a blob transaction of its own. `chainstate/deferred_header_validation_floor` is the decimal slot below which evicted `dh` markers no longer exist (the deferred set is capped), so apply verifies such blocks in full; Mithril import completion removes it with the transient `sync_state` keys. `chainstate/history_expiry_cursor` is the decimal slot below which every block has been expired or recorded as held, and `chainstate/history_expiry_held` lists the blocks (`slot:hex hash`, separated by `;`) that history expiry skipped because a payload in use names them (see the archive and history expiry contract). `chainstate/forge_fence:<poolid>` is a block producer's last-forged-slot fence (the JSON record described under `sync_state`); it is written with `Database.SetChainStateSynced`, which returns only after `Sync` on the block store, because the fence is recorded before the header is signed and nothing on chain can restore it. `chainstate/consensus_provider_identity` is the identity of the consensus provider the chain was created under (see Storage provider ownership). `chainstate/immutable_utxo_offsets_tip` (`database.ImmutableUtxoOffsetsTipKey`) is the decimal slot up to which an immutable block copy stored produced-UTxO offset references, so a backfill over the same database's rows does not write them again; Mithril import completion removes it with the transient `sync_state` keys. It is the ledger database's mark only: an IndexerDB reads the same block store but keeps the mark for its own rows in its own `sync_state` (`immutable_utxo_offsets_tip`), so the API backfill never takes the ledger's. `chainstate/chain_rollback_high_water` is the decimal block index of the highest block the chain held before its most recent rollback; Mithril import completion removes it too (`Database.ClearImportedChainState`), since it describes the chain the import replaced. `chainstate/database_lifecycle_truncate_pending` is the JSON record of an interrupted truncate (see the interrupted truncate marker); Mithril import completion removes it as well. `chainstate/tip` (`database.LedgerTipKey`) is the point the ledger has applied the chain up to, as `<slot>:<block number>:<block hash hex>` with an empty hash at origin; a value with another field count, a non-decimal number or a hash over 32 bytes fails the read. It is written at the commit of the transaction that set it, after the metadata commit when it advances and before it when it retreats (see the cross-store durability contract), and is never cleared: an import sets it to the imported point. `chainstate/tip_revert_pending` (`database.TipRevertPendingKey`) is the tip, in the same encoding, that a metadata revert lowered `chainstate/tip` to and has not yet committed (see the cross-store durability contract); Mithril import completion removes it. `chainstate/ledger.rollback.pending` (`database.RollbackIntentKey`) is the rollback notification outbox described under `sync_state`; Mithril import completion removes it. Import progress is kept here as well: `chainstate/sync_status`, every `chainstate/mithril_*` value (`mithril_ledger_slot`, `mithril_ledger_hash`, `mithril_immutable_max`, `mithril_immutable_stream_only`, `mithril_immutable_retired_below`, `mithril_pinned_artifact`, `mithril_snapshot_restore_active`, `mithril_snapshot_import_key`, `mithril_catchup_active`, `mithril_reward_repair_pending`, `mithril_reward_repair_active`) and `chainstate/ledger.state_reimport.active` and `.swapped`, with the values described under `sync_state`. The in-progress status is flushed with `Sync` before the import's first other write. Import completion deletes every one of them and writes the boundary slot and hash in a single blob transaction (`mithril.completeImportProgress`), then flushes it, so a stop never leaves the status cleared without the boundary; `mithril_immutable_max` is written again afterwards. `chainstate/mithril_ledger_import_checkpoint` is the last phase a snapshot import wrote, as `<phase>`, a newline and the import key (usually `{digest}:{slot}`), written by `Database.SetImportCheckpoint` after each phase and read by `Database.ImportCheckpoint`, which answers only for the key recorded. It is progress the sync reports (`mithril.SnapshotRestoreProgress`): a resumed import runs every phase again, and the LedgerDB set's `mimport` mark decides what it keeps. A catch-up import has no key and writes none, and import completion leaves the value. `Database.SetImportedLedgerStateBoundary` writes the slot and hash in one transaction and refuses a hash over 32 bytes. `Database.LookupChainState` tells a value recorded empty from an absent one, which the strict boundary read needs. `chainstate/ledger_migrated` (`database.LedgerMigratedKey`, value `1`) records that the data directory's ledger state lives in the LedgerDB: the ledger's database writes and syncs it the first time it opens a block store with no identity, before the identity is minted, and the v0.94.2 ledger-state migration writes and syncs it as its last step (`database.MarkLedgerMigrated`). Nothing removes it. `database.ReadLedgerStoreState` reads it with `nodesettings/storeid` (see "Storage layout and the move from a released database"). |
| `rb` + slot (8 bytes big-endian) + block hash | Block CBOR | The body of a block a rollback removed from the primary chain, written by `database.BlockRetireTxn` in the transaction that deletes the block's `bp`, `bi`, `bh` and metadata keys, and by `Database.RetainRolledBackBlock`. Read by `Database.RolledBackBlock`, for the rollback notification outbox, and by `Database.ResolvePayload`, for an IndexerDB row that still names the abandoned block; no chain lookup or block iterator sees it. `Database.ReleaseRolledBackBlocks` deletes such keys once no outbox record is pending, except those its `RolledBackBlockHold` keeps (see [Payload columns](#payload-columns)). |
| `metadata_commit_timestamp` | Big-endian timestamp integer bytes | Not read or written; a v0.94.2 database wrote it. |
| `nodesettings/storeid` | Opaque `uuid.NewString()` bytes, minted on first use and never overwritten thereafter | This blob store's identity for the `blob_store_id` node settings gate (`Database.blobStoreID`), compared only for equality against the value latched in the node settings (`dingo.dbinfo` for the ledger). Its presence also tells a v0.94.2 data directory from a fresh one when the ledger opens. |

The `u` and `t` keys are the ledger's. An IndexerDB keeps its own UTxO and
transaction entries in the `cbor_offset` column of its `utxo` and
`applied_transaction` rows and writes no key to this store.

Positive retention values must cover at least the network stability window,
`ceil(3k/f)` slots, where `k` and the exact active slot coefficient `f` come
from the ledger's genesis parameters. Startup rejects a smaller value or unknown
parameters before constructing the persistence workers.

### LeiosDB

Leios endorser blocks live in a dedicated Badger store at `<dataDir>/leios/`
(`database/leiosdb`), in memory when the data directory is empty. The store is
opened on first use, so a node that never handles an endorser block never
creates it, and the `Database` owns and closes it. It is the same Badger blob
plugin as the shared store with a different subdirectory, so Badger's
per-transaction bounds apply to it as they do there. With an empty data
directory the store is in memory even when the shared blob store is persistent
(a cloud blob plugin), so certified closures do not survive a restart there;
such a node needs a data directory to run in Leios mode.

Keys lead with a partition byte and the occurrence's slot as eight big-endian
bytes, so a partition iterates in slot order and a slot range is one
contiguous key range:

| Key | Value |
|---|---|
| `d` + slot (8) + EB hash + `m` | Stable data partition: the raw endorser-block manifest CBOR |
| `d` + slot (8) + EB hash + `t` | Stable data partition: CBOR `[]cbor.RawMessage`, the complete transaction list (each element the Dijkstra `block_transaction` CBOR with the wire's tag-24 wrapper removed); absent for an incomplete endorser block |
| `d` + slot (8) + EB hash + `a` | Presence marker: certified transaction `DOFF` offsets use the `t` record as their exact-byte backing |
| `d` + slot (8) + EB hash + `c` | Legacy standalone certified-closure backing written through the compatibility API |
| `v` + slot (8) + EB hash + `v` | Volatile-retention marker for current data |
| `i` + slot (8) + EB hash + `p` | The pin record: the slot and hash of the ranking block that certifies the endorser block. Its presence is what `IsPinned` reads, and `PinCertifier` returns its certifier. |
| `v` or `i` + slot (8) + EB hash + `m`, `t`, or `c` | Payload layout written by older versions; readers, pinning, rollback and collection retain compatibility |
| `q` + slot (8) + EB hash | Index of pins still missing their manifest or transaction list; the value is the certifier |
| `wp` | Pin watermark: slot and hash of the newest ranking block whose certification has been pinned |
| `wg` | Collection watermark: the slot below which unpinned volatile records are, or are being, collected |
| `M` | Migration state: none, copied, done |

The hash length is not fixed by the layout; the record kind is the last byte.
An occurrence is the (slot, hash) pair, the slot being the announcing ranking
block's. The manifest is content-addressed, so the same hash at two slots is
two occurrences, stored and collected independently.

**Writes.** `Database.SetLeiosEB` (a fetched or forged endorser block, written
before the fetch reports success or the block is offered onward, and a
certifying ranking block's apply) writes the manifest and, when the list is
complete, the transaction list under stable `d` keys. An unpinned occurrence
also has a small `v...v` marker; a pinned occurrence does not, which is how a
content-pending pin is repaired without copying the payload. `PutVolatile`
refuses an unpinned occurrence
below the collection watermark with `leiosdb.ErrBehindImmutableTip`: such a
block was never certified or lost its fork, and storing it would only leave a
record for the next collection. Ledger apply calls
`Database.PutLeiosTransactionBacking`, which verifies that the encoded
transaction list already stored under `t` is byte-identical and adds the `a`
marker rather than writing those bytes again. The compatibility
`Database.PutLeiosClosure` path stores a standalone `c` record. Neither is
refused, because the backing belongs to a certification already accepted.
`PutVolatile`, either backing write, the pin
record's commit and `SetMigrationState` flush the store (`BlobStore.Sync`)
before returning, because a commit in another store depends on each: the
backing before the offsets that point into it, and the copied records before
the migration deletes its sources. `Pin` flushes once after its last commit,
not per copied record. Collection, demotion and watermark writes are not
flushed; the store orders its own commits, and an interrupted one is repeated.

**Reads.** `GetLeiosEBManifest` and `GetLeiosEBTxs` read the stable data
partition first, followed by the compatible legacy partition. An occurrence
with a pin record may read legacy immutable records; without a pin, a partial
immutable copy from an interrupted old-version pin remains invisible. They
return `ErrBlobKeyNotFound` for an
occurrence the store does not hold. Until the migration below finishes, a miss
also falls back to the shared store's legacy records. `GetLeiosEBBackingTxs`
reads the `t` record of an occurrence with the `a` marker whether or not its
manifest is stored. The ledger writes that marker only for a closure it
applied, so when the closure loader reports
`ledger.ErrCertifiedClosureUnavailable` for an applied certifying block, such
as a content-pending pin, `LedgerState.BlockTransactions` and
`BlockTransactionCount` serve that list instead. A `c` record holds payload
ranges, not whole transactions, and cannot serve them. With no backing list
the error stands, and the Blockfrost block routes return it rather than the
IndexerDB rows recorded under the block: those rows include Dijkstra
sub-transactions and omit a transaction an earlier endorser block applied, so
they do not give the block's transaction list or count. The offset resolver
(`TieredCborCache`) reads a closure from the shared blob store first, so
synthetic closure blocks written before the LeiosDB stay readable, and then
from the LeiosDB, and so does recovery of a consumed output
(`recoverConsumedUtxo`). Past the Mithril boundary, that recovery checks a
closure's producer against the ranking block that certifies it, found from the
producing transaction's metadata row, since a closure has no block index of its
own. That fallback opens only a store that is already open
or already on disk, so a node that never handled an endorser block does not
create `<dataDir>/leios/` by missing a block read; a closed `Database` never
reopens it. `MaxLeiosEBSlot` is a reverse seek over current and legacy payload
partitions.

**Certification is derived from the chain.** No `ec` marker is written. When
the immutable point advances, `LedgerState.AdvanceLeiosPins`
(`ledger/leios_pin.go`) walks the primary chain from the pin watermark to the
immutable point. For each ranking block that carries a certificate it resolves
the endorser block its parent announced and pins it: current payload keys stay
in place while the pin record is written and the volatile marker is removed in
one transaction. Legacy payloads are first copied to their immutable layout.
Afterward the watermark advances. A pin whose content is not in the store is recorded
content-pending (`q` index, the
`dingo_ledger_leios_pins_content_pending_total` counter) and never blocks the
walk. The pin itself, and later passes a few at a time, repair a pending pin
first from the transaction list the ledger applied (the `t` record with the
`a` marker): the manifest is rebuilt from it as one (hash, size) reference per
transaction and stored only when it hashes to the endorser block's hash. A
manifest encoded other than canonically, or a missing transaction list, falls
through to the in-memory endorser-block cache and then to the endorser-block
backfiller, which fetches from peers. Pinning is
idempotent, so a crash after a pin and before the watermark advances repeats
that pin. With no watermark yet the walk starts at the chain's beginning.
The immutable point is derived from the applied tip, so an ordinary rollback of
the tip lowers it. A pin watermark above the immutable point is therefore left
alone while the watermark's ranking block is still on the primary chain; pins
are rolled back from the walk only when that block is no longer on the chain,
at any slot. The same check covers a watermark at the immutable point's slot:
another block at that slot is a removed one. The rollback target is not the
immutable point, because the current chain can certify below it an endorser
block the other fork's walk did not pin, or pinned with a certifier the
rollback removes; a walk starting at the immutable point would never pin it
and collection would delete it. The walk goes back from the immutable point to
the newest certifying block, with its announcer at or below the off-chain
watermark's slot, whose endorser block is pinned by a child of that same
announcer (`leiosdb.Store.PinCertifier`) or with no recorded certifier, and
rolls back to that block's parent, the announcer, so the walk re-pins it under
its current certifier and everything after it. A pin is keyed by the endorser
block alone, which another fork can announce at the same slot, so a pin naming
a certifier of another announcer is passed over. With none, the pins roll back
to the chain's beginning and the walk restarts there. History expiry bounds
both the search and the walk: a block whose parent's history expired cannot
have its certification resolved, so the search stops at the first such block
it reaches and rolls back to it, raising the watermark to it when it lies
above the off-chain watermark, and the walk starts after it. A walk that
reaches an expired block runs the same search, raises the watermark to that
block and walks again. The
watermark's chain membership is read from retained metadata, so a watermark on
an expired block is still on the chain. Repair of content-pending pins rotates through
the list with a cursor, so pins that stay unavailable do not keep later ones
from being tried.

**Collection.** Nothing runs on a timer. A primary-chain event wakes the
collection worker (`runLeiosPersistenceGC`), which resolves the immutable
point, runs the pin walk, and then deletes unpinned volatile records with a
slot strictly below the smallest of the immutable point's slot and the pin
watermark's slot; `leiosdb.Store.GarbageCollect` also caps the bound at the
pin watermark it holds when the call runs, so a rollback that lowers the
watermark between the caller's read and the call cannot lead to collecting
the records it demoted. A persisted endorser block also wakes the worker,
because with no immutable point the bound follows the newest stored slot.
The bound is strict because an endorser block is certified by
the child of the block that announced it: the block at the immutable tip can
announce an endorser block whose certifier has not yet become immutable, so its
slot must survive, while any endorser block announced below the pin watermark
has had its certifier walked. `LeiosPersistenceRetentionSlots` keeps its
meaning but can only extend retention: a positive value additionally holds the
bound back to the newest stored slot minus the setting; zero (the default) adds
no window, and does not keep endorser blocks forever. A pass is skipped when the
immutable point cannot be resolved and retention is zero, and when the pin walk
fails; a failed walk is logged as an error and counted in
`dingo_leios_pin_walk_failures_total`. The watermark is persisted before the first delete, so an interrupted
collection is finished by the next one even with a lower bound. An endorser
block that was certified only on a losing fork is never pinned and is collected
like any other unpinned one. For current data the collector scans only the
small volatile markers and deletes each marker with its `d` payload; legacy
volatile payload keys are deleted directly. It never deletes a pinned payload,
and certified endorser blocks are kept permanently.

**Refusal.** leios-fetch answers an unpinned occurrence below the larger of the
collection watermark and the smaller of the live immutable slot and the pin
watermark as unknown, even while it is cached or persisted. The pin watermark
keeps refusal from running ahead of the pin walk, so a certified block the walk
has not reached yet, or a walk that keeps failing, never turns serving into
refusal; without a pin walk the live immutable slot applies. Endorser-block persistence skips an unpinned write below the
frontier, and an unsolicited block offer or announcement from a peer below
that bound is dropped before it reaches the cache. An endorser block the ledger
requests by point for a chain-certified ranking block is not subject to the
offer check, so backfill of history still works.

**Certified writes.** A certifying ranking block's apply resolves the endorser
block's manifest and transactions with one provider lookup
(`certifiedEndorserBlockData`) and writes them to the LeiosDB with
`PutVolatile` before the ranking block commits, independently of the
synchronous fetch-path write, which is skipped for an unverified slot and may
have failed; stored bytes that differ from the verified ones are rewritten. The
closure is written during apply, before the offsets that point into it, so
offsets never name a closure that is not committed. A block rejected by a later
check leaves its content and closure volatile and unpinned, and the collector
removes them. Collection cannot delete the content first: the collector runs a
pass when the ledger reports the immutable point, and, with a positive
retention setting, also when the ledger is absent or reports the point as
unconfigured; every other case skips the pass.
Its bound never passes a known immutable point or the pin watermark.

**Migration.** `Database.MigrateLeiosStore` runs at ledger start in leios run
mode. It indexes the shared store's `e` prefix once, keys only, and then loads the
values in slot order in batches of at most 64 occurrences or 32 MiB, each in a
short read transaction of its own, so only the key index, not the values, is held for the whole store. It
classifies each
(slot, hash) occurrence, whichever key format holds it. Below the immutable
point, an occurrence with an `ec` marker or one the chain certifies (the
marker-less case) is pinned, and any other is dropped; at or above the point it
stays volatile for the pin walk to decide. A legacy manifest too short to carry
its slot cannot be filed and is dropped. The pin watermark is set to the
immutable point. A finished migration does not read the immutable point at all,
and an unfinished one that cannot read it treats it as unknown, keeping every
record volatile, instead of failing startup. The state moves `none` to `copied` after every record is
copied, then the legacy keys are deleted in batches of 32 blob-only
transactions, then `done`. Each step is idempotent: a crash after the copy and
before the deletes resumes at the deletes without copying again, and a crash
between delete batches resumes from the rescan. Synthetic closure blocks in the
shared store are not touched.

**Truncate.** `database.TruncateAfterSlot` rolls the pins back after its
transaction commits: pins whose certifier lies above the target are removed
and current payloads regain their volatile marker. Legacy manifest,
transaction and closure records move back to their volatile partition. The
payload is not deleted, because the chain can still reference the
closure and a surviving certification pins the block again. The pin watermark moves to the target and the collection watermark to at most
the target's slot, so the re-applied chain can store and pin again. A crash
between the commit and the pin rollback leaves pins above the chain, which the
next pin walk finds the pin watermark's ranking block off the chain and rolls
the pins back as described under certification. A pin with an unknown
certifier (written by the migration from a marker) is kept.

**Snapshot and restore.** Certified offset backing lives only in the LeiosDB, so
`lifecycle.Snapshot` backs it up beside the blob and metadata stores whenever
the database has one open, into `leios.bak`, with `leiosBytes` and
`leiosSha256` in the manifest (both omitted for a node with no LeiosDB, whose
snapshot is unchanged). The LeiosDB commits outside the commit barrier, so its
backup can be newer than the other two; it then only adds endorser blocks the
restored chain has not reached, and the pin walk reconciles a pin watermark
ahead of the chain. A restore verifies `leios.bak` like the other payloads and
loads it into `<stagingDir>/leios` before the staged directory is activated, so
the data-directory swap replaces the target's LeiosDB and a failed restore
leaves the original in place. Cloud snapshots upload and download it with the
other declared payloads.

`Database.BlockPointByIndex` resolves a `bi` entry by parsing its `bp` value
directly into the canonical slot and hash. It deliberately does not load the
referenced block CBOR or metadata; ledger primary-chain membership checks use
this point-only path after obtaining the candidate block ID.
`Database.BlockIDByPointLocal` retrieves that ID from local block metadata and
uses the optional `blob.LocalBlockReader` path when a wrapper provides it. Bark
implements that extension by bypassing archive fallback, which lets ledger
probe exact points from pre-hash-index databases without turning an unknown
fork hash into a remote request. Tombstones retain `bp..._metadata` in every
backend so the local ID remains available; a legacy cloud tombstone that has
already lost that metadata is a non-match rather than block ID zero.
`Database.BlockIDByPointMetadataTxn` answers the same question from the
`bp..._metadata` key alone, without the block body read and hash check that
`GetBlock` performs; ChainSync FindIntersect uses it for peer-supplied points.
An ID of zero marks a synthetic entry and is a non-match.

Standalone `database.BlockByHash` resolves its hash index, retained metadata,
and block body in one blob-only transaction. Those fields all belong to the
blob store; no SQL transaction is acquired. Callers needing coordinated
SQL/blob state still use the explicit coordinated snapshot helpers. The
wrapper checks cancellation before opening and around the read, normalizes a
nil context, and keeps `Txn.Do` for panic conversion, cleanup errors, and
blob-store lifetime release.

Persistent `Chain.HoldsPoint` reads that metadata ID and its active `bi` point
from one blob-only snapshot. Both slot and hash must match, and the ID must
fall within the chain's current index range. It fetches neither block content
nor a SQL transaction. A block-withdrawal generation captured before the reads
must still match afterward; a raced rollback or failed-add restore leaves the
membership unknown. An append that races the read of a point already held
leaves the answer settled, while an append that races a read that found nothing
does not. Reads remain outside the chain lock. An uncommitted append cannot
prove its new point from the old store snapshot, while its committed prefix
remains held.
Pruning content preserves membership when the exact metadata/index pair stays
canonical. Ephemeral and in-memory chains retain their own index checks.

The IndexerDB replay traverses the active `bi` index through
`CanonicalBlocksFromIndex` rather than discovering blocks from the `bp`
body-key namespace, so empty slots need no special handling and sparse imported
index IDs are valid. Each pass starts at the index entry after the writer's
committed tip and stops at its block limit or at the first block above the
ledger tip's slot; it never reads the index to its end. Every block must carry
the metadata ID of its index key. Canonical slots must increase, with one
exception: a Byron epoch boundary block shares its slot with the block after
it, confirmed from the two blocks' metadata; every other repeated or decreasing
slot is an error, and on resume the tip's point seeds the comparison. A missing
or expired block body stops the pass with the read error (`ErrBlobKeyNotFound`
for a missing body) before the batch commits.

`Database.CountBlocksAndOldestSlot` (`database/block_inventory.go`) reads the
retained block count and oldest retained slot from the checksummed
`dingo:block-inventory:v1` blob record. `database.New` creates the record and an
ordered retained-block membership index before the database becomes available,
scanning legacy block content once only when the record is absent. Block insert,
delete, history-expiry tombstone, rollback, truncate, and orphan cleanup paths
update both in the same blob transaction as the block mutation. Stores without
optimistic write-conflict detection serialize block-inventory mutations before
opening backend transactions; conflict-detecting stores rely on backend write
conflicts to prevent lost updates. Deleting or tombstoning the current oldest
block seeks the first membership key to resolve its successor, including another
retained block at the same slot, without walking block content. Bark's
`GetDatabaseInfo` reads this record and never walks the block keyspace in
request handling.

`DOFF` references are 52 bytes:

```text
magic "DOFF" (4) + block_slot (8) + block_hash (32) + byte_offset (4) + byte_length (4)
```

The raw immutable copy (`dingo load` and the Mithril block import, both
through `storeRawBlockUtxoOffsets` in `internal/node/load.go`) writes a `DOFF`
only for outputs the transaction produces: its outputs when phase-2 valid, and
otherwise only its collateral return, at index `len(outputs)`. Alonzo through
Conway blocks take validity from `invalid_transactions` in wire order. A
Dijkstra block is decoded and indexed with `BlockIndexer`, because validity is
each transaction's own `is_valid` field and a valid transaction also produces
its sub-transactions' outputs, keyed by the sub-transaction body hash.

Core-mode immutable loading skips these produced-UTxO offset writes and leaves
the immutable-offset completion marker unset. API-mode loading continues to
write the references and records the completed tip. If a Core database is later
used in API mode, backfill sees no completion marker and builds the references
from the immutable blocks instead of assuming they were imported.

`DTXP` transaction-part references are 69 bytes:

```text
magic "DTXP" (4) + block_slot (8) + block_hash (32)
+ body_offset/body_length (8) + witness_offset/witness_length (8)
+ metadata_offset/metadata_length (8) + is_valid (1)
```

`DecodeTxCborParts` only accepts `0`/`1` for the `is_valid` byte -- the only
values `Encode` ever produces -- rather than treating every nonzero byte as
true. `IsTxCborPartsStorage` deliberately does *not* apply that same check:
it is format recognition only (magic + size), independent of
`DecodeTxCborParts`'s canonical-value validation, because the UTxO-recovery
dispatch in `database/utxo.go` (and `ledger/replay_recovery.go`) uses it to
decide whether a blob is DTXP-shaped at all before calling
`DecodeTxCborParts` -- if it also rejected a recognizable-but-corrupt
record, that dispatch would take its not-DTXP-shaped fallback path and
silently treat corrupted recovery data as simply absent, instead of
reaching `DecodeTxCborParts` and surfacing a loud decode error.
`ReassembleTxCbor`'s offset/length bounds checks compare the offset against
the block length before subtracting (`offset > blockLen || length >
blockLen-offset`), which cannot underflow, rather than adding
`offset+length` and comparing against the block length, which could
overflow `uint32` and wrap past the check.

S3 and GCS `GetBlock` re-derive a block's identity from its returned bytes
(`blockverify.Hash`, `internal/blockverify` -- top-level, not nested under
`database/plugin/blob`, so `internal/integration`'s migration-fixture test
can call it directly too, instead of maintaining a second copy of the same
check) before handing them to a caller, for every non-tombstoned
`bp..._metadata` entry
except the exact `(ID, Type) == (0, 0)` synthetic-entry marker (see the
`ID==0` note above; checking both fields, not `ID` alone, keeps a real
block that somehow ended up with `ID == 0` from silently skipping
verification instead of failing it; a tombstoned entry returns
`types.ErrHistoryExpired` before reaching this check at all, since its
content has already been pruned) -- neither backend offers a
content-addressing guarantee of its own, so corruption, an
eventual-consistency stale read, or a misdirected request could otherwise
return bytes for a different block than the one asked for. The check
verifies two things, independently derived from the decoded bytes rather
than trusted from the caller's claim: the decoded block's own hash matches
the requested `bp` key's hash, and its own slot matches the requested slot
(a hash match alone does not pin the point). Badger's local `GetBlock`
trusts its own on-disk storage and is not changed.

`blockverify.Hash` decodes via `models.Block.Decode` rather than calling
`gledger.NewBlockFromCbor` directly, so a Conway-tagged block carrying the
Musashi/Leios prototype's extended 12-field header body (see
`models.DecodeConwayBlock`) is accepted the same way the rest of the
storage stack already accepts it, instead of this check alone rejecting it
as undecodable. `models.DecodeBlockCbor` converts panics from every era-specific
decoder to `safedecode.ErrDecodePanic`, so malformed remote objects fail as
undecodable instead of terminating the process.

Bark's archive verification hashes the decoded block under the chain's Dijkstra
header identity, which the node supplies from the ledger state, because a
chain that identifies blocks by the full-CBOR header hash would otherwise
decode its Conway-tagged Leios blocks to a hash the archive never requested.
`blockverify.Hash` has no chain context and uses the current
body-and-signature identity, so the S3 and GCS blob stores do not accept the
historical full-CBOR identity.

`blockverify.Hash`, like bark's `GetBlock` (`bark/blob.go`), does not
independently re-derive the type recorded in `bp..._metadata` from the decoded
header. An earlier version did: for Shelley and later eras the block hash covers
only the header, and adjacent eras share that header's layout, so the same bytes
can decode -- with an identical hash and slot -- under more than one era, which
hash and slot alone cannot catch. That check used `gledger.DetermineBlockType`
to classify era from the header's announced protocol-major version -- but that
field is a block producer's hard-fork-readiness signal, not a record of which
era the bytes are actually encoded in: a producer starts announcing the next
era's protocol major before that era's own hard fork has triggered, so a
genuine, correctly-encoded block in the current era can carry a protocol major
outside the range `DetermineBlockType` expects for it. This surfaced concretely
in this repository's own immutable-chain testdata, where genuine Alonzo blocks
(Shelley-shaped headers) carry protocol major 7 (Babbage's own floor) and were
rejected as an era mismatch -- a functional regression on the primary production
`GetBlock` path, recurring at every past and future hard-fork boundary, and
worse than the narrow mislabeling gap the check closed. It was dropped rather
than reworked: hash and slot together already prove the returned bytes are the
genuine, uncorrupted content for the requested key; what dropping it leaves open
is `bp..._metadata`'s `Type` naming an adjacent era that happens to share the
same header layout, which a caller that decodes strictly under the recorded
`Type` (rather than re-deriving it) is not misled by. See `blockverify.Hash`'s
own doc comment in `blockverify.go` for the full account.

Separately, for a Byron main block specifically: gouroboros's default
decode checks the transaction and delegation/update proofs but only the
*shape* of `ssc_proof`, not its hash, since gouroboros itself has no
upstream reference implementation to cross-check that hash construction
against and so leaves the full comparison opt-in
(`common.VerifyConfig.EnableByronSscProofHashValidation`) rather than
decode-gating by default. Byron's block hash covers the header, which
carries `ssc_proof`'s claimed hash, but not the body bytes `ssc_proof`
itself authenticates -- so hash and slot alone would leave the SSC payload
as the one thing a hostile store could still substitute undetected.
`blockverify.Hash` sets `EnableByronSscProofHashValidation` so a Byron main
block's `ssc_proof` is fully authenticated here, rather than accepting the
gap the way an earlier version of this check (and bark's archive-fetch
path, `assertBodyFullyAuthenticated` in `bark/blob.go`, which rejects Byron
main blocks outright instead) both did. The residual risk is upstream's,
not this package's: that hash construction is confirmed against only a
handful of real mainnet blocks covering two of Byron main's four SSC
payload types, so a genuine block exercising an unverified code path could
in principle be rejected -- accepted here because rejecting every Byron
main block outright, as bark's archive-fetch path does, would make
Byron-era history permanently unretrievable from an S3/GCS-backed node
instead. See `Hash`'s doc comment in `blockverify.go` for the full account.

Leios also needs exact-byte backing for ledger application. An EB is not itself
part of the ranking-block chain. When a Dijkstra ranking block certifies one
(`ledger/leios_apply.go`), it encodes the original transaction list once in the
LeiosDB `t` record, even when every transaction is a duplicate. The `a` marker
selects that same record as the blob that transaction `DOFF` offsets resolve
through cold extraction. Each body and output range is located in the original
raw transaction bytes, so resolution returns the exact bytes received rather
than a semantically re-encoded copy. An occurrence that already has standalone
backing in either the LeiosDB or the shared legacy store keeps that layout on
replay; new offsets therefore cannot reinterpret historical byte ranges against
the transaction-list encoding.
Closures written before the LeiosDB existed are synthetic `bp` blobs with
`ID=0` and no `bi`/`bh` index entries, so chain iteration does not treat them as
real blocks, and `BlockBeforeSlotTxn` skips `ID=0`. They stay readable: offset
resolution reads the shared store first.

The transaction-list backing commits in the LeiosDB, outside the shared block-processing
transaction, which can cover up to 50 blocks. Keeping large EB blobs out of that
transaction avoids Badger's per-transaction size limit (`ErrTxnTooBig`) during
dense backlogs. The write is idempotent, and transaction ledger effects remain
associated with the ranking block for rollback. The backing write warms the
block LRU with the committed transaction list, and the LeiosDB is a separate store, so a
read through a stale shared-transaction snapshot cannot miss it.

The endorser transactions' own `t` and `u` offset entries are bounded the same
way. A dense endorser block stages one `t` entry per transaction body and one
`u` entry per produced output, which can exceed one Badger write transaction,
and the shared transaction would fail with `ErrTxnTooBig` partway through the
block. `applyEndorserBlock` therefore applies the transactions' metadata with
`BatchedTxIngestOpts.OffsetsPersisted`, which leaves the blob writes out, and
afterwards calls `Database.PersistTransactionOffsets`. That commits the entries
for the applied transactions in blob-only transactions of their own, each sized
from the store's `blob.TxnBudget` and committed before it fills; a store with no
budget receives them in the shared transaction. The order is: the endorser backing
commits, then the offset batches, then the metadata with the shared
transaction's commit. Offsets therefore never name backing that is not
committed. A crash or error between batches, or a rejected or rolled-back
block, leaves committed `t`/`u` entries whose transactions have no metadata
rows. Metadata is the source of truth, so those entries are unreachable, and a
re-apply finds no existing transaction rows, applies every transaction again,
and rewrites the same values. A rollback of the ranking block deletes the
entries through its metadata rows, subject to the same per-transaction staging
limit as any rollback (`ErrBlobDeleteIncomplete`), so a rolled-back dense
endorser block can strand some entries until a re-apply overwrites them. The
shared transaction's snapshot predates these commits, so
`PersistTransactionOffsets` marks each written key on the `Txn`, and reads of a
marked `t`/`u` key (`ResolveUtxoCbor`, `ResolveTxCbor`, and the producer lookup
and recovery paths) use a fresh read snapshot instead of the shared handle.
Reading a key that was committed after the shared transaction began through
that handle would also add it to the transaction's conflict read set and fail
its commit.

Transaction effects are stored under the certifying ranking block's point, so
rolling back that ranking block removes the effects. A blob left behind by a
crash or rollback is harmless and is overwritten on reprocessing. Epoch nonce
code derives `last_epoch_block_nonce` from the previous epoch's last ranking
block's `PrevHash` through `canonicalBlockBeforeSlot`: when a chain index is
attached it uses `Chain.RetainedBlockBeforeSlot`; startup helpers, tests, and
tooling that construct a ledger without a chain fall back to
`RetainedBlockBeforeSlotTxn`/`RetainedBlockBeforeSlot`. Both read a
history-expired block from its retained metadata. That fallback still excludes
synthetic `ID=0` blobs, expired or not, but it is not a canonical fork filter in databases that retain
same-slot fork blobs, so production ledger paths attach the chain index before
using this lookup. The IndexerDB deriver resolves the boundary block by
walking parent links back from its latest indexed block, so a fork blob a
rollback left at a higher slot cannot supply the parent, and when an epoch's
block has no stored nonce it folds the block CBOR as the ledger does. Older blob-scan lab lookup could also save an empty lab here,
collapsing the epoch's nonce to the NeutralNonce identity and failing leader-VRF
checks. A related hazard is the candidate/evolving nonce input: older Mithril
imports persisted the evolving nonce at one ledger state slot but advanced the
trust boundary across separately ingested "gap blocks" without folding their VRF
output into `block_nonce`. `healMithrilGapBlockNonces` repairs that legacy shape
by re-folding the evolving nonce over canonical-chain blocks. New imports select
a ledger state at or below the ImmutableDB tip, keep both the metadata
tip and trust boundary at that point, and let ordinary ledger replay fold every
later block. The legacy heal remains idempotent and uses the primary chain index
so retained fork blobs and synthetic endorser blobs are never folded.

`GetLatestBlockNonce` returns the single highest-slot `block_nonce` row
(`ORDER BY slot DESC, id DESC LIMIT 1`). The `id` tie-break preserves the order
in which same-slot blocks were applied; the block hash is content identity, not
application order. Because a `block_nonce` row is written in the same metadata
transaction as its block's UTxO/certificate deltas and the ledger tip
(`ledgerProcessBlocks`) and is trimmed from below by retention pruning (and from
above, including competing same-slot hashes, when rollback removes an abandoned
fork), that latest row is the authoritative high-water mark of durably applied
ledger state for the surviving chain. The ledger uses it as the "durable applied
floor" to detect and repair a slot-based rollback that left the in-memory
`currentTip` above the applied state, and to anchor replay-recovery rollbacks at
or below that floor. The row's `nonce` bytes are ignored by that path — only
`(slot, hash)` are consumed as a rollback point.

Only a certified closure reaches the ledger (see the
[Leios design](ARCHITECTURE.md#leios)): a ranking
block without a certificate applies no endorser block. Besides the standalone
`bp` blob above, which also serves historical fetches and the node-to-client
inline view, the closure's transaction-level apply data is persisted: each
endorser transaction's `t` entry and its outputs' `u` entries store ordinary
`DOFF` references whose `block_slot`/`block_hash` point at the `bp` blob, so
cold-extract resolution is identical to chain-block transactions. The
transactions' metadata rows are recorded under the certifying ranking block's
point, so a rollback of that block removes them (the orphaned endorser-block
blob is harmless and re-created on reprocess). The endorser transactions are
fully validated in manifest order against the closure state, including an
overlay of earlier transactions' produced and consumed UTxOs, before their
ledger effects are written. They are then applied with their full effects —
UTxO/input rows and certificate/governance rows — while consumed-input recovery
remains disabled because validation already established input availability. A
consumed input that is absent from the live UTxO set, including one a
*different* certified endorser transaction already spent, is a no-op: the
transaction's produced outputs and its remaining spends are still applied, as
the reference ledger's `updateUTxOState` deletes only the inputs it holds. Two
certified endorser blocks can name the same input across blocks; returning
`ErrUtxoConflict` there wedged block application instead. Validation resolves
that prior consumed input from spent history, while the current closure's
consumed overlay still rejects a repeated spend within one closure. A
ranking-block transaction that spends an input no longer in the UTxO set fails
transaction validation with `BadInputsUTxO` (gouroboros
`UtxoValidateBadInputsUtxo`), so a real double-spend is rejected before it is
applied.
Applying the outputs keeps the UTxO set — and the stake distribution derived
from it — complete, matching the reference; the prior metadata-only behavior
omitted the produced outputs, which diverged the UTxO and made downstream
transactions and the leader-election stake snapshot treat inputs the endorser
block should have produced as missing (the `utxo not found` repair loop and the
`pool has no stake in epoch snapshot` header rejection). Positive
donations from valid endorser transactions are accumulated in `network_donation`
under the ranking block's slot, using the epoch in which the closure executes.
Replayed endorser transactions (hashes already present) are
skipped so certificate, governance, and UTxO effects are not applied twice.

In API storage mode, providers may implement the optional
`metadata.LeiosClosureBatcher` capability. Its dedicated accumulator queues only
`key_witness`, `address_transaction`, and `transaction_metadata_label` rows for
multi-row insertion at the end of one certified closure. Transaction rows,
UTxOs and assets, datums and scripts, stake totals, certificates, governance and
`leios_transaction_context` remain immediate and ordered. The dedicated setter
retains the closure's consumed-input tolerance and unticked context; the generic
batch setter keeps its existing semantics. Final flush failure aborts the outer
transaction before transaction events are staged. Providers without the optional
capability retain immediate closure ingestion.

Earlier ranking-block deltas are applied before processing the next Leios
closure, including during unvalidated historical sync. This preserves input
availability and stake accounting independently of read-batch boundaries.

A certified closure executes on the parent's unticked ledger before the
certifying ranking block's epoch transition. A closure crossing that boundary
therefore contributes to the ended epoch's fees and the new mark snapshot.
`leios_transaction_context` records its transactions' parent ledger slot
separately from the certifying block's physical slot. Fee sums, historical stake
and reward reconstruction, pool lifecycle cuts, and key-age snapshot reads use
that execution context; transaction and effect rows retain their physical slots
so rollback removes them with the certifier. The context rows cascade with their
owning transactions. The ordinary ranking body has no context override.

Closure effects and the epoch rollover commit together. Transaction Apply events
wait for the certifying block's commit, survive a failed body retry, and are
discarded when rollback removes the unpublished closure. Even a rollback to the
unchanged parent tip must remove those pending effects. The migration does not
reconstruct contexts or reward rounds previously computed with the old ordering;
affected historical state requires replay from before its first affected
boundary. Once the blob or transaction rows start writing, a failure aborts the
enclosing block transaction rather than committing a partial endorser-block
application. For a certifying ranking block, the certified parent EB and all of
these writes are mandatory. The block-processing transaction is not opened until
the complete EB closure is available, and resolution, decode, or apply failure
prevents the CertRB and its metadata tip from committing. Historical backfill
retries instead of recording a prefix that lacks certified pool, delegation,
UTxO, or governance effects. This guarantee applies to newly replayed state; a
database produced by an older version that already skipped a certified closure
must be replayed from before the affected CertRB (normally by performing a clean
metadata resync).

`BatchedTxIngestOpts.StrictAppliedInputConservation` marks the same steady-state
path. When set with `StrictUtxoValidation` enabled, a missing consumed-input row
past the `mithril_ledger_slot` boundary is recovered only after the producer
block is proven to be on the applied primary chain. This repairs a missing
row before rollback restoration needs it,
while refusing a producer that exists only in an abandoned-fork blob.
The default remains off for bootstrap, gap-closure,
historical/trusted replay, and the `SkipConsumedInputRecovery` Leios apply.

`StrictAppliedInputConservation` is armed only at tip, so it does not cover a
divergence baked in during catch-up (a validated block below the tip stability
window). To close that gap, `recoverConsumedUtxo` applies a primary-chain
membership check for every validated block past the `mithril_ledger_slot`
boundary: after resolving the producer block that owns a blob-recovered UTxO, it
refuses (`ErrUtxoNotFound`) if that block is not the block currently indexed on
the applied primary chain at its height. The append-only blob store retains
abandoned-fork blocks, so a producer present in the blob is not necessarily on
the applied chain; the membership check (`BlockByIndex` reveals which block is
canonical at the producer's height and a hash mismatch means it was abandoned,
mirroring `LedgerState.primaryChainContainsPoint`) refuses only the off-chain
case, so a legitimate on-chain producer whose `utxo` row is merely absent is
still recovered. The producer's block ID comes from the recovery path that
already loaded it — the blob's block metadata for offset-format entries, the
resolved `models.Block` otherwise — so the check adds one `BlockByIndex` lookup
rather than re-downloading the producer's full CBOR from cold storage once per
recovered input. This check is not applied below the boundary or on the Mithril
gap-closure recovery path, where imported history need not carry a block-index
entry for the producer.

### Unreachable Blob Objects

UTxO and transaction deletion removes the blob object first and the metadata
row that names it second (`deleteUtxoBlobs`, `deleteTxBlobs`, called from
`UtxosDeleteRolledback` and `TransactionsDeleteRolledback`). Metadata is the source of truth, so the order
cannot be reversed and a blob failure cannot abort the metadata delete: a
rolled-back UTxO must not stay in the live set because its blob is stuck. On
an IndexerDB the entries are the `cbor_offset` column of the rows that name
them: the column goes with the row, and the delete through the blob store only
clears the column through the same metadata transaction
(`indexerEntryWriter`); a failed clear there is counted the same way.

The consequence is that a failed blob delete strands an object permanently. It
is not the same orphan the durability contract above describes: those sit
*beyond* the metadata tip, where their blocks are indexed again. These sit *beneath* the tip with no row pointing at
them, so nothing can name them again and no sweep reclaims them. They are
unreachable, not merely unreferenced, and they consume disk until the store is
rebuilt from scratch.

Both deleters therefore report `ErrBlobDeleteIncomplete` with the failed and
total counts instead of reporting a clean deletion, their callers log the
condition at error level, and every stranded object increments
`dingo_database_blob_orphans_total`. That increment is registered as an
after-commit callback on the enclosing transaction rather than applied at
delete time: the blob delete runs before the metadata removal, so an object is
not stranded until that removal is durable. A transaction that rolls back
leaves the row naming the blob, which stays reachable and uncounted, and the
retry does not double-count it. `RegisterBlobOrphanMetrics` exposes the
counter on the Prometheus registry. That counter is the only signal
that a blob store is accumulating dead data, so a non-zero and growing value is
worth alerting on: the objects already lost are not recoverable by any
automatic path.

A rising counter has two causes. The first is a blob delete that failed
outright. The second is a delete this code declined to attempt: when a caller
stages its deletes in an enclosing transaction, that transaction has a finite
budget, and a rollback large enough to exhaust it would leave the transaction
unable to commit at all — including the tip its commit writes — which fails the
whole rollback and, on the startup path, leaves the node unable to start.
`deleteUtxoBlobs` and `deleteTxBlobs` therefore stage only as many deletes as
the store reports room for, keeping a reserve for the commit itself, and count
the remainder as stranded rather than risk the commit. A bounded skip is
expected during a large rollback: the metadata is still removed, so the store
stays correct, and the cost is disk rather than an unstartable node.

The two causes are not distinguished by severity. A skip adds its count to the
same `deleteErrors` total as a failure, so both reach
`recordBlobOrphansOnCommit`, both return `ErrBlobDeleteIncomplete`, both produce
the same warn-level summary carrying `failed` and `total`, and both make the
caller log its own error-level line about unreachable objects. The only
discriminator is an additional warn-level line emitted at the moment of the
skip, carrying `skipped`, `staged` and `total`; its absence means every counted
object was a genuine delete failure.

The budget comes from the optional `blob.TxnBudget` extension
(`RemainingTxnEntries`). Badger implements it, mirroring the accounting behind
`Txn.checkSize` so the answer matches the limit the transaction will actually
be held to. The cloud plugins do not: S3 and GCS stage their mutations in
memory and apply them in `Commit`, so there is no per-transaction entry budget
to report. A store that does not implement the extension is staged unbounded,
exactly as before this bound existed, and can only ever produce the first
case — the bound changes behaviour only where a budget can be reported.

### ImmutableDB Contract

On every node without history expiry, block bodies more than k blocks behind the ledger's applied
tip move out of the blob store into cardano-node compatible chunk files.
Local nodes keep them under `<dataDir>/immutable`; ephemeral nodes use a
temporary directory, with no free-space check, and S3/GCS nodes use the
selected object store. Only the body moves. A database written by a release without the ImmutableDB
moves its block bodies the same way at startup; each step first checks the
volume has the free space it needs (the blob store's size scaled by the share
of blocks the step promotes, plus 64 MiB) and is refused with the figures when
it does not, leaving every store as it was. Legacy expired block bodies are
recorded as covered during promotion.

The ImmutableDB runs unless `historyExpiry.enabled` is set. A node that
expires history keeps block bodies in the blob store and tombstones them there
(see the Archive And History Expiry Contract); nothing is promoted, and a
database that already has an `im_state` record refuses history expiry at
startup. Legacy tombstoned bodies, and blocks whose `bp` entry an older
release removed while keeping `bi`, are covered by promotion without being
written.

- **Provider.** The `storage.immutable` capability uses `chunkfile` for the
  Badger blob plugin. Builds with `dingo_extra_plugins` also provide `s3` and
  `gcs`, selected by the configured blob provider and sharing its bucket,
  prefix, credentials and restore namespace. Remote chunks are
  authoritative in object storage; the local directory stages the writable
  tail and caches reads. Publication writes the chunk, secondary index, then
  primary index. Restart discards an incomplete new tail and resumes from the
  preceding durable chunk. Rollback first reads the rollback point from the
  published copy of its chunk and refuses an absent point with
  `immutable.ErrTruncatePointNotFound`, the error the local store returns,
  deleting nothing; it then deletes later chunks, highest first and primary
  index first, before republishing the shortened chunk. The writer reads the
  chunk its tip is in, and any chunk appended to since the last sync, from
  the staged files, and released chunks from their published objects.
  Snapshots
  hard-link completed local chunk files and stream remote ones, separately
  from the logical blob backup. Restore publishes the verified chunk trios before
  activating their markers and retires them with their restore namespace.
  `database.New` receives the provider as `Stores.Immutable` and refuses a
  recorded state or enabled configuration when no provider is injected.
- **Marker.** The `bp<slot><hash>` value becomes `DIM1` followed by chunk
  number (8 bytes), block offset (8 bytes), size (4 bytes) and CRC-32 (4
  bytes), all big-endian, 28 bytes in total. Size and CRC cover the wrapped
  bytes `[type, block CBOR]` as stored in the chunk file. `DIM1` cannot begin a
  block CBOR, as with `DBT1`.
- **Unchanged keys.** `bi`, `bh`, `bp..._metadata`, and the `DOFF` offsets of
  UTxOs and transactions stay in the blob store. The chunk bytes after unwrapping
  `[type, cbor]` are the stored block CBOR, so offsets resolve unchanged.
- **State record.** Blob key `im_state` holds the format version, the chunk
  geometry (slots per chunk, whether a chunk has a leading Byron epoch
  boundary slot), the last block written to the chunk files (slot and hash) and
  the highest covered block index (`TipIndex`). Blocks at or below `TipIndex`
  are immutable even where an expired body left nothing to write. Its presence
  installs the marker-resolving read wrapper at open time for every opener,
  whatever its configuration. An open that creates the record writes it only
  after its startup checks pass, so an open refused by, for example, the
  network gate leaves no geometry behind. Raw classifiers (block inventory rebuild,
  existence checks before delete) read the stored marker and never the body.
- **Chunk files.** `.chunk`, `.secondary` and `.primary` follow cardano-node's
  layout: a 56-byte secondary entry per block, a primary index of one 32-bit
  offset per relative slot plus a final offset, empty slots repeating the next
  offset, and a completed chunk's primary padded to the full slot count. Skipped
  chunks exist as empty trios. A Byron epoch boundary block takes relative slot
  0 with `BlockOrEbb` set to the epoch. Writing a block appends the chunk bytes,
  then the secondary entry, then the primary offsets.
- **Compressed chunks.** Set `plugins.storage.immutable.config.compression` to
  `mithril` for the local `chunkfile` provider. Omitting the setting keeps newly completed chunks plain. With compression,
  each completed chunk is kept as `NNNNN.tar.zst` with its `.chunk`,
  `.primary` and `.secondary` files, named `immutable/NNNNN.*`, in one
  zstd-compressed USTAR archive, the layout of a Mithril immutable archive. The
  open chunk stays in plain files. A chunk is archived when the store moves past
  it, and a chunk taken in from Mithril once its markers commit: the archive is
  written under a temporary name, fsynced and renamed into place before the plain
  files are removed, and startup removes a leftover temporary file and the plain
  files of a chunk whose archive is in place. During local Mithril bootstrap,
  eligible completed chunks are verified from their downloaded archives and
  adopted byte for byte. The last certified chunk is extracted into writable
  files. A chunk with a file over 1 GiB,
  the largest entry the reader accepts, stays plain. Truncating into an archived chunk,
  or reopening with an archived chunk highest, returns it to plain files first.
  Existing chunks keep their form, and every reader takes either, so a store can
  hold both. Block reads decompress an archived chunk into a cache of
  decompressed chunks bounded by `archiveCacheMb` (256 MiB unless set). Database
  snapshots copy archives as they are, and a Mithril snapshot made from one
  publishes each stored archive unchanged, with digests taken from its
  decompressed files. The S3 and GCS providers do not compress.
- **Durability order.** A promotion step appends and fsyncs the three files and
  the directory, and only then commits one blob transaction that swaps the
  markers in and advances `im_state`. Advancing into a new chunk fsyncs the
  finished chunk's three files (and each skipped empty chunk's) and the
  directory before the new chunk is created, so a marker never names bytes
  that only the page cache held. The commit re-reads each body and refuses
  (`ErrPromotionRaced`) a block that was deleted or rewritten since it was
  read for promotion. After any failed step the chunk writer is dropped and
  the recorded state re-read, so the next call reconciles from disk. A batch
  is also bounded by what one blob transaction can stage. Startup reconciles:
  chunk bytes ahead of the recorded tip are truncated, chunk files that end
  before it stop startup with an instruction to restore them. Recovery checks
  every entry of the highest chunk: each must start where the previous ended,
  and a primary index already padded to the chunk's full slot count is left
  as it is. Primary offsets must start at zero and step by zero or one
  secondary entry; an offset that skips entries while a later one claims them
  stops startup with `ErrStoreCorrupt`, while a tail of lower offsets, such as
  a zero-filled torn write, is trimmed. A torn tail is trimmed to the last entry whose primary offset,
  secondary entry and CRC all agree; an entry that fails while a later one
  passes is corruption inside written data and stops startup with
  `ErrStoreCorrupt` rather than discarding the good blocks after it.
- **Floor.** Rollback (bounded or unbounded), block removal, orphan blob
  cleanup and bulk block deletion refuse blocks at or below `TipIndex` with
  `ErrRollbackBelowImmutableTip`. A bounded rollback checks the security
  parameter first: a target below `TipIndex` and deeper than K reports
  `ErrRollbackExceedsSecurityParam` joined with the floor error, and one within
  K of the rollback anchor (as after `ResetRollbackAnchorToTip`) reports only
  the floor error. Chainsync treats either as a resync of the connection, and
  a windowed recovery rewind refuses a target below `TipIndex` before its first
  step. Block deletion also reads `TipIndex` from `im_state` in its own
  transaction, which sees the tip a promotion commits
  with its markers before the in-memory copy moves. An operator truncate lowers `im_state` and cuts
  the chunk files first, in that order, so an interrupted truncate resumes
  through the pending-truncate record.
- **Space.** Block bodies are far below the badger value threshold, so they live
  in the LSM tree and value-log GC has nothing to rewrite: a body replaced by a
  marker stays on disk until a compaction covers both versions, and a node at
  the chain tip writes too little for that to happen for weeks. The promoter
  therefore calls `Database.ReclaimBlobSpace` after promoting, at most once
  every five minutes (`Config.ReclaimInterval`). Badger flushes the memtable,
  which compacts L0 into the base level and drops the recent bodies replaced at
  the chain tip; older ones go with badger's leveled compaction. It runs
  `Flatten`, which rewrites the whole tree and holds each level's write lock
  (and so every read) while it swaps that level's tables, only when the
  superseded versions written since the last reclaim, or since the store
  opened for the first reclaim after a restart, are at least a quarter of the
  tree, as after promoting a whole history. A backlog already on disk at
  startup does not count toward it. Only values kept in the tree count; those
  above the value threshold live in the value log, which `Flatten` does not
  rewrite.
  Commits are held back for the memtable flush, which badger otherwise fails
  with `ErrBlockedWrites`.
- **Migration.** An existing database promotes from the oldest block, in
  batches, resuming from `TipIndex` after a restart. Metadata schema version 70
  carries no DDL; it makes binaries without the read path stop with a
  newer-schema error.
- **Snapshots.** `lifecycle.Snapshot` takes the ImmutableDB lock before the
  commit barrier (promotion holds it while waiting on a blob commit) and holds
  it until the blob backup finishes, since promotion commits its markers
  outside the barrier. Under the barrier it records `im_state` and the length of every chunk, primary and
  secondary file. Chunks below the highest are hard-linked into the snapshot
  directory, falling back to a copy across filesystems; the highest chunk is
  copied up to its recorded length. The store copies a hard-linked file before
  it edits it, so a later truncate or recovery never changes a snapshot. The
  files sit flat in the snapshot directory as `immutable-<chunk file name>`,
  declared by `immutable.index` (name, size, SHA-256 per file, plus the tip),
  which the manifest in turn declares with `immutableIndexBytes` and
  `immutableIndexSha256`; the list is its own payload because a mainnet chunk
  list exceeds `MaxManifestBytes`. A manifest that declares an index has format
  version 3; every other snapshot keeps version 2, and both restore. Restore
  verifies every file against the index before the target exists, moves the
  files into `<dataDir>/immutable` of the staging directory, fsyncs each one,
  and activates it
  with the rest. A cloud mirror uploads the same flat files; a restore fetches
  the index first and then exactly the files it lists, each bounded by its
  declared size. A snapshot of a database with no promoted block has no index.
  Mithril sync holds the ImmutableDB lock for the duration of the import.
- **Mithril chunks.** When the ImmutableDB is on, a Mithril
  bootstrap of an empty database does not copy block bodies into Badger.
  Certified chunks are taken in groups of up to 64. Each group's chunk
  files are renamed into `<dataDir>/immutable` and fsynced, and the
  directory is fsynced once for the group. Each chunk is then read back
  there against the certified SHA-256 digests (a mismatch fails, and
  deletes the chunk's files unless the recorded tip ends in that chunk, whose
  committed markers name them), and only then does one commit per batch write `bi`, `bh` and `bp..._metadata`, a `DIM1` marker
  whose location comes from the chunk's secondary index and the CRC of the
  bytes read, and in API mode the `DOFF` offsets of produced UTxOs. Before the
  chunk's first batch commits, `im_state` advances to that chunk's last block:
  startup reconciliation cuts chunk bytes beyond the recorded tip, so the tip
  has to cover the whole chunk while its blocks are still waiting for
  markers. A marker therefore never exceeds the recorded tip and never names
  a chunk file that is not yet durable, and after a kill the tip may cover
  blocks the chain has not stored yet. Between a group's first rename and the
  blob sync after its last chunk the durable tip does not cover every moved
  file, so
  before any file of the group moves the import durably records the group's
  first chunk in `<dataDir>/immutable/adopting.pending` (written, fsynced and
  renamed into place with the directory fsynced). The blob store is synced
  once per group, after its last chunk commits, and `im_state` is a
  blob-store write that is not durable before that sync, so the record is
  removed only after it. A chunk that fails inside a group moves the later
  chunks' files back to the source directory; when the tip covers the failed
  chunk the blob store is synced and the record removed. A move across file
  systems fsyncs the copied file and its directory before it removes the
  source. While it exists
  `ReconcileImmutable` leaves the directory alone and promotion and snapshots
  refuse it with `ErrImmutableAdoptionPending`, so a kill at any point of
  adopting a chunk, including before the first chunk has a tip, never cuts
  certified files whose source copy has already moved. The next run verifies
  the chunk again and continues after the chain tip, including a kill inside
  the first chunk. A chunk missing any of its three certified
  digests, such as the ancillary archive's in-progress chunk, is not adopted.
  With an S3 or GCS ImmutableDB the staged trio is hashed against the
  certified digests before it is published, so uncertified bytes are never
  uploaded, and it is published before the read that precedes its markers. A
  chunk that then fails before the recorded tip covers it has its published
  objects deleted (`Database.UnpublishImmutableChunk`); once the tip covers a
  chunk, including one an earlier run stopped inside, its objects are kept,
  since committed markers may name them.
  A resumed run skips the chunk the recorded tip ends once the chain's tip
  index has reached the recorded tip index, so blocks committed after an
  adoption (the signed ancillary chunk's blocks, which the import appends
  through the chunk writer) do not make it re-adopt that chunk. A chunk is adopted
  only when its primary index has the exact length the geometry gives, one
  version byte plus four bytes for each relative slot and the final offset;
  otherwise it is refused before anything commits. A database that already
  holds block bodies, including blocks past the recorded tip when a later
  chunk is pending (`ErrAdoptUnavailable`), a catch-up and a reward repair keep the body copy, and
  that copy is refused (`ErrLoadBehindImmutableTip`) on a database whose
  recorded tip is ahead of its chain, which an interrupted adoption leaves:
  bodies copied at or below the recorded tip would never be promoted. Finish
  the adoption or truncate first.
- **Limits.** Requires a blob provider paired with an ImmutableDB provider:
  local chunk files for Badger, or object files for S3 and GCS, and no history
  expiry (which tombstones bodies in place). Startup refuses history expiry on
  any database that has an `im_state` record whatever the current setting,
  and the tombstone path refuses a block whose value is a marker.
  `immutableDb.promoteBatch` is at most 100000. The chunk
  geometry is ten security parameters of slots per chunk plus the boundary
  slot, taking the security parameter from the Byron genesis, or the Shelley
  genesis when the network has none. A node that reads through Bark still gets promoted blocks
  from the marker-resolving store, but an ImmutableDB node cannot back a Bark
  archive: archive delivery needs `GetBlockURL`. Badger does not implement
  it, and on S3 or GCS a promoted block's object holds its marker, so the
  marker-resolving store refuses to sign it with
  `ErrImmutableBlockNotSignable`. It decides that from a read bounded to the
  marker's size and signs only when the read reports `types.ErrBlobTooLarge`,
  which every bounded blob read wraps for a value over its limit; any other
  read failure is returned, since the object may hold a marker.

### Archive And History Expiry Contract

Archive nodes and history-expiry nodes use the same logical blob keys. The
difference is where immutable block CBOR is expected to live after the block is
older than the ledger stability window:

- Archive nodes keep block CBOR in a signed-URL-capable blob backend. The `s3`
  and `gcs` plugins implement `GetBlockURL` by reading the block's
  `bp..._metadata` value and generating a one-hour signed URL for the `bp...`
  object. Bark's archive service exposes that URL and metadata to other Dingo
  nodes. The local Badger plugin does not implement `GetBlockURL`, so it is not
  suitable as the backing store for a Bark archive node.
- History-expiry nodes keep their normal local blob plugin and run
  `internal/historyexpiry.Pruner` when `historyExpiry.enabled` is configured.
  The pruner calls `Database.PruneBlock` for blocks below `current_slot -
  ledger.StabilityWindow()`. `PruneBlock` first materializes UTxO CBOR entries
  that still point into the block by `DOFF` offset, then replaces the block's
  `bp...` value with marker `DBT1` in the same blob transaction. It runs in
  either storage mode. With an IndexerDB the pruner also stops below the
  IndexerDB tip, so it never expires a body the writer has not read, nor the
  tip block the writer re-reads to resume. The payload offsets of the
  IndexerDB's rows name only blocks at or below its tip, so no block a row
  names expires before the writer has indexed it. The pruner also skips, and
  records as held, a block a payload in use still names (`Held`, see [Payload
  columns](#payload-columns)), and before it expires a block it moves the
  `datum` and `script` rows naming it to another carrier or marks them
  expired (`BeforeExpire`, `Database.PrepareBlockExpiry`); once a block has
  expired, the payloads its rows name read back as `types.ErrHistoryExpired`
  unless a live output holds them.
- A node with `historyExpiry.enabled` runs no ImmutableDB: block bodies stay
  in the blob store and are never promoted, Mithril chunk adoption is skipped
  so bootstrap copies bodies, and a database written by v0.94.2 with expiry on
  keeps its tombstones and continues on this path. Startup refuses history
  expiry on a database that has an `im_state` record, whatever the current
  setting, since chunk files cannot hold a tombstone; the refusal runs before
  the node-settings gates are written, so `history_expiry_active` is not
  latched and the database still starts with expiry off. A snapshot restore
  whose manifest declares an immutable index is refused for a node with
  history expiry before anything is replaced.
- The pruner resumes from a durable cursor, the block-store chain state
  `chainstate/history_expiry_cursor`: the slot every earlier block has already
  been expired through or recorded as held. A database that kept it in `sync_state` has the row
  copied into the block store and removed when it opens, and the ledger's
  database refuses that `sync_state` key afterwards. Each round scans from that slot instead of slot 0, so its cost
  follows the newly eligible blocks rather than every tombstone earlier rounds
  left. The cursor stops at the first block whose expiry fails so that block is
  retried. The cursor does pass a block that a payload in use holds: the pruner
  records that block in `chainstate/history_expiry_held` and checks each
  recorded block at the start of every round, so a long-held block costs one
  check per round and not a re-scan. A rollback or `lifecycle.Truncate` lowers
  the cursor to the target slot when it lies above it, and drops the held
  blocks above it, because replay stores new blocks only above the target.
  Mithril completion keeps it, since the blocks below it stay expired.
- The pruner also keeps the start of retained history in memory for the UTxO
  RPC API, which names it in history-expired errors (`oldest retained
  slot=N`). `Database.RefreshOldestRetainedSlot` computes it when the pruner
  starts and after each round. The cursor is only a lower bound (the pruner
  leaves it on the last block it examined, so it can name an expired block,
  and a rollback lowers it below already-expired blocks), so the refresh walks forward from it past
  tombstones, at most 4096 of them, to the first block whose body still reads
  back. `Database.OldestRetainedSlot` only reads the stored value, so an
  expired-history request does no scan. The bound is unknown before the first
  refresh, when no cursor exists or no retained block is found, and from the
  moment a block at or below it is expired or deleted (`PruneBlock`,
  `BlockDeleteTxn`, again when that transaction commits) or the blob store is
  replaced, until the next refresh. A refresh that sees such a removal during
  its scan at or below the slot it found stores unknown.
- Expired blocks keep their `bi...`, `bh...`, and `bp..._metadata` entries. SQL
  metadata rows also remain. Blob readers return `types.ErrHistoryExpired` with
  the slot/hash. Without an archive wrapper this is the final read error; with
  `barkBaseUrl` configured, Bark fetches the CBOR from the archive while
  preserving local block indexes and iteration semantics. Bark validates archive
  download URLs before fetching: they must be HTTPS, must not contain embedded
  credentials, and must match the effective HTTPS hostname and port of
  `barkBaseUrl` or a configured `barkBlockDownloadHosts` entry. An HTTP Bark RPC
  base anchors the corresponding HTTPS download origin. The same check applies
  after each redirect. Every resolved address must be public before dialing
  unless `barkBlockDownloadAllowPrivateAddresses` is enabled, and the download
  transport ignores ambient proxy settings either way. The Bark RPC client uses
  the same default-deny resolved-address check as block downloads, restricted to
  the configured RPC origin and without ambient proxy settings. Setting
  `barkBlockDownloadAllowPrivateAddresses` opts both Bark RPC and block
  downloads into private or special-use addresses; it does not relax origin,
  redirect, or proxy restrictions. Downloads are also size-limited to the
  largest block the chain admits for any era (`LedgerState.MaxBlockSize`: the
  live header and body limits, or the Byron genesis block size when larger; a
  128 KiB default when neither is known). Downloaded bytes are then verified
  locally before any caller sees them: the block is decoded (with body-hash
  validation enabled) and its computed hash and slot must match the requested
  point. The returned `types.BlockMetadata` type, height, and previous hash come
  from the decoded block, and archive-reported height or previous hash that
  contradicts it is an error rather than an override. The archive is therefore
  trusted to store block bytes, not to identify them.

### Block Hash Index Contract

`BlockByHash` resolves exclusively through the `bh` + hash entry. A missing
entry is a hard miss: the lookup returns `models.ErrBlockNotFound` without
scanning the `bp` keyspace. Every block written through `BlockCreate` has
its `bh` entry, but databases created before the hash index existed carry
old blocks without one, and those blocks are not reachable by hash until the
index is backfilled (iterate the `bp` keys once offline and write the
matching `bh` entry for each block). The
`dingo_database_block_hash_index_hits_total` and
`dingo_database_block_hash_index_misses_total` counters expose the hit and
miss rates so operators can tell whether a backfill is needed.

`BlockParentPointTxn` resolves a block's parent through the same entry: it
reads the block's metadata for `PrevHash`, then the `bh` entry for the parent's
`bp` key, which carries the parent's slot. Walking it from a block follows that
block's own chain, which a slot scan of the `bp` keyspace does not, since the
store keeps blocks rollback abandoned. A parent the index does not hold is
`ErrAncestorMissing`, unless no block lies below the child at all (a chain's
first block names the genesis hash), which ends the walk. A history-expired
block below the child still counts as a block there; a synthetic `ID=0` blob,
expired or not, does not. On a database whose
index was never backfilled the walk therefore stops at the first pre-index
block; its one caller, the `GetChainDepState` nonce fold, walks only within the
acquired block's epoch.

A caller that already knows the slot as well as the hash — anything holding a
point, such as the tip — should use `BlockByPointTxn` rather than
`BlockByHash`. It builds the `bp` key from slot and hash and reads the blob
directly, so it neither consults the index nor scans, and it returns the block
on a database whose index has not been backfilled. Reserve the by-hash lookup
for callers that genuinely have only a hash, and treat its `ErrBlockNotFound`
as "not reachable by hash" rather than "not present".

### Block Number Lookup

`BlockByNumber` resolves a block from its chain block number (height). Block
number is not an indexed blob key — only slot (`bp`), hash (`bh`), and the
internal sequential ID (`bi`) are — so the lookup binary-searches the ID space
that block numbers increase with, bounded above by the highest indexed block,
and seeks to the next indexed entry at or after each probe so a gap left by a
Mithril bootstrap or drain import does not end the search early. When an EBB
shares its parent's number, the earliest indexed match is returned. A number no
block carries returns `models.ErrBlockNotFound`. It costs O(log n) blob reads
where a slot or hash lookup costs one, so prefer either of those when the
caller has one; bark's `ArchiveService.FetchBlock` uses it only for a reference
that supplies height alone.

`BlockNumberBoundaryTxn` resolves an inclusive lower or upper chain-number
boundary using the same metadata-only sparse-ID search. A lower boundary
selects the earliest block with a number at least the requested number; an
upper boundary selects the latest block with a number at most it. This includes
all blocks sharing a Byron epoch-boundary block number. The caller supplies a
resolved `BlockNumberBound` and a read transaction; only the selected block body
is fetched. Blockfrost transaction ranges bound both the number and internal
ID by the applied tip, excluding prefetched blocks even when they share the
applied tip's number.

The upper bound is a separate value, `BlockNumberBound`, resolved by
`ResolveBlockNumberBoundBudgeted` and passed to `BlockByNumberBoundedBudgeted`.
Resolution bisects the block-ID space with forward seeks to the first entry at or
after each probe (`blockIndexEntryAtOrAfterTxn`), so it ends after at most 64
probes whatever the index holds. It does not use a reverse iterator: the `s3`
and `gcs` plugins implement one as a full listing of every object under the
prefix with no early break (`listKeysToFile`), which would make one resolution
enumerate every block-index object in the bucket, while a forward seek is one
bounded listing. Each probe still costs a round trip, so a caller answering more
than one block number must resolve the bound once and reuse it;
`BlockByNumber` resolves its own and is a single-lookup convenience. The zero
`BlockNumberBound` is unresolved and matches nothing, so a forgotten resolution
fails closed with `ErrBlockNotFound` rather than searching an empty ID space.

Search probes read the ordered `bi` entry and the block's `_metadata` object,
never the block CBOR: a probe needs only the block's ID and height to decide
which way to move, and reading it through the block itself would download a
whole block object from cloud storage per probe. Only the one matching block is
read in full. Because the `_metadata` object is read directly rather than
through `GetBlock`, it is decoded with `types.UnmarshalBlockMetadata`, which
accepts both the CBOR and the compact `DBM1` encodings. The block CBOR itself
is unaffected: the matching block is still read through `GetBlock`.

`lifecycle.ResolveTargetByNumber` keeps its own tip-bounded search rather than
calling this: a truncate target must not resolve past the persisted tip, while
a read should serve any block the blob store actually holds.

## SQL Examples Mirroring the Go API

The examples below mirror common `metadata.MetadataStore` methods. Postgres
examples use `decode($1, 'hex')`; MySQL equivalents use `UNHEX(?)`, `HEX(col)`,
and `` `transaction` `` instead of `"transaction"`.

### `GetTransactionByHash`

Dingo loads the base transaction, then its direct associations: UTxOs, assets,
certificates, witnesses, scripts, redeemers, and Plutus data. The
`applied_transaction.metadata` column holds the offset of the transaction's
metadata CBOR in its block when API mode populated it, and the read returns the
bytes it names, but per-label rows in `transaction_metadata_label` are
a separate index and are not loaded by `GetTransactionByHash`; fetch them
through the metadata-label query path below when needed.

```sql
-- Postgres: base transaction
SELECT *
FROM "transaction"
WHERE hash = decode($1, 'hex');
```

```sql
-- Produced outputs plus assets
SELECT u.*, i.policy_id, i.name, h.amount
FROM utxo u
LEFT JOIN asset_holding h ON h.utxo_id = u.id
LEFT JOIN asset_identity i ON i.id = h.asset_id
WHERE u.transaction_id = (
  SELECT id FROM "transaction" WHERE hash = decode($1, 'hex')
)
ORDER BY u.output_idx ASC;
```

```sql
-- Consumed inputs, reference inputs, and collateral inputs.
-- All three join by transaction.id: utxo_spend.spender_tx_id, and the edge
-- tables' tx_id.
SELECT 'input' AS role, u.*
FROM utxo u
JOIN utxo_spend s ON s.utxo_id = u.id
JOIN "transaction" t ON t.id = s.spender_tx_id
WHERE t.hash = decode($1, 'hex')
UNION ALL
SELECT 'reference_input' AS role, u.*
FROM utxo_reference_edge e
JOIN utxo u ON u.id = e.utxo_id
JOIN "transaction" t ON t.id = e.tx_id
WHERE t.hash = decode($1, 'hex')
UNION ALL
SELECT 'collateral' AS role, u.*
FROM utxo_collateral_edge e
JOIN utxo u ON u.id = e.utxo_id
JOIN "transaction" t ON t.id = e.tx_id
WHERE t.hash = decode($1, 'hex');
```

```sql
-- API-mode child tables for the same transaction
WITH tx AS (
  SELECT id FROM "transaction" WHERE hash = decode($1, 'hex')
)
SELECT 'cert' AS kind, c.id, c.cert_type, c.cert_index
FROM certs c, tx
WHERE c.transaction_id = tx.id
UNION ALL
SELECT 'key_witness', kw.id, kw.type::bigint, NULL
FROM key_witness kw, tx
WHERE kw.transaction_id = tx.id
UNION ALL
SELECT 'witness_script', ws.id, ws.type::bigint, NULL
FROM witness_scripts ws, tx
WHERE ws.transaction_id = tx.id
UNION ALL
SELECT 'redeemer', r.id, r.tag::bigint, r.index
FROM redeemer r, tx
WHERE r.transaction_id = tx.id;
```

For a lightweight equivalent of `GetTransactionSlotByHash` or
`GetTransactionIDByHash`, join the identity row to its application row. This
deliberately returns no row for a hash that has only an identity row:

```sql
SELECT t.id, a.slot
FROM "transaction" t
JOIN applied_transaction a ON a.tx_id = t.id
WHERE t.hash = decode($1, 'hex');
```

### `SumTransactionFeesInSlotRange`

Fees use the inclusive execution-slot range: valid transactions contribute
their declared fee and phase-2-invalid transactions their collateral fee.
Leios context rows replace the certifying block's slot for this selection.
SQLite sums selected amounts with the provider-registered `dingo_coin_sum`
aggregate (`database/plugin/metadata/sqlite/coinsum`), returning one decimal
value instead of every transaction row to Go. Each input and the running total
must fit `uint64`; NULL and empty inputs contribute zero, while malformed,
negative, floating-point and oversized values fail. Callback arguments are
consumed before returning; only the numeric total and owned error text survive.
The caller's transaction and cancellation still govern the query. PostgreSQL
and MySQL retain per-row unsigned validation in Go. No schema change.

### `GetTransactionBlockHashes`

```sql
SELECT t.hash, bi.hash
FROM "transaction" t
JOIN applied_transaction a ON a.tx_id = t.id
LEFT JOIN block_identity bi ON bi.id = a.block_id
WHERE t.hash IN (...);
```

Returns the block hash of each applied transaction and loads none of its
associations, for callers that need only the block a transaction landed in
(`/addresses/{address}/utxos` pages). A hash with no applied transaction is
absent from the result, as is one whose identity row has no applied record. An
applied transaction with no block maps to an empty block hash. The hashes are
read in chunks of the dialect's parameter limit. No schema change.

### `GetTransactionsByBlockHash`

```sql
SELECT t.hash, b.hash AS block_hash, a.*
FROM block_identity b
JOIN applied_transaction a ON a.block_id = b.id
JOIN "transaction" t ON t.id = a.tx_id
WHERE b.hash = decode($1, 'hex')
ORDER BY a.block_index ASC;
```

The block hash resolves through the unique key of `block_identity`, and the
rows of the block are read in `block_index` order straight from
`idx_applied_transaction_block_id`, with no sort. An entry of that index holds
two integers where the old index held a 32-byte hash. `GetBlockTransactionTotals`
resolves the block the same way.

### `GetBlockTransactionTotals`

`Database.GetBlockTransactionTotals` uses the optional
`metadata.BlockTransactionTotalsStore` projection when supported. The shared
SQL store reads only recorded transaction fees and effective output amounts
in one statement, without transaction witnesses, scripts, assets, certificates
or input associations. It includes spent outputs and uses an invalid
transaction's collateral return instead of its regular outputs when present.
A valid transaction contributes its body fee and a phase-2 invalid one its
`collateral_fee`, the collateral it forfeited, as db-sync and the epoch fee
sum count it. Decimal totals
are accumulated in Go so neither SQL integer aggregation nor `uint64` limits
can truncate them. `TxCount` is the number of the block's applied
transactions. Empty blocks return zeroes, and the caller's context and
read transaction govern the query. Providers without the optional capability
use the existing hydrated transaction read. No schema or retention changes.

### `GetUtxo` and `GetUtxoIncludingSpent`

```sql
-- Live UTxO only, matching GetUtxo
SELECT u.*, i.policy_id, i.name, h.amount
FROM utxo u
LEFT JOIN asset_holding h ON h.utxo_id = u.id
LEFT JOIN asset_identity i ON i.id = h.asset_id
WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = u.id)
  AND u.tx_id = decode($1, 'hex')
  AND u.output_idx = $2;
```

```sql
-- Including spent rows, matching GetUtxoIncludingSpent
SELECT u.*, i.policy_id, i.name, h.amount
FROM utxo u
LEFT JOIN asset_holding h ON h.utxo_id = u.id
LEFT JOIN asset_identity i ON i.id = h.asset_id
WHERE u.tx_id = decode($1, 'hex')
  AND u.output_idx = $2;
```

### `GetUtxosByRefs`

Batched live-UTxO lookup by a list of (tx hash, output index) references — used
by the `GetUTxOByTxIn` n2c query and the `utxorpc` `ReadUtxos` RPC to resolve
multiple TxIns/keys in one round trip instead of one query per input. Validated
block application (`ledger.LedgerState.prefetchBlockUtxos`) also calls it once
per block for the spend, collateral and reference inputs no transaction in that
block produces; a failed batch falls back to per-input `GetUtxo` reads. Refs
with no matching live UTxO are simply absent from the result; callers must not
treat a partial result as an error. It de-duplicates the requested references
and resolves exactly those (tx hash, output index) pairs in batches of up to
200, then keeps the rows without a spend row. Each pair is its own equality lookup, so
SQLite stays on `idx_utxo_tx_id_output_idx` for every reference and reads neither the
other outputs of the same transactions nor their assets; combining a large
OR-chain of exact pairs can otherwise make the planner abandon the output index.

```sql
SELECT u.*
FROM utxo u
LEFT JOIN utxo_spend s ON s.utxo_id = u.id
WHERE u.id IN (
  SELECT id FROM utxo WHERE tx_id = decode($1, 'hex') AND output_idx = $2
  UNION ALL
  SELECT id FROM utxo WHERE tx_id = decode($3, 'hex') AND output_idx = $4
) AND s.utxo_id IS NULL;
-- then the assets of the returned rows only
```

### `UtxoRefsAsOfAfterID`

One page of the UTxO references live as of a slot, for a whole-UTxO walk that
must not hold one read transaction throughout:

```sql
SELECT id, tx_id, output_idx FROM utxo
WHERE id > ? AND added_slot <= ?
  AND NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id AND (s.slot IS NULL OR s.slot <= ?))
ORDER BY id LIMIT ?
```

Each page is a range scan on the row id in its own read transaction, so the
SQLite WAL can restart between pages. The pages describe one as-of set without
a shared snapshot because of how `utxo` rows change: a row keeps its `id` for
its whole life (spends and unspends add and delete `utxo_spend` rows and leave
it in place; inserts after the walk starts carry a later `added_slot` and are
excluded), later spends have a `utxo_spend.slot` after the slot, which the
predicate still includes, and nothing deletes a spent row by age. A rollback below the slot
deletes or unspends rows the walk may already have passed, so
`UtxosDeleteRolledback` and `UtxosUnspend` mark every walk below whose slot they
reach, once when they start and again when their transaction finishes, and the
walk returns `ErrUtxoHistoryRolledBack`. Mithril import's re-import path can
clear a spend on an existing row; it does not run inside a pinned LocalStateQuery walk on a synced
node, and it only corrects rows to what the slot's state already was.

### `GetUtxosByRefsAsOf`

`GetUtxosByRefs`'s point-pinned sibling, used by the point-pinned
`GetUTxOByTxIn` n2c query (`ledger.LedgerState.queryShelleyUtxoByTxIn`) when the
LocalStateQuery session has an acquired point. It uses the same exact-reference
lookup as `GetUtxosByRefs` and applies the as-of-slot bounds in SQL. It returns
outputs created at or before the pinned slot that have no spend row or have a
recorded spend after that slot. Legacy unknown deletion slots stay excluded.

```sql
SELECT u.*
FROM utxo u
LEFT JOIN utxo_spend s ON s.utxo_id = u.id
WHERE u.id IN (
  SELECT id FROM utxo WHERE tx_id = decode($1, 'hex') AND output_idx = $2
  UNION ALL
  SELECT id FROM utxo WHERE tx_id = decode($3, 'hex') AND output_idx = $4
) AND COALESCE(u.added_slot, 0) <= $5
  AND (s.utxo_id IS NULL OR s.slot > $5);
```

Spent rows are never deleted by age, so a ref this query does not return was
not live at the pinned slot in the store it reads.

### `MarkUtxosDeletedAtSlot`

This batched mutation resolves the primary keys of the requested
`(tx_id, output_idx)` pairs by transaction-hash batches, filters sibling
outputs and already-spent rows in Go, then inserts one `utxo_spend` row, with a
NULL spender, for each selected key in the caller's existing write transaction.
Keeping lookup and insert in one write transaction avoids a large OR-chain that
can defeat `idx_utxo_tx_id_output_idx`. This method is also used during import
reconciliation, outside the ledger apply loop. SQLite rejects a stale
read-transaction snapshot that attempts to upgrade after another writer
commits; PostgreSQL and MySQL lock the rows the lookup returns, and the primary
key of `utxo_spend` refuses a second spend of one output:

```sql
-- lookup, per batch of up to 400 distinct transaction hashes
SELECT u.id, t.hash, u.output_idx, s.utxo_id, u.credential_tag, u.staking_key
FROM "transaction" t
JOIN utxo u ON u.tx_id = t.id
LEFT JOIN utxo_spend s ON s.utxo_id = u.id
WHERE t.hash IN (decode($1, 'hex'), decode($2, 'hex'));

-- per batch of row IDs the lookup returned as live
INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
VALUES ($1, NULL, $2), ($3, NULL, $2);
```

### `GetRewardStakeInputsInPoolKeyHashRange`

Reads the stake inputs of one epoch (its `reward_stake_input` rows, or the spans
of a delta epoch, see `reward_stake_input_span`) whose `pool_key_hash` falls in an
inclusive `[lo, hi]` range, ordered `pool_key_hash ASC, credential_tag ASC,
staking_key ASC` -- the same ordering `GetRewardStakeInputs` returns for the
whole epoch. The chunked reward precompute calls it once per pool batch, with
`lo`/`hi` drawn from that batch's first and last `reward_pool_input` row (both
already fetched, both real pool-key-hash values, so the range never needs an
unbounded low or high sentinel), rather than reading every stake input for the
epoch to process one batch of pools. Portable across sqlite, PostgreSQL, and
MySQL as a plain two-sided comparison on the indexed `(pool_key_hash, ...)`
column, unlike an `IN (...)` list of arbitrary size, which the dialect-rewriting
query layer (`newDialectQueryer`) does not translate. For a delta epoch the read
also names the `last_epoch` values a covering span can hold, at most 64 bound
placeholders counting the open sentinel, so
`idx_reward_stake_input_span_last_pool_first` seeks the pool range under each
value instead of walking every span current at the epoch. Without a caller
transaction the read opens a read transaction, so the list and the span read
share one snapshot: a capture committing between them would close an open span
at an epoch the list does not name.

### `AddAccountRewardsByCredential`

Applies a batch of `models.AccountRewardCredit` values with exactly the effect
of one `AddAccountRewardByCredential` call per credit, in order: a credit whose
`(withdrawal = FALSE, tx_hash, credential_tag, staking_key, added_slot)` journal
row exists is skipped, a repeated credit in the batch counts once, every other
credit is journaled and added to its account's `reward`, and each credited
credential's `reward_live_stake` row is refreshed. Credits run in batches of
200: one `tx_hash IN (...)` lookup of existing journal rows, one
`staking_key IN (...)` lookup per credential tag of the active accounts, one
multi-row journal insert, then one account update, one read of the stored
live-stake rows per credential tag and one multi-row upsert of the refreshed
rows, with the `pool_live_stake` and `drep_voting_power` differences of all
the batches written once per call. A missing or inactive account fails the batch with
`models.ErrAccountNotFound` before anything is written. The epoch-boundary
reward round credits through it when it writes account rows, and a withdrawal
folds a credited round's credits through it.

### `RewardCreditsAlreadyApplied`

Reports, per credit, whether its journal row exists, with the same
`tx_hash IN (...)` lookup.

### `GetRewardAccountOutputsForCredential`, `GetRewardAccountOutputsInPoolKeyHashRange`, `FoldRewardAccountOutputs`

Read one credential's unfolded credits (`spendable = TRUE`, `guarded = FALSE`,
`folded = FALSE`) in a set of snapshot epochs (on the
`(credential_tag, staking_key, ...)` index), mark them folded, and read one
epoch's rows whose `pool_key_hash` is in an inclusive `[lo, hi]` range, in pool
order.

### `GetStakeCredentialsWithRegistrationEvents`

Returns the distinct credentials with a row in any registration or
deregistration certificate table (`stake_registration`,
`stake_registration_delegation`, `stake_vote_registration_delegation`,
`vote_registration_delegation`, `registration`, `stake_deregistration`,
`deregistration`) whose `added_slot` is in an inclusive slot range, as one
`UNION` over their `added_slot` indexes. The ledger reads the set's
registration history instead, which keeps one event for each of those
certificates.

### `SaveRewardStakeInputs`

Writes multi-row upserts of up to `ParameterLimit / 9` rows, keyed on
`(epoch, pool_key_hash, credential_tag, staking_key)` with the last row for a
key winning, then resolves every input's ID by its natural key. An epoch held
as a delta set is first materialized into full rows, so the full-row write
leaves no epoch with both forms. Derived-table
lookups like this one cast their key parameters: `BYTEA`/`BIGINT` on
PostgreSQL, where an untyped parameter resolves to text, and `BINARY` on MySQL,
where an uncast parameter takes the connection character set and loses hash
bytes above `0x7f`.

### `SaveRewardAccountOutputs` ID resolution

Resolving the generated IDs after a multi-row upsert into
`reward_account_output` (multi-row upserts do not expose all generated IDs
portably) pushes the lookup rows into a `UNION ALL`-of-literal-selects
derived table and inner-joins it against `reward_account_output`, rather
than an OR-chain of five-way `(epoch = ? AND credential_tag = ? AND
staking_key = ? AND pool_key_hash = ? AND reward_type = ?)` predicates:
`idx_reward_account_output_epoch_pool_cred_type` exists on exactly these
five columns, but SQLite's query planner cannot reliably compile a long
OR-chain over it into per-term index seeks, and this runs on every epoch
boundary for every account earning a reward. The derived-table join, by
contrast, is planned as an indexed seek per row via that index by SQLite,
PostgreSQL, and MySQL alike. On PostgreSQL the derived-table row selects
cast `epoch`/`credential_tag` to `BIGINT` and `staking_key`/`pool_key_hash`
to `BYTEA`, since Postgres resolves an otherwise-untyped select-list
parameter to `text` rather than inferring it from the joined column's real
type, which fails the join with `operator does not exist: bytea = text`;
`reward_type` (`VARCHAR`) needs no cast, since Postgres's untyped-parameter
default of `text` already matches it. SQLite and MySQL infer the bound
value's type from the join context instead and need no casts at all.

### `GetTransactionsByAddress` and `CountTransactionsByAddress`

Recent transactions for an address key pair:

```sql
-- Postgres
SELECT t.slot, t.block_index, encode(t.hash, 'hex') AS tx_hash
FROM address_transaction atx
JOIN "transaction" t ON t.id = atx.transaction_id
WHERE atx.payment_key = decode($1, 'hex')
  AND atx.credential_tag = $2
  AND atx.staking_key = decode($3, 'hex')
ORDER BY t.slot DESC, t.block_index DESC, t.id DESC
LIMIT 50;
```

Count the same address index:

```sql
SELECT COUNT(DISTINCT atx.transaction_id) AS tx_count
FROM address_transaction atx
WHERE atx.payment_key = decode($1, 'hex')
  AND atx.credential_tag = $2
  AND atx.staking_key = decode($3, 'hex');
```

The optional inclusive range (`from`/`to` as `(slot, tx_index)`) filters
`address_transaction` rows before selecting distinct transaction IDs. This
prunes the exact-address candidate scan before counting or paging.

Payment-only Byron-style or enterprise-style lookups use the same condition
Dingo uses:

```sql
WHERE atx.payment_key = decode($1, 'hex')
  AND (atx.staking_key IS NULL OR length(atx.staking_key) = 0)
```

### `CountTransactionsByExactAddress`

The key pair does not identify an address: an enterprise address and its
pointer siblings share one, and a key pair's candidates include every
transaction of each. `Database.CountTransactionsByAddress`, which the
Blockfrost address transactions and `/total` routes call, counts the
candidates that touch the exact address. In API storage mode, once the UTxO
address backfill has set `dingo:utxo-addresses:backfilled`, it calls
`CountTransactionsByExactAddress`, which reads only metadata. A candidate
counts when it is applied and produces, spends, returns as collateral or
consumes as collateral an output whose `utxo_address` row holds the rendered
address (`Address.String()`). Those are the `utxo.tx_id`,
`utxo_spend.spender_tx_id`, `utxo.collateral_return_for_tx_id` and
`utxo_collateral_edge` links, the same sets a loaded transaction's outputs,
collateral return, inputs and collateral come from. The producers are read
from `utxo_address.tx_id`, the copy of `utxo.tx_id` every writer stores with
the row, so `idx_utxo_address_order` supplies them without a `utxo` row read
per output, and a collateral return needs no branch of its own: its
`collateral_return_for_tx_id` equals its `tx_id`. A transaction that only
references the address's output (`utxo_reference_edge`) is not in its
history, as db-sync's address history is a transaction's inputs and outputs.
The address's outputs are found through
`idx_utxo_address_order` and the candidates through the key pair's
`address_transaction` index, so the count reads no output CBOR.

```sql
SELECT COUNT(DISTINCT transaction_id) FROM address_transaction
WHERE <key pair condition> [AND (slot, tx_index) range]
  AND EXISTS (SELECT 1 FROM applied_transaction a
              WHERE a.tx_id = address_transaction.transaction_id)
  AND transaction_id IN (
    SELECT ua.tx_id FROM utxo_address ua
    WHERE ua.address = $address AND ua.tx_id IS NOT NULL
    UNION SELECT s.spender_tx_id ...            -- spends
    UNION SELECT e.tx_id FROM utxo_address ua
          JOIN utxo_collateral_edge e ON e.utxo_id = ua.utxo_id
          WHERE ua.address = $address);
```

`GetTransactionsByExactAddress` pages the same set, under the same
precondition, for `Database.GetTransactionsByAddressWithOrder` and
`HasTransactionsByAddress`. It cuts the page from the distinct ordered
`(slot, tx_index, transaction_id)` of those candidates before joining
`transaction`, so only the page's transactions are hydrated. A deep page starts
from the address's own transactions in `utxo_address`, probes the credential's
`address_transaction` rows by transaction id, sorts only those candidates and
cuts the page; it neither walks the credential's whole history nor loads every
earlier transaction:

```sql
SELECT <transaction columns> FROM (
  SELECT DISTINCT slot, tx_index, transaction_id
  FROM address_transaction WHERE <candidate condition above>
  ORDER BY slot DESC, tx_index DESC, transaction_id DESC
  LIMIT $limit OFFSET $offset) p
JOIN "transaction" t ON t.id = p.transaction_id
JOIN applied_transaction a ON a.tx_id = t.id
ORDER BY p.slot DESC, p.tx_index DESC, p.transaction_id DESC;
```

The page still walks every candidate before its offset, so the Blockfrost
adapter reads a page nearer the far end of the history as the page counted
from that end in the opposite order, reversed; the history's order is strict,
so the rows are the same. On a Preprod IndexerDB, for a script address with
99,997 transactions, the count takes about 0.14 s (0.21-0.29 s reading each
producer from `utxo`) and the deepest page about 0.06 s (0.24 s walking from
the near end); matching decoded outputs instead hydrated 128 candidates per
0.4 s, about five minutes of SQL alone.

In core mode, or before the backfill finishes, `utxo_address` may be missing
rows, so the count and the page instead load each candidate and decode its
outputs and inputs to find the exact address bytes. The count reads the CBOR of
the key pair's whole history; the page stops once it has its offset plus its
limit. That scan checks the caller's
context between candidates, since blob reads take none.

The `address-transaction-reference-only` migration removes the
`address_transaction` rows earlier indexers wrote for an address a
transaction touched only through a reference input. Its backfill walks the
transactions with `utxo_reference_edge` rows in batches of 1000 (cursor: last
`tx_id`) and deletes a row of a valid transaction whose credentials match a
referenced output and no output, collateral return, spent input
(`utxo_spend.spender_tx_id`) or collateral input of that transaction. Rows of
a phase-2 invalid transaction are kept: it spends none of its regular inputs,
so no stored row tells their addresses apart. On a Preview IndexerDB (2.86M
transactions with reference inputs, 28.3M `address_transaction` rows) the
reads take about 2.6 s per 20,000 transactions, about six minutes in all, and
remove roughly 1.3 rows per examined transaction.

### `CountTransactionsByPaymentCred`

Counts transactions for a payment credential across every address carrying
it, regardless of staking part. Used by the Blockfrost payment-credential
(`addr_vkh`/`script`) address lookups:

```sql
SELECT COUNT(DISTINCT atx.transaction_id) AS tx_count
FROM address_transaction atx
WHERE atx.payment_key = decode($1, 'hex')
  AND atx.payment_script = $2;
```

The query is restricted to the requested credential kind with
`payment_script = $2`. This matters because key and script hashes share one byte
namespace. Invalid transactions also contribute their regular inputs to
address history even though they do not spend those outputs, so the count uses
the typed address index directly rather than inferring credential kind from
spend relationships.

### `CountTransactionsByPaymentKey` and `GetTransactionsByPaymentKey`

Count and page the transactions of a bare payment credential for the
Blockfrost `/addresses/{addr_vkh|script}/transactions` and `/txs` routes,
optionally within an inclusive `(slot, tx_index)` range. Unlike
`CountTransactionsByPaymentCred` they do not bind `payment_script`: Blockfrost
lists the same transactions for a hash whichever prefix names it. The count
reads only `idx_addr_tx_payment_position`. The page reads that index for the
distinct positions in index order, stops at its offset plus limit, and only
then joins `transaction` and `applied_transaction` for those rows; a
transaction with several rows (one per address form or input) has one
position, so it is listed once:

```sql
SELECT <transaction columns>
FROM (
    SELECT DISTINCT slot, tx_index, transaction_id
    FROM address_transaction
    WHERE payment_key = $1 [AND (slot, tx_index) range]
    ORDER BY slot, tx_index, transaction_id  -- or all DESC
    LIMIT $2 OFFSET $3
) AS p
JOIN "transaction" t ON t.id = p.transaction_id
JOIN applied_transaction a ON a.tx_id = t.id
ORDER BY p.slot, p.tx_index, p.transaction_id;

SELECT COUNT(DISTINCT transaction_id) FROM address_transaction
WHERE payment_key = $1 [AND (slot, tx_index) range];
```

The count needs no `applied_transaction` check: rows are written with a
transaction's application and removed with it, by slot on rollback and by
transaction id on replay.

### `GetAddressesByCredential`

Lists the payment credentials paired with a stake credential (Blockfrost
`/accounts/{stake_address}/addresses`) in the order db-sync's query lists
them: by the first output paying each, that is slot, transaction position in
the block, then output index. An address enters `address_transaction` through
an output before an input can spend it, so its earliest row is that output's
transaction. One statement orders and pages in SQL:

```sql
SELECT q.id, q.payment_key, q.transaction_id, q.slot, q.tx_index,
       CASE WHEN q.payment_script THEN 1 ELSE 0 END
FROM (
  SELECT p.*,
         (SELECT MIN(u.output_idx) FROM utxo u
          WHERE u.tx_id = p.transaction_id AND u.credential_tag = $1
            AND u.staking_key = $2 AND u.payment_key = p.payment_key
            AND u.payment_script = p.payment_script
         ) AS first_output
  FROM (
    SELECT f.payment_key, f.payment_script, f.slot, f.tx_index,
           MIN(a.id) AS id, MIN(a.transaction_id) AS transaction_id
    FROM (
      SELECT g.payment_key, g.payment_script, g.slot,
             MIN(b.tx_index) AS tx_index
      FROM (
        SELECT payment_key, payment_script, MIN(slot) AS slot
        FROM address_transaction
        WHERE credential_tag = $1 AND staking_key = $2
          AND length(payment_key) > 0
        GROUP BY payment_key, payment_script
      ) g
      JOIN address_transaction b
        ON b.credential_tag = $1 AND b.staking_key = $2
       AND b.slot = g.slot AND b.payment_key = g.payment_key
       AND b.payment_script = g.payment_script
      GROUP BY g.payment_key, g.payment_script, g.slot
    ) f
    JOIN address_transaction a
      ON a.credential_tag = $1 AND a.staking_key = $2
     AND a.slot = f.slot AND a.tx_index = f.tx_index
     AND a.payment_key = f.payment_key
     AND a.payment_script = f.payment_script
    GROUP BY f.payment_key, f.payment_script, f.slot, f.tx_index
  ) p
) q
ORDER BY q.slot, q.tx_index, COALESCE(q.first_output, 0), q.payment_key,
         q.payment_script
LIMIT 100;
```

A payment credential is a hash and its kind, as in Blockfrost's
`DISTINCT ON (payment_cred, address_has_script)`: a hash paid both as a key
and as a script under one stake credential is listed as two addresses, and
`CountAddressesByCredential` counts distinct `(payment_key, payment_script)`
pairs. The innermost grouping finds each credential's first slot, the next
keeps the lowest `tx_index` there, and the outer grouping its first row in
that transaction. Each credential then probes its first transaction's outputs
through the `(tx_id, output_idx)` index for the lowest output index of its
kind, which orders credentials first paid by one transaction. The returned
`payment_script` lets the adapter render a script payment credential as a
script address. `desc` reverses every ordering column.

### `GetAccountAssetBalances` and `GetAccountAddressTotals`

Read the live asset balances and the lifetime received and sent totals of a
stake credential (Blockfrost `/accounts/{stake_address}/addresses/assets` and
`/accounts/{stake_address}/addresses/total`). Both take
`models.AccountAggregateLimits` and return
`models.ErrAccountAggregateLimit` once a bound is passed; a zero field leaves
that dimension unbounded.

- `MaxUtxos` adds a `LIMIT` of one row past the bound to each lovelace sum.
  The transaction count counts distinct `address_transaction` transaction ids
  under a `LIMIT` of twice that bound plus one.
- `MaxAssetRows` caps the asset holdings read with a `LIMIT` of one row past
  the bound.
- `MaxAssets` fails the read at the first distinct asset past the bound.

The holdings are read unordered with each output's position (`created_slot`,
`created_block_index`, `output_idx`) and folded per asset in Go.
`GetAccountAssetBalances` lists the live balances as db-sync's Blockfrost query
does: ascending by the earliest live output holding each asset, descending by
the latest, with ties in `(policy id, name)` order either way.

The Blockfrost adapter passes no bounds by default (its `addressSummaryLimits`
field is zero), so these queries read the whole credential; a caller that sets
them sees the sentinel as `ErrAddressSummaryTooLarge`.

### `GetUtxoBalanceByAddress`

Reads live-UTxO balances for an address (used by the Blockfrost
`/addresses/{address}` summary for a bare payment credential). A full address
summary reads live outputs in keyset pages from the rendered-address index
once its backfill is complete. While the index is incomplete, the summary
reads coarse credential candidates and compares decoded addresses. Both paths
fold the matched outputs into big-integer sums and count the rows they read
against the configured budget. The bare-credential aggregate sums text amounts
in Go with `uint64` overflow checks.

`models.AddressBalanceLimits` bounds the read: `MaxUtxos` adds a `LIMIT` of one
row past the limit to the lovelace scan, and `MaxAssets` stops the asset scan
at the first distinct asset past the limit, which the `(policy id, name)`
ordering makes the point the distinct count first exceeds it. Either returns
`models.ErrAddressBalanceLimit` before the rest of the set is read. A zero
field leaves that dimension unbounded. Both queries run under the read
transaction's context, so cancellation stops them. The summary passes no
bounds. Lovelace and count:

```sql
SELECT amount
FROM utxo
WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id)
  AND (utxo.payment_script = $1 AND utxo.payment_key = decode($2, 'hex'))
LIMIT $3;
```

Per-asset balances, merged by `(policy_id, name)` as they arrive:

```sql
SELECT i.policy_id, i.name, h.amount
FROM utxo
JOIN asset_holding h ON h.utxo_id = utxo.id
JOIN asset_identity i ON i.id = h.asset_id
WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id)
  AND (utxo.payment_script = $1 AND utxo.payment_key = decode($2, 'hex'))
ORDER BY i.policy_id, i.name;
```

The address condition follows the same payment/staking branch rules as the
UTxO listing queries, with an explicit match mode: exact matching adds
`AND (staking_key IS NULL OR LENGTH(staking_key) = 0)` for payment-only
(enterprise/pointer) addresses so base-address UTxOs sharing the payment
credential are excluded, while payment-credential mode (bare
`addr_vkh`/`script` lookups) keeps the payment-only predicate and
aggregates across address forms. Pointer addresses are further narrowed
by the API adapter, which compares each candidate output's decoded
address bytes, because the pointer payload is not represented in the
`utxo` table.

Historical Mesh balance uses the exact rendered address stored in
`utxo_address` with the creation and spend slot bounds, and aggregates ADA and
assets in metadata storage. This avoids materializing a potentially large
historical UTxO set in the API process.

### `GetUtxosByAddress`, `GetUtxosByAddressAsOf`, and `GetControlledAmountByCredential`

`GetControlledAmountByCredential` sums live `utxo.amount` for the credential
with the same overflow-free engine-side aggregate as
`GetAccountSumsByCredential` (NUMERIC, DECIMAL(65, 0), or `dingo_bigint_sum`),
so no UTxO row is streamed to the caller. It runs on the caller's transaction
context.

`HasUtxoByCredential` reports whether any retained `utxo` row, live or spent,
has the given `(credential_tag, staking_key)`. It reads one row through the
leading columns of `idx_utxo_staking_amount` and resolves no output CBOR. The
Blockfrost account endpoints use it to recognize a stake address that appears
in an output but was never registered; matching the tag keeps a key credential
apart from a script credential with the same hash.

The SQLite aggregate reuses a private scratch integer for each group and uses
64-bit parsing when a value fits; wider decimal values still use exact
arbitrary-precision parsing. Step and inverse operations share those rules.

`GetUtxosByAddress` accepts multiple address patterns and OR-joins their coarse
SQL branches into a single query, mirroring `GetUtxosByAddressWithOrdering`. The
coordinated `Database.UtxosByAddress` builds one exact-address pattern per input
address and applies the same exact-address CBOR filtering as the single-address
case. Mesh's current-tip `/account/balance` reads it from the IndexerDB
through `MeshDatabase.UtxosByAddress`.

`GetUtxosByAddress` (and `Database.UtxosByAddress`) take an optional
`maxResults` bound for a caller that cannot afford an unbounded result: a
broad pattern set, or a single address with an unusually large UTxO set,
would otherwise force the database layer to materialize all of it. Every SQL chunk is queried with the same
fixed `LIMIT maxResults+1`, deliberately not shrunk by the deduplicated
count already collected: a physical UTxO can be matched by more than one
chunk's OR-expression, so a shrinking limit could let a chunk full of
already-seen duplicates crowd out that same chunk's own still-unseen
matches, silently returning an incomplete answer instead of detecting the
overflow. A fixed `maxResults+1` per chunk guarantees the opposite: at
most `maxResults` of a chunk's returned rows can already be seen, so
whenever a chunk's true match count exceeds `maxResults+1`, at least one
returned row is guaranteed new, which is what actually proves the
overflow -- detected rather than silently truncated into a partial (and
therefore wrong) answer; exceeding a positive bound returns
`models.ErrTooManyUtxoResults`. A zero or negative `maxResults` leaves the
query unbounded, and the shipped API servers pass none. This is unrelated to
`GetUtxosByAddressWithOrdering`'s own `Limit`/`Offset` pagination, which
remains the mechanism for a caller that wants a bounded page rather than an
error on overflow.

The `LIMIT` clause's own bind parameter is reserved when `GetUtxosByAddress`
decides whether a chunk's accumulated WHERE-clause arguments have reached
the dialect's parameter limit, not just counted against it afterward: a
chunk that filled to exactly that limit on WHERE-clause args alone would
otherwise produce a statement with one more bound parameter than the
dialect allows once the `LIMIT ?` placeholder is appended.

`GetUtxosByAddressAsOf` is the point-pinned form. It shares
`GetUtxosByAddress`'s chunking and `maxResults` bound but replaces
the live test with as-of bounds. It keeps rows created by that slot if they
have no spend row or have a recorded spend after the slot. Its two slot
parameters are reserved in every chunk's parameter budget alongside the
`LIMIT` placeholder. The existing `payment_key` and `staking_key` indexes serve
it; no index is added.

Live UTxOs for a payment key with assets:

```sql
-- Postgres
SELECT
  encode(u.tx_id, 'hex') AS tx_id,
  u.output_idx,
  u.amount,
  encode(i.policy_id, 'hex') AS policy_id,
  encode(i.name, 'hex') AS asset_name,
  h.amount AS asset_amount
FROM utxo u
LEFT JOIN asset_holding h ON h.utxo_id = u.id
LEFT JOIN asset_identity i ON i.id = h.asset_id
WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = u.id)
  AND u.payment_key = decode($1, 'hex')
  AND u.payment_script = $2
ORDER BY u.added_slot DESC, u.output_idx DESC;
```

Historical UTxOs at a slot:

```sql
SELECT u.*
FROM utxo u
WHERE u.added_slot <= $3
  AND NOT EXISTS (SELECT 1 FROM utxo_spend s
                  WHERE s.utxo_id = u.id AND s.slot <= $3)
  AND u.payment_key = decode($1, 'hex')
  AND u.payment_script = $2;
```

Controlled amount by stake credential:

```sql
SELECT COALESCE(SUM(amount), 0) AS controlled_amount
FROM utxo
WHERE credential_tag = $1
  AND staking_key = decode($2, 'hex')
  AND NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id);
```

### `GetScriptLockedSupply`

Network script-locked supply (sum of lovelace in live UTxOs whose payment
credential is a script), backing blockfrost `/network` `supply.locked`:

```sql
SELECT COALESCE(SUM(amount), 0) AS locked_supply
FROM utxo
WHERE payment_script = true
  AND NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id);
```

The sum reads every script-addressed output ever created to find the live
ones (about 12M rows for 0.56M live on Preview, 8-17 s). `/network` keeps the
supply as of a settled slot, the ledger's immutable point (k blocks behind its
tip) or the IndexerDB tip of the request's snapshot when that is older, which
no rollback reaches, and adds the change since it from
`GetScriptLockedSupplyChange`:

```sql
SELECT amount FROM utxo
WHERE payment_script = TRUE AND added_slot > $1 AND added_slot <= $2
  AND NOT EXISTS (
    SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id AND s.slot IS NULL
  );

SELECT u.amount FROM utxo_spend s
JOIN utxo u ON u.id = s.utxo_id
WHERE s.slot > $1 AND s.slot <= $2 AND u.payment_script = TRUE;
```

The first reads `idx_utxo_added_slot` and the second `idx_utxo_spend_slot`, so
both cost the outputs and spends of the range. A spend with no recorded slot
falls in no range, and the full sum counts it as spent, so the first leaves
its output out. A rollback deletes the rows of the slots it undoes, so the
change read after one is that of the chain the snapshot holds. The base
follows the settled slot forward by the change between the two. The full sum
runs only to build a base: on the first request, when the settled slot moves
behind the base, and on every request while there is no immutable point.

### `GetActiveAccountDepositTotal`

Deposits the registered stake accounts hold, for blockfrost `/network`
`supply.circulating`: for each active account, the deposit of its most recent
registration, a certificate in one of the five registering tables or its
active `account_import_baseline` row (a genesis or snapshot-import
registration at its `added_slot`; a certificate in the same slot wins). Only
the active accounts' rows are ranked, so the cost follows the live accounts
rather than the registration history. An account whose held deposit is not
recorded, with no registration or a NULL deposit, is counted in `unknown`
and left out of the total rather than counted as zero.

```sql
WITH active AS (
    SELECT credential_tag, staking_key FROM account WHERE active = TRUE
),
registrations AS (
    SELECT r.credential_tag, r.staking_key, r.added_slot, 1 AS kind, r.id,
           r.deposit_amount
    FROM stake_registration r
    JOIN active a
      ON a.credential_tag = r.credential_tag AND a.staking_key = r.staking_key
    UNION ALL
    SELECT r.credential_tag, r.staking_key, r.added_slot, 1 AS kind, r.id,
           r.deposit_amount
    FROM registration r
    JOIN active a
      ON a.credential_tag = r.credential_tag AND a.staking_key = r.staking_key
    UNION ALL
    SELECT r.credential_tag, r.staking_key, r.added_slot, 1 AS kind, r.id,
           r.deposit_amount
    FROM stake_registration_delegation r
    JOIN active a
      ON a.credential_tag = r.credential_tag AND a.staking_key = r.staking_key
    UNION ALL
    SELECT r.credential_tag, r.staking_key, r.added_slot, 1 AS kind, r.id,
           r.deposit_amount
    FROM vote_registration_delegation r
    JOIN active a
      ON a.credential_tag = r.credential_tag AND a.staking_key = r.staking_key
    UNION ALL
    SELECT r.credential_tag, r.staking_key, r.added_slot, 1 AS kind, r.id,
           r.deposit_amount
    FROM stake_vote_registration_delegation r
    JOIN active a
      ON a.credential_tag = r.credential_tag AND a.staking_key = r.staking_key
    UNION ALL
    SELECT b.credential_tag, b.staking_key, b.added_slot, 0, 0,
           b.deposit_amount
    FROM account_import_baseline b
    JOIN active a
      ON a.credential_tag = b.credential_tag AND a.staking_key = b.staking_key
    WHERE b.active = TRUE
),
latest AS (
    SELECT credential_tag, staking_key, deposit_amount,
           ROW_NUMBER() OVER (
               PARTITION BY credential_tag, staking_key
               ORDER BY added_slot DESC, kind DESC, id DESC
           ) AS rn
    FROM registrations
)
SELECT latest.deposit_amount
FROM active
LEFT JOIN latest
  ON latest.credential_tag = active.credential_tag
 AND latest.staking_key = active.staking_key
 AND latest.rn = 1;
```

Blockfrost defines `circulating` as the live UTxOs plus the unwithdrawn
rewards, script-locked outputs included. Summing the UTxO set per request
would scan all of it, so the adapter takes the rest of total: total less the
treasury, this account total, `GetPoolDepositsHeld` over the active pools,
`GetDrepLastRegistrationDeposits`, the deposits of `GetGovernanceProposalSet`,
the fee pots and `SumNetworkDonationsForEpoch` of the current epoch. The fee
pots are the pot the boundary into the current epoch retained for its reward
round, the current epoch's `reward_ada_pots.fees` (which includes fees carried
through a replayed round), plus the fees the current epoch has collected so far
(`RewardEpochFees`). Without a pots row, the previous epoch's collected fees
stand in for the retained pot.

### `GetLiveUtxoLovelace`

Total lovelace of every live UTxO, with the same engine-side aggregate as
`GetControlledAmountByCredential` (NUMERIC, DECIMAL(65, 0), or
`dingo_bigint_sum`), so no row is streamed to the caller. The ledger reads it
once, at the Byron-to-Shelley boundary, to set the Shelley reserves to the
maximum lovelace supply minus the translated UTxO. It is a pass over `utxo`
that tests each output against the spend table's primary key:

```sql
-- SQLite
SELECT dingo_bigint_sum(amount) FROM utxo WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id);
-- PostgreSQL
SELECT SUM(CAST(amount AS NUMERIC)) FROM utxo WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id);
-- MySQL
SELECT SUM(CAST(amount AS DECIMAL(65, 0))) FROM utxo WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id);
```

### `GetUtxosByAssets`, Asset Quantity, and Asset Holders

```sql
-- Live UTxOs containing a policy/name pair
SELECT u.*
FROM utxo u
WHERE u.id IN (
    SELECT h.utxo_id
    FROM asset_identity i
    JOIN asset_holding h ON h.asset_id = i.id
    WHERE i.policy_id = decode($1, 'hex')
      AND i.name = decode($2, 'hex')
      AND NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = h.utxo_id)
  );
```

```sql
-- Total live quantity for a policy/name pair
SELECT SUM(CAST(h.amount AS NUMERIC)) AS quantity
FROM asset_identity i
JOIN asset_holding h ON h.asset_id = i.id
WHERE i.policy_id = decode($1, 'hex')
  AND i.name = decode($2, 'hex')
  AND NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = h.utxo_id)
  AND h.amount IS NOT NULL;
```

`GetAssetQuantityByPolicyAndName` runs this as one aggregate row, so the sum
is computed by the database and no row per holding crosses the driver. The
aggregate is the same arbitrary-precision one as
`GetControlledAmountByCredential`: `NUMERIC` on PostgreSQL,
`DECIMAL(65, 0)` on MySQL, and `dingo_bigint_sum` on SQLite. Each holding fits
in 64 bits, but a total need not: an asset minted repeatedly at the int64 mint
bound is held past 2^64 (Preview has such assets). The store returns the exact
total as a `*big.Int`, never nil, a NULL sum (no live holding) reading as zero,
and Blockfrost serves it as its decimal string. The holdings are all read, with
no holding cap. The scan runs under the caller's
transaction context and stops when that context ends.

These reads, and the `GetAssetHolders` statements, test liveness against the
spend table by the holding's own `utxo_id` (see [Spend rows](#spend-rows)): the
asset's holdings are the range `(asset_id)` of `idx_asset_holding_asset_id`, and
each costs one probe of the primary key of `utxo_spend`, so an asset that moves
often costs one probe for every output that ever held it, not a read of its
`utxo` row. The quantity and holder statements read no `utxo` row; the holder
statements join `utxo_address` by the holding's `utxo_id`. With no `utxo`
predicate in them, no `utxo` index can drive them.
`TestLiveAssetReadsSeekLiveHoldings` pins these plans with and without planner
statistics, and `TestLiveAssetReadsAnswerLiveHolders` their results.

`GetAssetQuantitiesByPolicyAndName` (the Blockfrost `/assets` and
`/assets/policy/{policy_id}` page quantities) totals a whole page of assets
with the same join, filtered by an `OR` of `(i.policy_id = ? AND i.name = ?)`
pairs, with the same liveness predicate, and grouped by
`h.asset_id, i.policy_id, i.name`; leading with the holding's `asset_id`
keeps SQLite searching `asset_identity` once per pair rather than scanning
its unique index for the grouping order. Each pair binds two parameters, so a
page wider than half the dialect's parameter limit is split into chunks. The
result is aligned with the requested assets; an asset with no live holding
totals zero, and each total is exact as above.

Summing a page's live holdings reads every holding of each asset ever written
(1.2M holding rows for the first page on Preview), and `CountMintedAssets`
counts every asset. The adapter keeps the unfiltered count and the
quantities of the assets it has listed, up to 100,000 of them, as of a
settled slot: the ledger's immutable point (k blocks behind its tip), or the
IndexerDB tip of the request's snapshot when that is older, which no rollback
reaches. It adds the change since it: `CountMintedAssetsFirstIn` counts the
assets whose first event lies in a slot range through
`idx_minted_asset_first`, and `GetAssetHoldingChange` totals, per asset, the
holdings of the outputs a range added (`idx_utxo_added_slot`) less those of
the outputs it spent (`idx_utxo_spend_slot`), each output's holdings read by
the `asset_holding` primary key. A spend with no recorded slot falls in no
range, and the full sum counts it as spent, so the added side leaves its
output out. A rollback deletes the rows of the slots it undoes, so the change
read after one is that of the chain the snapshot holds. The base follows the
settled slot forward by the change between the two. The full count runs only
to build a base (the first request, a settled slot behind the base, or no
immutable point), and an asset's full sum when it is first listed or was
dropped when the quantity cache filled.

`GetAssetMintBurnInfo` (Blockfrost `/assets/{asset}` `initial_mint_tx_hash` and
`mint_or_burn_count`) reads the mint/burn history rather than live holdings:

```sql
-- mint_or_burn_count: number of mint/burn events for the asset
SELECT COUNT(*)
FROM asset_mint_burn
WHERE policy_id = decode($1, 'hex')
  AND name = decode($2, 'hex');

-- initial_mint_tx_hash: earliest recorded event
SELECT tx_hash
FROM asset_mint_burn
WHERE policy_id = decode($1, 'hex')
  AND name = decode($2, 'hex')
ORDER BY slot ASC, tx_index ASC, id ASC
LIMIT 1;
```

On-chain metadata (`onchain_metadata`, `onchain_metadata_standard`) is not
stored in a dedicated table: the adapter loads only the initial mint
transaction's `applied_transaction.metadata` column (via
`GetTransactionMetadataByHash`, which resolves that column's offset without preloading
inputs/outputs/witnesses), extracts CIP-25 metadata label `721`, and matches
the policy/asset entry. The asset-name key format is chosen from the detected
standard — UTF-8 for v1, hex for v2 — rather than trying both, so an asset
whose UTF-8 name collides with another asset's hex name is not mismatched.
Off-chain `metadata` comes from the CIP-26 registry cache
(`token_registry_entry`).

A CIP-68 user token (asset name label 222, 333 or 444) instead reports the
datum of its label 100 reference NFT, and then CIP-25 is not read. The adapter
finds the outputs holding the reference NFT with `GetUtxosByAssets` (above):
the reference name resolves through `asset_identity`'s unique key, its
holdings through `idx_asset_holding_asset_id`, and spent holdings are dropped
by the `utxo_spend` primary key, so the cost follows the handful of outputs
that ever held that one NFT, not the UTxO history. No index or table beyond
those exists for it. The newest live output with a datum supplies it: an
inline datum from the output CBOR, or a datum hash resolved through `datum`.
`GET /addresses/{address}/extended` runs the same lookup for every CIP-68
token the address holds, reading CIP-25 only for a token without valid CIP-68
metadata, and keeps those and its registry reads inside the one read
transaction it opens, so a large balance never asks the pool for
a second connection while it holds one.

The Blockfrost-compatible `GET /api/v0/assets/{asset}/addresses` endpoint
groups live asset quantities by canonical address in metadata storage. The
`utxo_address` index stores each UTxO's rendered address, including pointer
payloads and bootstrap identities that cannot be reconstructed from credential
columns alone. API-mode startup backfills missing address rows before exposing
the API; core-mode nodes do not maintain this API-only index. See the
historical Mesh balance notes above for its separate bounded row scan.
`GetAssetHolders` totals each address with the same arbitrary-precision
aggregate as the asset quantity and orders the page by that total, then by
address, in the requested direction. PostgreSQL and MySQL compare the numeric
sums; SQLite's `dingo_bigint_sum` yields unpadded decimal text, so the page
orders by `LENGTH(quantity)` and then `quantity`, which is numeric order for
non-negative totals of any width.

The asset listing endpoints read the mint/burn history rather than live
holdings, through the `minted_asset` summary: one row per distinct
`(policy_id, name)` holding the position of its first recorded event,
`first_slot` and `first_tx_index` (the smallest index among events in the
first slot). `ListMintedAssets` lists assets oldest first by that position,
then `policy_id`, `name`, which breaks the remaining ties (assets first minted
by one transaction). The pair is compared column by column and never folded
into one integer (`slot * 2^32 + tx_index`), which overflows `BIGINT` past
slot 2^31. `idx_minted_asset_first` (`first_slot`, `first_tx_index`,
`policy_id`, `name`) is that order and `idx_minted_asset_policy_first`
(`policy_id`, `first_slot`, `first_tx_index`, `name`) is the order within one
policy, so a page, ascending or descending, reads `offset + limit` entries of
one covering index with no grouping and no temporary sort. `CountMintedAssets`
is `COUNT(*)` over the summary (or one policy's index range): linear in the
distinct assets counted, over narrow index entries, and it never reads
`asset_mint_burn`.

The row writer maintains the summary where it writes `asset_mint_burn` rows:
each flushed statement is followed by an upsert that keeps the earlier of the
stored and incoming `(first_slot, first_tx_index)`, so replayed or
out-of-order events cannot move an asset later, and an empty asset name is
stored as an empty value rather than NULL, as it is in `asset_mint_burn`. The gap-block path writes no mint
rows and so no summary rows. A rollback deletes the summary rows with
`first_slot > rollback_slot`: an asset's first event is its earliest, so it
survives unless every event of the asset is after the slot. The
`minted-asset-summary` migration backfills the table from `asset_mint_burn` in
batches of 500 policies (cursor: last policy covered), skipping events with no
slot and counting a missing `tx_index` as 0. On MySQL the key columns are
`VARBINARY(255)` so the indexes cover the full ordering.
The quantity of each listed asset is its live holdings, as in
`/assets/{asset}`.
A policy filter that counts no minted asset falls back to `PolicyHeld`, an
`EXISTS` over `asset_identity` (its `(policy_id, name)` unique index) joined to
`asset_holding`: a policy with a retained holding but no mint history, as a
snapshot-restored database has, lists as an empty page, and only a policy with
neither is not found.
`GetAssetMintBurnHistory` orders one asset's rows by `(slot, tx_index, id)`; a
negative `quantity` is a burn. `GetAssetTransactions` lists the transactions
that mint or burn an asset (`asset_mint_burn.tx_hash`), produce an output
holding it (`utxo.tx_id`, a collateral return included, through
`asset_holding.utxo_id`), or spend one (`utxo_spend.spender_tx_id`). The branches are UNIONed
so each starts from an indexed asset or mint/burn lookup and a transaction
matching several appears once; the inclusive `from`/`to` range filters on the
transaction's `(slot, block_index)`. The `/assets/{asset}/utxos` listing reuses
`GetUtxosByAddressWithOrdering` with `MatchAllAddresses` and the asset filter,
cutting the page in SQL; a block range sets `CreatedFrom`/`CreatedTo`, so the
ranged count and page are cut in SQL as well. `/swaps/{asset}` serves the same
listing; with `order_by=price` it walks every matching UTxO through the same
query in keyset batches with `SkipAssets`, keeps the reference, position and
price of those whose inline datum is a constructor with a ninth field of
`Constr [Int numerator, Int denominator]` (nonzero denominator), and drops
each batch's output CBOR before reading the next. It sorts and pages those
entries in Go, since the price exists only in output CBOR, then reads the
page's rows with `GetUtxosByRefs` in the same read transaction.

The script endpoints read the API script indexes. `ListScriptHashes` lists
`script` by `id` and `CountScripts` counts its rows. `GetScriptRedeemers` reads
`redeemer_script` for one `script_hash` in `(slot, tx_index, tag, index)` order,
vote and propose redeemers included, though db-sync attributes no script to
them and Blockfrost leaves them out, and `CountScriptRedeemers` counts the same
rows; the adapter resolves each
reference through the transaction's stored redeemers for the execution units,
fee and datum hash. `GetScriptReferenceUtxos` selects live `utxo` rows whose
`id` is in `utxo_reference_script` for the hash, ordered by `utxo.id`, and
`CountScriptReferenceUtxos` counts them. Datum and script JSON/CBOR come from
the bytes `datum.raw_datum` and `script.content` name: a Plutus script's `cbor` is those
bytes and its `serialised_size` is their length, and a datum's JSON is the
detailed Plutus data schema of the datum bytes. A hash with no `datum` row
falls back to `GetRedeemerData`, which finds the hash in `redeemer_data` and
returns the data of the redeemer that row names, as db-sync answers a datum
hash from its own `redeemer_data` table: Plutus data a transaction passes only
as a redeemer argument is never a datum.

`GET /api/v0/addresses/{address}/total` sums every output ever paid to the
address, spent or not, as `received_sum`, and the spent ones as `sent_sum`,
keyset-paging `UtxosWithHistory` over the retained spent-output history; its
`tx_count` is the `address_transaction` count, restricted for a bare
credential to its key or script kind as `CountTransactionsByPaymentCred`
describes. API mode retains spent outputs,
so the totals are exact for what the database holds, and outputs imported from
a ledger-state snapshot count as received with no producing transaction.

`GetUtxosByAddressWithOrdering` includes live UTxOs imported from a ledger-state
snapshot even though those rows have no `transaction_id` or historical
`transaction` row. Its ordering join is therefore a left join. Transaction-
backed UTxOs use the producing transaction's `(slot, block_index, output_idx)`;
a collateral return joins through `collateral_return_for_tx_id` and takes the
position of the transaction it belongs to; snapshot-only UTxOs use
`(utxo.added_slot, 0, output_idx)`. `UtxoWithOrderingQuery.CreatedFrom` and
`.CreatedTo` bound that same position inclusively, and
`CountUtxosByAddressWithOrdering` applies them too, so a ranged listing counts
and pages in SQL. SQLite, MySQL, and
Postgres implement the same fallback. Keyset cursors and ordering use the
complete `(slot, block_index, output_idx, tx_id)` tuple; the transaction hash
is the final key that makes the cursor unique when snapshot fallback fields
collide.

UTxO address queries carry an explicit `UtxoAddressPattern`. A complete
`ExactAddress` is distinct from credential-scoped `PaymentPart` and
`DelegationPart` fields; fields in one pattern are ANDed and multiple patterns
are ORed. `PaymentScript`, when set with `PaymentPart`, also matches
`utxo.payment_script`, because key and script hashes share one namespace.
`DelegationTag`, when set with `DelegationPart`, likewise matches
`utxo.credential_tag` (0 key, 1 script stake credential); the Blockfrost
account UTxO reads set it, so a key account never counts or lists a script
account's outputs with the same hash. SQLite, MySQL, and Postgres use the stored credential columns only to narrow
candidates. The coordinated database layer resolves output CBOR and compares the
complete address bytes for exact patterns, which distinguishes enterprise
addresses, pointer payloads, network IDs, and other address forms that share
credentials. Ordered exact queries continue scanning coarse SQL pages until the
requested number of exact matches is collected, so limits and UTxO-RPC
continuation tokens do not skip matches hidden behind nonmatching credential
siblings.

The `address_transaction` table likewise remains a credential-based candidate
index. Full-address transaction reads resolve participating UTxO CBOR, compare
complete address bytes, and scan candidate pages before applying the requested
offset and limit.

`UtxoWithOrderingQuery.Offset` and `.Descending` give
`GetUtxosByAddressWithOrdering` page-number pagination (SQL `OFFSET` and a
reversed `ORDER BY`) as an alternative to keyset (`After`) pagination. `Offset`
is rejected whenever the address patterns require CBOR-based exact-address
filtering (`RequiresExactAddressFilter`): the coarse SQL predicate over-matches
address forms sharing a credential (pointer addresses), so `OFFSET` would skip a
different set of rows than skipping exact matches would. `Descending` and
`Offset` are each rejected combined with `After`: `Descending` because the
cursor's comparison operators assume ascending order, and `Offset` because
applying both would filter to rows after the cursor and then additionally skip
`Offset` rows within that filtered set, silently returning a page shifted by
both controls instead of the one either alone describes. `SkipAssets` omits a
row's native assets from the result, for a candidate scan whose rows are
discarded or only used to confirm a match and never returned to a caller reading
`Utxo.Assets`. `OutputFilter` is a Go predicate over the decoded output that SQL
cannot express: only the page scans (`Database.UtxosByAddressPage`,
`UtxosByAddressBoundedPage` and `ScanUtxosByAddress`, and the live set's
`LedgerState.UtxosByAddressBoundedPage`) apply it, and
`GetUtxosByAddressWithOrdering` and `CountUtxosByAddressWithOrdering` reject a
query that sets it with `ErrOutputFilterRequiresPage`.

`CountUtxosByAddressWithOrdering` returns a plain `COUNT(*)` over the coarse
predicate and is rejected for exact-address patterns, since the coarse
predicate over-counts them. Blockfrost's `AccountUTXOs` adapter
(`api/blockfrost/adapter_account_activity.go`) uses `Offset`, `Descending`,
and this count for a stake credential's UTxOs, since a credential-only
pattern never needs exact-address filtering.

`UtxoWithOrderingQuery.FilterByAsset` combined with `MatchAllAddresses` has no
address to narrow the live set, so both queries resolve the asset through
`asset_identity` (`(policy_id, name)` unique key), read its holdings through
`idx_asset_holding_asset_id`, keep those whose output has no `utxo_spend` row,
and look the UTxOs up by primary key, so the holdings drive. Probing the
holdings once per live UTxO instead costs the same however few UTxOs hold the
policy. Spent outputs keep their `utxo` and `asset_holding` rows (pruning does
not remove them), so testing liveness on `utxo` would read every output that
ever held the asset; the spend table's primary key keeps the cost at one probe
per holding. With an address filter the asset filter
remains a per-row `EXISTS` over the already narrowed set.
`UtxoWithOrderingQuery.AnyAsset` admits a UTxO holding any of several
`(optional policy, optional name)` patterns, ANDed with `FilterByAsset`, and
takes the same two forms with the identity conditions ORed. A name without a
policy resolves through `idx_asset_identity_name`. A pattern with neither
admits any native asset and drops the identity lookup: it is always a
per-row `EXISTS` on the holdings' primary key. With no address bound and no
selective asset filter (`FilterByAsset` unset, and an `AnyAsset` pattern with
neither field, or no `AnyAsset` at all) `GetUtxosByAddressWithOrdering` orders
by the stored creation position (`utxo.created_slot`,
`utxo.created_block_index`), which equals the producer's position it orders by
otherwise, and reads `idx_utxo_created_position` in order. A page then stops at
its limit, and a cursor seeks the index through a leading slot bound, instead
of reading every live holder or every live output and sorting them before the
first row; holders are a large share of the live set, so few probes fill a
page; a page with fewer matches than its limit still reads to the end of the
live set. With no address bound a selective filter keeps driving from its own
index and sorts, since
walking the creation order would visit every live output before a rare match.
UTxO RPC `SearchUtxos` sets `AnyAsset` for a lone asset pattern without a
policy id and for a composite predicate bounded by asset patterns (an `all_of`
child, or every matchable `any_of` branch). With no address bound a name or a
policy drives from the matching holdings instead of every live output; with an
address bound the asset patterns are a per-row `EXISTS` over that address's
outputs. The live UTxO set (`LedgerState.UtxosByAddressBoundedPage`) has no
asset index and checks it against each decoded output.

`AddressUTXOs` (exact address) pages through the API-mode `utxo_address`
index once its startup backfill has completed: `UtxoRefsByIndexedAddressPage`
applies the rendered-address predicate, ordering, `Offset`, and `Count` in SQL,
so deep and descending pages decode no CBOR. It reads one row past the page and
does not count the address: the total is exact only when that read shows the
page reaches the end of the address, and otherwise is reported as unknown, so
the route omits its `X-Pagination-*` headers on a page short of the end.
The page query drives from `utxo_address` and reads `idx_utxo_address_order`
in order (ascending or descending) while filtering to live outputs, so it stops
at the page bound instead of sorting the address's live set. It selects only
each output's producing transaction hash and output index
(`GetUtxoRefsByAddressWithOrdering`), so the page reads no value columns, and
the caller's later fetch by reference is the only read of the full rows.

`TestIndexedAddressPageOrder` pins the order, including keyset and offset
bounds. Spent outputs of the address stay in the index and are skipped, so a
page still reads them when they sort before the requested rows.
Without a completed index, or with an asset filter (the index carries no asset
predicate), `MatchingUtxoRefsByAddressWithOrderingBounded` scans coarse
candidates in the requested order in keyset batches with `SkipAssets` set,
CBOR-decodes each only to confirm the match, and returns bare
`(TxId, OutputIdx)` references. The scan has no candidate or CBOR-byte budget
unless the caller passes a positive candidate bound, which limits the number of
candidates examined and not the CBOR bytes read. A page that ends before the
scan is exhausted is served without a total. Full rows (with assets) are fetched for just the
page via `GetUtxosByRefs`.

Both `AccountUTXOs` and `AddressUTXOs` open one read `Txn`
(`Database.Transaction(ctx, false)`) and pass it to both their count/scan call
and their page-fetch call, rather than leaving each to open its own
(`Transaction`/`ReadTransaction` begin the underlying SQL transaction
eagerly, so the shared `Txn` fixes a single snapshot at that point). Two
separate implicit transactions would each see whatever was most recently
committed independently, so a write landing between them (a live node
adding or spending a UTxO for the same address mid-request) could make the
reported total and the returned page describe different UTxO sets.

### `GetTransactionsByMetadataLabel`

Transactions by metadata label:

```sql
-- Postgres
SELECT t.slot, t.block_index, encode(t.hash, 'hex') AS tx_hash, ml.json_value
FROM transaction_metadata_label ml
JOIN "transaction" t ON t.id = ml.transaction_id
WHERE ml.label = $1
ORDER BY ml.slot DESC, t.block_index DESC, t.id DESC
LIMIT 100;
```

### `ListMetadataLabelCounts`

Metadata labels in use, with their transaction counts:

```sql
-- Postgres
SELECT label, COUNT(*)
FROM transaction_metadata_label
GROUP BY label
ORDER BY LENGTH(label), label
LIMIT 100 OFFSET 0;
```

`label` is the decimal text of a `uint64` without leading zeros, so ordering by
length and then text is numeric order on every backend, including labels above
the signed 64-bit range that an integer cast would clamp. `CountMetadataLabels`
counts `DISTINCT label` for the pagination total.

### Transaction metadata JSON representation

API-mode ingestion stores each unique metadata label with its raw CBOR value.
If a ledger map uses a container-valued key, distinct ledger map keys cannot be
represented uniquely as JSON object keys, the JSON representation exceeds the
metadata JSON nesting bound, or JSON encoding fails,
the label remains indexed and `json_value` is NULL; this does not reject an
otherwise valid transaction.

The Blockfrost metadata endpoints do not read `json_value`. They render each
label from its CBOR in db-sync's no-schema form: byte strings and byte-string
keys as `0x` and their hex, integers as JSON numbers of any size, and a list
or map used as a key as its JSON text. A value they cannot render (keys that
collide once rendered, or a container nested past the bound) is served as
`json_metadata: null`. The CBOR endpoints serve each label as the
single-entry map from the label to its value, as db-sync stores it.

### `GetAccount`

Latest delegation state for an account:

```sql
-- Postgres
SELECT
  a.credential_tag,
  encode(a.staking_key, 'hex') AS staking_key,
  encode(a.pool, 'hex') AS pool_key_hash,
  encode(a.drep, 'hex') AS drep,
  a.drep_type,
  a.reward,
  a.active
FROM account a
WHERE a.credential_tag = $1
  AND a.staking_key = decode($2, 'hex');
```

To match `includeInactive = false`, add:

```sql
AND a.active = true
```

### `GetStakeByPools`

Current live stake by pool is one `GROUP BY account.pool` aggregate over
`account LEFT JOIN reward_live_stake`, returning one row per requested pool:
the delegator count, the count of credentials with a non-empty
`utxo_stake`, and the exact stake sum. The sum uses the engine-side wide
aggregate described under the account totals (`NUMERIC`, `DECIMAL(65, 0)`, or
`dingo_bigint_sum`), so the work in Go follows the requested pools rather than
their delegators, and a total outside `uint64` is an error rather than a
wrapped value. If any requested active credential lacks a current aggregate
row (the two counts differ), the store falls back to the canonical
account/UTxO scan until `RebuildRewardLiveStake` completes; this preserves
correctness.

### `GetActivePoolStakeTotal`

The network-wide live stake of every active pool, as one aggregate row: the sum
of `pool_live_stake.utxo_stake` over the active pool set
`GetActivePoolKeyHashes` resolves (the tip slot and the registration/retirement
CTE), one primary-key probe per active pool. It visits no account,
`reward_live_stake` or `reward_account_output` row
(`TestActivePoolTotalsReadNoAccounts` pins the plan), so its cost follows the
pool registrations rather than the delegators. Unlike `GetStakeByPools` it has
no fallback to the UTxO scan when a delegator's `reward_live_stake` row is
missing; the IndexerDB's startup `HealRewardLiveStake` restores such rows
instead. The same statement counts the
active pools' rows with a negative column and fails if there is one, since a
negative sum means a writer lost an update. Each column is summed with the wide
sum (`NUMERIC`, `DECIMAL(65,0)`, the SQLite arbitrary-precision aggregate), so a
total outside `uint64` is an error on every engine rather than SQLite's integer
`SUM` overflow (`TestGetActivePoolStakeTotalRejectsTotalPastUint64`).
It runs on the caller's transaction; a read transaction's context cancels the
statement.

### `GetRewardBalanceByPools` and `GetActivePoolRewardBalanceTotal`

Both stake reads above sum UTxO stake only. Ledger peer selection and
`GetLedgerPeerSnapshot` read neither: they weigh pools by the pool
distribution's snapshot rows (`GetPoolStakeSnapshotsByEpoch`), as
`GetPoolDistr2` does. Blockfrost live stake also counts
the delegators' unwithdrawn rewards, so it adds these reads.
`GetRewardBalanceByPools` sums the reward balance of the active accounts
delegated to each requested pool (`GROUP BY pool`, chunked like
`GetStakeByPools`); a pool with no balance is absent from the result.
`GetActivePoolRewardBalanceTotal` sums it across the active pool set from
`pool_live_stake.reward_stake` and `pending_reward`, each wide-summed and added
in Go, in the statement `GetActivePoolStakeTotal` uses.
An account's reward balance is `account.reward` plus its pending credits: the
spendable, unguarded, unfolded `reward_account_output` rows of an applied
`reward_credit_round`, the rows `GetPendingRewardAccountOutputsForCredential`
returns. Folding marks a row folded in the write that adds it to
`account.reward`, so each credit is counted once. `GetRewardBalanceByPools` runs
one wide-sum query over `account.reward` and one over the joined pending rows,
and adds the two in Go, since the columns may differ in type across engines.
`GetPoolLiveStakes` returns the same sum as `GetStakeByPools` plus
`GetRewardBalanceByPools`, and the delegator count, for each requested pool
from its `pool_live_stake` row (zero for a pool with no row). Pool detail
`live_stake`, `live_delegators` and `live_size` and `/pools/extended`
`live_stake` read it. Blockfrost does not serve `GetRewardBalanceByPools`: on
SQLite its pending-credit join is driven from `reward_account_output` by
epoch, every pending credit of the credited rounds, and takes tens of seconds
on a synced network for a page of five pools. The network live stake that `/network` and pool
`live_size` use is `GetActivePoolStakeTotal` plus
`GetActivePoolRewardBalanceTotal`. The Blockfrost
adapter keeps that network total in memory under the IndexerDB tip (slot and
hash) stored in the read transaction it was summed in, so requests at one tip
share one computation. The IndexerDB writer moves its tip in the transaction
that changes these rows, so an applied or rolled-back block changes the key
and the next request sums the total again. Historical backfill (replay,
anchor restore, live-stake rebuild) and catch-up import reconciliation change
these rows without moving the tip, so a total cached while they run can lag
them until the next block. The account route's
`controlled_amount` likewise adds the account's reward balance and pending
reward credits, the value it reports as `withdrawable_amount`, to
`GetControlledAmountByCredential`, so a pool's live stake equals the sum of
its delegators' `controlled_amount`.

### `GetStakeByPoolsAtSlot`

Historical stake by pool for epoch-boundary snapshots. The query resolves the
latest registration/deregistration and pool-delegation certificate for each
stake credential at or before the requested slot, and synthesizes state only
for a credential with no relevant certificate history at or before that slot
(imported/bootstrap data). A credential with an `account_import_baseline` row
takes its pool, `active` flag and delegation slot from that row, gated on
`added_slot <= slot`, because a later certificate overwrites the live `account`
row's `pool`, `active` and `added_slot`; its registration is still dated by the
immutable `account.created_slot`. Ledger rules rewrite the row without a
certificate too: POOLREAP (`ClearDelegationsToRetiredPool`) nulls `pool` and
the DRep clears null `drep`, and each stamps `added_slot` with its own slot.
Neither touches the baseline, so a snapshot slot before that write (the
pre-Dijkstra snapshot read issued after the boundary's reap, a replay after
truncation) still sees the imported or Shelley-genesis delegation, and the
pool-reap guard below drops a reaped delegation from the reap boundary on. Only
a credential with neither history nor a baseline falls back to the live
`account` row, which is not slot-correct across those writes; `ImportAccount`
and Shelley genesis always write a baseline, and the `v4` backfill covered
earlier imports, so no current writer leaves such a row. The same fallback
serves the epoch-boundary, reward-stake-input and pointer-stake reads. The query
computes each delegator's stake as UTxOs live at that slot plus the delegator's
reward-account balance, and counts every actively-delegated credential
regardless of its current stake balance (zero-stake delegators are included in
both the delegator count and the stake sum, matching Cardano's reward formula
semantics):

The reward term is required for parity with Mithril-imported mark
rows: summing live UTxOs alone omits reward balances and understates per-pool
mark stake by ~10% (worse for pools whose delegators hold most stake as
rewards), which understates sigma so canonical blocks fail the leader-threshold
VRF check and wedge networks that enforce it. The query reconstructs each
credential's reward balance at the requested slot from `account.reward` and
`account_reward_delta`: without a later withdrawal it subtracts all later
credits from the live balance; with a later withdrawal it starts from the first
withdrawal's `previous_reward` and subtracts credits between the requested slot
and that withdrawal. Events after the first withdrawal cannot affect its
recorded pre-withdrawal balance. The store computes this reward term in a
bounded Go-side pass over account/reward-delta rows, keyed by credential, and
adds it once while folding live UTxO rows. This keeps decimal `uint64` values
exact and avoids multiplication across the UTxO join fan-out.

Each batch reads `account_reward_delta` with a credential predicate grouped
per `credential_tag` into one `staking_key IN (...)` list, and resolves the
Leios context slot (`COALESCE(lc.slot, d.added_slot)`) through `LEFT JOIN`s on
the unique `transaction.hash` and the `leios_transaction_context` primary key,
so each delta row joins at most one context row. The credit query filters
`NOT d.withdrawal` rather than `withdrawal = FALSE`; the credential-leading
unique index serves both credit and withdrawal history without depending on
`sqlite_stat1` or on the low-selectivity boolean.

`utxo.amount`, `account.reward`, and the reward-delta amounts are stored as text
(`types.Uint64`) on postgres and mysql, so each is cast to the backend's native
integer type before arithmetic (`INTEGER` on sqlite, `BIGINT` on postgres,
`UNSIGNED` on mysql), matching the DRep voting-power queries:

`GetStakeByPoolsAtSlot` and `GetPoolOwnerStakeAtSlot` take both an
`expiryEpoch uint64` and the configured inactivity period. `expiryEpoch == 0`
disables the CIP-0163 gate and leaves the pre-CIP query path unchanged. With the
gate enabled, a shared CTE reconstructs expiration at the requested slot from
the latest qualifying certificate/withdrawal witness at or before that slot,
maps the witness slot through the `epoch` table, and adds the inactivity period.
If the one-time activation marker applies, credentials the activation
stamped (`account_inactivity_activation`, or the LedgerDB set's account
rows) are floored to
`activationEpoch + inactivityPeriod`. A mutable
`account.expiration_epoch` is used only as the import/bootstrap fallback when
neither witness history nor the activation floor can reconstruct the value; if
only later local witnesses exist, `account.created_slot` supplies the historical
floor instead, so a later renewal cannot revive stake in an older snapshot.
Credentials without an account row remain active. The final predicate keeps
only `expiration_epoch = 0 OR expiration_epoch >= expiryEpoch`.

`GetPoolOwnerStakeAtSlot` (the pool detail's `live_pledge`) scopes
`active_delegation` to its owner credentials (`activeDelegationScopedSQL`).
The scope is the owners' key hashes as found in the delegation sources,
`account_import_baseline` and `account`, the only tables `delegation_events`
reads, so no owner with an active delegation is left out. Unscoped, SQLite
pushes the owner predicate into the delegation sources but ranks every
key-hash credential's registrations. Measured on Preprod at the tip, a pool
whose owners have long histories fell from 650 ms to 3.5 ms; on 25 random
pools per network the rows were identical.

Dijkstra evaluates SNAP after POOLREAP, enacted treasury withdrawals, proposal
refunds and HARDFORK. Boundary reward reconstruction therefore includes credits
marked `post_snapshot` by those shared writers, and resolves pool retirements at
the incoming epoch. Transaction, delegation-certificate and UTxO cutoffs still
exclude the incoming ranking block. Conway and earlier boundaries retain their
pre-enactment snapshot rules.

`GetLiveStakeInputsForPools` reads every registered credential for the requested
pools from `reward_live_stake`, retaining zero-stake rows so an exact delegator
count and positive reward-input set can be derived in one pass. A nonzero
`expiryEpoch` applies the current `account.expiration_epoch` filter. Each row's
stake is `total_stake` plus the credential's unfolded credits in credited
rounds. A read of 64 or more pools totals those credits once per call, in one
read of every credited round's unfolded outputs
(`pendingRewardCreditTotals`) through the four columns of
`idx_reward_account_output_pending_round`, in row-id order, totalled per
credential in Go; a smaller read, such as the retiring-pool capture, keeps a
per-row subquery driven from the credited rounds, each probing
`idx_reward_account_output_credential_epoch` on `(credential, epoch)`. With no caller
transaction the call opens a read transaction, so the totals and the pool reads
share one snapshot and a fold committing between them cannot count a credit
twice. The
authoritative epoch-rollover capture uses this API only at the exact SNAP point,
where its open transaction still has a tip at or before the snapshot slot and
the live aggregate is therefore slot-exact, and only when it reads every
credential: a capture that can be measured against the stored delta set reads
`pool_live_stake` and the rows of the credentials in `reward_stake_dirty`
instead (see `reward_stake_capture_base`).

`GetPointerStakeInputsForPools` adds pointer-address stake back onto that fast
live path. `reward_live_stake` never carries pointer-derived UTxO stake, so
the authoritative SNAP-point
capture (`ledger/snapshot.Manager.ComputeEpochBoundarySnapshot` or
`DeferEpochBoundaryCapture`, whose full read is
`calculateLiveStakeDistributionInTxn` and whose incremental read is
`incrementalLiveStakeDistributionInTxn`) would otherwise disagree with the
historical reconstruction the persist half uses when the SNAP-point read is
lost (which does resolve pointer stake) for a pool holding pointer stake.
`GetPointerStakeInputsForPools` closes that gap by recomputing the
same `active_delegation`/`pointer_resolution` join `GetStakeByPoolsAtSlot` uses,
restricted to slot and boundarySlot, and its result is added to what
`GetLiveStakeInputsForPools` returned rather than replacing it. Every other live
consumer of `reward_live_stake` -- `GetStakeByPools`, DRep voting power, and a
plain live `GetRewardStakeInputsForPools` query with the CIP-0163 gate off -- is
unchanged: those still attribute only base-address stake, which matches Conway
(where pointer addresses confer no stake) once the live tip has crossed the
fork, and understates pre-Conway.

The era gate for pointer-address stake (`pointerStakeCounted`) resolves the era
from the *later* of `slot` and `boundarySlot` (0 when the caller has no
boundary). This matters only at a Babbage->Conway boundary: SNAP runs inside
TICK for the first slot of the incoming epoch, after cardano-ledger's hard-fork
combinator has already translated the ledger state into that era in
`extendToSlot`, so the Mark snapshot at that boundary is produced under
`ConwayInstantStake` even though the evaluated slot (`boundarySlot-1`, the
outgoing epoch's last slot) is still Babbage. Resolving the era from `slot`
alone would over-attribute pointer stake for exactly one snapshot per network --
the direction that loosens the Praos leader threshold rather than tightening
it. A plain "stake at slot" query (`boundarySlot == 0`) is unaffected and keeps
resolving the era at `slot`.

Only the persist-time capture can resolve that era.
`ledger/snapshot.Manager.ComputeEpochBoundarySnapshot` runs at
`processEpochRollover`'s SNAP read, several steps before the incoming epoch's
row and the enactment that decides its era are written in the same transaction,
so every era lookup it makes resolves the *outgoing* epoch's era whatever
`boundarySlot` it passes. `CaptureEpochBoundarySnapshot` therefore discards a
stashed SNAP-point distribution whenever the pointer-stake gate
(`models.PointerStakeCountedInEra`) answers differently for the era at
`BoundarySlot` than for the era at `SnapshotSlot`, and reconstructs the boundary
with `calculateHistoricalBoundaryStakeDistributionInTxn` instead -- by then the
incoming epoch's row exists, so the gate resolves the era the mark snapshot is
actually produced under. Without that, the fast path would count pointer stake
at the Babbage->Conway boundary while the fallback did not, and the two Mark
capture routes would persist different stake for the same epoch. An era change
that leaves the gate unchanged (Shelley->Allegra through Alonzo->Babbage, and
Conway onward) keeps the stashed read: the historical reconstruction scans
every delegation and UTxO at the boundary inside the rollover transaction, and
on mainnet it runs long enough to stall header verification at the last block
of the outgoing era.

`GetRewardStakeInputsForPools` takes the same `slot`, `expiryEpoch`, and
`inactivityPeriod` arguments. With the gate off (`expiryEpoch == 0`) it reads
the live reward aggregate (`reward_live_stake`), byte-identical to the pre-CIP
query (`slot`/`inactivityPeriod` ignored). With the gate on it selects the
per-credential rows of the same `active_delegator_stake` CTE that
`GetStakeByPoolsAtSlot` aggregates for pool totals — identical credential
membership, slot-accurate stake values, and the identical historical expiry
reconstruction — so the reward-basis inputs agree with the leader-election stake
by construction rather than reading the mutable `account.expiration_epoch`
column (which can reflect a renewal after `slot`). Together, these historical filters remove expired-account
stake from the leader-election Mark snapshot, reward basis, and SPO governance
vote power. The snapshot manager supplies the snapshot slot, epoch, and period;
the historical `Calculator.CalculateStakeDistributionInTxn` path leaves the
gate off.

These historical, per-credential reads serve a stake distribution at an
arbitrary slot, and the boundary falls back to them when it has no live
SNAP-point read. The gated epoch boundary itself, where the tip is the
snapshot slot, reads the live aggregates: the incremental stake capture under
the gate (see `reward_stake_capture_base` and `pool_expiring_stake`) or, with
no usable base, the gated `GetLiveStakeInputsForPools`. Neither aggregate can
answer for a past slot, so the at-slot reads keep their historical path.

`historicalExpirationSQL` emits `historical_expiration` over a single reference
to `active_delegation`. `historical_witness` reads each credential's witness
history with correlated per-credential lookups on the witness tables'
`(credential_tag, staking_key)` indexes: the greatest witness slot at or before
`slot` (resolved to its containing epoch) and the greatest witness slot overall.
It is `SELECT DISTINCT`, which changes no rows because `active_delegation` holds
one row per credential, so that no backend flattens it and copies the lookups
into each `CASE` arm that reads them. The stake CTE then selects from
`historical_expiration` in place of `active_delegation` rather than joining the
two. The shape is a correctness constraint on SQLite, not only a cost: SQLite
expands every reference to a CTE into its own copy of the CTEs beneath it, and
from SQLite 3.54 a statement whose copies reach `SQLITE_LIMIT_EXPR_DEPTH`
cursors (1000 as compiled into `modernc.org/sqlite`, and not raisable at run
time) fails to prepare with "VIEWs and/or subqueries nested too deep". Joining
each witness source to `active_delegation` copies that CTE once per source and
per reference to the summary, which takes the gated statement past 3000 cursors
(over 6000 with pointer stake). The bounded shape opens under 300 cursors, or
about 550 with pointer stake, a figure set by the two `active_delegation`
copies the pointer branch already needs.
`TestHistoricalStakeQueryCursorsStayBounded` pins it under 600 for every
combination of pointer stake, the gate, and the activation floor.

```sql
-- Predicate used by sqlite/postgres/mysql implementations after resolving
-- active_delegation(pool_key_hash, credential_tag, staking_key)
WITH active_delegator_stake AS (
  SELECT active_delegation.pool_key_hash,
         active_delegation.credential_tag,
         active_delegation.staking_key,
         COALESCE(SUM(CAST(utxo.amount AS BIGINT)), 0) AS utxo_stake
  -- With the CIP-0163 gate on (expiryEpoch > 0) this reads
  -- "FROM historical_expiration active_delegation" instead: the preceding
  -- historical_expiration CTE holds every active_delegation row plus its
  -- expiration at the requested slot.
  FROM active_delegation
  LEFT JOIN utxo
    ON utxo.credential_tag = active_delegation.credential_tag
   AND utxo.staking_key = active_delegation.staking_key
   AND utxo.added_slot <= $1
   AND NOT EXISTS (SELECT 1 FROM utxo_spend s
                   WHERE s.utxo_id = utxo.id AND s.slot <= $1)
  -- Gate predicate, emitted only when expiryEpoch > 0.
  WHERE (active_delegation.expiration_epoch = 0
         OR active_delegation.expiration_epoch >= $expiryEpoch
         OR active_delegation.expiration_epoch IS NULL) AND
        active_delegation.pool_key_hash IN (...)
  GROUP BY active_delegation.pool_key_hash,
           active_delegation.credential_tag,
           active_delegation.staking_key
  -- Pointer-address stake, emitted only when the era containing $1 counts it
  -- (Shelley through Babbage; Conway drops the pointer map entirely). A
  -- pointer-held output has no staking_key, so it cannot also match the join
  -- above. pointer_resolution maps each utxo_pointer row to the credential
  -- registered at the position it names, excluding a position whose
  -- registration was later de-registered.
  UNION ALL
  SELECT active_delegation.pool_key_hash,
         active_delegation.credential_tag,
         active_delegation.staking_key,
         COALESCE(SUM(CAST(utxo.amount AS BIGINT)), 0) AS utxo_stake
  FROM active_delegation
  JOIN pointer_resolution
    ON pointer_resolution.credential_tag = active_delegation.credential_tag
   AND pointer_resolution.staking_key = active_delegation.staking_key
  JOIN utxo
    ON utxo.id = pointer_resolution.utxo_id
   AND utxo.added_slot <= $1
   AND NOT EXISTS (SELECT 1 FROM utxo_spend s
                   WHERE s.utxo_id = utxo.id AND s.slot <= $1)
  -- ... same expiry gate and pool predicate as above ...
)
SELECT pool_key_hash,
       COUNT(*) AS delegator_count,
       COALESCE(SUM(utxo_stake), 0) AS total_stake
FROM active_delegator_stake
GROUP BY pool_key_hash;
```

### `GetDreps` and `GetPredefinedDrepFirstSeenSlots`

Blockfrost list endpoints count and select their requested page in the
metadata store. The retiring and retired pool pages both compare retirements
against the epoch at the IndexerDB tip, so a retirement is in exactly one of
them while the IndexerDB is behind the ledger. `GetActivePoolKeyHashesPage`, `GetRetiringPoolsPage`, and
`GetDrepsPage` apply their ordering and filters before returning rows and
inherit cancellation from the request-backed read transaction. The pool pages
count first and short-circuit offsets beyond the matching total.
`GetActivePoolKeyHashesPage` orders by pool key, so neither `/pools` nor
`/pools/extended` reads it: Blockfrost serves both in first-registration
order, and both page in memory through the tip-cached
`GetActivePoolKeyHashesOrdered` list.
`GetDrepsPage` instead returns the matching total from the page statement
(`COUNT(*) OVER ()`), so a non-empty page aggregates the delegation tables
once; only an empty page past offset 0 issues a separate count. Every DRep
row is built before the page is cut, so its registration epoch is one seek on
`idx_epoch_start_slot` (`ORDER BY start_slot DESC LIMIT 1`); `MAX(epoch_id)`
over the same range walks the epoch table once per DRep. Amount
ordering reads the maintained `reward_live_stake` aggregate and falls back to
an indexed per-account UTxO sum only when that account has no current
aggregate row. Pending reward credits are totalled once per credential
from `idx_reward_account_output_pending_round` and joined, rather than
probed per account, and each DRep joins its account-power row by equality
on the credential or on the predefined type, rather than through one OR
join over every account-power row. The adapter enriches only
those rows.

Full DRep listing (including deregistered rows) ordered by the
credential's first on-chain appearance — the earliest registration,
update, or delegation reference across the certificate tables — which
survives deregister/re-register cycles and matches hosted Blockfrost's
db-sync row ordering. Rows without certificate history fall back to the
current registration slot:

```sql
WITH first_seen AS (
    SELECT cred, tag, MIN(slot) AS slot FROM (
        SELECT drep_credential AS cred, credential_tag AS tag,
               MIN(added_slot) AS slot
        FROM registration_drep GROUP BY drep_credential, credential_tag
        UNION ALL SELECT credential, credential_tag, MIN(added_slot)
        FROM update_drep GROUP BY credential, credential_tag
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM vote_delegation WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM stake_vote_delegation WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM vote_registration_delegation WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM stake_vote_registration_delegation WHERE drep_type <= 1 GROUP BY drep, drep_type
    ) u GROUP BY cred, tag
),
last_reg AS (
    -- certificate_id filters out the synthetic rows the Mithril
    -- ledger-state import writes at the bootstrap slot
    SELECT drep_credential AS cred, credential_tag AS tag,
           MAX(added_slot) AS slot
    FROM registration_drep
    WHERE certificate_id IS NOT NULL AND certificate_id != 0
    GROUP BY drep_credential, credential_tag
)
SELECT drep.*, COALESCE(first_seen.slot, drep.added_slot) AS first_seen_slot,
       COALESCE(last_reg.slot, 0) AS last_registration_slot
FROM drep
LEFT JOIN first_seen
    ON first_seen.cred = drep.credential
    AND first_seen.tag = drep.credential_tag
LEFT JOIN last_reg
    ON last_reg.cred = drep.credential
    AND last_reg.tag = drep.credential_tag
ORDER BY COALESCE(first_seen.slot, drep.added_slot), drep.id;
```

`GetDrepsPage` also lists a credential that appears in `first_seen` but has
no `drep` row (delegated to, never registered) with `unregistered = TRUE`:
Blockfrost lists every DRep credential seen on chain. It never registered, so
it is neither retired nor expired, the detail endpoint reports `active` false
(Blockfrost reports true), `active_epoch` and `last_active_epoch` are null
because it never acted, and it holds no voting power. Unregistered rows
share `id = 0` and a NULL `predefined`, so every ordering ends with
`credential_tag, credential` to keep pages from repeating or skipping one. A retired row's
`retirement_epoch` is the epoch of its latest `deregistration_drep` row, which
Blockfrost counts as activity, when that follows its latest registration
(`last_dereg`). A row made inactive without a deregistration certificate
(Mithril catch-up reconciliation's `DeactivateDreps`) keeps the `added_slot`
of its last registration or update, so it gets no retirement epoch.
`GetDrepRetirementSlot` is the single-credential variant used by the DRep
detail endpoint; it compares the two certificates by chain position. `expired` is the ledger
`expiry_epoch` before the current epoch. Dormant epochs extend that expiry,
so a DRep can stay unexpired after Blockfrost, which adds `drep_activity` to
the last activity epoch, reports it expired. A row with no `expiry_epoch`
falls back to last activity (or the registration epoch) plus `drep_activity`.

`GetDRepDelegatorStakes` lists an AlwaysAbstain or AlwaysNoConfidence
delegator in the chain order (`added_slot`, `block_index`, `cert_index`) of its
newest vote-delegation certificate to that DRep across the four
vote-delegation tables, which is Blockfrost's `delegation_vote.id` order.
Neither `account.added_slot`, which moves with any later certificate on the
account, nor `certificate_id`, which is assigned at ingestion, is that order.
The page must rank every delegator of the DRep, so the four tables are read
in full: no index on `drep_type` exists, and driving the lookup from the
account index probes each delegator four times, which measured slower.

`last_registration_slot` feeds the Blockfrost `active_epoch` field: the
mutable `drep.added_slot` is overwritten by update and deregistration
certificates, so the most recent registration certificate is the correct
source. `GetDrepLastRegistrationSlot` is the single-credential variant used
by the DRep detail endpoint:

```sql
SELECT COALESCE(MAX(added_slot), 0)
FROM registration_drep
WHERE credential_tag = $1 AND drep_credential = decode($2, 'hex')
  AND certificate_id IS NOT NULL AND certificate_id != 0;
```

A credential the list reports as `unregistered` has no `drep` row, so the
DRep detail endpoints fall back to `IsDrepDelegationTarget`, which reports
whether any vote-delegation certificate names the credential. Each probe
seeks that table's `drep` index:

```sql
SELECT CASE WHEN
    EXISTS (SELECT 1 FROM vote_delegation WHERE drep = $1 AND drep_type = $2)
 OR EXISTS (SELECT 1 FROM stake_vote_delegation
            WHERE drep = $1 AND drep_type = $2)
 OR EXISTS (SELECT 1 FROM vote_registration_delegation
            WHERE drep = $1 AND drep_type = $2)
 OR EXISTS (SELECT 1 FROM stake_vote_registration_delegation
            WHERE drep = $1 AND drep_type = $2)
THEN 1 ELSE 0 END;
```

Blockfrost serves such a credential as registered, unexpired and holding no
voting power,
with null `active_epoch` and `last_active_epoch`.

`GetDrepLastRegistrationDeposit` is the read side of DRep deregistration
refund validation. The live `drep` row has no `deposit_amount` column --
only the `registration_drep`/`deregistration_drep` history tables record
it -- so `ledger.LedgerView.DRepRegistration`/`DRepRegistrations` (the
`common.DRepState` implementation gouroboros calls to validate a
`DeregistrationDrepCertificate`'s refund) must look it up from the most
recent registration certificate rather than the current-state row:

```sql
SELECT deposit_amount
FROM registration_drep
WHERE credential_tag = $1 AND drep_credential = decode($2, 'hex')
ORDER BY added_slot DESC
LIMIT 1;
```

Note the absence of `GetDrepLastRegistrationSlot`'s
`certificate_id IS NOT NULL AND certificate_id != 0` filter. Those
`certificate_id = 0` rows are the ones the Mithril ledger-state import writes
at the bootstrap slot via `ImportDrepRegistration`, described above. Excluding
them is correct for an activity listing, which should not present a synthetic
bootstrap row as chain activity, but wrong for refund validation: the imported
row carries the real `deposit_amount` the DRep paid, and on a
Mithril-bootstrapped node it is frequently the only registration row a DRep
has. Filtering it out yields an expected refund of 0 against a certificate
that legitimately supplies the deposit, and the block is rejected.

`GetDrepLastRegistrationDeposits` is the set form, for callers that need the
deposit for every DRep they are listing. `DRepRegistrations` (both
`ledger.LedgerView`'s and the conformance harness's) would otherwise issue one
`GetDrepLastRegistrationDeposit` per DRep, so a list of N active DReps costs
N+1 round trips:

```sql
SELECT r.credential_tag, r.drep_credential, r.deposit_amount
FROM drep d
JOIN registration_drep r
  ON r.id = (
      SELECT reg.id
      FROM registration_drep reg
      WHERE reg.credential_tag = d.credential_tag
        AND reg.drep_credential = d.credential
      ORDER BY reg.added_slot DESC, reg.id DESC
      LIMIT 1
  )
WHERE d.active = TRUE;
```

Four properties external callers depend on:

- **Result key.** The returned `map[string]uint64` is keyed by
  `models.DrepDepositKey(credentialTag, credential)`, which is the raw
  concatenation `string([]byte{credentialTag}) + string(credential)` — not hex,
  and tag-qualified, so a key and script credential sharing a hash stay
  distinct.
- **Latest-row rule.** The correlated lookup reproduces the singular query's
  "most recent registration certificate" selection by ordering on
  `added_slot DESC, id DESC`, and like the singular query it
  deliberately does **not** apply the
  `certificate_id IS NOT NULL AND certificate_id != 0` filter — bootstrap import
  rows carry the real deposit and are frequently a DRep's only registration row
  on a Mithril-bootstrapped node, for the reason described above.
- **Scope is the active DRep set.** The inner join to `drep` on
  `active = TRUE` restricts both the grouped scan and the result to the
  credentials `GetActiveDreps` reports, so a credential that has appeared in
  `registration_drep` but is no longer active gets no entry and its history
  does not enlarge the work. Callers list that same set, so they index the map
  by credential rather than iterating it.
- **Absent means zero.** A credential with no registration row is simply absent
  from the map, and rows whose `deposit_amount` is NULL are skipped rather than
  stored, so both read back as 0 from a map lookup. That matches the singular
  query, which returns `(0, nil)` for `sql.ErrNoRows` and for a NULL deposit.
  Callers therefore index the map directly instead of testing for presence.

`GetPredefinedDrepFirstSeenSlots` returns the earliest delegation slot
per predefined DRep type (2 = AlwaysAbstain, 3 = AlwaysNoConfidence),
used to interleave the special DReps into the same listing:

```sql
SELECT drep_type, MIN(slot) AS slot FROM (
    SELECT drep_type, MIN(added_slot) AS slot
    FROM vote_delegation WHERE drep_type >= 2 GROUP BY drep_type
    UNION ALL SELECT drep_type, MIN(added_slot)
    FROM stake_vote_delegation WHERE drep_type >= 2 GROUP BY drep_type
    UNION ALL SELECT drep_type, MIN(added_slot)
    FROM vote_registration_delegation WHERE drep_type >= 2 GROUP BY drep_type
    UNION ALL SELECT drep_type, MIN(added_slot)
    FROM stake_vote_registration_delegation WHERE drep_type >= 2 GROUP BY drep_type
) u GROUP BY drep_type;
```

### `GetRetiringPools`

Pools whose latest retirement certificate targets a future epoch and has
not been cancelled by a later registration. Certificate recency compares
`(added_slot, synthetic-import precedence, block_index, cert_index)` —
rows written by the Mithril ledger-state import carry
`certificate_id = 0` and take precedence within their slot, mirroring
the `GetPools` preload ordering. Results order by retirement epoch and
then announcement position, matching hosted Blockfrost:

```sql
WITH latest_reg AS (
    SELECT pool_key_hash, added_slot, ...,
           ROW_NUMBER() OVER (PARTITION BY pool_key_hash
               ORDER BY added_slot DESC, synth DESC,
                        block_index DESC, cert_index DESC) AS rn
    FROM pool_registration
    LEFT JOIN certs ON certs.id = certificate_id
    LEFT JOIN "transaction" ON "transaction".id = certs.transaction_id
    WHERE pool_registration.pool_key_hash IN (
        SELECT pool_key_hash FROM pool_retirement WHERE epoch > $1)
),
latest_ret AS (SELECT ... FROM pool_retirement
               WHERE pool_key_hash IN (
                   SELECT pool_key_hash FROM pool_retirement WHERE epoch > $1))
SELECT r.pool_key_hash, r.epoch
FROM latest_ret r
LEFT JOIN latest_reg g ON g.pool_key_hash = r.pool_key_hash AND g.rn = 1
WHERE r.rn = 1
  AND r.epoch > $1
  AND (g.pool_key_hash IS NULL
       OR (r.added_slot, r.synth, r.block_index, r.cert_index)
          > (g.added_slot, g.synth, g.block_index, g.cert_index))
ORDER BY r.epoch, r.added_slot, r.block_index, r.cert_index;
```

`GetRetiringPoolsAtSlot(currentEpoch, slot)` runs the same query over the
certificates added at or before `slot`: both `latest_reg` and `latest_ret`
carry a `WHERE added_slot <= $slot`, so a retirement announced later is not
reported and a registration made later does not cancel one. `latest_reg`
and `latest_ret` rank only the pools with a retirement row satisfying the
epoch condition (`>` for retiring pools, `<=` for retired ones), found
through `idx_pool_retirement_epoch`: a pool whose latest retirement qualifies
always has such a row, so the history of every other pool is not ranked. It
backs the retiring map of `GetPoolState` at an acquired point.

### `GetDRepVotingPower`, `GetDRepVotingPowerBatch`, `GetDRepVotingPowerByType`

`GetDRepVotingPower` answers its one DRep through `GetDRepVotingPowerBatch`.

`GetDRepVotingPowerBatch` and `GetDRepVotingPowerByType` read
`drep_voting_power` (`drepVotingPowerFromLiveStake`): one primary-key lookup
per DRep, independent of delegator count, so the boundary does no
per-delegator work. With a nonzero `expiryEpoch` they subtract the
`drep_expiring_power` rows of each DRep with `expiration_epoch < expiryEpoch`,
one range of the primary key per DRep, which leaves the sum over the active
delegators whose `expiration_epoch` is 0 or at least `expiryEpoch`. A DRep whose
remaining `missing` count is nonzero, an unexpired delegator with no
`reward_live_stake` row at the current `calculation_version`, is reported
incomplete and takes the UTxO-scanning fallback below. The reads name
`drep_voting_power`, so the batch UTxO overlay barrier flushes pending
`reward_live_stake` writes first. All three add a credited reward round's
unfolded credits (see "Credited reward rounds") by the credited account's DRep
delegation from `drep_pending_credit`, less the
`drep_expiring_pending_credit` rows expired at a nonzero `expiryEpoch`.
A DRep or predefined type is in the batch and by-type results exactly when an
active account counted under `expiryEpoch` delegates to it: at 0 when those
delegators hold nothing, and absent when nobody delegates to it, though
`drep_voting_power` keeps a row at 0 after the last delegator leaves. Power
alone never makes a DRep present: a stale `drep_voting_power` row, a pending
credit, or power whose only delegator is expired under `expiryEpoch` can be
positive with no counted delegator, and such a DRep is absent. Every requested
DRep is checked with its own `LIMIT 1` subquery on `account` (`active`, the
DRep's `+drep_type` and `drep`, or its predefined `drep_type`, and the same
`expiration_epoch` gate), joined by `UNION ALL` in statements of at most 100
probes. Each subquery seeks `idx_account_drep_active_staking_key` or
`idx_account_drep_type_active_staking_key` and stops at the first counted
delegator, passing over only expired ones before it, so a tally over every
active DRep reads about one account per DRep rather than every delegating
account.

All three DRep voting-power queries take an `expiryEpoch uint64` argument that
drives the same CIP-0163 reward-account inactivity exclusion as
`GetStakeByPoolsAtSlot` (see above), applied to the DRep governance
denominator instead of the leader-election/reward/SPO one. `expiryEpoch == 0`
disables the gate; the UTxO-scanning fallback's SQL and bind args are then
byte-identical to the pre-CIP queries. `GetDRepVotingPower` emits the batch form's queries for its one
credential, not a separate single-DRep query. In the fallback, a nonzero
value adds
`AND (<alias>.expiration_epoch = 0 OR <alias>.expiration_epoch >= expiryEpoch)`
to both the inner subquery's `WHERE ... active = 1/true` (aliased `ax`) and
the outer query's `WHERE ... active = 1/true` (aliased `a`), keeping an
account iff it has never been witnessed-expired or its expiration is not yet
due. `loadDRepVotingStateWithExpiries` computes `expiryEpoch` as
`currentEpoch` when `LedgerStateConfig.DelegatorInactivityEnabled` is true and
`0` otherwise, and passes it to `GetDRepVotingPowerBatch` (regular DReps) and
`GetDRepVotingPowerByType` (the `AlwaysAbstain`/`AlwaysNoConfidence`
predefined options); `ledger.LedgerState.processEpochRollover` threads the
gate flag in from config through `governance.ProcessEpoch`'s `EpochInput`.
`GetDRepVotingPower`, the one-DRep entry point used by point-in-time
API/ledger-view queries rather than the epoch-boundary tally, accepts the same
parameter and passes it to the batch query, but its callers always pass `0`.

None of the three queries add an active governance proposal's own deposit to
its return account's delegated DRep voting power (CIP-1694 counts an active
proposal's deposit as part of the depositor's active voting stake). Every
caller that reports DRep voting power makes up that gap itself, in Go, rather
than in the SQL above: `governance.ActiveProposalDepositDRepPower`
(`ledger/governance/proposal_deposits.go`) reads
`GetActiveGovernanceProposals(currentEpoch)`, decodes each deposit-bearing
proposal's `ReturnAddress` into a stake credential, and batches those
credentials through `GetAccountsByCredential` to read each one's `drep`/
`drep_type` delegation and `active`/`expiration_epoch` gates directly, adding
the deposit onto the delegated DRep's (or `AlwaysNoConfidence`'s) power
before it is merged with `GetDRepVotingPowerBatch`/`GetDRepVotingPowerByType`'s
results. The epoch-boundary ratification tally uses the same deposit logic
through `loadDRepVotingStateWithExpiries` and supplies the CIP-0163 expiry
epoch from its ordinary voting-power queries. The Blockfrost adapter's
`predefinedDRep`, `drepByCredentialTag`, and DRep list `fillAmounts` paths,
along with `LedgerView.GetDRepVotingPower`, use `ActiveProposalDepositDRepPower`
with the gate disabled (`expiryEpoch == 0`), matching their ordinary
point-in-time voting-power queries.

`GetDRepVotingPowerByType`'s inner subquery joins outward from `account`
to `utxo` with the same join shape as `GetDRepVotingPowerBatch` below, but
filters on `drep_type` where the batch form filters on `drep`. Its inner
`GROUP BY` is `(credential_tag, staking_key)` and its outer `GROUP BY` is
`drep_type`; the batch form additionally carries `drep_type` through the
inner grouping and the subquery join, because its outer grouping is
`(drep, drep_type)`. An earlier form instead
scanned every live `utxo` row and ran a correlated `EXISTS` subquery against
`account` per row — on a node with millions of live UTxOs and a small
delegated-account set, that shape cost 620-650ms per call against 16-35ms for
the account-first join, with byte-identical results, and ran at every epoch
boundary via `loadDRepVotingStateWithExpiries`. The single-credential
`GetDRepVotingPower` does not use that form either: it reads through the batch
form, so the Blockfrost DRep detail costs a walk of the DRep's delegators, not
of the IndexerDB's whole staked `utxo` index, which keeps every spent row.

The expiry clause's bind position is always textually ahead of the
pre-existing predicate it shares a `WHERE` with (the `IN (...)` chunk), so
callers append args in
"inner expiry, inner predicate, outer expiry, outer predicate" order,
omitting both expiry args when the gate is off:

```sql
-- GetDRepVotingPowerBatch, sqlite dialect (postgres/mysql equivalent, CAST
-- target and true/false spelling aside)
SELECT a.drep AS drep, a.drep_type AS credential_tag,
       COALESCE(SUM(
         COALESCE(u.utxo_sum, 0) + COALESCE(CAST(a.reward AS INTEGER), 0)
       ), 0) AS stake
FROM account a
LEFT JOIN (
  SELECT ax.drep_type, ax.credential_tag, ax.staking_key,
         COALESCE(SUM(CAST(utxo.amount AS INTEGER)), 0) AS utxo_sum
  FROM account ax
  JOIN utxo ON utxo.credential_tag = ax.credential_tag
           AND utxo.staking_key = ax.staking_key
           AND NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id)
  -- CIP-0163 gate (emitted only when expiryEpoch > 0), ahead of the IN chunk:
  WHERE ax.active = 1 AND (ax.expiration_epoch = 0 OR ax.expiration_epoch >= ?)
    AND ax.drep IN (...)
  GROUP BY ax.drep_type, ax.credential_tag, ax.staking_key
) u ON u.credential_tag = a.credential_tag
   AND u.staking_key = a.staking_key
   AND u.drep_type = a.drep_type
WHERE a.active = 1 AND (a.expiration_epoch = 0 OR a.expiration_epoch >= ?)
  AND a.drep IN (...)
GROUP BY a.drep, a.drep_type;
```

### `GetDRepDelegators`

Stake credentials currently delegating their voting power to a DRep — the
`delegators` member of the `GetDRepState` local-state-query result. `drep_type`
distinguishes key (0) from script (1) DRep credentials that share the same
28-byte hash. Results are ordered by `(credential_tag, staking_key)` so the
resulting CBOR set (tag 258) is canonical; cardano clients reject an unsorted
set with a canonicity violation.

```sql
-- Postgres
SELECT a.credential_tag, encode(a.staking_key, 'hex') AS staking_key
FROM account a
WHERE a.drep = decode($1, 'hex')   -- DRep credential hash
  AND a.drep_type = $2             -- 0 key hash, 1 script hash
  AND a.active = true
ORDER BY a.credential_tag, a.staking_key;
```

### `GetAccountDelegationHistory`

Dingo unions all certificate tables that can carry pool delegation and orders
with slot, transaction index, and certificate index. Each row also selects
`tx.slot` (`tx_slot`) and the block hash (`block_hash`, read through
`block_identity` from `tx.block_id`); the Blockfrost adapter
resolves `block_height` from the block store by hash (block numbers are not in
the metadata SQL schema) and derives `block_time` from the slot.

```sql
SELECT *
FROM (
  SELECT sd.added_slot, tx.block_index, c.cert_index, tx.hash AS tx_hash, sd.pool_key_hash,
         tx.slot AS tx_slot,
         (SELECT bi.hash FROM block_identity bi WHERE bi.id = tx.block_id) AS block_hash
  FROM stake_delegation sd
  JOIN certs c ON c.id = sd.certificate_id
  JOIN "transaction" tx ON tx.id = c.transaction_id
  WHERE sd.credential_tag = $1
    AND sd.staking_key = decode($2, 'hex')

  UNION ALL  -- same projection from stake_registration_delegation,
             -- stake_vote_delegation, and stake_vote_registration_delegation
  -- ...
) h
ORDER BY added_slot DESC, block_index DESC, cert_index DESC, tx_hash DESC
LIMIT 50;
```

### `GetAccountRegistrationHistory`

Unions the stake (de)registration certificate tables, tagging each row with an
`action` (`registered` / `deregistered`). Each row additionally selects the
deposit (`deposit_amount` for registrations, the refund `amount` for the legacy
`deregistration` table, a literal `0` for a certificate type that carries no
deposit column at all), `tx.slot` (`tx_slot`), and the block hash
(`block_hash`, read through `block_identity` and resolved to `block_height` by
the adapter as above).

The deposit column is selected raw, without `COALESCE`, so a NULL survives to
the caller as a nil `AccountRegistrationHistoryRow.Deposit` meaning the recorded
deposit is *unknown* — distinct from a recorded zero. A registration records
NULL when its deposit could not be computed at ingest: the certificate index is
absent from the `certDeposits` map that `MetadataStore.SetTransaction` receives,
which is how `ledger.calculateCertificateDeposit` and `internal/node.Backfill`'s
`calculateCertDeposits` report an era with no `CertDepositFunc` or an
`ErrIncompatibleProtocolParams` mismatch. This distinction is
consensus-relevant: `LedgerView.StakeCredentialDeposit` returns the nil
unchanged, and gouroboros' `UtxoValidateValueNotConservedUtxo` refunds a legacy
stake deregistration at the current `KeyDeposit` only when the state reports
absence, treating any non-nil value — including zero — as authoritative.
Recording zero for an unknown deposit therefore refunds zero and fails value
conservation on an otherwise valid transaction. A genuinely recorded zero stays
a non-nil zero, which is the normal case on the devnet, whose
`config/cardano/devnet/shelley-genesis.json` sets `"keyDeposit": 0`. The same
rule as `account_import_baseline.deposit_amount`: substituting today's protocol
parameter for a value the ingest never knew would invent history.

Surfaces with no representation for an unknown deposit render it as `0` and are
unchanged: the Blockfrost account registration-history response and the
`StakeDelegDeposits` local-state query.

`GetLatestAccountRegistrationAtOrBefore(credentialTag, stakingKey, slot, txn)`
returns the single newest row of that same union whose `added_slot` is at or
before `slot`, in the same `added_slot`, `block_index`, `cert_index` order, or
nil when there is none. It wraps the union in a subquery filtered by `added_slot
<= ?` with `LIMIT 1`, so the lookup is one round trip however many events follow
the slot. A `slot` above `math.MaxInt64` is rejected. Like the history it reads,
it does not consult `account_import_baseline`; the `StakeDelegDeposits`
local-state query (`ledger.LedgerState.stakeRegistrationAsOf`) applies the
baseline the way `LedgerView.StakeCredentialDeposit` does, as the latest
registration when it is at least as new as the newest certificate at or before
the queried point.

### `GetAccountsByCredentialAtSlot`

`GetAccountsByCredentialAtSlot(refs, slot, txn)` is
`GetAccountsByCredential(refs, false, txn)` answered as the accounts stood at
`slot`, keyed the same way. It reads each requested account row, inactive ones
included, and keeps the row's `active`, `pool`, `drep` and `drep_type` when its
`added_slot` is at or before `slot`. Every write to those columns stamps
`added_slot`, including the two no certificate records:
`ClearDelegationsToRetiredPool` (POOLREAP), `ClearDanglingDRepDelegations` (the
PV10 HARDFORK rule), and DRep deregistration. A row written after `slot` is
derived instead by `deriveAccountStateAtSlot`, the read-only derivation
`RestoreAccountStateAtSlot` writes back on rollback: certificates at or before
`slot`, the authoritative `account_import_baseline` full-state event, the reap
check, and `account_drep_clear` boundary history. An account that derivation
finds absent at `slot` (created after it with no registration at or before it),
or inactive there, is omitted. `reward` is the balance at `slot` from
`historicalRewards`, the reconstruction historical stake uses: the live balance
less later `account_reward_delta` credits, or the first later withdrawal's
`previous_reward` less the credits between, plus the unfolded credits of a
pending round whose `boundary_slot` is at or before `slot`. The same event
ordering is used by rollback: import baselines win equal-slot ties, while a
same-slot certificate follows and therefore wins a PV10 clear.

### DRep and governance state at a slot

`GetDrepsAtSlot(refs, slot, txn)` returns the given DReps, or every DRep when
`refs` is empty, that were registered at `slot`. A `drep` row whose `added_slot`
is at or before `slot` and that has no `drep_expiry_history` row after it is
exact there and returned as is; any other is derived by `deriveDrepStateAtSlot`,
the read-only derivation `RestoreDrepStateAtSlot` writes back on rollback: the
latest registration, deregistration and update certificates at or before `slot`
for registration and anchor, and the latest `drep_expiry_history` row at or
before it for `last_activity_epoch` and `expiry_epoch`. Every write to
`drep.active` and the anchor stamps `added_slot` except the catch-up reconcile's
`DeactivateDreps`, which falls below the Mithril trust boundary that Acquire
refuses. With no expiry history row at or before `slot`, the same fallback as
rollback applies. `GetDrepRegistrationDepositsAtSlot(refs, slot, txn)` returns,
for each of `refs` (every DRep when empty), the deposit of its latest
registration at or before `slot`, keyed by `models.DrepDepositKey`, in one query
per ref (one in all for the unrestricted form). `GetDRepDelegatorsAtSlot(dreps,
slot, txn)` returns the stake credentials delegating to each of `dreps` (every
DRep when empty) at `slot`, keyed by the DRep's `StakeCredentialRef.MapKey()`,
each list in the ledger's Credential order (script hashes, `credential_tag` 1,
before key hashes, then by `staking_key`): active accounts with `added_slot` at or
before `slot` read from their row, and every account written after it derived by
`deriveAccountStateAtSlot` (see `GetAccountsByCredentialAtSlot`). For named
DReps (deduplicated) only the accounts written after `slot` that could delegate
to one of them are derived: those whose row, import baseline, or a
vote-delegation certificate at or before `slot` names it, the only sources the
derivation takes a DRep from.

`GetGovernanceProposalSetAtSlot(slot, txn)` is `GetGovernanceProposalSet` at
`slot`: proposals with `added_slot` at or before it whose `enacted_slot`,
`governance_proposal_drop.dropped_slot` and `deleted_slot` are null or after
it, in the same order. `GetGovernanceVotesAtSlot(proposalID, slot, txn)`
returns the votes with `added_slot` at or before `slot` and `deleted_slot`
null or after it, each with the `vote` and anchor of its latest
`governance_vote_history` entry at or before `slot`. A vote whose latest entry
at or before `slot` is a deletion entry (`deleted`) is left out, which keeps
the answer right after a recast cleared the row's `deleted_slot`. A vote with
no such entry predates the v22 journal: it is returned with its row's values when they took
effect at or before `slot`, and left out otherwise, since a vote replaced
before the journal after `slot` has no record of its value there.

`DeleteGovernanceVotesForDrep` journals a deletion entry (`deleted` true, the
deleted vote's value, `transition_slot` the deletion slot, no `tx_hash`) for
each vote it soft-deletes. Deletion entries are not casts: the restore of a
vote's value on rollback, `GetGovernanceVotesPage`'s listing and its ranking
columns skip them. The listing reports a cast's `deleted_slot` as the first
deletion entry after it with no later cast before that entry, falling back to
the row's `deleted_slot`. After a rollback a vote whose latest surviving entry
is a deletion entry gets its `deleted_slot` from it, so a recast undone by the
rollback leaves the vote deleted. A deleted vote cast again with an unchanged
value and no transaction position still appends a history entry.

`DeleteGovernanceVotesAfterSlot` discards future history before deleting votes
created after the target or lacking any surviving history. Orphan detection uses
a non-correlated set of non-null history vote IDs, so it does not rescan the
history table per vote when its lookup index is absent. On SQLite, restoration writes only
votes whose value, anchor URL, anchor hash, or update slot differs from the
latest surviving history entry, with null-safe tuple comparison. Numeric values
in the affinity-free anchor hash BLOB column always restore, preserving their
storage classes and floating-point bits even when SQL considers them equal. This also
normalizes older replayed casts and legacy null timestamps while leaving
unaffected votes untouched. Other SQL providers retain full restoration.
Deletion-slot restoration remains independent.

### `GetAccountSumsByCredential`

Backs the Blockfrost account `withdrawals_sum`, `reserves_sum`, and
`treasury_sum` fields. All three totals are reconstructed from rollback-aware
persisted rows rather than stored as running counters:

Each total is one engine-side aggregate over the decimal text column, so no row
stream reaches the caller and the work in Go does not grow with the account's
history. The aggregate cannot overflow: PostgreSQL sums `CAST(amount AS
NUMERIC)`, MySQL `CAST(amount AS DECIMAL(65, 0))`, and SQLite the
arbitrary-precision `dingo_bigint_sum` aggregate the SQLite provider registers
(`database/plugin/metadata/sqlite/bigintsum`; SQLite's own `SUM` raises an
integer-overflow error and `TOTAL` is a float). The result is read back as a
decimal string. The sums run on the caller's transaction; cancelling a read
transaction's context cancels the statements.
The SQLite callbacks consume transient driver arguments before returning and
retain only parsed numeric limbs. The driver can omit its text and blob
argument copies; the aggregate still converts blob bytes to Go strings when
parsing them.

```sql
-- withdrawals_sum
SELECT SUM(CAST(amount AS NUMERIC))
FROM account_reward_delta
WHERE withdrawal = true AND credential_tag = $1 AND staking_key = decode($2, 'hex');

-- reserves_sum (pot = 0) / treasury_sum (pot = 1)
SELECT SUM(CAST(r.amount AS NUMERIC))
FROM move_instantaneous_rewards_reward r
JOIN move_instantaneous_rewards mir ON mir.id = r.mir_id
WHERE mir.pot = $pot AND r.credential_tag = $1 AND r.credential = decode($2, 'hex');
```

A withdrawal is `coin`, so `withdrawals_sum` must total a value in the
`uint64` range and any other total is an error. A MIR reward is `delta_coin`,
so `reserves_sum` and `treasury_sum` are accumulated as signed unbounded values
and are rendered with their sign.

The account route reports `rewards_sum` as `withdrawals_sum` plus
`withdrawable_amount`. A reward balance changes only by credits and
withdrawals, and an account cannot deregister while it holds a balance, so
every credit is either withdrawn or still held. MIR credits land in the same
balance and are counted, as Blockfrost's `rewards_sum` counts instant rewards
alongside reporting them again in `reserves_sum` and `treasury_sum`.

### `GetStakeRegistrationsByCredential`

Stake registration certificate reconstruction uses the full stake credential
identity. `credential_tag` is restored into the returned certificate's
`StakeCredential.CredType`.

```sql
-- Postgres
SELECT
  sr.credential_tag,
  encode(sr.staking_key, 'hex') AS staking_key,
  sr.added_slot
FROM stake_registration sr
WHERE sr.credential_tag = $1
  AND sr.staking_key = decode($2, 'hex')
ORDER BY sr.id DESC;
```

### `GetPool`, `GetPoolRegistrationsAppliedAtSlot`, and Pool History

Pool registration history with certificate order:

```sql
-- Postgres
SELECT
  pr.added_slot,
  t.block_index,
  c.cert_index,
  encode(pr.pool_key_hash, 'hex') AS pool_key_hash,
  pr.pledge,
  pr.cost,
  pr.margin,
  pr.metadata_url
FROM pool_registration pr
JOIN certs c ON c.id = pr.certificate_id
JOIN "transaction" t ON t.id = c.transaction_id
WHERE pr.pool_key_hash = decode($1, 'hex')
ORDER BY pr.added_slot DESC, t.block_index DESC, c.cert_index DESC;
```

Registration in the ledger as of a slot, matching
`GetPoolRegistrationsAppliedAtSlot` with both of its slots equal: a certified
Leios closure's registration ranks at its `leios_transaction_context` slot but
is left out until the slot it was added at. The store call takes the
`added_slot` bound as a second slot, and without one ranks by effective slot
alone.

```sql
WITH ranked AS (
  SELECT pr.*,
    ROW_NUMBER() OVER (
      PARTITION BY pr.pool_key_hash
      ORDER BY COALESCE(lc.slot, pr.added_slot) DESC,
        pr.added_slot DESC,
        COALESCE(t.block_index, 0) DESC,
        COALESCE(c.cert_index, 0) DESC,
        pr.registration_index DESC,
        pr.id DESC
    ) AS rn
  FROM pool_registration pr
  LEFT JOIN certs c ON c.id = pr.certificate_id
  LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
  LEFT JOIN leios_transaction_context lc ON lc.transaction_id = c.transaction_id
  WHERE pr.pool_key_hash = decode($1, 'hex')
    AND COALESCE(lc.slot, pr.added_slot) <= $2
    AND pr.added_slot <= $2
)
SELECT *
FROM ranked
WHERE rn = 1;
```

`GetPoolRetirementsBeforeSlot` returns a pool's `pool_retirement` rows taking
effect before a slot and added at or before an applied slot, newest first, by
pool row id, ranking a certified closure's retirement at its
`leios_transaction_context` slot as the registration reads do. The Blockfrost
transaction pool update listing pairs it with
`GetPoolRegistrationsAppliedAtSlot` to decide whether a registration
certificate updated a registered pool or registered a retired one, bounding
both by the slot of the certificate's own transaction: a closure applied after
it was not in the ledger when it applied, even when its context slot precedes
the certificate's. `GetPool` carries only the latest retirement, which may
postdate the certificate and hide an earlier one that took effect before it.
`GetTransactionLedgerContextSlot` reads a transaction's
`leios_transaction_context` slot; the same listing ranks a certified closure's
certificate at that slot, which its stored registration carries, rather than
at the later slot the closure was applied at.

Current pool state with latest registration and retirement:

```sql
SELECT p.*
FROM pool p
WHERE p.pool_key_hash = decode($1, 'hex');

SELECT pr.*
FROM pool_registration pr
LEFT JOIN certs c ON c.id = pr.certificate_id
LEFT JOIN "transaction" t ON t.id = c.transaction_id
WHERE pr.pool_key_hash = decode($1, 'hex')
ORDER BY pr.added_slot DESC, COALESCE(t.block_index, 0) DESC, COALESCE(c.cert_index, 0) DESC
LIMIT 1;

SELECT r.*
FROM pool_retirement r
LEFT JOIN certs c ON c.id = r.certificate_id
LEFT JOIN "transaction" t ON t.id = c.transaction_id
WHERE r.pool_key_hash = decode($1, 'hex')
ORDER BY r.added_slot DESC,
  CASE WHEN r.certificate_id = 0 THEN 1 ELSE 0 END DESC,
  COALESCE(t.block_index, 0) DESC, COALESCE(c.cert_index, 0) DESC
LIMIT 1;
```

Slot-aware active-pool queries use the same certificate ordering, with one
extra key for synthetic reconcile retirements: `certificate_id = 0`, written by
a Mithril v2 catch-up, sorts ahead of certificate-backed retirements at the same
slot. Such rows have no `certs`/`transaction` join, so without the
`CASE WHEN` key their `COALESCE(..., 0)` values could lose the same-slot
tie-break to a registration, incorrectly keeping the pool active for stake
snapshots and reward inputs.

### Current pool VRF state

`Database.GetPoolVrfState` uses an optional metadata capability to read only the
pool key hash, denormalized VRF key hash, and the latest registration's VRF key
hash. Providers without that capability retain `GetPool(..., true, ...)`.
The SQL stores return those fields in one named query, without hydrating pool
owners, relays, retirements, or unrelated registration fields. This projection
uses the caller's transaction and includes inactive pools.

The latest registration follows the same order as the full pool read: added
slot, transaction block index, certificate index, registration index, and row
ID, all descending. A missing registration remains distinct from a registration
whose VRF field is NULL or empty. Both raw VRF fields are returned unchanged;
the ledger still chooses the registration key first, falls back to the pool row
only for an empty registration key, and rejects malformed nonempty hashes.
Historical cutoff, capture, and effective-epoch queries are separate and retain
their existing contracts. This is a read projection with no schema change.

### `GetPoolVrfKeyHashAtSlot` and `GetPoolEarliestVrfKeyHashAtSlot`

Two lookups over the same rows, differing only in direction, used by header
VRF-key verification to reconstruct the key a stake snapshot froze.

`GetPoolVrfKeyHashAtSlot` returns the **latest** registration at or before a
slot, ordered by `(added_slot, block_index, cert_index)` descending.
`GetPoolEarliestVrfKeyHashAtSlot` returns the **earliest** at or before a slot,
with the same ordering ascending. Both LEFT JOIN `certs` and `"transaction"`,
so a registration synthesized by a Mithril import — which has no `certs` row —
still ranks via `COALESCE(..., 0)`.

The pair exists because cardano-ledger's POOL rule treats a first registration
and a re-registration differently: a first registration is inserted into
`psStakePools` immediately, while a re-registration goes to
`psFutureStakePoolParams` and is merged only after SNAP has run. So the
parameters a snapshot carries are those in force one epoch before its capture,
and the key is resolved at that parameter cutoff with the *latest* lookup. A
pool that first registered inside the captured epoch has no registration at
that cutoff but is nonetheless in `psStakePools`; its key is then resolved with
the *earliest* lookup at or before the capture slot. Earliest rather than
latest, because a pool that also re-registered within that same epoch had the
re-registration deferred, so the snapshot still carries the first one.

A Mithril snapshot import writes a pool's registration (`ImportPool`) stamped
at the import slot, because the snapshot carries only the pool's current
parameters, not the certificate history that produced them. Both historical
lookups filter `added_slot <= slot`, so they cannot reconstruct the VRF key
frozen in a snapshot captured before that anchor. The imported Mark/Set/Go and
active-distribution rows therefore store that key directly in
`pool_stake_snapshot.vrf_key_hash`, and header validation reads it before
registration history. A legacy imported row with no frozen key and no
historical registration fails with
`errVrfKeyRegistrationHistoryUnavailable`; using the current anchor
registration would guess across a possible key rotation.

When the snapshot's PState carries a re-registration staged in
`futurePoolParams` (made in the anchor epoch, not yet promoted), the import
writes two registrations for that pool at the import slot. Stable registration
indexes order the current parameters first and staged parameters second. The
staged row is the pool's latest registration, so the next epoch boundary and a
pool retirement refund read it, and the `pool` row holds its parameters, as
after a live re-registration. The deposit is the same on both rows. Registrations at one slot rank by certificate position, then registration
index, in both the loader of the live UTxO set and its verifier, so the set
holds the staged parameters as the pool's pending registration and the epoch
boundary promotes them. Lookups at
the import slot can resolve current and staged parameters by their index;
electing snapshots do not depend on those rows because they carry their own
key.

### `GetPoolByVrfKeyHash` and `GetFuturePoolByVrfKeyHash`

Backs `LedgerView.IsVrfKeyInUse`, the reverse of the pair above: given a VRF
key hash, find whichever pool currently claims it, respecting the same
`psStakePools`/`psFutureStakePoolParams` deferral instead of the denormalized
`pool.vrf_key_hash` column, which the certificate-application path
(`applyPoolRegistrationCertificate`) always overwrites immediately regardless
of epoch boundary. Reading that column directly let a pool's old VRF key
appear free to a different pool the moment a re-registration was applied, even
though cardano-ledger keeps the old key reserved until the next epoch boundary
merges `psFutureStakePoolParams` into `psStakePools`.

Both methods take the current epoch's start slot (`epochStartSlot`).
`LedgerView.IsVrfKeyInUse` queries `GetPoolByVrfKeyHash` for the effective
owner, then `GetFuturePoolByVrfKeyHash` for the deferred owner when the first
lookup finds none. The shared SQL computes two claim tiers, and each method
selects its own tier:

1. **Effective owner.** The pool whose most recent registration strictly
   before `epochStartSlot` has this key (`pre_boundary_state`), falling back to
   a candidate's first same-epoch registration
   (`first_same_epoch_registration`) when it has none
   before the boundary -- the same first-registration-is-immediate exception
   `GetPoolEarliestVrfKeyHashAtSlot` encodes, needed here so a pool's
   first-ever registration, submitted mid-epoch, still reserves its key
   against every other pool immediately rather than only from the next
   boundary.
2. **Same-epoch claimant.** The pool whose *latest* registration this epoch
   (`added_slot >= epochStartSlot`) names this key
   (`latest_same_epoch_registration`, ranked with the same event ordering as
   `pre_boundary_state`). Consulted only when (1) finds
   nothing. Only the current pending value in `psFutureStakePoolParams`
   reserves a key this way; a key a pool cycled through and then superseded
   within the same epoch (`A -> B -> C`) is freed the moment the later
   registration supersedes it, since it was never placed in `psStakePools`
   and is no longer pending (`B` here becomes free once `C` supersedes it;
   treating every same-epoch registration as still-claimed would refuse a
   legitimate reuse of `B`).
   `IsVrfKeyInUse`'s caller (gouroboros's `validatePoolRegistration`)
   special-cases `owningPool == cert.Operator` by comparing against
   `PoolCurrentState` (the epoch-effective registration). The deferred
   lookup independently keeps only the latest pending registration, so
   superseded deferred keys do not remain reserved.

Both candidate sets are pre-filtered to pool IDs with *any* historical
`pool_registration` row naming the queried key, so the query only walks a
pool's full history when it has ever plausibly held that key.

Each query returns matching pool IDs from its selected tier in `pool_id`
order, not a single winner picked by `LIMIT 1`: a long-
retired pool's own last-ever registration can still satisfy tier 1's
per-candidate effective-key computation (registration history and retirement
are tracked independently, so retiring never rewrites what a pool's
registrations said), so a retired candidate and a different, genuinely active
pool that later re-registered the same, by-then-free key can both appear as
candidates for one lookup. The Go loop tries each ranked candidate in turn and
returns the first one the query already confirms is active, rather than
checking retirement on only whichever candidate a single `ORDER BY ... LIMIT 1`
happened to pick
(`TestGetPoolByVrfKeyHashSkipsRetiredCandidateForActiveOwner`).

Retirement is resolved against `epochStartSlot`'s own epoch (`epoch_bound`), not
the live database tip, via a `pool_active` CTE applied to *both* tiers -- not
only tier 1, since restricting it to tier 1 alone still let a retired pool's
same-epoch registration leak through tier 2 unfiltered. `pool_active` mirrors
`GetActivePoolKeyHashesAtSlot`'s precedence rule (a later registration cancels
an earlier retirement; a retirement whose target epoch is still ahead of
`epoch_bound` has not taken effect), compared against each candidate's own
`effective_reg` row rather than a fresh `<=`-bounded lookup. This exists because
a pool that retires and later submits a fresh registration for a *different* key
un-retires via that new registration -- cardano-ledger treats it as a first
registration, not a deferred re-registration, since the pool had left
`psStakePools` -- and checking retirement against "now" (the earlier
`activePoolOrNil` call this replaced) let that pool's stale, pre-retirement
registration for its *old* key still resolve as active, reporting the old key in
use when the pool no longer held it: this method's own bug class, reintroduced
(`TestGetPoolByVrfKeyHashFreesKeyAfterRetirementThenDifferentKeyReRegistration`).
`epoch_bound` resolves to `NULL`, not an error, when no epoch row covers
`epochStartSlot`; a retirement is then never treated as confirmed-effective,
failing toward "still active" rather than incorrectly freeing a key.

`epochStartSlot` must be pinned once at the start of the validation or query
that calls this, not re-read from a live snapshot on every call:
`LedgerView.epochStartSlot` (see `ledger/view.go`) is set at every real
construction site (`NewView`, `ledgerProcessBlock`, `validateTxCore`,
`ValidateTxWithOverlay`, `EvaluateTx`) from the same snapshot that pins
`committeeEpoch` and `pp` alongside it, for the same reason: a long-running
validation (e.g. evaluating scripts) can span a writer publishing a newer
epoch boundary, and reading it live would let one certificate's deferral
check disagree with another's in the same transaction or block, or with
itself across repeated calls
(`TestLedgerViewIsVrfKeyInUseIgnoresConcurrentSnapshotRepublish`). The pin is
also verified through each real construction site directly rather than only
against a hand-set field on a bare `&LedgerView{}`
(`TestLedgerStateNewViewPinsEpochStartSlot`,
`TestLedgerStateValidateTxPinsEpochStartSlot`,
`TestLedgerStateEvaluateTxPinsEpochStartSlot`).

### `GetPoolsRetiringAtEpoch`

Pools whose effective retirement takes effect at a given epoch, with the reward
account and deposit needed to refund their POOLREAP deposit at the epoch
boundary. A pool is included when, as of the boundary slot, its latest
retirement certificate names the target epoch and has not been cancelled by a
later re-registration (same-slot disambiguation ranks synthetic reconcile
retirements first, then compares `block_index`, then `cert_index`). Like
`GetActivePoolKeyHashesAtSlot`, this query ranks synthetic reconcile
retirements (`certificate_id = 0`) ahead of certificate-backed rows at the same
slot and exempts them from the cancellation clauses. Such a row has no
`certs`/`transaction` join, so its `COALESCE(..., 0)` indices are the lowest
possible and it would otherwise lose every same-slot tie-break to a
certificate-backed row — the opposite of what the ledger state it encodes says,
and the shape `ledgerstate`'s snapshot import writes routinely (`ImportPool`
followed by `RetirePools` at one slot). `GetActivePoolKeyHashesAtSlot`, this
query and `GetPoolKeyHashesRetiredByEpoch` share the ordering for active pool selection,
POOLREAP refunds and Koios parity. The parity suite compares the store query
with an independent SQL fixture using the same ordering.

The `latest_reg` and `latest_ret` rankings cover only the pools that have a
`pool_retirement` row for the target epoch, found through
`idx_pool_retirement_epoch`: a pool whose latest retirement names the epoch
always has such a row, and the ranking still reads all of that pool's history,
so a later retirement or re-registration supersedes as before. The cost follows
the pools retiring at the epoch, not the accumulated certificate history.
`TestGetPoolsRetiringAtEpochMatchesFullHistoryQuery` compares the result with
the unbounded form, including after a rollback.

Ranking those rows does not admit them to boundary refund processing. A
reconcile row carries the catch-up tip as `epoch`/`added_slot`: the boundary
into that same epoch has already passed by the time the row is written, so
`added_slot < $boundarySlot` is false for it, and every later boundary asks for
a different `$epoch`. A reconcile-retired pool therefore still gets no POOLREAP
refund, because its real retirement (or lack of one) was already settled in the
imported snapshot's ledger state — that exclusion now rests on those two
filters alone rather than on the row losing a tie-break, and
`TestGetPoolsRetiringAtEpochSameSlotResolution` pins both halves. The deposit
and reward account come from the latest registration. The refund amount is
`COALESCE(pr.deposit_held, pr.deposit_amount)`, preserving the legacy fallback
for rows that predate migration `v12`. Backends differ only in identifier
quoting (`"transaction"` on SQLite/Postgres, `` `transaction` `` on MySQL).

```sql
WITH latest_reg AS (
  SELECT pr.pool_id, pr.added_slot, pr.reward_account,
    pr.reward_account_credential_tag,
    COALESCE(pr.deposit_held, pr.deposit_amount) AS deposit_held,
    COALESCE(t.block_index, 0) AS blk_idx,
    COALESCE(c.cert_index, 0)  AS cert_idx,
    ROW_NUMBER() OVER (
      PARTITION BY pr.pool_id
      ORDER BY pr.added_slot DESC, COALESCE(t.block_index, 0) DESC, COALESCE(c.cert_index, 0) DESC
    ) AS rn
  FROM pool_registration pr
  LEFT JOIN certs c ON c.id = pr.certificate_id
  LEFT JOIN "transaction" t ON t.id = c.transaction_id
  WHERE pr.added_slot < $boundarySlot
),
latest_ret AS (
  SELECT rt.pool_id, rt.added_slot, rt.epoch,
    CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END AS synthetic_ret,
    COALESCE(t.block_index, 0) AS blk_idx,
    COALESCE(c.cert_index, 0)  AS cert_idx,
    ROW_NUMBER() OVER (
      PARTITION BY rt.pool_id
      ORDER BY rt.added_slot DESC, CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
               COALESCE(t.block_index, 0) DESC, COALESCE(c.cert_index, 0) DESC
    ) AS rn
  FROM pool_retirement rt
  LEFT JOIN certs c ON c.id = rt.certificate_id
  LEFT JOIN "transaction" t ON t.id = c.transaction_id
  WHERE rt.added_slot < $boundarySlot
)
SELECT p.pool_key_hash, lr.reward_account, lr.reward_account_credential_tag,
  lr.deposit_held
FROM pool p
INNER JOIN latest_reg lr  ON lr.pool_id = p.id  AND lr.rn = 1
INNER JOIN latest_ret lrt ON lrt.pool_id = p.id AND lrt.rn = 1
WHERE lrt.epoch = $epoch
  AND NOT (
    lrt.added_slot < lr.added_slot
    OR (lrt.added_slot = lr.added_slot AND lrt.synthetic_ret = 0 AND lrt.blk_idx < lr.blk_idx)
    OR (lrt.added_slot = lr.added_slot AND lrt.synthetic_ret = 0 AND lrt.blk_idx = lr.blk_idx
        AND lrt.cert_idx < lr.cert_idx)
  );
```

The `reward_account` is the 28-byte stake credential stored on the registration,
and `reward_account_credential_tag` distinguishes key-hash vs script-hash reward
credentials when looking up the reward account. Deposit
refunds are applied in `ApplyPoolRetirements` (ledger): the deposit is credited
to the registered, active reward account, or added to `network_state.treasury`
when that account is missing or inactive. Both writes are slot-keyed (the
`account_reward_delta` journal and the boundary `network_state` row), so a
rollback past the boundary reverts them and re-application is deterministic.

### `GetPoolKeyHashesRetiredByEpoch`

Key hashes of pools whose effective retirement had already taken effect by a
given epoch. Same latest-certificate resolution and same cancellation rule as
`GetPoolsRetiringAtEpoch` — a pool is included only when, as of the boundary
slot, its latest certificate is a retirement and no later registration
supersedes it, with the same synthetic-reconcile ranking and the same
`synthetic_ret = 0` exemption on the cancellation clauses — but the epoch
comparison is `<=` rather than `=`, and no registration columns are selected
because no deposit refund is being applied.

The two queries answer different questions. `GetPoolsRetiringAtEpoch` asks
which pools leave at one exact boundary, which is what POOLREAP needs. This one
asks which pools had already left by an epoch, which is what the Koios parity
checker needs when it reaches an epoch long after the node passed it. The
distinction matters because a pool that retired effective epoch 243 is still
departed at 244 and 245, and `= $epoch` matches none of those later epochs.

`pool_registration` and `pool_retirement` are retained for the life of the
database, while the LedgerDB's `pool_stake_snapshot` is pruned to
`currentEpoch - 3` by `Manager.cleanupOldSnapshots` in every storage mode.
That windowing is why this query, and not a pool-set membership read, is the
departure evidence available to an observer running behind the ledger. An API
node's IndexerDB has a separate historical snapshot table, but this query is
still used uniformly rather than branching behavior on storage mode.
Backends differ only in identifier quoting (`"transaction"` on SQLite/Postgres,
`` `transaction` `` on MySQL).

```sql
WITH latest_reg AS (
  SELECT pr.pool_id, pr.added_slot,
    COALESCE(t.block_index, 0) AS blk_idx,
    COALESCE(c.cert_index, 0)  AS cert_idx,
    ROW_NUMBER() OVER (
      PARTITION BY pr.pool_id
      ORDER BY pr.added_slot DESC, COALESCE(t.block_index, 0) DESC, COALESCE(c.cert_index, 0) DESC
    ) AS rn
  FROM pool_registration pr
  LEFT JOIN certs c ON c.id = pr.certificate_id
  LEFT JOIN "transaction" t ON t.id = c.transaction_id
  WHERE pr.added_slot < $boundarySlot
),
latest_ret AS (
  SELECT rt.pool_id, rt.added_slot, rt.epoch,
    CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END AS synthetic_ret,
    COALESCE(t.block_index, 0) AS blk_idx,
    COALESCE(c.cert_index, 0)  AS cert_idx,
    ROW_NUMBER() OVER (
      PARTITION BY rt.pool_id
      ORDER BY rt.added_slot DESC, CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
               COALESCE(t.block_index, 0) DESC, COALESCE(c.cert_index, 0) DESC
    ) AS rn
  FROM pool_retirement rt
  LEFT JOIN certs c ON c.id = rt.certificate_id
  LEFT JOIN "transaction" t ON t.id = c.transaction_id
  WHERE rt.added_slot < $boundarySlot
)
SELECT p.pool_key_hash
FROM pool p
INNER JOIN latest_reg lr  ON lr.pool_id = p.id  AND lr.rn = 1
INNER JOIN latest_ret lrt ON lrt.pool_id = p.id AND lrt.rn = 1
WHERE lrt.epoch <= $epoch
  AND NOT (
    lrt.added_slot < lr.added_slot
    OR (lrt.added_slot = lr.added_slot AND lrt.synthetic_ret = 0 AND lrt.blk_idx < lr.blk_idx)
    OR (lrt.added_slot = lr.added_slot AND lrt.synthetic_ret = 0 AND lrt.blk_idx = lr.blk_idx
        AND lrt.cert_idx < lr.cert_idx)
  );
```

The Koios parity observer calls this store method through `DatabaseSource`.
`poolDepartedAtParamEpoch` uses membership in the result as evidence of
departure and reports a missing K+1 `reward_pool_input` row as the
informational `pool_departed` instead of `dingo_db_missing`.

### `GetMIRCertsInSlotRange`

MIR certificates for the epoch range `[startSlot, endSlot)`, applied at the
epoch boundary as the Shelley INSTANT rule. Distribution certs (`other_pot = 0`)
credit registered reward accounts and debit the source pot in `network_state`;
pot-to-pot transfer certs (`other_pot > 0`) move that amount between treasury
and reserves. Every cert in the range is aggregated before any is applied:
distribution totals count only credentials with a registered, active account,
transfers are folded into the available pot balances, and the boundary writes a
single `network_state` row. If either pot cannot cover its total the boundary is
a no-op rather than an error, so an over-budget cert cannot fail the epoch
rollover on every retry. MIR has no transaction hash to serve as the
`account_reward_delta` discriminator, so the source pot is hashed into a
synthetic one instead: this keeps a reserves credit and a treasury credit to the
same account at one boundary as distinct journal rows, while multiple MIR certs
crediting the same account from the same pot in one boundary fold into a single
row. The fold itself is protocol-era-conditional, matching cardano-ledger's
`InstantaneousRewards` accumulation for each era: additive for protocol major 5
(Alonzo) onward, and replaced by the latest certificate's amount for majors 2-4
(Shelley, Allegra, Mary).

```sql
SELECT mir.id, mir.pot, mir.other_pot, mir.added_slot,
       mirr.credential, mirr.amount
FROM move_instantaneous_rewards mir
LEFT JOIN move_instantaneous_rewards_reward mirr ON mirr.mir_id = mir.id
WHERE mir.added_slot >= $startSlot
  AND mir.added_slot < $endSlot
ORDER BY mir.added_slot ASC, mir.id ASC;
```

### `GetGovernanceProposal` and `GetGovernanceVotes`

Governance proposal and votes:

```sql
-- Postgres
SELECT
  encode(gp.tx_hash, 'hex') AS proposal_tx,
  gp.action_index,
  gp.action_type,
  gv.voter_type,
  gv.voter_credential_tag,
  encode(gv.voter_credential, 'hex') AS voter,
  gv.vote
FROM governance_proposal gp
LEFT JOIN governance_vote gv ON gv.proposal_id = gp.id
WHERE gp.deleted_slot IS NULL
  AND gp.expires_epoch >= $1
ORDER BY gp.proposed_epoch DESC, gp.action_index ASC;
```

Direct proposal lookup:

```sql
SELECT *
FROM governance_proposal
WHERE tx_hash = decode($1, 'hex')
  AND action_index = $2
  AND deleted_slot IS NULL;
```

`ClearGovernanceProposalRatification` is the explicit lifecycle transition
used when a legacy ratified proposal positively fails deterministic ENACT
preflight. It clears only the ratification marker and appends the pending state
to `governance_proposal_ratification_history` in the same transaction, without
changing the general `SetGovernanceProposal` upsert contract (whose nil
lifecycle fields mean "preserve the stored value"):

```sql
UPDATE governance_proposal
SET ratified_epoch = NULL, ratified_slot = NULL
WHERE tx_hash = $1 AND action_index = $2;

INSERT INTO governance_proposal_ratification_history
  (proposal_id, transition_slot, ratified_epoch, ratified_slot)
VALUES ($proposal_id, $boundary_slot, NULL, NULL);
```

Votes for a proposal:

```sql
SELECT *
FROM governance_vote
WHERE proposal_id = $1
  AND deleted_slot IS NULL;
```

Active governance proposals use Dingo's consensus-critical order, which is
Conway's submission order: slot, then the transaction's position in its block
from the `governance_proposal_order` companion table (joined as `gpo` in every
proposal read, `LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id =
governance_proposal.id`), then the action index. `tx_hash` decides between
two transactions only for rows without a recorded position:

```sql
SELECT governance_proposal.*
FROM governance_proposal
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = governance_proposal.id
WHERE expires_epoch >= $1
  AND enacted_epoch IS NULL
  AND expired_epoch IS NULL
  AND deleted_slot IS NULL
ORDER BY proposed_epoch ASC, added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  tx_hash ASC, action_index ASC;
```

`GetGovernanceProposalSet` returns the Conway proposals set that transaction
validation resolves votes, parents, and potential committee members against:

```sql
SELECT gp.*, gpd.dropped_epoch, gpd.dropped_slot, gpo.tx_index
FROM governance_proposal gp
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = gp.id
LEFT JOIN governance_proposal_drop gpd ON gpd.proposal_id = gp.id
WHERE gp.enacted_epoch IS NULL
  AND gpd.dropped_epoch IS NULL
  AND gp.deleted_slot IS NULL
ORDER BY gp.proposed_epoch ASC, gp.added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  gp.tx_hash ASC, gp.action_index ASC;
```

Epoch-boundary replay uses exact epoch/slot lifecycle lookups:

```sql
-- GetEnactedGovernanceProposalsAt(epoch, slot)
SELECT governance_proposal.*
FROM governance_proposal
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = governance_proposal.id
WHERE ratified_epoch IS NOT NULL
  AND enacted_epoch = $1
  AND enacted_slot = $2
  AND deleted_slot IS NULL
ORDER BY ratified_epoch ASC, ratified_slot ASC,
  proposed_epoch ASC, added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  tx_hash ASC, action_index ASC;
```

The per-purpose enacted root lookup returns the newest enacted proposal with
no enacted child of the requested action types at the same epoch boundary.
This makes a same-boundary parent/child chain resolve to its terminal action,
regardless of proposal insertion order:

```sql
SELECT gp.*
FROM governance_proposal AS gp
WHERE gp.action_type IN (<action-type placeholders>)
  AND gp.enacted_epoch IS NOT NULL
  AND gp.deleted_slot IS NULL
  AND NOT EXISTS (
    SELECT 1
    FROM governance_proposal AS child
    WHERE child.parent_tx_hash = gp.tx_hash
      AND child.parent_action_idx = gp.action_index
      AND child.action_type IN (<same action-type placeholders>)
      AND child.enacted_epoch = gp.enacted_epoch
      AND child.enacted_slot = gp.enacted_slot
      AND child.deleted_slot IS NULL
  )
ORDER BY gp.enacted_epoch DESC, gp.enacted_slot DESC, gp.id DESC
LIMIT 1;
```

The action-type list is bound for both the candidate and child predicates, so
actions from another governance purpose cannot advance this root.

A ledger-state import writes one synthetic enacted row (`added_slot` 0) for
each non-null per-purpose root in the snapshot, then re-reads every one and
fails the import unless it is a row with `enacted_epoch` set that
`GetLastEnactedGovernanceProposal` returns as that purpose's current root.
Its `enacted_epoch` is the snapshot's epoch, not the root's enactment, so
the MCP `get_governance_proposal` read through the LedgerDB lists and
filters it as enacted without printing an epoch.
A resumed import whose governance phase is already checkpointed re-parses the
snapshot and runs the same check. A
database with a `mithril_ledger_slot` sync-state row is Mithril-bootstrapped;
at startup and at each epoch boundary such a database must have an enacted
root for every chained purpose whose active proposals name a parent that is
neither an active proposal nor a stored row, otherwise startup or the
boundary fails with `ErrMissingEnactedRoot`. Genesis-synced databases keep
skipping such proposals.

```sql
-- GetExpiredGovernanceProposalsAt(epoch, slot)
SELECT *
FROM governance_proposal
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = governance_proposal.id
WHERE expired_epoch = $1
  AND expired_slot = $2
  AND enacted_epoch IS NULL
  AND deleted_slot IS NULL
ORDER BY proposed_epoch ASC, added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  tx_hash ASC, action_index ASC;
```

Marking a proposal expired (`expired_epoch`/`expired_slot`) never itself refunds
the deposit: cardano-ledger drops an expired action, and returns its deposit,
one full epoch after marking it expired -- the same one-epoch delay
ratification has before enactment. `governance_proposal_drop` is a companion
table (not columns on `governance_proposal`) recording when that drop actually
happened, keyed by `proposal_id`:

```sql
-- GetExpiredAwaitingDropGovernanceProposals(epoch): proposals expired in a
-- prior epoch whose deposit has not yet been returned. The `expired_epoch <
-- $1` bound is the one-epoch delay itself, not a restatement of the caller's
-- step order: a boundary reprocessed after a commit crash reruns this query
-- against expiries the first pass already wrote, and an unbounded predicate
-- would refund them in the epoch that expired them.
SELECT gp.*, gpd.dropped_epoch, gpd.dropped_slot, gpo.tx_index
FROM governance_proposal gp
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = gp.id
LEFT JOIN governance_proposal_drop gpd ON gpd.proposal_id = gp.id
WHERE gp.expired_epoch < $1
  AND gpd.dropped_epoch IS NULL
  AND gp.deleted_slot IS NULL
ORDER BY gp.proposed_epoch ASC, gp.added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  gp.tx_hash ASC, gp.action_index ASC;

-- GetDroppedGovernanceProposalsAt(epoch, slot): epoch-boundary replay lookup,
-- mirroring GetEnactedGovernanceProposalsAt/GetExpiredGovernanceProposalsAt.
SELECT gp.*, gpd.dropped_epoch, gpd.dropped_slot, gpo.tx_index
FROM governance_proposal gp
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = gp.id
LEFT JOIN governance_proposal_drop gpd ON gpd.proposal_id = gp.id
WHERE gpd.dropped_epoch = $1
  AND gpd.dropped_slot = $2
  AND gp.deleted_slot IS NULL
ORDER BY gp.proposed_epoch ASC, gp.added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  gp.tx_hash ASC, gp.action_index ASC;
```

### `GetGovernanceProposalsRefundedAt`

Returns the proposals whose deposit was returned when an epoch began: enacted at
the epoch (with a ratified epoch) or dropped at it, excluding soft-deleted rows.
Unlike the boundary replay lookups it reads by epoch alone, for the Koios parity
check, which has no boundary slot to name; each row carries its own
`enacted_slot` or `dropped_slot`.

```sql
SELECT gp.*, gpd.dropped_epoch, gpd.dropped_slot, gpo.tx_index
FROM governance_proposal gp
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = gp.id
LEFT JOIN governance_proposal_drop gpd ON gpd.proposal_id = gp.id
WHERE ((gp.ratified_epoch IS NOT NULL AND gp.enacted_epoch = $1)
       OR gpd.dropped_epoch = $1)
  AND gp.deleted_slot IS NULL
ORDER BY gp.proposed_epoch ASC, gp.added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  gp.tx_hash ASC, gp.action_index ASC;
```

### `GetChildGovernanceProposals`

Used during the Conway epoch boundary orphan sweep (`removeOrphanedProposals`).
Returns all active proposals that reference a given enacted or expired proposal
as their parent. The composite index `idx_gov_proposal_parent` on
`(parent_tx_hash, parent_action_idx)` makes this lookup O(children) rather than
O(table).

```sql
SELECT *
FROM governance_proposal
LEFT JOIN governance_proposal_order gpo ON gpo.proposal_id = governance_proposal.id
WHERE parent_tx_hash = $1
  AND parent_action_idx = $2
  AND enacted_epoch IS NULL
  AND expired_epoch IS NULL
  AND deleted_slot IS NULL
ORDER BY proposed_epoch ASC, added_slot ASC,
  CASE WHEN gpo.tx_index IS NULL THEN 0 ELSE 1 END ASC, gpo.tx_index ASC,
  tx_hash ASC, action_index ASC;
```

The sweep is transitive (BFS): each orphaned proposal is itself used as a seed
to find its own children, continuing until the graph is exhausted. Orphaned
proposals are marked with `expired_epoch`/`expired_slot` at the boundary slot so
the existing slot-based rollback path in `DeleteGovernanceProposalsAfterSlot`
reverts them cleanly.

Which tick returns an orphan's deposit depends on why it was removed, because
cardano-ledger unions the enacted action with the siblings its enactment removed
and returns all of those deposits in one tick, while an expired action is
removed a tick after it was flagged:

- Removed because a competing sibling enacted: refunded in the enacting tick,
  alongside the winner's own deposit, and stamped into
  `governance_proposal_drop` at that boundary so the drop step does not return
  it again.
- Removed as the descendant subtree of a naturally expired action: marked
  expired only, and refunded one epoch later alongside its expired ancestor. The
  drop step sweeps the dropped action's remaining subtree again with an
  immediate refund, because children proposed while the action was expired but
  still a member leave the proposals set with it.

A proposal reachable both ways takes the enactment tick, which is when
cardano-ledger would have removed it.

### `GetPParams`, `GetPParamUpdates`, and `GetTip`

```sql
SELECT *
FROM pparams
WHERE epoch <= $1
  AND era_id = $2
ORDER BY epoch DESC, id DESC
LIMIT 1;
```

```sql
-- For epoch 0, use WHERE epoch = 0. For later epochs:
SELECT *
FROM pparam_update
WHERE epoch IN ($1, $1 - 1)
ORDER BY id DESC;
```

Enactment and the forward forecast query this by the epoch the proposals are
for and keep only rows whose `epoch` equals it. To enact the parameters for
epoch `E` (the `E-1 -> E` boundary), the caller passes `E-1`
(`ComputeAndApplyPParamUpdates`/`ApplyPParamUpdates` compute it internally as
`epoch-1` from the target epoch; `ForecastPParamUpdates` likewise), because a
proposal for epoch `e` is enacted as epoch `e+1`'s parameters.
`selectClassicPParamUpdate` then follows the reference `votedFuturePParams`
and `updatePpup`: a row outside the reference domain, or carrying a cost
model that epoch `E-1`'s protocol version rejects, is refused and skipped, as
the reference would have rejected its transaction; each genesis key's vote is
its latest remaining row in (`added_slot`, `id`) order; rows added before epoch
`E-1` began (proposals carried over from `E-2`) are all discarded when any
key's latest remaining carried-over row proposes a protocol version that
cannot follow epoch `E-1`'s, which is the only case that reads the `epoch` row
for `E-1`; votes are grouped by decoded update value, not by CBOR bytes; and
exactly one value must reach `updateQuorum`, with the result keeping
`maxTxSize + maxBlockHeaderSize < maxBlockBodySize`. Otherwise nothing is
enacted.

```sql
SELECT *
FROM tip
WHERE id = 1;
```

### `GetDatum` and `GetScript`

```sql
SELECT *
FROM datum
WHERE hash = decode($1, 'hex');
```

```sql
SELECT *
FROM script
WHERE hash = decode($1, 'hex');
```

MySQL shape of the same byte filters:

```sql
SELECT HEX(t.hash) AS tx_hash, t.slot, t.block_index
FROM address_transaction atx
JOIN `transaction` t ON t.id = atx.transaction_id
WHERE atx.payment_key = UNHEX(?)
  AND atx.credential_tag = ?
  AND atx.staking_key = UNHEX(?)
ORDER BY t.slot DESC, t.block_index DESC, t.id DESC
LIMIT 50;
```
# Historical replay withdrawals

The IndexerDB writer replays historical withdrawal transactions with
`DebitWithdrawals` enabled, so a replayed withdrawal debits `account.reward`
and one above the balance fails with `ErrRewardWithdrawalExceedsBalance`, as on
the live path. Only an ingest without `DebitWithdrawals` records the withdrawal
without debiting or checking the balance.

# Spent UTxO rows and rollback

`TruncateAfterSlot` restores spent UTxOs with an update.
Before a rollback marks retained spent UTxOs live again, it fills any missing
`utxo_address` identity from their retained output CBOR.
The address restoration and unspend update share the rollback transaction.
Unary-plus row-ID expressions prevent SQLite from choosing a row-ID-ordered
history walk to satisfy the batch limit, while preserving ascending-ID
pagination. An available deleted-slot index can bound the lookup to the
rollback range. Without those optional indexes, the query remains correct but
scans the retained table. The query does not name an index, so a deferred index
rebuild does not cause a missing-index error. Other SQL dialects keep their
existing query shape.

# Trusted batch commit ordering

`ledger.LedgerState.ApplyTrustedBatch` commits an externally supplied batch of
trusted blocks in two steps. The blocks are first stored in the primary chain
through blob-only transactions, because UTxO and transaction rows hold
`CborOffset` references into the stored block CBOR. The batch's effects then
commit in one coordinated transaction, which also advances the metadata tip.
An epoch boundary inside the batch adds the epoch-rollover transaction and a
second block-apply transaction after it.

A failure between the two steps leaves blocks in the blob store above the
metadata tip. They are tolerated: a retry from the unchanged metadata tip
reuses the blocks the chain already holds, and startup orphan cleanup treats
them like any other blob-ahead state.

# At-tip recovery repair

At-tip validation recovery can explicitly run the metadata rollback sweep
against the current durable tip when a failed block may have left spent UTxOs
or other speculative rows above it. The first repair restores those rows;
retries of the same failure reuse the repaired state instead of repeating the
full sweep. Ordinary same-tip rollback remains a no-op.

# Koios parity cache significant counts

The Koios parity observer keeps its own SQLite reference cache, separate from
Dingo's databases.
Its `check_epoch_status` table stores `significant_mismatch_count` alongside
`mismatch_count`, plus `aggregate_significant_mismatch_count` and
`account_significant_mismatch_count`. Significant counts exclude informational
categories using the same classifier as the epoch verdict. An aggregate-only
upsert retains the stored account count and recomputes the merged count.

Opening an older cache adds and backfills these columns in one transaction from
stored `check_mismatches` categories and scopes. Total counts and mismatch rows
are preserved. Reopening an upgraded cache does not rerun the backfill. Observer
retry selection uses the ERROR status of its own phase even when Koios reference
timestamps have not changed, allowing a later check to observe newly committed
Dingo state. New work is still selected by Koios reference freshness
(`GetEpochsNeedingCheck`). Fetch/check errors update
only the failed queue's persisted status. The other queue's verdict, check
timestamp, comparison counts, pool metadata, mismatch evidence, and Koios
reference rows remain intact. This makes retries survive reopening the cache
even when a previous PASS reference is still fresh. An error before any
comparison creates an unchecked row, keeping the initial aggregate comparison
eligible for freshness-based startup selection.

Flattened Conway certificate snapshots classify nonempty stake-account and
DRep maps by their value encodings. Empty DState maps do not claim a DRep
registry, and resignation maps cannot create DRep rows. Imported pool block
counts reject a recorded empty Mithril boundary; only an absent boundary
means no snapshot was imported.

### Local Leios signing state

`leios-signing-state` in the node data directory holds operational BLS voting
history, outside ledger metadata and LeiosDB. Each canonical network identity
and BLS public key maps to one fixed-size state file and one lock file. The
network identity takes any genesis hash the configuration omits from the
database's node settings, so a restart without a genesis file keeps the same
state path. State
contains a version, identity digest, latest election slot and announcing
ranking block hash, followed by a checksum. It retains no per-vote history.
A vote plan reserves all selected credentials before signing any of them.
Replacement files sync before rename with at most four writes in flight, then
one directory sync confirms the batch. Operating-system file locks acquired
in credential order prevent concurrent store writes; contention fails closed.
A corrupt record, a state pathname that is a symlink or not a regular file,
or a failed durability step refuses local signing. Directory
flushes are strict even on filesystems where ordinary snapshots permit a
best-effort fallback. An identical message may be signed again after restart;
a conflicting same-slot message or an earlier election is refused.

These files must not be pruned with chain data or restored from a snapshot.
Live restore preserves the current node's files in both the new data directory
and the old directory retained for rollback. Replaying or truncating the ledger
cannot lower a credential's signing floor. Old credentials retain their fixed
record so reactivating a former key does not forget its signing decisions.
