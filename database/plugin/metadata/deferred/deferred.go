// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package deferred holds the bulk-load deferred-index manifest.
//
// The parent metadata package owns the DeferredIndexManager
// interface that callers type-assert against. This package owns the
// data: what to drop, what to rebuild, and the sync_state key that
// records crash-recovery state.
package deferred

// Index is one entry in the deferred-index manifest. Each entry
// names an index that is safe to drop while the database is in
// bulk-load mode (Mithril sync ledger-state import, immutable blob
// load, API-mode historical metadata backfill, or trusted immutable
// replay by dingo load) and rebuild before the database is marked ready.
//
// The manifest deliberately excludes:
//
//   - Primary keys (autoincrement IDs).
//   - Unique indexes that back ON CONFLICT clauses used during
//     import (e.g. utxo.idx_utxo_tx_id_output_idx,
//     asset_identity.(policy_id, name), datum.hash, script.hash,
//     certs.uniq_tx_cert). transaction.hash is one for every import but the
//     IndexerDB writer's catch-up, so it is in HashIndexes instead.
//   - Indexes on resume-checkpoint tables
//     (import_checkpoint.import_key, backfill_checkpoint.phase).
//   - The utxo (tx_id, output_idx) lookup index, required to
//     resolve transaction inputs during backfill UTxO spending.
//   - Indexes used by per-row import predicates. Replay cleanup indexes
//     can be deferred only when fresh transaction IDs skip cleanup and
//     the indexes are restored before rollback/API traffic.
//   - Cross-row uniqueness constraints used by ledger-state import
//     (pool_stake_snapshot, reward_snapshot, reward_pool_input,
//     network_state, account.staking_key, drep.credential, etc.).
//
// Adding a new index to the versioned metadata schema requires deciding its
// bulk-load behavior at the same time:
//
//  1. Does any import path (ledger-state import, immutable blob
//     load, backfill block replay) rely on the index for an ON
//     CONFLICT target, FK enforcement, constraint lookup, or a
//     per-row predicate that runs on every inserted row? If yes,
//     leave it out of the manifest. Replay cleanup may be deferred
//     only when fresh IDs skip it and the index is restored before
//     rollback/API traffic.
//  2. Does the index only serve API/query/rollback paths that do
//     not run during bulk import or trusted immutable replay? If yes, add it here.
//  3. Composite indexes share state with their constituent columns. If a field
//     has both a deferrable single-column query index and a protected composite
//     unique index, give the single-column index an explicit name and list that
//     name here instead of the field.
//  4. Taking an index back out of the manifest means adding it to
//     Retained. Deleting the entry alone leaves it missing on every
//     database an older binary had already dropped it from.
//
// See deferred_test.go for manifest invariants.
type Index struct {
	// Name is the explicit index name in the versioned schema.
	Name string
	// Table is the SQL table name.
	Table string
	// Columns is the ordered SQL column list.
	Columns []string
	// Where, when set, makes the index partial: a predicate over plain
	// column names that the rebuild appends as the index's WHERE clause.
	// MySQL has no partial indexes and builds the full index instead.
	Where string
	// Unique makes the rebuild create a unique index, so it fails when the
	// rows written without the index repeat a key.
	Unique bool
	// Notes documents why this index is safe to defer. Surfaces
	// in the manifest test failure message when the
	// classification is questioned.
	Notes string
	// Critical marks indexes that a live API query or the rollback
	// path filters on, so serving degrades while one is missing.
	// The MCP maintenance status reports a missing critical index
	// apart from the lazy remainder.
	//
	// Criteria for Critical=true:
	//   - Any WHERE predicate on the index column used by a live
	//     API query path (blockfrost, utxorpc, ledger queries).
	//   - Any WHERE predicate used by the rollback path
	//     (DeleteXAfterSlot), since rollbacks can occur as soon
	//     as live sync resumes.
	//   - The child column of any ON DELETE CASCADE foreign key
	//     whose parent rows the rollback path deletes. SQLite
	//     enforces such a cascade with an implicit
	//     DELETE FROM child WHERE fk_column = ? per deleted parent
	//     row, so without the child index each parent row scans the
	//     whole child table. EXPLAIN QUERY PLAN of the parent
	//     statement does not show it.
	//
	// Everything else is lazy: FK reverse-lookups no cascade
	// depends on, other witness/redeemer secondary indexes, and any
	// column that is only SELECTed or SET but never filtered.
	Critical bool
}

// SyncStateKey is the sync_state row that marks an in-flight (or
// interrupted) deferred-index drop/rebuild cycle. The value is the
// string "true" while the rebuild is outstanding and is removed
// once every manifest entry is present.
const SyncStateKey = "metadata_indexes_pending"

// SyncStateValue is the literal sync_state value written while a
// drop/rebuild cycle is outstanding.
const SyncStateValue = "true"

// HashSyncStateKey is the sync_state row that is set while the HashIndexes are
// dropped. A store opened with it set resolves the identity rows without them.
const HashSyncStateKey = "metadata_hash_indexes_pending"

// HashIndexes are the unique indexes keyed by random hashes. Only the
// IndexerDB writer drops them, while it replays blocks older than Dijkstra:
// it resolves its rows from an in-memory map of the live outputs and inserts
// identity rows without a conflict clause. Every other import keeps them,
// because it relies on ON CONFLICT (hash). A full rebuild creates them.
var HashIndexes = []Index{
	{
		Name: "idx_transaction_hash", Table: "transaction",
		Columns: []string{"hash"}, Unique: true, Critical: true,
		Notes: "Transaction lookup by hash",
	},
	{
		Name: "idx_block_identity_hash", Table: "block_identity",
		Columns: []string{"hash"}, Unique: true, Critical: true,
		Notes: "Block lookup by hash",
	},
}

// Manifest is the canonical list of metadata-store indexes that are
// dropped before bulk load and rebuilt before the database is
// marked ready.
//
// The list is intentionally conservative: it targets the heaviest
// write paths (utxo, transaction, asset, datum, witness,
// certs/redeemer secondary indexes) where API backfill spends the
// bulk of its time.
//
// Order matters at rebuild time only as a logging convenience;
// SQLite builds each index in a single statement and does not
// benefit from re-ordering.
var Manifest = []Index{
	{
		Name: "idx_utxo_payment_key", Table: "utxo",
		Columns: []string{"payment_key"},
		Notes:   "API address lookup", Critical: true,
	},
	{
		Name: "idx_utxo_staking_key", Table: "utxo",
		Columns: []string{"staking_key"},
		Where:   "staking_key IS NOT NULL",
		Notes:   "API stake lookup", Critical: true,
	},
	{
		Name: "idx_utxo_added_slot", Table: "utxo",
		Columns: []string{"added_slot"},
		Notes:   "Rollback range scan", Critical: true,
	},
	// The spender column's foreign key to transaction(id) needs this index so
	// that deleting a transaction row does not scan utxo_spend.
	{
		Name: "idx_utxo_spend_spender_tx_id", Table: "utxo_spend",
		Columns: []string{"spender_tx_id"},
		Notes: "Consumer transaction lookup, rollback and " +
			"foreign key child index", Critical: true,
	},
	// idx_utxo_staking_amount is deliberately NOT deferred.
	// FlushBatch -> refreshRewardLiveStakeAggregates runs a per-credential
	// live UTxO SUM (WHERE credential_tag = ? AND staking_key = ? AND the
	// output has no spend row) on every API-mode backfill batch. With this index
	// dropped each of those SUMs is a full scan of the growing utxo table,
	// making the backfill quadratic: measured on preview, throughput
	// collapsed from ~1700 to ~4 blocks/sec by 3% progress. The one-shot
	// RebuildRewardLiveStake at the end of ledger-state import tolerates a
	// missing index (single full scan), but the per-batch incremental
	// refresh cannot.
	{
		Name: "idx_applied_transaction_block_id", Table: "applied_transaction",
		Columns: []string{"block_id", "block_index"},
		Notes:   "Block transaction grouping in block order", Critical: true,
	},
	{
		Name: "idx_asset_holding_asset_id", Table: "asset_holding",
		Columns: []string{"asset_id"},
		Notes:   "Holders and history of one asset", Critical: true,
	},
	{
		Name: "idx_pool_opcert_sequence_pool_sequence", Table: "pool_opcert_sequence",
		Columns: []string{"pool_key_hash", "sequence"},
		Notes:   "Latest operational-certificate counter lookup", Critical: true,
	},
	{
		Name:    "idx_datum_added_slot",
		Table:   "datum",
		Columns: []string{"added_slot"},
		Notes:   "Datum rollback scan",
	},
	{
		Name:    "idx_certs_block_hash",
		Table:   "certs",
		Columns: []string{"block_hash"},
		Notes:   "Block certificate lookup",
	},
	{
		Name:    "idx_certs_certificate_id",
		Table:   "certs",
		Columns: []string{"certificate_id"},
		Notes:   "Certificate reverse lookup",
	},
	{
		Name: "idx_certs_slot", Table: "certs", Columns: []string{"slot"},
		Notes: "Certificate rollback scan", Critical: true,
	},
	{
		Name:    "idx_certs_cert_type",
		Table:   "certs",
		Columns: []string{"cert_type"},
		Notes:   "Certificate type filter",
	},
	// These indexes only serve API queries, rollback, or replay cleanup. The
	// batched import skips replay cleanup for fresh IDs and restores critical
	// indexes before the database accepts API or rollback traffic.
	{
		Name: "idx_address_transaction_slot", Table: "address_transaction",
		Columns: []string{"slot"},
		Notes:   "Address history rollback and slot lookup", Critical: true,
	},
	{
		Name: "idx_addr_tx_stake_position", Table: "address_transaction",
		Columns: []string{
			"credential_tag", "staking_key", "slot", "tx_index", "payment_key",
		},
		Notes: "Stake-credential address history lookup", Critical: true,
	},
	{
		Name: "idx_addr_tx_payment_position", Table: "address_transaction",
		Columns: []string{"payment_key", "slot", "tx_index", "transaction_id"},
		Notes:   "Payment-credential address history page", Critical: true,
	},
	// Keyed by an address or a script hash, which arrive in random order, so
	// each backfill insert would dirty an unrelated leaf page. None is a
	// conflict target or read by backfill's write path: utxo_address,
	// redeemer_script and redeemer_data conflict on their primary keys and are
	// cleared by transaction id or utxo id, which the primary key leads with.
	// All serve API reads, so they are rebuilt before the API reports ready.
	{
		Name: "idx_utxo_address_order", Table: "utxo_address",
		Columns: []string{
			"address", "slot", "block_index", "output_idx", "tx_id",
		},
		Notes: "Address UTxO page order", Critical: true,
	},
	{
		Name: "idx_redeemer_script_position", Table: "redeemer_script",
		Columns: []string{"script_hash", "slot", "tx_index", "tag", "index"},
		Notes:   "Script redeemer count and listing", Critical: true,
	},
	{
		Name: "idx_redeemer_data_hash", Table: "redeemer_data",
		Columns: []string{"hash"},
		Notes:   "Datum lookup by redeemer data hash", Critical: true,
	},
	{
		Name: "idx_asset_mint_burn_slot", Table: "asset_mint_burn",
		Columns: []string{"slot"},
		Notes:   "Mint/burn history rollback", Critical: true,
	},
	{
		Name: "idx_asset_mint_burn_fingerprint", Table: "asset_mint_burn",
		Columns: []string{"fingerprint"},
		Notes:   "Mint/burn fingerprint index",
	},
	{
		Name: "idx_asset_mint_burn_lookup", Table: "asset_mint_burn",
		Columns: []string{"policy_id", "name", "slot"},
		Notes:   "Mint/burn history query", Critical: true,
	},
	{
		Name:    "idx_redeemer_index",
		Table:   "redeemer",
		Columns: []string{"index"},
		Notes:   "Redeemer index lookup", Critical: true,
	},
	{
		Name:    "idx_redeemer_tag",
		Table:   "redeemer",
		Columns: []string{"tag"},
		Notes:   "Redeemer tag filter", Critical: true,
	},
	{
		Name:    "idx_key_witness_type",
		Table:   "key_witness",
		Columns: []string{"type"},
		Notes:   "Witness type filter", Critical: true,
	},
	{
		Name:    "idx_witness_scripts_script_hash",
		Table:   "witness_scripts",
		Columns: []string{"script_hash"},
		Notes:   "Script hash lookup", Critical: true,
	},
	{
		Name:    "idx_witness_scripts_type",
		Table:   "witness_scripts",
		Columns: []string{"type"},
		Notes:   "Script type filter", Critical: true,
	},
	{
		Name:    "idx_transaction_metadata_label_slot",
		Table:   "transaction_metadata_label",
		Columns: []string{"slot"},
		Notes:   "Metadata label rollback", Critical: true,
	},
	{
		Name:    "idx_transaction_metadata_label_label",
		Table:   "transaction_metadata_label",
		Columns: []string{"label"},
		Notes:   "Metadata label query", Critical: true,
	},
	{
		Name:    "idx_transaction_metadata_label_label_slot",
		Table:   "transaction_metadata_label",
		Columns: []string{"label", "slot", "transaction_id"},
		Notes:   "Metadata label page order", Critical: true,
	},
	{
		Name:    "idx_reward_stake_input_cred_epoch",
		Table:   "reward_stake_input",
		Columns: []string{"credential_tag", "staking_key", "epoch"},
		Notes: "Per-account stake history API only; no import, replay or " +
			"rollback path filters on it",
		Critical: true,
	},
	// Each epoch of a replay inserts about a million rows into this index at
	// random positions among every earlier epoch's rows, so keeping it
	// resident makes the epoch-boundary reward writes grow with the history.
	// Only the reward history API reads folded rows through it. Every read a
	// replay issues by credential asks for unfolded rows and is served by the
	// partial idx_reward_account_output_credential_unfolded, which is
	// deliberately NOT deferred. MySQL has no partial index, so it never drops
	// this one (see CanDropIndex).
	{
		Name:  "idx_reward_account_output_credential_epoch",
		Table: "reward_account_output",
		Columns: []string{
			"credential_tag", "staking_key", "epoch", "pool_key_hash",
			"reward_type",
		},
		Notes: "Reward history API and folded-credit reads only; replay " +
			"credential reads use the partial unfolded index",
		Critical: true,
	},
	{
		Name:    "idx_script_type",
		Table:   "script",
		Columns: []string{"type"},
		Notes:   "Script type index",
	},
}

// Retained names the indexes deliberately excluded from Manifest because an
// import path's own predicates need them resident during bulk load.
//
// Removing an entry from Manifest does not restore it on databases already on
// disk. A shipped binary whose manifest still held the entry drops it at the
// start of a bulk-load cycle and recreates it only in the full rebuild, so a
// database interrupted inside that window -- a multi-hour Mithril backfill
// -- still has the index missing. The newer binary's
// BuildDeferredIndexes no longer carries the entry, and the versioned
// migration that created it is already recorded complete, so
// CREATE INDEX IF NOT EXISTS never runs again: the full-table scan the
// exclusion exists to prevent becomes permanent.
//
// The drop and full-rebuild paths therefore create any absent entry here
// before touching the manifest, which repairs such a database at the start of
// the next cycle -- including the cycle the operator starts by upgrading to
// the binary that carries the exclusion. Entries already present cost one
// catalog lookup each.
var Retained = []Index{
	{
		Name:  "idx_utxo_staking_amount",
		Table: "utxo",
		Columns: []string{
			"credential_tag",
			"staking_key",
			"amount",
		},
		Where: "staking_key IS NOT NULL",
		Notes: "Per-batch live-stake SUM during API-mode backfill",
	},
	// The epoch engine sums an epoch's transaction fees by slot range at every
	// epoch boundary of a replay. Without this index each boundary scans all
	// of applied_transaction. Slots only grow, so a new row lands at the end
	// of the index and keeping it resident costs no random page writes.
	{
		Name:    "idx_applied_transaction_slot",
		Table:   "applied_transaction",
		Columns: []string{"slot"},
		Notes:   "Epoch fee sum by slot range and rollback range scan",
	},
	// The epoch engine counts an epoch's blocks per pool by slot range at
	// every reward-update boundary of a replay, one row per block. Without
	// this index each boundary scans all of pool_opcert_sequence. Slots only
	// grow, so a new row lands at the end of the index.
	{
		Name:    "idx_pool_opcert_sequence_slot",
		Table:   "pool_opcert_sequence",
		Columns: []string{"slot"},
		Notes:   "Epoch block count by slot range and rollback range scan",
	},
	// SetTransaction clears these tables by transaction_id on each write, so
	// their lookup indexes must remain resident while API backfill grows them.
	{
		Name:    "idx_key_witness_transaction_id",
		Table:   "key_witness",
		Columns: []string{"transaction_id"},
		Notes:   "SetTransaction witness cleanup",
	},
	{
		Name:    "idx_witness_scripts_transaction_id",
		Table:   "witness_scripts",
		Columns: []string{"transaction_id"},
		Notes:   "SetTransaction witness cleanup",
	},
	{
		Name:    "idx_redeemer_transaction_id",
		Table:   "redeemer",
		Columns: []string{"transaction_id"},
		Notes:   "SetTransaction witness cleanup",
	},
	{
		Name:    "idx_plutus_data_transaction_id",
		Table:   "plutus_data",
		Columns: []string{"transaction_id"},
		Notes:   "SetTransaction witness cleanup",
	},
	{
		Name:    "idx_address_transaction_transaction_id",
		Table:   "address_transaction",
		Columns: []string{"transaction_id"},
		Notes:   "SetTransaction address cleanup",
	},
	{
		Name:    "idx_certs_transaction_id",
		Table:   "certs",
		Columns: []string{"transaction_id"},
		Notes:   "SetTransaction certificate cleanup",
	},
}
