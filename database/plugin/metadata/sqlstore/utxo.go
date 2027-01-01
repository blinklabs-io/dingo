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

//nolint:gosec // SQL INTEGER mappings preserve the existing unsigned domain API.
package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// utxoRowColumns lists the columns utxoRow scans. The table stores the
// producer's transaction row id and the spend, if any, is the utxo_spend row
// utxoSpendJoin makes available as s, so a statement selecting these columns
// joins it; a live output has no spend row and reports slot 0. The hashes
// every reader reports are projected from the transaction table by row id.
const utxoRowColumns = "utxo.tx_id, " +
	`(SELECT p.hash FROM "transaction" AS p WHERE p.id = utxo.tx_id) ` +
	"AS tx_hash, utxo.collateral_return_for_tx_id, s.spender_tx_id, " +
	`(SELECT spender.hash FROM "transaction" AS spender ` +
	`WHERE spender.id = s.spender_tx_id) AS spent_at_tx_hash, ` +
	utxoPaymentKeyExpr + " AS payment_key, " + utxoStakingKeyExpr +
	" AS staking_key, utxo.credential_tag, " +
	utxoDatumHashExpr + " AS datum_hash, utxo.id, utxo.added_slot, " +
	"COALESCE(s.slot, 0), " +
	"utxo.amount, utxo.output_idx, utxo.payment_script"

// storesUtxoAssets reports whether output asset rows are maintained. Core
// storage mode reads output values from the stored CBOR, so it keeps none.
func (s *Store) storesUtxoAssets() bool {
	return s.storageMode == types.StorageModeAPI
}

func (s *Store) CreateUtxo(txn types.Txn, utxo *models.Utxo) error {
	if utxo == nil {
		return errors.New("create UTxO: UTxO is nil")
	}
	// The live map does not follow this write, which may read it, so it
	// is discarded before and after.
	s.live.invalidate()
	defer s.live.invalidate()
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// Resolve on a copy: a row id written onto the caller's model
			// would outlive a rollback of the identity row it names.
			resolved := *utxo
			if err := s.resolveUtxoIdentities(
				ctx, db, []*models.Utxo{&resolved},
			); err != nil {
				return err
			}
			params, err := s.utxoParams(ctx, db, &resolved)
			if err != nil {
				return err
			}
			var id int64
			if err := s.queryRowCached(
				ctx, db, insertUtxoQuery, params.args()...,
			).Scan(&id); err != nil {
				return s.utxoInsertConflict(ctx, db, err, utxo)
			}
			var locked scriptLockedDeltas
			if err := locked.addInsertedOutput(params); err != nil {
				return err
			}
			if err := s.applyScriptLockedDeltas(ctx, db, locked); err != nil {
				return err
			}
			utxo.ID = uint(id)
			if err := s.persistUtxoSpend(ctx, db, id, &resolved); err != nil {
				return err
			}
			if err := s.persistUtxoAddress(ctx, db, id, utxo); err != nil {
				return err
			}
			// A pointer address carries its stake reference as a
			// position rather than a credential, so it lives in
			// utxo_pointer rather than in a utxo column. Writing the
			// utxo row alone would silently drop it -- the same
			// omission insertUtxoModel avoids on the block-apply path.
			if err := persistUtxoPointer(
				ctx, db, id, utxo.Pointer,
			); err != nil {
				return err
			}
			if err := s.persistUtxoReferenceScript(
				ctx, db, utxo.ID, utxo.ReferenceScriptHash,
			); err != nil {
				return err
			}
			for i := range utxo.Assets {
				if !s.storesUtxoAssets() {
					break
				}
				if err := s.insertAssetHolding(
					ctx, db, id, &utxo.Assets[i],
				); err != nil {
					return err
				}
			}
			return s.refreshRewardLiveStakeAggregate(
				ctx,
				db,
				models.NewStakeCredentialRef(
					utxo.CredentialTag,
					utxo.StakingKey,
				),
				utxo.AddedSlot,
			)
		},
	)
	if err != nil {
		return fmt.Errorf("create UTxO: %w", err)
	}
	return nil
}

func (s *Store) DeleteUtxo(
	utxoID models.UtxoId,
	txn types.Txn,
) error {
	return s.DeleteUtxos([]models.UtxoId{utxoID}, txn)
}

func (s *Store) DeleteUtxos(
	utxoIDs []models.UtxoId,
	txn types.Txn,
) error {
	if len(utxoIDs) == 0 {
		return nil
	}
	// The live map does not follow this write, which may read it, so it
	// is discarded before and after.
	s.live.invalidate()
	defer s.live.invalidate()
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			slot, err := currentTipSlot(ctx, db)
			if err != nil {
				return err
			}
			u := s.utxoSQL()
			refs, err := queryUtxoStakeRefs(ctx, db, u, utxoIDs, true)
			if err != nil {
				return err
			}
			if err := s.removeScriptLockedByRef(
				ctx, db, utxoIDs,
			); err != nil {
				return err
			}
			chunkSize := u.deleteRefsChunk(s.dialect.ParameterLimit())
			for start := 0; start < len(utxoIDs); start += chunkSize {
				end := min(start+chunkSize, len(utxoIDs))
				query, args := u.deleteRefs(utxoIDs[start:end])
				if _, err := db.ExecContext(
					ctx, s.dialect.Rebind(query), args...,
				); err != nil {
					return err
				}
			}
			if err := s.sweepOrphanTransactionIdentities(
				ctx, db, utxoIDs,
			); err != nil {
				return err
			}
			return s.refreshRewardLiveStakeRefs(ctx, db, refs, slot)
		},
	)
}

// orphanIdentityDelete deletes the identity rows named by hash that no
// application row, output, spend or edge references. A transaction becomes an
// identity row with no application row only through an import or recovery,
// so the row it leaves behind once pruning retires its last output is
// swept here rather than accumulating.
const (
	orphanIdentityDelete = `-- name: DeleteOrphanTransactionIdentities :exec
DELETE FROM "transaction" WHERE hash IN (`
	orphanIdentityGuard = `)
  AND NOT EXISTS (SELECT 1 FROM applied_transaction a WHERE a.tx_id = "transaction".id)
  AND NOT EXISTS (SELECT 1 FROM utxo u WHERE u.tx_id = "transaction".id)
  AND NOT EXISTS (SELECT 1 FROM utxo_spend sp WHERE sp.spender_tx_id = "transaction".id)
  AND NOT EXISTS (SELECT 1 FROM utxo_reference_edge e WHERE e.tx_id = "transaction".id)
  AND NOT EXISTS (SELECT 1 FROM utxo_collateral_edge e WHERE e.tx_id = "transaction".id)`
)

func (s *Store) sweepOrphanTransactionIdentities(
	ctx context.Context,
	db queryer,
	ids []models.UtxoId,
) error {
	hashes, _ := distinctUtxoTxIDs(ids)
	for start := 0; start < len(hashes); start += 400 {
		end := min(start+400, len(hashes))
		args := make([]any, 0, end-start)
		for _, hash := range hashes[start:end] {
			args = append(args, hash)
		}
		if _, err := db.ExecContext(
			ctx,
			s.dialect.Rebind(
				orphanIdentityDelete+bindPlaceholders(len(args))+
					orphanIdentityGuard,
			),
			args...,
		); err != nil {
			return fmt.Errorf("sweep orphan transaction identities: %w", err)
		}
	}
	return nil
}

// utxoStakeRefsAddedAfterSlotQuery and spentStakeRefsAfterSlotSQL
// collect the stake credentials whose live stake a rollback sweep has to
// recompute. They are deliberately free of SQL DISTINCT so the planner keeps
// using the index that answers the slot predicate; see
// queryStakeRefsDeduped. TestRollbackStakeRefQueriesUseSlotIndexes pins the
// resulting SQLite query plans. A rollback un-spends the outputs spent after
// the slot by deleting their spend rows.
const (
	utxoUnspendAfterSlotQuery        = "DELETE FROM utxo_spend WHERE slot > ?"
	utxoStakeRefsAddedAfterSlotQuery = "SELECT credential_tag, " +
		utxoStakingKeyExpr + " FROM utxo WHERE added_slot > ?"
)

func spentUtxosFromSQL(dialect string) string {
	if dialect == "sqlite" {
		// SQLite can scan all outputs before probing their spend rows when
		// estimates are stale. CROSS JOIN fixes the recent-spend range as
		// the outer loop without requiring a possibly deferred index.
		return "FROM utxo_spend s CROSS JOIN utxo ON utxo.id = s.utxo_id"
	}
	return "FROM utxo" + utxoSpentJoin
}

func spentStakeRefsAfterSlotSQL(dialect string) string {
	return "-- name: GetRollbackSpentStakeRefsAfterSlot :many\n" +
		"SELECT credential_tag, " + utxoStakingKeyExpr + " " +
		spentUtxosFromSQL(dialect) + " WHERE s.slot > ?"
}

func (s *Store) DeleteUtxosAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	// The live map does not follow this write, which may read it, so it
	// is discarded before and after.
	s.live.invalidate()
	defer s.live.invalidate()
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// No SQL DISTINCT here: it makes SQLite prefer
			// idx_utxo_staking_amount (which already yields
			// (credential_tag, staking_key_id) order, so the temp B-tree can
			// be skipped) over the purpose-built idx_utxo_added_slot. That
			// index has no added_slot column, so the scan is not covering
			// and every entry costs a row lookup just to test the
			// predicate -- a full pass over the utxo table on every
			// rollback. Dedupe in Go instead, which also keeps the plan
			// stable across the MySQL and Postgres dialects.
			refs, err := queryStakeRefsDeduped(
				ctx,
				db,
				utxoStakeRefsAddedAfterSlotQuery,
				slotValue,
			)
			if err != nil {
				return err
			}
			if _, err := db.ExecContext(
				ctx,
				"DELETE FROM utxo WHERE added_slot > ?",
				slotValue,
			); err != nil {
				return err
			}
			return s.refreshRewardLiveStakeRefs(ctx, db, refs, slot)
		},
	)
}

func (s *Store) SetUtxoDeletedAtSlot(
	input ledger.TransactionInput,
	slot uint64,
	spenderTxHash []byte,
	txn types.Txn,
) error {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	txID := input.Id().Bytes()
	outputIndex := input.Index()
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			spender, err := s.spenderTxID(ctx, db, spenderTxHash)
			if err != nil {
				return err
			}
			target, err := s.spendTarget(ctx, db, txID, outputIndex)
			if err != nil {
				return err
			}
			switch {
			case !target.spent:
				if err := s.insertUtxoSpends(ctx, db, []utxoSpendRow{{
					utxoID: target.id, spenderTxID: spender, slot: slotValue,
					hash: txID, index: outputIndex,
				}}); err != nil {
					return err
				}
			case !target.spenderTxID.Valid && target.slot.Valid && target.slot.Int64 == slotValue:
				// An earlier write spent the output at this slot without
				// naming the spender.
				if _, err := db.ExecContext(ctx, s.dialect.Rebind(
					"UPDATE utxo_spend SET spender_tx_id = ? WHERE utxo_id = ?",
				), spender, target.id); err != nil {
					return err
				}
			default:
				return fmt.Errorf(
					"%w: %x:%d", types.ErrUtxoConflict, txID, outputIndex,
				)
			}
			ref := models.NewStakeCredentialRef(
				uint8(target.credentialTag), target.stakingKey,
			)
			if len(ref.Key) == 0 {
				return nil
			}
			return s.refreshRewardLiveStakeRefs(
				ctx, db, []models.StakeCredentialRef{ref}, slot,
			)
		},
	)
}

// spendTarget reads the one stored output (hash, idx), or returns
// types.ErrUtxoNotFound.
func (s *Store) spendTarget(
	ctx context.Context,
	db queryer,
	hash []byte,
	idx uint32,
) (utxoSpendTarget, error) {
	targets, err := s.lookupUtxoSpendTargets(
		ctx, db, []models.UtxoId{{Hash: hash, Idx: idx}},
	)
	if err != nil {
		return utxoSpendTarget{}, err
	}
	target, ok := targets[utxoIdentityKey(hash, idx)]
	if !ok {
		return utxoSpendTarget{}, fmt.Errorf(
			"%w: %x:%d", types.ErrUtxoNotFound, hash, idx,
		)
	}
	return target, nil
}

func (s *Store) GetSpentUtxosMissingAddressAfterSlot(
	slot uint64,
	afterID uint,
	limit int,
	txn types.Txn,
) ([]models.Utxo, error) {
	if limit <= 0 {
		return nil, errors.New("missing UTxO address limit must be positive")
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		spentUtxosMissingAddressAfterSlotSQL(s.dialect.Name()),
	), slotValue, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := make([]models.Utxo, 0, limit)
	for rows.Next() {
		row, err := scanSQLiteUtxo(rows)
		if err != nil {
			return nil, err
		}
		utxo, err := utxoFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, *utxo)
	}
	return ret, rows.Err()
}

func spentUtxosMissingAddressAfterSlotSQL(dialect string) string {
	id := "utxo.id"
	antiJoinID := "utxo.id"
	if dialect == "sqlite" {
		// A rowid-ordered LIMIT makes SQLite scan retained history before it
		// finds the few recent spends. Disqualify that access path so the
		// spend-slot range bounds the work, without naming a deferred index.
		id = "+s.utxo_id"
		// Probing utxo_address by the spend row's id, not utxo.id, keeps
		// SQLite from building a Bloom filter over every historical output.
		antiJoinID = "s.utxo_id"
	}
	return `-- name: GetSpentUtxosMissingAddressAfterSlot
SELECT ` + utxoRowColumns + ` ` + spentUtxosFromSQL(dialect) + `
WHERE s.slot > ?
  AND ` + id + ` > ?
  AND NOT EXISTS (SELECT 1 FROM utxo_address WHERE utxo_address.utxo_id = ` + antiJoinID + `)
ORDER BY ` + id + ` LIMIT ?`
}

func (s *Store) SetUtxosNotDeletedAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	// The live map does not follow this write, which may read it, so it
	// is discarded before and after.
	s.live.invalidate()
	defer s.live.invalidate()
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// See DeleteUtxosAfterSlot: SQL DISTINCT costs a full index
			// scan here too, in place of a range search on
			// idx_utxo_spend_slot.
			refs, err := queryStakeRefsDeduped(
				ctx,
				db,
				spentStakeRefsAfterSlotSQL(s.dialect.Name()),
				slotValue,
			)
			if err != nil {
				return err
			}
			if _, err := db.ExecContext(
				ctx,
				utxoUnspendAfterSlotQuery,
				slotValue,
			); err != nil {
				return err
			}
			// Last step of the rollback sweep, so the utxo rows are final
			// and a rebuilt total reads the restored state.
			if err := s.rollbackScriptLockedSupply(
				ctx, db, slotValue,
			); err != nil {
				return err
			}
			return s.refreshRewardLiveStakeRefs(ctx, db, refs, slot)
		},
	)
}

func (s *Store) MarkUtxosDeletedAtSlot(
	txn types.Txn,
	refs []types.UtxoKey,
	atSlot uint64,
) error {
	if len(refs) == 0 {
		return nil
	}
	slot, err := checkedInt64(atSlot)
	if err != nil {
		return err
	}
	ids := make([]models.UtxoId, len(refs))
	for i := range refs {
		ids[i] = models.UtxoId{
			Hash: refs[i].TxId,
			Idx:  refs[i].OutputIdx,
		}
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			rowIDs, stakeRefs, err := queryUtxoDeletionRows(
				ctx,
				db,
				s.utxoSQL(),
				ids,
				s.dialect.Name() != "sqlite",
			)
			if err != nil {
				return err
			}
			spends := make([]utxoSpendRow, len(rowIDs))
			for i, rowID := range rowIDs {
				spends[i] = utxoSpendRow{utxoID: rowID, slot: slot}
			}
			if err := s.insertUtxoSpends(ctx, db, spends); err != nil {
				return err
			}
			return s.refreshRewardLiveStakeRefs(ctx, db, stakeRefs, atSlot)
		},
	)
}

func (s *Store) AddUtxos(
	utxos []models.UtxoSlot,
	txn types.Txn,
) error {
	if len(utxos) == 0 {
		return nil
	}
	items := make([]models.Utxo, len(utxos))
	for i := range utxos {
		item, err := models.UtxoLedgerToModel(utxos[i].Utxo, utxos[i].Slot)
		if err != nil {
			return fmt.Errorf(
				"convert utxo %d: %w",
				utxos[i].Utxo.Id.Index(),
				err,
			)
		}
		items[i] = item
	}
	return s.importUtxos(items, txn, false, true)
}

func (s *Store) ImportUtxos(
	utxos []models.Utxo,
	txn types.Txn,
) error {
	return s.importUtxos(utxos, txn, true, true)
}

// ImportUtxosDeferredRewardLiveStakeRefresh bulk-loads snapshot UTxOs without
// rebuilding the per-credential aggregate after every batch. The snapshot
// importer performs one complete rebuild after all ledger state is present.
func (s *Store) ImportUtxosDeferredRewardLiveStakeRefresh(
	utxos []models.Utxo,
	txn types.Txn,
) error {
	return s.importUtxos(utxos, txn, true, false)
}

func (s *Store) GetUtxoBalanceByAddress(
	address lcommon.Address,
	mode models.UtxoAddressMatchMode,
	limits models.AddressBalanceLimits,
	txn types.Txn,
) (models.AddressBalance, error) {
	var ret models.AddressBalance
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return ret, fmt.Errorf(
			"resolve DB for utxo balance by address: %w",
			err,
		)
	}
	var predicates []string
	var args []any
	if err := models.AppendUtxoAddressOrBranchMode(
		&predicates,
		&args,
		address,
		mode,
	); err != nil {
		return ret, fmt.Errorf("utxo balance by address: %w", err)
	}
	if len(predicates) == 0 {
		return ret, nil
	}
	addressPredicate := "(" + strings.Join(predicates, " OR ") + ")"
	// One row past the limit is enough to know it was exceeded.
	amountQuery := `
SELECT amount
FROM utxo
WHERE ` + liveUtxo + ` AND ` + addressPredicate
	amountArgs := args
	if limits.MaxUtxos > 0 {
		amountQuery += `
LIMIT ?`
		amountArgs = append(slices.Clip(args), limits.MaxUtxos+1)
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(amountQuery),
		amountArgs...)
	if err != nil {
		return ret, fmt.Errorf("sum utxo balance by address: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		ret.UtxoCount++
		if limits.MaxUtxos > 0 && ret.UtxoCount > int64(limits.MaxUtxos) {
			return models.AddressBalance{}, fmt.Errorf(
				"more than %d live UTxOs: %w",
				limits.MaxUtxos,
				models.ErrAddressBalanceLimit,
			)
		}
		var raw sql.NullString
		if err := rows.Scan(&raw); err != nil {
			rows.Close()
			return ret, fmt.Errorf("scan utxo balance by address: %w", err)
		}
		if raw.Valid && raw.String != "" {
			amount, err := parseUint64("utxo amount", raw.String)
			if err != nil {
				rows.Close()
				return ret, err
			}
			if ^uint64(0)-ret.Lovelace < amount {
				rows.Close()
				return ret, errors.New("utxo balance overflow")
			}
			ret.Lovelace += amount
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ret, fmt.Errorf("sum utxo balance by address: %w", err)
	}
	if err := rows.Close(); err != nil {
		return ret, fmt.Errorf("sum utxo balance by address: %w", err)
	}
	if ret.UtxoCount == 0 {
		return ret, nil
	}
	rows, err = db.QueryContext(
		ctx,
		s.dialect.Rebind(`
SELECT i.policy_id, i.name, h.amount
FROM utxo
JOIN asset_holding h ON h.utxo_id = utxo.id
JOIN asset_identity i ON i.id = h.asset_id
WHERE `+liveUtxo+` AND `+addressPredicate+`
ORDER BY i.policy_id, i.name`),
		args...,
	)
	if err != nil {
		return ret, fmt.Errorf(
			"sum utxo asset balances by address: %w",
			err,
		)
	}
	defer rows.Close()
	type assetKey struct{ policy, name string }
	assetIndexes := make(map[assetKey]int)
	for rows.Next() {
		var asset models.AssetBalance
		var raw sql.NullString
		if err := rows.Scan(
			&asset.PolicyId,
			&asset.Name,
			&raw,
		); err != nil {
			return ret, err
		}
		if !raw.Valid || raw.String == "" {
			continue
		}
		amount, err := parseUint64("asset amount", raw.String)
		if err != nil {
			return ret, err
		}
		key := assetKey{
			policy: string(asset.PolicyId),
			name:   string(asset.Name),
		}
		idx, ok := assetIndexes[key]
		if !ok {
			// Rows arrive in (policy id, name) order, so the distinct
			// count only grows and the read can stop at the first asset
			// past the limit.
			if limits.MaxAssets > 0 && len(ret.Assets) >= limits.MaxAssets {
				return models.AddressBalance{}, fmt.Errorf(
					"more than %d distinct assets: %w",
					limits.MaxAssets,
					models.ErrAddressBalanceLimit,
				)
			}
			asset.Amount = new(big.Int).SetUint64(amount)
			assetIndexes[key] = len(ret.Assets)
			ret.Assets = append(ret.Assets, asset)
			continue
		}
		total := ret.Assets[idx].Amount
		var holding big.Int
		total.Add(total, holding.SetUint64(amount))
	}
	return ret, rows.Err()
}

func (s *Store) GetUtxoBalanceByExactAddress(
	address []byte,
	txn types.Txn,
) (models.AddressBalance, error) {
	if len(address) == 0 {
		return models.AddressBalance{}, errors.New(
			"UTxO address must not be empty",
		)
	}
	// Liveness is tested on utxo_address.utxo_id so the spend probe runs from
	// the address index entry, before the utxo row of a spent output is read.
	return s.getUtxoBalanceByPredicate(
		"utxo_address.address_id = "+addressIDSubquery+" AND "+
			liveUtxoOf("utxo_address.utxo_id"),
		[]any{address}, 0, txn,
	)
}

func (s *Store) GetUtxoBalanceByAddressAtSlot(
	address []byte,
	slot uint64,
	maxResults int,
	txn types.Txn,
) (models.AddressBalance, error) {
	if len(address) == 0 {
		return models.AddressBalance{}, errors.New(
			"UTxO address must not be empty",
		)
	}
	return s.getUtxoBalanceByPredicate(
		"utxo_address.address_id = "+addressIDSubquery+" AND utxo.added_slot <= ? AND "+liveAtSlot,
		[]any{address, slot, slot}, maxResults, txn,
	)
}

func (s *Store) getUtxoBalanceByPredicate(
	predicate string,
	args []any,
	maxResults int,
	txn types.Txn,
) (models.AddressBalance, error) {
	var ret models.AddressBalance
	if maxResults == math.MaxInt {
		maxResults = 0
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return ret, fmt.Errorf("resolve DB for UTxO balance: %w", err)
	}
	query := `
SELECT utxo.amount
FROM utxo
JOIN utxo_address ON utxo_address.utxo_id = utxo.id
WHERE ` + predicate
	queryArgs := args
	if maxResults > 0 {
		query += " LIMIT ?"
		queryArgs = append(append([]any(nil), args...), maxResults+1)
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), queryArgs...)
	if err != nil {
		return ret, fmt.Errorf("query UTxO balance: %w", err)
	}
	queryErr := func() (queryErr error) {
		defer func() {
			if closeErr := rows.Close(); queryErr == nil {
				queryErr = closeErr
			}
		}()
		for rows.Next() {
			ret.UtxoCount++
			var raw sql.NullString
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			if raw.Valid && raw.String != "" {
				amount, err := parseUint64("utxo amount", raw.String)
				if err != nil {
					return err
				}
				if ^uint64(0)-ret.Lovelace < amount {
					return errors.New("utxo balance overflow")
				}
				ret.Lovelace += amount
			}
		}
		return rows.Err()
	}()
	if queryErr != nil {
		return ret, queryErr
	}
	if maxResults > 0 && ret.UtxoCount > int64(maxResults) {
		return ret, models.ErrTooManyUtxoResults
	}
	if ret.UtxoCount == 0 {
		return ret, nil
	}
	query = `
SELECT i.policy_id, i.name, h.amount
FROM utxo
JOIN utxo_address ON utxo_address.utxo_id = utxo.id
JOIN asset_holding h ON h.utxo_id = utxo.id
JOIN asset_identity i ON i.id = h.asset_id
WHERE ` + predicate
	queryArgs = args
	if maxResults > 0 {
		query += " LIMIT ?"
		queryArgs = append(append([]any(nil), args...), maxResults+1)
	}
	rows, err = db.QueryContext(ctx, s.dialect.Rebind(query), queryArgs...)
	if err != nil {
		return ret, fmt.Errorf("query UTxO asset balances: %w", err)
	}
	defer rows.Close()
	type assetKey struct{ policy, name string }
	assetIndexes := make(map[assetKey]int)
	assetRows := 0
	for rows.Next() {
		assetRows++
		if maxResults > 0 && assetRows > maxResults {
			return ret, models.ErrTooManyUtxoResults
		}
		var asset models.AssetBalance
		var raw sql.NullString
		if err := rows.Scan(&asset.PolicyId, &asset.Name, &raw); err != nil {
			return ret, err
		}
		if !raw.Valid || raw.String == "" {
			continue
		}
		amount, err := parseUint64("asset amount", raw.String)
		if err != nil {
			return ret, err
		}
		key := assetKey{
			policy: string(asset.PolicyId),
			name:   string(asset.Name),
		}
		idx, ok := assetIndexes[key]
		if !ok {
			asset.Amount = new(big.Int).SetUint64(amount)
			assetIndexes[key] = len(ret.Assets)
			ret.Assets = append(ret.Assets, asset)
			continue
		}
		total := ret.Assets[idx].Amount
		var holding big.Int
		total.Add(total, holding.SetUint64(amount))
	}
	if err := rows.Err(); err != nil {
		return ret, err
	}
	slices.SortFunc(ret.Assets, func(a, b models.AssetBalance) int {
		if result := bytes.Compare(a.PolicyId, b.PolicyId); result != 0 {
			return result
		}
		return bytes.Compare(a.Name, b.Name)
	})
	return ret, nil
}

func (s *Store) importUtxos(
	utxos []models.Utxo,
	txn types.Txn,
	hydrateProvenance bool,
	refreshRewardLiveStake bool,
) error {
	if len(utxos) == 0 {
		return nil
	}
	// The live map does not follow this write, which may read it, so it
	// is discarded before and after.
	s.live.invalidate()
	defer s.live.invalidate()
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			if !refreshRewardLiveStake && s.dialect.Name() == "sqlite" {
				return s.importUtxosDeferredSQLite(ctx, db, utxos)
			}
			u := s.utxoSQL()
			refs := make(map[string]models.StakeCredentialRef)
			slots := make(map[string]uint64)
			// Resolving producers writes their row ids onto the models, so
			// work on a copy and leave the caller's slice untouched.
			owned := slices.Clone(utxos)
			linked := make([]bool, len(owned))
			// Inserted script outputs are credited once per slot rather than
			// once per output. The pending credits are applied before
			// anything that reads or moves the aggregate on its own: a
			// spend, which removes an amount credited at an earlier slot,
			// and a re-import of a stored output.
			var locked scriptLockedDeltas
			flushLocked := func() error {
				if len(locked.bySlot) == 0 {
					return nil
				}
				pending := locked
				locked = scriptLockedDeltas{}
				return s.applyScriptLockedDeltas(ctx, db, pending)
			}
			for i := range owned {
				if i%importIdentityChunk == 0 {
					chunk := make([]*models.Utxo, 0, importIdentityChunk)
					for j := i; j < min(i+importIdentityChunk, len(owned)); j++ {
						linked[j] = utxoNamesProducerRow(&owned[j])
						chunk = append(chunk, &owned[j])
					}
					if err := s.resolveUtxoIdentities(ctx, db, chunk); err != nil {
						return err
					}
				}
				item := owned[i]
				params, err := s.utxoParams(ctx, db, &item)
				if err != nil {
					return err
				}
				var id int64
				err = s.queryRowCached(
					ctx, db, u.insertIgnore, params.args()...,
				).Scan(&id)
				if errors.Is(err, sql.ErrNoRows) {
					err = s.queryRowCached(
						ctx, db, u.idByRef,
						u.refArgs(
							item.TxId,
							validInt64(int64(item.OutputIdx)),
						)...,
					).Scan(&id)
					if err != nil {
						return fmt.Errorf(
							"fetch imported UTxO ID: %w",
							err,
						)
					}
					if hydrateProvenance {
						if err := flushLocked(); err != nil {
							return err
						}
						if err := s.hydrateImportedUtxo(
							ctx,
							db,
							&item,
							linked[i],
						); err != nil {
							return err
						}
					}
				} else if err != nil {
					return fmt.Errorf("import UTxO: %w", err)
				} else {
					if err := locked.addInsertedOutput(params); err != nil {
						return err
					}
					if item.DeletedSlot != 0 {
						if err := flushLocked(); err != nil {
							return err
						}
						if err := s.persistUtxoSpend(
							ctx, db, id, &item,
						); err != nil {
							return err
						}
					}
				}
				// See CreateUtxo: the pointer position is a separate
				// row, and persistUtxoPointer converges, so an output
				// already imported keeps the same position.
				if err := persistUtxoPointer(
					ctx, db, id, item.Pointer,
				); err != nil {
					return err
				}
				if err := s.persistUtxoAddress(ctx, db, id, &item); err != nil {
					return err
				}
				// #nosec G115 -- row ids are positive
				if err := s.persistUtxoReferenceScript(
					ctx, db, uint(id), item.ReferenceScriptHash,
				); err != nil {
					return err
				}
				for j := range item.Assets {
					if !s.storesUtxoAssets() {
						break
					}
					if err := s.insertAssetHolding(
						ctx, db, id, &item.Assets[j],
					); err != nil {
						return fmt.Errorf(
							"import UTxO asset: %w",
							err,
						)
					}
				}
				ref := models.NewStakeCredentialRef(
					item.CredentialTag,
					item.StakingKey,
				)
				if len(ref.Key) > 0 {
					refs[ref.MapKey()] = ref
					if item.AddedSlot > slots[ref.MapKey()] {
						slots[ref.MapKey()] = item.AddedSlot
					}
				}
			}
			if err := flushLocked(); err != nil {
				return err
			}
			if refreshRewardLiveStake {
				for key, ref := range refs {
					if err := s.refreshRewardLiveStakeAggregate(
						ctx,
						db,
						ref,
						slots[key],
					); err != nil {
						return err
					}
				}
			}
			return nil
		},
	)
}

func (s *Store) importUtxosDeferredSQLite(
	ctx context.Context,
	db queryer,
	utxos []models.Utxo,
) error {
	if len(utxos) == 0 {
		return nil
	}
	// The insert helpers write IDs onto the models, so work on copies to
	// leave the caller's slice untouched.
	owned := make([]models.Utxo, len(utxos))
	utxoPtrs := make([]*models.Utxo, len(utxos))
	linked := make([]bool, len(utxos))
	for i := range utxos {
		owned[i] = utxos[i]
		utxoPtrs[i] = &owned[i]
		linked[i] = utxoNamesProducerRow(&owned[i])
	}
	utxos = owned
	var deferredRows rowBatch
	inserted, err := s.insertUtxoModelsChecked(
		ctx, db, utxoPtrs, true, &deferredRows,
	)
	if err != nil {
		return fmt.Errorf("inserting imported UTxO batch: %w", err)
	}
	for i := range utxos {
		if inserted[i] {
			continue
		}
		if err := s.hydrateImportedUtxo(
			ctx, db, &utxos[i], linked[i],
		); err != nil {
			return fmt.Errorf("hydrating imported UTxO: %w", err)
		}
	}
	if err := deferredRows.flush(ctx, db, s, s.dialect.ParameterLimit()); err != nil {
		return fmt.Errorf("flushing imported UTxO relations: %w", err)
	}
	return nil
}

// importIdentityChunk is the number of imported outputs whose producers are
// resolved to transaction rows together.
const importIdentityChunk = maxIdentityLookupHashes

// utxoNamesProducerRow reports whether the caller asserted that the output's
// producer was applied: it set TransactionID or CollateralReturnForTxID
// itself instead of leaving the store to resolve the hash. Read it before
// resolveUtxoIdentities, which sets the id on every model.
func utxoNamesProducerRow(utxo *models.Utxo) bool {
	return utxo.TransactionID != nil || utxo.CollateralReturnForTxID != nil
}

// hydrateImportedUtxo reconciles an output that an import found already
// stored. linked is utxoNamesProducerRow of the model: an output whose
// producer is applied takes the producer's block slot and its
// collateral-return marker, where a snapshot's output keeps its anchor slot.
func (s *Store) hydrateImportedUtxo(
	ctx context.Context,
	db queryer,
	utxo *models.Utxo,
	linked bool,
) error {
	u := s.utxoSQL()
	if linked {
		addedSlot, err := checkedInt64(utxo.AddedSlot)
		if err != nil {
			return err
		}
		if _, err := s.execCached(
			ctx, db,
			u.hydrate,
			u.bindRef(
				[]any{
					addedSlot,
					nullableUint(utxo.CollateralReturnForTxID),
					addedSlot,
				},
				utxo.TxId, utxo.OutputIdx,
			)...,
		); err != nil {
			return fmt.Errorf("hydrate UTxO provenance: %w", err)
		}
	}
	// A certified snapshot's live UTxO set declares this specific output live
	// (DeletedSlot == 0) as of its anchor. If the conflicting local row still
	// carries a spend, that spend can only have been recorded after the
	// anchor: a row genuinely spent at or before the anchor would not appear
	// in the snapshot's live set at all, so this branch never observes a
	// settled pre-anchor spend. Clear it, scoped to this exact (tx_id,
	// output_idx) reference only -- never a table-wide unspend -- so a later
	// replay of the real post-anchor spending block finds the output live
	// instead of failing with "utxo not found". Mirrors the columns
	// SetUtxosNotDeletedAfterSlot's rollback path clears.
	//
	// ImportUtxos/ImportUtxosDeferredRewardLiveStakeRefresh (and so this
	// conflict path) are also reached by database/transaction.go's
	// ensureTransactionConsumedUtxos, which recovers a missing input's
	// producer row from the blob store rather than hydrate a certified
	// snapshot. It cannot trigger this clause in practice: it only ever
	// inserts a reference GetUtxoIncludingSpent just confirmed absent, so
	// reaching this ON CONFLICT branch for it would require a concurrent
	// writer to the same row within one block's write transaction -- which
	// the single-writer block-apply pipeline does not have today. If that
	// invariant ever changes, this clause would need a way to tell "a
	// certified snapshot's own declaration" apart from "a locally
	// reconstructed row that merely happens to declare DeletedSlot == 0".
	if utxo.DeletedSlot == 0 {
		if err := s.restoreStaleScriptLocked(
			ctx, db, u, utxo.TxId, utxo.OutputIdx,
		); err != nil {
			return err
		}
		if _, err := s.execCached(
			ctx, db,
			u.clearStaleSpend,
			u.refArgs(utxo.TxId, utxo.OutputIdx)...,
		); err != nil {
			return fmt.Errorf(
				"clear stale spend on re-imported live UTxO: %w",
				err,
			)
		}
	}
	return nil
}

func (s *Store) refreshRewardLiveStakeRefs(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	slot uint64,
) error {
	return s.withDRepPowerBatch(ctx, db, func(ctx context.Context) error {
		for i := range refs {
			if err := s.refreshRewardLiveStakeAggregate(ctx, db, refs[i], slot); err != nil {
				return err
			}
		}
		return nil
	})
}

// stakeCredentialDelta pairs a stake credential with the signed lovelace
// change one write's UTxO mutations made to its live-UTxO total. See
// refreshRewardLiveStakeAggregateDelta.
type stakeCredentialDelta struct {
	ref   models.StakeCredentialRef
	delta int64
}

// refsToStakeCredentialDeltas widens a plain ref slice -- a certificate-only
// touch, which never changes the utxo table -- into zero-delta entries so it
// can be merged with a slice that does carry a real UTxO delta.
func refsToStakeCredentialDeltas(
	refs []models.StakeCredentialRef,
) []stakeCredentialDelta {
	if len(refs) == 0 {
		return nil
	}
	ret := make([]stakeCredentialDelta, len(refs))
	for i, ref := range refs {
		ret[i] = stakeCredentialDelta{ref: ref}
	}
	return ret
}

// mergeStakeCredentialDeltas merges delta slices into one entry per
// credential, summing every occurrence's delta -- unlike
// mergeStakeCredentialRefs, which keeps only a ref's first occurrence, this
// has to add every occurrence's contribution or a credential appearing in
// both a consumed input and a produced output within the same transaction
// (an ordinary change pattern) would silently drop one side of its net
// effect. Order follows first occurrence, matching mergeStakeCredentialRefs.
func mergeStakeCredentialDeltas(
	deltaSlices ...[]stakeCredentialDelta,
) []stakeCredentialDelta {
	total := 0
	for _, deltas := range deltaSlices {
		total += len(deltas)
	}
	if total == 0 {
		return nil
	}
	sums := make(map[string]int64, total)
	refs := make(map[string]models.StakeCredentialRef, total)
	order := make([]string, 0, total)
	for _, deltas := range deltaSlices {
		for _, d := range deltas {
			key := d.ref.MapKey()
			if _, ok := refs[key]; !ok {
				order = append(order, key)
				refs[key] = d.ref
			}
			sums[key] += d.delta
		}
	}
	ret := make([]stakeCredentialDelta, len(order))
	for i, key := range order {
		ret[i] = stakeCredentialDelta{ref: refs[key], delta: sums[key]}
	}
	return ret
}

// refreshRewardLiveStakeDeltas is refreshRewardLiveStakeRefs's incremental
// counterpart, applying each entry's exact signed UTxO delta instead of
// re-deriving it with a full scan. See refreshRewardLiveStakeAggregateDelta
// for which callers this is safe for.
func (s *Store) refreshRewardLiveStakeDeltas(
	ctx context.Context,
	db queryer,
	deltas []stakeCredentialDelta,
	slot uint64,
) error {
	return s.withDRepPowerBatch(ctx, db, func(ctx context.Context) error {
		for i := range deltas {
			if err := s.refreshRewardLiveStakeAggregateDelta(
				ctx, db, deltas[i].ref, slot, deltas[i].delta,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// producedStakeCredentialDelta builds the delta a produced UTxO output
// contributes to its stake credential's running live-UTxO total.
//
// inserted reports whether this write actually created the output's row.
// insertUtxoModel's conflict-tolerant form is an ON CONFLICT (tx_id,
// output_idx) DO NOTHING insert, so an output whose row already exists -- a
// snapshot import creates outputs before their producing transaction is
// replayed, and a gap-closure or Leios re-apply can revisit a transaction
// already stored -- leaves the utxo table unchanged. A delta must state the
// change this write made to that table, not the change it intended, so a
// conflicting output contributes 0: its amount is already inside the running
// total that the row it collided with was counted into. Counting it again
// would inflate the credential's live stake permanently, since the
// incremental path has no scan to correct it.
//
// amount is already bounded within int64 by CheckedUint64FromBigInt
// (UtxoLedgerToModel's caller), well inside a real lovelace value's range
// (ada's total supply is far below both int64's and uint64's ceiling), but
// this checks explicitly rather than trusting that indirectly like
// sumCredentialUtxoStakeQuery's doc comment argues for the SQL-side sum.
func producedStakeCredentialDelta(
	tag uint8,
	key []byte,
	amount types.Uint64,
	inserted bool,
) (stakeCredentialDelta, error) {
	if uint64(amount) > math.MaxInt64 {
		return stakeCredentialDelta{}, fmt.Errorf(
			"produced UTxO amount overflow: %d",
			uint64(amount),
		)
	}
	ret := stakeCredentialDelta{ref: models.NewStakeCredentialRef(tag, key)}
	if inserted {
		ret.delta = int64(amount)
	}
	return ret, nil
}

func consumedUtxoStakeDelta(
	tag int64,
	key []byte,
	raw sql.NullString,
) (stakeCredentialDelta, bool, error) {
	if len(key) == 0 || !raw.Valid || raw.String == "" {
		return stakeCredentialDelta{}, false, nil
	}
	amount, err := parseUint64("consumed UTxO amount", raw.String)
	if err != nil {
		return stakeCredentialDelta{}, false, err
	}
	if amount > math.MaxInt64 {
		return stakeCredentialDelta{}, false, fmt.Errorf(
			"consumed UTxO amount overflow: %d",
			amount,
		)
	}
	return stakeCredentialDelta{
		ref:   models.NewStakeCredentialRef(uint8(tag), key),
		delta: -int64(amount),
	}, true, nil
}

func currentTipSlot(ctx context.Context, db queryer) (uint64, error) {
	var slot sql.NullInt64
	err := db.QueryRowContext(
		ctx,
		"SELECT slot FROM tip WHERE id = 1",
	).Scan(&slot)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return uint64(slot.Int64), nil
}

// distinctUtxoTxIDs returns the distinct tx_id hashes among ids, in
// first-seen order, alongside a lookup from tx_id (as a string map key) to
// the set of output indexes requested for that transaction.
func distinctUtxoTxIDs(
	ids []models.UtxoId,
) ([][]byte, map[string]map[uint32]struct{}) {
	wanted := make(map[string]map[uint32]struct{}, len(ids))
	order := make([][]byte, 0, len(ids))
	for _, id := range ids {
		key := string(id.Hash)
		outs, ok := wanted[key]
		if !ok {
			outs = make(map[uint32]struct{}, 1)
			wanted[key] = outs
			order = append(order, id.Hash)
		}
		outs[id.Idx] = struct{}{}
	}
	return order, wanted
}

func queryUtxoStakeRefs(
	ctx context.Context,
	db queryer,
	u *utxoSQL,
	ids []models.UtxoId,
	liveOnly bool,
) ([]models.StakeCredentialRef, error) {
	ret := []models.StakeCredentialRef{}
	if len(ids) == 0 {
		return ret, nil
	}
	txIDs, wanted := distinctUtxoTxIDs(ids)
	seen := make(map[string]struct{})
	// One bind variable per distinct tx_id; 400 keeps this portable to
	// SQLite's conservative 999-parameter configuration, with headroom to
	// spare versus the old form's two binds per reference.
	for start := 0; start < len(txIDs); start += 400 {
		end := min(start+400, len(txIDs))
		query, args := u.stakeRefsByTxIDs(txIDs[start:end])
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		scanErr := func() error {
			defer rows.Close()
			for rows.Next() {
				var txID []byte
				var outputIdx sql.NullInt64
				var spendID sql.NullInt64
				var tag int64
				var key []byte
				if err := rows.Scan(
					&txID,
					&outputIdx,
					&spendID,
					&tag,
					&key,
				); err != nil {
					return err
				}
				if len(key) == 0 || !outputIdx.Valid {
					continue
				}
				if liveOnly && spendID.Valid {
					continue
				}
				outs, ok := wanted[string(txID)]
				if !ok {
					continue
				}
				if _, ok := outs[uint32(outputIdx.Int64)]; !ok {
					continue
				}
				ref := models.NewStakeCredentialRef(uint8(tag), key)
				if _, ok := seen[ref.MapKey()]; ok {
					continue
				}
				seen[ref.MapKey()] = struct{}{}
				ret = append(ret, ref)
			}
			return rows.Err()
		}()
		if scanErr != nil {
			return nil, scanErr
		}
	}
	return ret, nil
}

func queryStakeRefs(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) ([]models.StakeCredentialRef, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []models.StakeCredentialRef{}
	for rows.Next() {
		var tag int64
		var key []byte
		if err := rows.Scan(&tag, &key); err != nil {
			return nil, err
		}
		if len(key) == 0 {
			continue
		}
		ret = append(ret, models.NewStakeCredentialRef(uint8(tag), key))
	}
	return ret, rows.Err()
}

// queryStakeRefsDeduped runs query and returns its stake credential
// references with duplicates removed, preserving the order of first
// occurrence. It exists so range-scan queries over utxo can be written
// without a SQL DISTINCT: DISTINCT over (credential_tag, staking_key_id)
// pushes SQLite onto an index that supplies that ordering rather than onto
// the index that satisfies the WHERE clause, turning a bounded range search
// into a full table pass. queryStakeRefs already materialises every row, so
// deduping in Go costs one map insert per row.
//
// Neither the result nor the seen set is presized from len(rows): the callers
// are rollback sweeps, where a window of thousands of rows routinely collapses
// to a handful of credentials, so sizing for the input would reserve orders of
// magnitude more than the output needs.
func queryStakeRefsDeduped(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) ([]models.StakeCredentialRef, error) {
	rows, err := queryStakeRefs(ctx, db, query, args...)
	if err != nil {
		return nil, err
	}
	ret := []models.StakeCredentialRef{}
	seen := make(map[string]struct{})
	for _, ref := range rows {
		// MapKey allocates, so compute it once per row.
		key := ref.MapKey()
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		ret = append(ret, ref)
	}
	return ret, nil
}

// mergeStakeCredentialRefs merges any number of stake-credential reference
// slices into one, with duplicates removed by MapKey and each credential's
// first occurrence kept. setTransaction uses it to fold the credentials
// touched by a transaction's certificates, consumed inputs, and produced
// outputs into a single refreshRewardLiveStakeRefs pass: the same credential
// legitimately appears in more than one of these (a wallet's own change
// output alongside a certificate it just submitted, or several outputs to one
// address), and each occurrence would otherwise trigger its own full
// sumCredentialUtxoStake recompute for what is, after all of the
// transaction's mutations are applied, the same final total.
func mergeStakeCredentialRefs(
	refSlices ...[]models.StakeCredentialRef,
) []models.StakeCredentialRef {
	total := 0
	for _, refs := range refSlices {
		total += len(refs)
	}
	if total == 0 {
		return nil
	}
	seen := make(map[string]models.StakeCredentialRef, total)
	order := make([]string, 0, total)
	for _, refs := range refSlices {
		for _, ref := range refs {
			key := ref.MapKey()
			if _, ok := seen[key]; !ok {
				order = append(order, key)
			}
			seen[key] = ref
		}
	}
	ret := make([]models.StakeCredentialRef, len(order))
	for i, key := range order {
		ret[i] = seen[key]
	}
	return ret
}

// queryUtxoDeletionRows resolves live primary keys and the stake references
// affected by deleting exactly the requested UTxO references. It reads every
// output for each requested transaction ID once, then applies output-index
// and liveness matching in Go so SQLite can use the output index without a
// predicate on the spend table.
func queryUtxoDeletionRows(
	ctx context.Context,
	db queryer,
	u *utxoSQL,
	ids []models.UtxoId,
	lockRows bool,
) ([]int64, []models.StakeCredentialRef, error) {
	ids = dedupeUtxoIDs(ids)
	if len(ids) == 0 {
		return nil, nil, nil
	}
	txIDs, wanted := distinctUtxoTxIDs(ids)
	rowIDs := make([]int64, 0, len(ids))
	seenRows := make(map[int64]struct{}, len(ids))
	stakeRefs := make([]models.StakeCredentialRef, 0, len(ids))
	seenStakeRefs := make(map[string]struct{})
	for start := 0; start < len(txIDs); start += 400 {
		end := min(start+400, len(txIDs))
		query, args := u.deletionRows(txIDs[start:end], lockRows)
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, nil, err
		}
		scanErr := func() error {
			defer rows.Close()
			for rows.Next() {
				var rowID int64
				var txID []byte
				var outputIdx sql.NullInt64
				var spendID sql.NullInt64
				var credentialTag int64
				var stakingKey []byte
				if err := rows.Scan(
					&rowID,
					&txID,
					&outputIdx,
					&spendID,
					&credentialTag,
					&stakingKey,
				); err != nil {
					return err
				}
				if !outputIdx.Valid || outputIdx.Int64 < 0 ||
					outputIdx.Int64 > math.MaxUint32 {
					continue
				}
				if spendID.Valid {
					continue
				}
				outputs, ok := wanted[string(txID)]
				if !ok {
					continue
				}
				if _, ok := outputs[uint32(outputIdx.Int64)]; ok {
					if len(stakingKey) > 0 {
						ref := models.NewStakeCredentialRef(
							uint8(credentialTag),
							stakingKey,
						)
						if _, ok := seenStakeRefs[ref.MapKey()]; !ok {
							seenStakeRefs[ref.MapKey()] = struct{}{}
							stakeRefs = append(stakeRefs, ref)
						}
					}
					if _, ok := seenRows[rowID]; !ok {
						seenRows[rowID] = struct{}{}
						rowIDs = append(rowIDs, rowID)
					}
				}
			}
			return rows.Err()
		}()
		if scanErr != nil {
			return nil, nil, scanErr
		}
	}
	return rowIDs, stakeRefs, nil
}

func (s *Store) GetUtxo(
	txID []byte,
	index uint32,
	txn types.Txn,
) (*models.Utxo, error) {
	return s.getUtxo(txID, index, txn, false)
}

func (s *Store) GetUtxoIncludingSpent(
	txID []byte,
	index uint32,
	txn types.Txn,
) (*models.Utxo, error) {
	return s.getUtxo(txID, index, txn, true)
}

// GetUtxoSpendState reads only the fields consumed-input recovery needs.
func (s *Store) GetUtxoSpendState(
	txID []byte,
	index uint32,
	txn types.Txn,
) (*models.UtxoSpendState, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if overlay := retainedOverlayFromQueryer(db); overlay != nil {
		if overlay.err != nil {
			return nil, overlay.err
		}
		if model, ok := overlay.retainedUtxo(newOverlayKey(txID, index)); ok {
			return &models.UtxoSpendState{
				DeletedSlot:   model.DeletedSlot,
				SpentAtTxHash: bytes.Clone(model.SpentAtTxHash),
			}, nil
		}
	}
	u := s.utxoSQL()
	args := u.refArgs(txID, sql.NullInt64{Int64: int64(index), Valid: true})
	query := u.getSpendState
	row := s.queryRowCached(ctx, db, query, args...)
	var state models.UtxoSpendState
	var deletedSlot sql.NullInt64
	var spentByID sql.NullInt64
	var spentBy []byte
	if err := row.Scan(&deletedSlot, &spentByID, &spentBy); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf(
			"get UTxO spend state %x#%d: %w",
			txID,
			index,
			err,
		)
	}
	state.DeletedSlot = uint64(deletedSlot.Int64)
	state.SpentAtTxHash = types.NullableHash(spentBy)
	return &state, nil
}

func (s *Store) getUtxo(
	txID []byte,
	index uint32,
	txn types.Txn,
	includeSpent bool,
) (*models.Utxo, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if overlay := retainedOverlayFromQueryer(db); overlay != nil {
		if overlay.err != nil {
			return nil, overlay.err
		}
		if model, ok := overlay.retainedUtxo(newOverlayKey(txID, index)); ok {
			if !includeSpent &&
				(model.DeletedSlot != 0 || len(model.SpentAtTxHash) != 0) {
				return nil, nil
			}
			return model, nil
		}
	}
	u := s.utxoSQL()
	query := u.getLiveByRef
	if includeSpent {
		query = u.getIncludingSpent
	}
	args := u.refArgs(txID, sql.NullInt64{Int64: int64(index), Valid: true})
	sqlRow := s.queryRowCached(ctx, db, query, args...)
	row, err := scanUtxoRow(sqlRow)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get UTxO %x#%d: %w", txID, index, err)
	}
	ret, err := utxoFromSQLite(row)
	if err != nil {
		return nil, err
	}
	if err := s.loadUtxoAssets(ctx, db, []*models.Utxo{ret}); err != nil {
		return nil, err
	}
	return ret, nil
}

func scanUtxoRow(row *sql.Row) (utxoRow, error) {
	var ret utxoRow
	err := row.Scan(ret.scanArgs()...)
	return ret, err
}

// utxoRefsMaxPerQuery caps the exact references resolved per statement. Each
// reference binds two parameters, so 200 stays under SQLite's conservative
// 999-parameter configuration and its 500-term compound-select limit.
const utxoRefsMaxPerQuery = 200

// utxosByExactRefs looks up the distinct (tx_id, output_idx) references
// and applies any additional predicate to the matched rows.
func (s *Store) utxosByExactRefs(
	txn types.Txn,
	refs []models.UtxoId,
	filter string,
	filterArgs ...any,
) ([]models.Utxo, error) {
	refs = dedupeUtxoIDs(refs)
	ret := []models.Utxo{}
	for start := 0; start < len(refs); start += utxoRefsMaxPerQuery {
		end := min(start+utxoRefsMaxPerQuery, len(refs))
		batch := refs[start:end]
		predicate, args := s.utxoSQL().exactRefs(batch)
		if filter != "" {
			predicate += " AND " + filter
			args = append(args, filterArgs...)
		}
		utxos, err := s.queryUtxosWithAssets(txn, predicate, args, "")
		if err != nil {
			return nil, err
		}
		ret = append(ret, utxos...)
	}
	return ret, nil
}

// GetUtxosByRefs retrieves multiple live UTxOs by their (tx_id, output_idx)
// references in a single batch. Refs with no matching live UTxO are simply
// absent from the result. A ref repeated in the input yields at most one
// row, keeping one-row-per-requested-ref semantics for callers.
func (s *Store) GetUtxosByRefs(
	refs []models.UtxoId,
	txn types.Txn,
) ([]models.Utxo, error) {
	return s.utxosByExactRefs(txn, refs, liveJoined)
}

// GetUtxosByRefsAsOf retrieves the UTxOs matching refs as they stood at
// atSlot: created at-or-before atSlot and either still live (no spend row)
// or spent strictly after it (spend slot > atSlot). See the UtxoStore
// interface doc comment for the retention caveat callers must enforce
// themselves -- a row spent long enough ago can already be hard-deleted by
// the periodic stability-window cleanup regardless of atSlot.
func (s *Store) GetUtxosByRefsAsOf(
	refs []models.UtxoId,
	atSlot uint64,
	txn types.Txn,
) ([]models.Utxo, error) {
	slot, err := checkedInt64(atSlot)
	if err != nil {
		return nil, err
	}
	// The exact-ref projection treats a missing legacy creation slot as zero.
	return s.utxosByExactRefs(
		txn, refs, "COALESCE(utxo.added_slot, 0) <= ? AND "+liveAtSlotJoined,
		slot, slot,
	)
}

// dedupeUtxoIDs returns ids with duplicate (Hash, Idx) pairs removed,
// preserving the order of first occurrence.
func dedupeUtxoIDs(ids []models.UtxoId) []models.UtxoId {
	seen := make(map[string]struct{}, len(ids))
	ret := make([]models.UtxoId, 0, len(ids))
	key := make([]byte, 0, 36)
	for _, id := range ids {
		// The fixed-width index suffix keeps the key unambiguous for any
		// hash length.
		key = binary.BigEndian.AppendUint32(append(key[:0], id.Hash...), id.Idx)
		if _, ok := seen[string(key)]; ok {
			continue
		}
		seen[string(key)] = struct{}{}
		ret = append(ret, id)
	}
	return ret
}

// GetUtxosAddedAfterSlot returns every UTxO added after slot, newest first.
//
// The rollback sweep calls this (through UtxosDeleteRolledback) immediately
// before DeleteUtxosAfterSlot, to hand the blob store the objects it has to
// drop. The statement used to end in "ORDER BY id DESC". id is the rowid, so
// SQLite satisfied that by walking the table backwards -- a full SCAN, with
// readahead defeated by the descending direction -- rather than
// range-searching idx_utxo_added_slot, and the sweep read the entire utxo
// table to return the handful of rows a rollback actually touches.
//
// Ordering by added_slot first fixes it without giving up a deterministic
// order: idx_utxo_added_slot is (added_slot, rowid) and id is the rowid, so
// "ORDER BY added_slot DESC, id DESC" is exactly that index's reverse order.
// SQLite walks the matching range backwards and needs no sorter, at every
// table size and whether or not ANALYZE has run.
// TestGetUtxosAddedAfterSlotUsesSlotIndex pins the plan.
var getUtxosAddedAfterSlotQuery = `-- name: GetUtxosAddedAfterSlot :many
SELECT ` + utxoRowColumns + `
FROM utxo` + utxoSpendJoin + `
WHERE utxo.added_slot > ?
ORDER BY utxo.added_slot DESC, utxo.id DESC`

func (s *Store) GetUtxosAddedAfterSlot(
	slot uint64,
	txn types.Txn,
) ([]models.Utxo, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	return s.queryUtxoModels(ctx, db, getUtxosAddedAfterSlotQuery, sqlSlot)
}

func (s *Store) GetLiveUtxosBySlot(
	slot uint64,
	txn types.Txn,
) ([]models.UtxoId, error) {
	return s.getUtxoRefsBySlot(slot, txn, true)
}

func (s *Store) GetUtxosBySlot(
	slot uint64,
	txn types.Txn,
) ([]models.UtxoId, error) {
	return s.getUtxoRefsBySlot(slot, txn, false)
}

func (s *Store) getUtxoRefsBySlot(
	slot uint64,
	txn types.Txn,
	liveOnly bool,
) ([]models.UtxoId, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	arg := sql.NullInt64{Int64: sqlSlot, Valid: true}
	var rows []sqlitequery.GetLiveUtxoRefsBySlotRow
	if liveOnly {
		rows, err = q.GetLiveUtxoRefsBySlot(ctx, arg)
	} else {
		var all []sqlitequery.GetUtxoRefsBySlotRow
		all, err = q.GetUtxoRefsBySlot(ctx, arg)
		rows = make([]sqlitequery.GetLiveUtxoRefsBySlotRow, len(all))
		for i := range all {
			rows[i] = sqlitequery.GetLiveUtxoRefsBySlotRow(all[i])
		}
	}
	if err != nil {
		return nil, err
	}
	ret := make([]models.UtxoId, 0, len(rows))
	for _, row := range rows {
		ret = append(ret, models.UtxoId{
			Hash: row.TxHash,
			Idx:  uint32(row.OutputIdx),
		})
	}
	return ret, nil
}

// GetUtxosByAddress runs one OR-joined query per chunk of patterns -- a
// single statement covering every pattern can exceed the dialect's
// bound-parameter limit (e.g. SQLite's 999) or its OR-expression tree depth
// limit once enough addresses are requested. Chunking is bounded by both
// accumulated bind-argument count and branch count: a pattern whose
// exact-address hash decodes as the zero hash for both payment and staking
// (e.g. a Byron address with an all-zero payment hash) falls back to a
// zero-argument branch in AppendUtxoAddressPatternOrBranch, so
// argument-count alone would never chunk a run of such patterns before the
// expression tree overflowed. Candidates are deduplicated by (tx id, output
// index) across chunks -- a coarse, non-selective branch (e.g. the
// zero-argument fallback above) can return the same candidate rows from
// every chunk it appears in -- before assets are loaded once on the final
// deduplicated set, so asset-loading cost is bounded by the result size
// rather than chunk count times candidate-set size.
//
// maxResults is an optional, caller-supplied bound on the number of candidate
// rows this call may materialize; zero or negative means unbounded. Exceeding
// a positive bound returns models.ErrTooManyUtxoResults rather than silently
// truncating the answer.
func (s *Store) GetUtxosByAddress(
	patterns []models.UtxoAddressPattern,
	maxResults int,
	txn types.Txn,
) ([]models.Utxo, error) {
	return s.utxosByAddressPatterns(
		"GetUtxosByAddress",
		patterns,
		liveJoined,
		nil,
		maxResults,
		txn,
	)
}

func (s *Store) GetUtxosByAddressAsOf(
	patterns []models.UtxoAddressPattern,
	atSlot uint64,
	maxResults int,
	txn types.Txn,
) ([]models.Utxo, error) {
	sqlSlot, err := checkedInt64(atSlot)
	if err != nil {
		return nil, err
	}
	return s.utxosByAddressPatterns(
		"GetUtxosByAddressAsOf",
		patterns,
		"utxo.added_slot <= ? AND "+liveAtSlotJoined,
		[]any{sqlSlot, sqlSlot},
		maxResults,
		txn,
	)
}

// utxosByAddressPatterns runs the chunked, bounded address lookup shared by
// GetUtxosByAddress and GetUtxosByAddressAsOf. liveness selects which rows
// count as unspent and is ANDed ahead of every chunk's address branches;
// livenessArgs are its bind parameters and count against each chunk's
// parameter budget.
func (s *Store) utxosByAddressPatterns(
	name string,
	patterns []models.UtxoAddressPattern,
	liveness string,
	livenessArgs []any,
	maxResults int,
	txn types.Txn,
) ([]models.Utxo, error) {
	if len(patterns) == 0 {
		return nil, nil
	}
	if maxResults <= 0 {
		maxResults = math.MaxInt
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	paramLimit := s.dialect.ParameterLimit()
	// chunkQueryLimit is a fixed per-chunk SQL LIMIT, one more than
	// maxResults, computed once rather than shrunk by the deduplicated
	// count already collected (len(ret)). A shrinking limit is unsound
	// across overlapping chunks: chunk A's coarse branch and chunk B's
	// exact-address branch can both match the same physical row, so a
	// chunk full of already-seen duplicates would leave no budget left
	// to see a chunk's own, still-unseen matches, silently returning an
	// incomplete answer instead of detecting the overflow. A fixed
	// maxResults+1 per chunk avoids that: by construction, at most
	// maxResults of a chunk's returned rows can already be in ret
	// (ret's own length is checked against maxResults after every
	// insertion below), so whenever a chunk's true match count exceeds
	// maxResults+1, at least one of its returned rows is guaranteed to
	// be new, which is what actually proves the overflow. 0 means
	// unbounded, guarding maxResults+1 against overflow when the caller
	// passes math.MaxInt (a query-level LIMIT would be moot at that
	// bound regardless).
	chunkQueryLimit := 0
	if maxResults < math.MaxInt {
		chunkQueryLimit = maxResults + 1
	}
	// queryUtxos appends one extra bind parameter for the LIMIT clause
	// whenever chunkQueryLimit > 0. That parameter must be reserved here
	// too, or a chunk that fills exactly to paramLimit on WHERE-clause
	// args alone produces a statement with paramLimit+1 total parameters,
	// which the dialect may reject.
	limitParamReserve := len(livenessArgs)
	if chunkQueryLimit > 0 {
		limitParamReserve++
	}
	type utxoKey struct {
		txId string
		idx  uint32
	}
	seen := make(map[utxoKey]struct{})
	var ret []models.Utxo
	var branches []string
	var args []any
	runQuery := func() error {
		if len(branches) == 0 {
			return nil
		}
		utxos, err := s.queryUtxos(
			txn,
			liveness+" AND ("+strings.Join(branches, " OR ")+")",
			append(slices.Clone(livenessArgs), args...),
			"",
			chunkQueryLimit,
		)
		if err != nil {
			return err
		}
		for i := range utxos {
			key := utxoKey{string(utxos[i].TxId), utxos[i].OutputIdx}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			ret = append(ret, utxos[i])
			if len(ret) > maxResults {
				return fmt.Errorf(
					"%s: %w (maxResults=%d)",
					name,
					models.ErrTooManyUtxoResults,
					maxResults,
				)
			}
		}
		branches = nil
		args = nil
		return nil
	}
	for _, pattern := range patterns {
		var branchOrs []string
		var branchArgs []any
		if err := models.AppendUtxoAddressPatternOrBranch(
			&branchOrs,
			&branchArgs,
			pattern,
		); err != nil {
			return nil, err
		}
		if len(branches) > 0 &&
			(len(args)+len(branchArgs)+limitParamReserve > paramLimit ||
				len(branches)+len(branchOrs) >= max(1, paramLimit/2)) {
			if err := runQuery(); err != nil {
				return nil, err
			}
		}
		branches = append(branches, branchOrs...)
		args = append(args, branchArgs...)
	}
	if err := runQuery(); err != nil {
		return nil, err
	}
	pointers := make([]*models.Utxo, len(ret))
	for i := range ret {
		pointers[i] = &ret[i]
	}
	if err := s.loadUtxoAssets(ctx, db, pointers); err != nil {
		return nil, err
	}
	return ret, nil
}

// utxoOrderingClauses builds the FROM source and WHERE predicate shared by
// GetUtxosByAddressWithOrdering and CountUtxosByAddressWithOrdering. The
// returned args follow the placeholders in from, then predicate. The
// predicate excludes any keyset (query.After) bound, which only
// GetUtxosByAddressWithOrdering applies. A CreatedFrom/CreatedTo range
// compares the producing transaction position, so from then also joins that
// transaction.
func utxoOrderingClauses(
	query *models.UtxoWithOrderingQuery,
	crossJoin bool,
) (string, string, []any, error) {
	from := "utxo" + utxoSpendJoin
	predicate := liveJoined
	args := []any{}
	slotExpr, blockIndexExpr := utxoOrderingSlotExpr, utxoOrderingBlockIndexExpr
	stored := utxoOrderingStored(query)
	if stored {
		slotExpr, blockIndexExpr = utxoStoredSlotExpr, utxoStoredBlockIndexExpr
	}
	if len(query.IndexedExactAddress) > 0 {
		if query.MatchAllAddresses || len(query.AddressPatterns) != 0 {
			return "", "", nil, errors.New(
				"indexed exact address cannot be combined with address patterns",
			)
		}
		// utxo_address leads: its ordering index serves the page order, so
		// on SQLite CROSS JOIN fixes the loop order and keeps the join to utxo
		// from being reordered ahead of it. PostgreSQL does not accept ON after
		// CROSS JOIN and plans the lookup from the address index on its own.
		join := "JOIN"
		if crossJoin {
			join = "CROSS JOIN"
		}
		from = "utxo_address " + join + " utxo ON utxo.id = utxo_address.utxo_id" +
			utxoSpendJoin
		// Liveness is tested on utxo_address.utxo_id, not through the spend
		// join, so SQLite probes utxo_spend from the index entry before it
		// reads the utxo row. A busy address holds few live outputs among
		// many spent ones, and reading the utxo row of every spent one cost
		// more than half the scan.
		predicate = liveUtxoOf("utxo_address.utxo_id") +
			" AND utxo_address.address_id = " + addressIDSubquery
		slotExpr = utxoAddressSlotExpr
		blockIndexExpr = utxoAddressBlockIndexExpr
		args = append(args, query.IndexedExactAddress)
	} else {
		switch {
		case query.MatchAllAddresses:
		case len(query.AddressPatterns) == 0:
			predicate += " AND 1 = 0"
		default:
			branches := []string{}
			for _, pattern := range query.AddressPatterns {
				if err := models.AppendUtxoAddressPatternOrBranch(
					&branches,
					&args,
					pattern,
				); err != nil {
					return "", "", nil, err
				}
			}
			if len(branches) == 0 {
				predicate += " AND 1 = 0"
			} else {
				predicate += " AND (" + strings.Join(branches, " OR ") + ")"
			}
		}
	}
	if query.FilterByAsset {
		if len(query.AssetPolicyID) == 0 {
			return "", "", nil, models.ErrEmptyAssetPolicyID
		}
		identityFilter := "i.policy_id = ?"
		assetArgs := []any{query.AssetPolicyID}
		if query.AssetName != nil {
			identityFilter += " AND i.name = ?"
			assetArgs = append(assetArgs, query.AssetName)
		}
		predicate += utxoHoldsAssetPredicate(
			identityFilter, query.MatchAllAddresses,
		)
		args = append(args, assetArgs...)
	}
	if len(query.AnyAsset) > 0 {
		predicate, args = appendUtxoAnyAssetPredicate(
			predicate, args, query.AnyAsset, query.MatchAllAddresses,
		)
	}
	if utxoOrderingRanged(query) && len(query.IndexedExactAddress) == 0 &&
		!stored {
		from += utxoProducerJoin
	}
	if from := query.CreatedFrom; from != nil {
		predicate += " AND (" + slotExpr + " > ? OR (" +
			slotExpr + " = ? AND " +
			blockIndexExpr + " >= ?))"
		args = append(args, from.Slot, from.Slot, from.TxIndex)
	}
	if to := query.CreatedTo; to != nil {
		predicate += " AND (" + slotExpr + " < ? OR (" +
			slotExpr + " = ? AND " +
			blockIndexExpr + " <= ?))"
		args = append(args, to.Slot, to.Slot, to.TxIndex)
	}
	return from, predicate, args, nil
}

// appendUtxoAnyAssetPredicate restricts utxo to outputs holding an asset
// that one of patterns admits. A pattern with neither a policy nor a name
// admits every asset, so the holdings alone decide.
func appendUtxoAnyAssetPredicate(
	predicate string,
	args []any,
	patterns []models.UtxoAssetPattern,
	matchAll bool,
) (string, []any) {
	identities := make([]string, 0, len(patterns))
	identityArgs := make([]any, 0, 2*len(patterns))
	for _, asset := range patterns {
		var conds []string
		if len(asset.PolicyID) > 0 {
			conds = append(conds, "i.policy_id = ?")
			identityArgs = append(identityArgs, asset.PolicyID)
		}
		if asset.Name != nil {
			// A name without a policy is served by idx_asset_identity_name.
			conds = append(conds, "i.name = ?")
			identityArgs = append(identityArgs, asset.Name)
		}
		if len(conds) == 0 {
			return predicate + utxoHoldsAnyAssetPredicate, args
		}
		identities = append(identities, "("+strings.Join(conds, " AND ")+")")
	}
	predicate += utxoHoldsAssetPredicate(
		"("+strings.Join(identities, " OR ")+")", matchAll,
	)
	return predicate, append(args, identityArgs...)
}

// utxoHoldsAnyAssetPredicate restricts utxo to outputs holding any native
// asset. It stays a per-row probe even with nothing else narrowing the live
// set: holders are a large share of it, so a page that reads the creation
// order (utxoOrderingStored) meets its limit after a few probes, while driving
// from the holdings reads every one of them before the first row.
const utxoHoldsAnyAssetPredicate = " AND EXISTS (SELECT 1 FROM asset_holding h " +
	"WHERE h.utxo_id = utxo.id)"

// historyAssetHoldingsBound is the most holdings an asset may have, spent
// ones included, for a history page to read them all.
// Holdings carry no creation position, so resolving them first reads every
// holding of the asset, live or spent, and sorts the matching ones on every
// page whatever the cursor and the status filter. Up to this bound that is a
// small constant per page; past it the creation order is the access path,
// where a cursor starts the walk where the previous page ended.
const historyAssetHoldingsBound = 8192

// assetHoldingsWithin reports whether the asset_identity rows that
// identityFilter (a condition on alias i, bound to identityArgs) admits have
// at most bound holdings in total, whatever the state of the outputs holding
// them. It reads at most bound+1 index entries of idx_asset_holding_asset_id.
func (s *Store) assetHoldingsWithin(
	ctx context.Context,
	db queryer,
	identityFilter string,
	identityArgs []any,
	bound int,
) (bool, error) {
	var holdings int
	err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(
			"SELECT COUNT(*) FROM (SELECT 1 FROM asset_holding h "+
				"WHERE h.asset_id IN (SELECT i.id FROM asset_identity i "+
				"WHERE "+identityFilter+") LIMIT "+
				strconv.Itoa(bound+1)+") AS bounded",
		),
		identityArgs...,
	).Scan(&holdings)
	if err != nil {
		return false, fmt.Errorf("count asset holdings: %w", err)
	}
	return holdings <= bound, nil
}

// utxoHoldsAssetPredicate restricts utxo to outputs holding an asset_identity
// row that identityFilter, a condition on alias i, admits.
func utxoHoldsAssetPredicate(identityFilter string, matchAll bool) string {
	if matchAll {
		// Nothing else narrows the live UTxO set, so probing the holdings
		// once per live UTxO costs the same however few hold the asset.
		// Resolve the asset's live holdings first, a range of
		// idx_asset_holding_asset_id filtered by the spend table, and look
		// the UTxOs up by primary key.
		return " AND utxo.id IN (SELECT h.utxo_id FROM " +
			"asset_holding h WHERE h.asset_id IN (SELECT i.id FROM " +
			"asset_identity i WHERE " + identityFilter + ")" +
			" AND " + liveUtxoOf("h.utxo_id") + ")"
	}
	return " AND EXISTS (SELECT 1 FROM asset_holding h " +
		"JOIN asset_identity i ON i.id = h.asset_id " +
		"WHERE h.utxo_id = utxo.id AND " + identityFilter + ")"
}

// utxoOrderingStored reports whether a page without an exact address orders
// by the creation position stored on utxo (utxoStoredSlotExpr) rather than
// recomputing it from the producer. The two are equal, so the order and the
// cursor are the same; the stored one is read in order from
// idx_utxo_created_position, so a page stops at its limit. That suits only a
// page with nothing selective, every live output or every one holding any
// native asset: a selective filter is cheaper driven from its own index and
// sorted, while walking the creation order would visit every live output
// before a rare match.
func utxoOrderingStored(query *models.UtxoWithOrderingQuery) bool {
	if len(query.IndexedExactAddress) > 0 || !query.MatchAllAddresses ||
		query.FilterByAsset {
		return false
	}
	return len(query.AnyAsset) == 0 ||
		slices.ContainsFunc(query.AnyAsset, func(p models.UtxoAssetPattern) bool {
			return len(p.PolicyID) == 0 && p.Name == nil
		})
}

// utxoOrderingRanged reports whether the query bounds the producing
// transaction position, which needs utxoProducerJoin in its FROM clause.
func utxoOrderingRanged(query *models.UtxoWithOrderingQuery) bool {
	return query.CreatedFrom != nil || query.CreatedTo != nil
}

// utxoProducerJoin joins the application row of the transaction that
// produced a UTxO, whose block position the output takes. A producer that
// was never applied here, as with an imported output, has none, and the
// output takes its own added_slot.
const utxoProducerJoin = `
LEFT JOIN applied_transaction
    ON applied_transaction.tx_id = utxo.tx_id`

const (
	utxoOrderingSlotExpr       = `COALESCE(applied_transaction.slot, utxo.added_slot)`
	utxoOrderingBlockIndexExpr = `COALESCE(applied_transaction.block_index, 0)`
	// An exact-address page orders by the position copied onto utxo_address
	// (utxoAddressOrderSet), which equals the expressions above.
	utxoAddressSlotExpr       = `utxo_address.slot`
	utxoAddressBlockIndexExpr = `utxo_address.block_index`
	// The stored creation position equals the expressions above (see
	// utxoOrderingStored).
	utxoStoredSlotExpr       = `utxo.created_slot`
	utxoStoredBlockIndexExpr = `utxo.created_block_index`
)

// utxoOrderingCrossJoin reports whether the statement fixes the loop order of
// an exact-address page with CROSS JOIN, which keeps SQLite from reordering the
// join to utxo ahead of the address index that serves the page order.
func utxoOrderingCrossJoin(
	dialect string,
	query *models.UtxoWithOrderingQuery,
) bool {
	return dialect == "sqlite" && len(query.IndexedExactAddress) > 0
}

func countUtxosOrderingStatement(
	query *models.UtxoWithOrderingQuery,
	crossJoin bool,
) (string, []any, error) {
	from, predicate, args, err := utxoOrderingClauses(query, crossJoin)
	if err != nil {
		return "", nil, err
	}
	return "SELECT COUNT(*) FROM " + from + " WHERE " + predicate, args, nil
}

// utxoOrderingRowColumns selects the output's full row and its position.
func utxoOrderingRowColumns(slotExpr, blockIndexExpr string) string {
	return utxoRowColumns + ",\n       " + slotExpr + ", " + blockIndexExpr
}

// utxoOrderingRefColumns selects only the output's reference. The ordering
// expressions stay in ORDER BY, so the position orders the page but is not
// selected, and the output's value columns are not read.
func utxoOrderingRefColumns(_, _ string) string {
	return `(SELECT p.hash FROM "transaction" AS p WHERE p.id = utxo.tx_id), ` +
		"utxo.output_idx"
}

// utxoOrderingStatementColumns builds the page query over the FROM source and
// WHERE predicate of utxoOrderingClauses, with the select list chosen by
// columns from the slot and block index expressions of the page order.
// afterTxID is the row id of query.After.TxId when a keyset bound is set. An
// exact-address page orders by the position copied onto utxo_address, so its
// order is read from idx_utxo_address_order instead of sorted.
func utxoOrderingStatementColumns(
	query *models.UtxoWithOrderingQuery,
	from string,
	predicate string,
	args []any,
	afterTxID any,
	columns func(slotExpr, blockIndexExpr string) string,
) (string, []any) {
	indexed := len(query.IndexedExactAddress) > 0
	slotExpr := utxoOrderingSlotExpr
	blockIndexExpr := utxoOrderingBlockIndexExpr
	outputIdxExpr := "utxo.output_idx"
	txIDExpr := "utxo.tx_id"
	if indexed {
		slotExpr = utxoAddressSlotExpr
		blockIndexExpr = utxoAddressBlockIndexExpr
		outputIdxExpr = "utxo_address.output_idx"
		txIDExpr = "utxo_address.tx_id"
	} else if utxoOrderingStored(query) {
		slotExpr = utxoStoredSlotExpr
		blockIndexExpr = utxoStoredBlockIndexExpr
	} else if !utxoOrderingRanged(query) {
		from += utxoProducerJoin
	}
	if query.After != nil {
		comparison, bound := ">", ">="
		if query.Descending {
			comparison, bound = "<", "<="
		}
		// The leading slot bound repeats the first term of the keyset
		// comparison as a plain range, which an ordered index can seek.
		predicate += `
 AND ` + slotExpr + ` ` + bound + ` ?
 AND (
     ` + slotExpr + ` ` + comparison + ` ?
     OR (` + slotExpr + ` = ? AND ` + blockIndexExpr + ` ` + comparison + ` ?)
     OR (` + slotExpr + ` = ? AND ` + blockIndexExpr + ` = ?
         AND ` + outputIdxExpr + ` ` + comparison + ` ?)
     OR (` + slotExpr + ` = ? AND ` + blockIndexExpr + ` = ?
         AND ` + outputIdxExpr + ` = ? AND ` + txIDExpr + ` ` + comparison + ` ?)
 )`
		args = append(
			args,
			query.After.Slot,
			query.After.Slot,
			query.After.Slot,
			query.After.BlockIndex,
			query.After.Slot,
			query.After.BlockIndex,
			query.After.OutputIdx,
			query.After.Slot,
			query.After.BlockIndex,
			query.After.OutputIdx,
			afterTxID,
		)
	}
	orderDir := "ASC"
	if query.Descending {
		orderDir = "DESC"
	}
	statement := `
SELECT ` + columns(slotExpr, blockIndexExpr) + `
FROM ` + from + `
WHERE ` + predicate + `
ORDER BY ` + slotExpr + ` ` + orderDir + `, ` + blockIndexExpr + ` ` + orderDir + `,
         ` + outputIdxExpr + ` ` + orderDir + `, ` + txIDExpr + ` ` + orderDir
	return addLimitOffset(statement, args, query.Limit, query.Offset)
}

// utxoOrderingPageStatement validates query and builds its page statement
// with the select list columns chooses. name labels errors with the calling
// method.
func (s *Store) utxoOrderingPageStatement(
	name string,
	query *models.UtxoWithOrderingQuery,
	txn types.Txn,
	columns func(slotExpr, blockIndexExpr string) string,
) (queryer, context.Context, string, []any, error) {
	if query == nil {
		return nil, nil, "", nil, fmt.Errorf(
			"%s: %w", name, models.ErrNilUtxoWithOrderingQuery,
		)
	}
	if query.OutputFilter != nil {
		return nil, nil, "", nil, fmt.Errorf(
			"%s: %w", name, models.ErrOutputFilterRequiresPage,
		)
	}
	if query.After != nil && query.Offset > 0 {
		return nil, nil, "", nil, fmt.Errorf(
			"%s: %w", name, models.ErrOffsetKeysetUnsupported,
		)
	}
	if query.Offset > 0 &&
		models.RequiresExactAddressFilter(query.AddressPatterns) {
		return nil, nil, "", nil, fmt.Errorf(
			"%s: %w", name, models.ErrOffsetRequiresCoarseMatch,
		)
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, nil, "", nil, err
	}
	from, predicate, args, err := utxoOrderingClauses(
		query, utxoOrderingCrossJoin(s.dialect.Name(), query),
	)
	if err != nil {
		return nil, nil, "", nil, fmt.Errorf("%s: %w", name, err)
	}
	var afterTxID any
	if query.After != nil {
		afterTxID, err = s.cursorTxID(ctx, db, query.After.TxId)
		if err != nil {
			return nil, nil, "", nil, err
		}
	}
	statement, args := utxoOrderingStatementColumns(
		query, from, predicate, args, afterTxID, columns,
	)
	return db, ctx, statement, args, nil
}

func (s *Store) GetUtxosByAddressWithOrdering(
	query *models.UtxoWithOrderingQuery,
	txn types.Txn,
) ([]models.UtxoWithOrdering, error) {
	db, ctx, statement, args, err := s.utxoOrderingPageStatement(
		"GetUtxosByAddressWithOrdering", query, txn,
		utxoOrderingRowColumns,
	)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(statement),
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []models.UtxoWithOrdering{}
	pointers := []*models.Utxo{}
	for rows.Next() {
		item, err := scanUtxoWithOrdering(rows)
		if err != nil {
			return nil, err
		}
		ret = append(ret, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if query.SkipAssets {
		return ret, nil
	}
	for i := range ret {
		pointers = append(pointers, &ret[i].Utxo)
	}
	if err := s.loadUtxoAssets(ctx, db, pointers); err != nil {
		return nil, err
	}
	return ret, nil
}

// GetUtxoRefsByAddressWithOrdering returns the references of the live UTxOs
// GetUtxosByAddressWithOrdering would return for query, in the same order and
// with the same Limit, Offset and After bounds, without reading the outputs'
// value columns or assets. query.SkipAssets is implied.
func (s *Store) GetUtxoRefsByAddressWithOrdering(
	query *models.UtxoWithOrderingQuery,
	txn types.Txn,
) ([]models.UtxoId, error) {
	db, ctx, statement, args, err := s.utxoOrderingPageStatement(
		"GetUtxoRefsByAddressWithOrdering", query, txn,
		utxoOrderingRefColumns,
	)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(statement), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	refs := []models.UtxoId{}
	for rows.Next() {
		var ref models.UtxoId
		var idx sql.NullInt64
		if err := rows.Scan(&ref.Hash, &idx); err != nil {
			return nil, err
		}
		ref.Idx = uint32(idx.Int64)
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return refs, nil
}

// GetUtxosWithHistory returns the retained lifecycle of matching outputs,
// rather than limiting the query to the live UTxO set. The transaction joins
// are deliberately separate: tx_id identifies the producing transaction and
// the spend row's spender_tx_id the consuming one.
func (s *Store) GetUtxosWithHistory(
	query *models.UtxoHistoryQuery,
	txn types.Txn,
) ([]models.UtxoWithHistory, error) {
	if query == nil {
		return nil, fmt.Errorf(
			"GetUtxosWithHistory: %w",
			models.ErrNilUtxoHistoryQuery,
		)
	}
	if query.Status > models.UtxoHistoryStatusSpent {
		return nil, fmt.Errorf(
			"GetUtxosWithHistory: %w: %d",
			models.ErrInvalidUtxoHistoryStatus,
			query.Status,
		)
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}

	// created_slot and created_block_index store COALESCE(producer
	// application slot, added_slot) and COALESCE(producer block index, 0),
	// the position this read orders by. idx_utxo_created_position holds that
	// order, so a creation bound, a page cursor and either direction read an
	// index range in order and stop at the limit.
	createdSlotExpr := `utxo.created_slot`
	createdBlockIndexExpr := `utxo.created_block_index`
	outputIdxExpr := "utxo.output_idx"
	txIDExpr := "utxo.tx_id"
	from := "utxo" + utxoSpendJoin
	var indexedAddress []byte
	if query.ExactAddressIndexed && !query.MatchAllAddresses {
		indexedAddress, _, err = models.IndexedUtxoAddress(
			query.AddressPatterns,
		)
		if err != nil {
			return nil, fmt.Errorf("GetUtxosWithHistory: %w", err)
		}
	}
	if len(indexedAddress) > 0 {
		// Read only the address's own outputs from idx_utxo_address_order,
		// whose (slot, block_index, output_idx, tx_id) copy the creation
		// position, so the page is an index range in order and outputs of
		// other addresses sharing its credentials are never visited. SQLite's CROSS JOIN keeps utxo_address the outer loop, as
		// in utxoOrderingClauses.
		join := "JOIN"
		if s.dialect.Name() == "sqlite" {
			join = "CROSS JOIN"
		}
		from = "utxo_address " + join +
			" utxo ON utxo.id = utxo_address.utxo_id" + utxoSpendJoin
		createdSlotExpr = utxoAddressSlotExpr
		createdBlockIndexExpr = utxoAddressBlockIndexExpr
		outputIdxExpr = "utxo_address.output_idx"
		txIDExpr = "utxo_address.tx_id"
	}
	var afterTxID any
	predicate := "1 = 1"
	args := []any{}
	switch {
	case query.MatchAllAddresses:
	case len(indexedAddress) > 0:
		predicate += " AND utxo_address.address_id = " + addressIDSubquery
		args = append(args, indexedAddress)
	case len(query.AddressPatterns) == 0:
		predicate += " AND 1 = 0"
	default:
		appendBranch := models.AppendUtxoAddressPatternOrBranch
		if query.ExactAddressIndexed {
			appendBranch = models.AppendIndexedUtxoAddressPatternOrBranch
		}
		branches := []string{}
		for _, pattern := range query.AddressPatterns {
			if err := appendBranch(
				&branches,
				&args,
				pattern,
			); err != nil {
				return nil, fmt.Errorf("GetUtxosWithHistory: %w", err)
			}
		}
		if len(branches) == 0 {
			predicate += " AND 1 = 0"
		} else {
			predicate += " AND (" + strings.Join(branches, " OR ") + ")"
		}
	}

	switch query.Status {
	case models.UtxoHistoryStatusAll:
	case models.UtxoHistoryStatusUnspent:
		predicate += " AND " + liveJoined
	case models.UtxoHistoryStatusSpent:
		predicate += " AND s.slot IS NOT NULL"
	}
	if query.FilterByAsset {
		if len(query.AssetPolicyID) == 0 {
			return nil, fmt.Errorf(
				"GetUtxosWithHistory: %w",
				models.ErrEmptyAssetPolicyID,
			)
		}
		identityFilter := "i.policy_id = ?"
		identityArgs := []any{query.AssetPolicyID}
		if query.AssetName != nil {
			identityFilter += " AND i.name = ?"
			identityArgs = append(identityArgs, query.AssetName)
		}
		args = append(args, identityArgs...)
		if query.MatchAllAddresses &&
			query.AssetPath == models.UtxoHistoryAssetPathUnset {
			// A query pinned to one transaction reads through the
			// transaction index and tests the asset on the few outputs it
			// finds, so counting the asset's holdings would only add a read.
			query.AssetPath = models.UtxoHistoryAssetPathCreationOrder
			if len(query.TransactionID) == 0 {
				rare, err := s.assetHoldingsWithin(
					ctx, db, identityFilter, identityArgs,
					historyAssetHoldingsBound,
				)
				if err != nil {
					return nil, err
				}
				if rare {
					query.AssetPath = models.UtxoHistoryAssetPathHoldings
				}
			}
		}
		if query.MatchAllAddresses &&
			query.AssetPath == models.UtxoHistoryAssetPathHoldings {
			// No address narrows the outputs and few hold the asset, so
			// resolve its holdings from idx_asset_holding_asset_id and
			// reach utxo by primary key. Probing the holdings of each
			// output while walking the creation order visits every output
			// ever created before a rare asset's first match.
			predicate += " AND utxo.id IN (SELECT h.utxo_id FROM " +
				"asset_holding h WHERE h.asset_id IN (SELECT i.id FROM " +
				"asset_identity i WHERE " + identityFilter + "))"
		} else {
			predicate += " AND EXISTS (SELECT 1 FROM asset_holding h " +
				"JOIN asset_identity i ON i.id = h.asset_id " +
				"WHERE h.utxo_id = utxo.id AND " + identityFilter + ")"
		}
	}
	if len(query.TransactionID) > 0 {
		u := s.utxoSQL()
		predicate += u.historyTxFilter
		args = u.bindHashes(args, [][]byte{query.TransactionID}, 1)
	}
	if query.OutputIndex != nil {
		predicate += " AND utxo.output_idx = ?"
		args = append(args, *query.OutputIndex)
	}
	if query.MetadataLabel != nil {
		predicate += `
 AND EXISTS (
     SELECT 1 FROM transaction_metadata_label AS metadata_label
     WHERE metadata_label.transaction_id = utxo.tx_id
       AND metadata_label.label = ?
 )`
		args = append(args, strconv.FormatUint(*query.MetadataLabel, 10))
	}
	if query.CreatedAfter != nil {
		predicate += " AND " + createdSlotExpr + " >= ?"
		args = append(args, *query.CreatedAfter)
	}
	if query.CreatedBefore != nil {
		predicate += " AND " + createdSlotExpr + " <= ?"
		args = append(args, *query.CreatedBefore)
	}
	if query.SpentAfter != nil || query.SpentBefore != nil {
		// A live output has no spend row and must not match an inclusive
		// spent bound at slot zero.
		predicate += " AND s.utxo_id IS NOT NULL"
	}
	if query.SpentAfter != nil {
		predicate += " AND s.slot >= ?"
		args = append(args, *query.SpentAfter)
	}
	if query.SpentBefore != nil {
		predicate += " AND s.slot <= ?"
		args = append(args, *query.SpentBefore)
	}
	if query.After != nil {
		afterTxID, err = s.cursorTxID(ctx, db, query.After.TxId)
		if err != nil {
			return nil, err
		}
		comparison, bound := ">", ">="
		if query.Descending {
			comparison, bound = "<", "<="
		}
		// The leading slot bound repeats the first term of the keyset
		// comparison as a plain range, which the index can seek.
		predicate += `
 AND ` + createdSlotExpr + ` ` + bound + ` ?
 AND (
     ` + createdSlotExpr + ` ` + comparison + ` ?
     OR (` + createdSlotExpr + ` = ? AND ` + createdBlockIndexExpr + ` ` + comparison + ` ?)
     OR (` + createdSlotExpr + ` = ? AND ` + createdBlockIndexExpr + ` = ?
         AND ` + outputIdxExpr + ` ` + comparison + ` ?)
     OR (` + createdSlotExpr + ` = ? AND ` + createdBlockIndexExpr + ` = ?
         AND ` + outputIdxExpr + ` = ? AND ` + txIDExpr + ` ` + comparison + ` ?)
 )`
		args = append(
			args,
			query.After.Slot,
			query.After.Slot,
			query.After.Slot,
			query.After.BlockIndex,
			query.After.Slot,
			query.After.BlockIndex,
			query.After.OutputIdx,
			query.After.Slot,
			query.After.BlockIndex,
			query.After.OutputIdx,
			afterTxID,
		)
	}

	orderDirection := "ASC"
	if query.Descending {
		orderDirection = "DESC"
	}
	statement := `
SELECT ` + utxoRowColumns + `,
       ` + createdSlotExpr + `,
       ` + createdBlockIndexExpr + `,
       ` + appliedBlockHashSQL("created_transaction") + `,
       ` + appliedBlockHashSQL("spent_transaction") + `
FROM ` + from + `
LEFT JOIN applied_transaction AS created_transaction
    ON created_transaction.tx_id = utxo.tx_id
LEFT JOIN applied_transaction AS spent_transaction
    ON spent_transaction.tx_id = s.spender_tx_id
WHERE ` + predicate + `
ORDER BY ` + createdSlotExpr + ` ` + orderDirection + `,
         ` + createdBlockIndexExpr + ` ` + orderDirection + `,
         ` + outputIdxExpr + ` ` + orderDirection + `,
         ` + txIDExpr + ` ` + orderDirection
	statement, args = addLimitOffset(statement, args, query.Limit, 0)
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(statement),
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	ret := []models.UtxoWithHistory{}
	for rows.Next() {
		item, err := scanUtxoWithHistory(rows)
		if err != nil {
			return nil, err
		}
		ret = append(ret, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	pointers := make([]*models.Utxo, len(ret))
	for i := range ret {
		pointers[i] = &ret[i].Utxo
	}
	if err := s.loadUtxoAssets(ctx, db, pointers); err != nil {
		return nil, err
	}
	return ret, nil
}

// CountUtxosByAddressWithOrdering returns the number of live UTxOs matching
// query's coarse SQL predicate (address patterns and asset filter), without
// materializing rows. It rejects a query whose address patterns require
// CBOR-based exact-address filtering (see RequiresExactAddressFilter):
// the coarse predicate alone over-matches address forms that share a
// payment/delegation credential (for example pointer addresses), so a count
// against it would not equal the exact-match total.
func (s *Store) CountUtxosByAddressWithOrdering(
	query *models.UtxoWithOrderingQuery,
	txn types.Txn,
) (int, error) {
	if query == nil {
		return 0, fmt.Errorf(
			"CountUtxosByAddressWithOrdering: %w",
			models.ErrNilUtxoWithOrderingQuery,
		)
	}
	if query.OutputFilter != nil {
		return 0, fmt.Errorf(
			"CountUtxosByAddressWithOrdering: %w",
			models.ErrOutputFilterRequiresPage,
		)
	}
	if models.RequiresExactAddressFilter(query.AddressPatterns) {
		return 0, fmt.Errorf(
			"CountUtxosByAddressWithOrdering: %w",
			models.ErrExactAddressRequiresCbor,
		)
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	statement, args, err := countUtxosOrderingStatement(
		query, utxoOrderingCrossJoin(s.dialect.Name(), query),
	)
	if err != nil {
		return 0, fmt.Errorf("CountUtxosByAddressWithOrdering: %w", err)
	}
	var count int
	err = db.QueryRowContext(
		ctx,
		s.dialect.Rebind(statement),
		args...,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count utxos by address: %w", err)
	}
	return count, nil
}

func (s *Store) GetControlledAmountByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (uint64, error) {
	if len(stakingKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	return s.sumWideUint64(ctx, db, `
SELECT `+s.wideSumExpr("amount")+`
FROM utxo
WHERE credential_tag = ? AND staking_key_id = `+credentialIDSubquery+` AND `+liveUtxo,
		credentialTag,
		stakingKey,
	)
}

func (s *Store) HasUtxoByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (bool, error) {
	if len(stakingKey) == 0 {
		return false, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	var found int
	err = db.QueryRowContext(
		ctx,
		s.dialect.Rebind(`
SELECT 1
FROM utxo
WHERE credential_tag = ? AND staking_key_id = `+credentialIDSubquery+`
LIMIT 1`),
		credentialTag,
		stakingKey,
	).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("find utxo by stake credential: %w", err)
	}
	return true, nil
}

func (s *Store) GetLiveUtxoLovelace(txn types.Txn) (uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	return s.sumWideUint64(ctx, db, `-- name: GetLiveUtxoLovelace :one
SELECT `+s.wideSumExpr("amount")+`
FROM utxo
WHERE `+liveUtxo)
}

func (s *Store) GetUtxoPaymentScriptByCredential(
	credentialTag uint8,
	stakingKey []byte,
	paymentKeys [][]byte,
	txn types.Txn,
) (map[string]bool, error) {
	ret := make(map[string]bool, len(paymentKeys))
	if len(stakingKey) == 0 || len(paymentKeys) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve read DB for payment script by stake credential: %w",
			err,
		)
	}
	paymentKeys = dedupeByteSlices(paymentKeys)
	chunkSize := max(1, s.dialect.ParameterLimit()-2)
	for start := 0; start < len(paymentKeys); start += chunkSize {
		end := min(start+chunkSize, len(paymentKeys))
		chunk := paymentKeys[start:end]
		err := func() error {
			args := make([]any, 0, len(chunk)+2)
			args = append(args, credentialTag, stakingKey)
			for _, key := range chunk {
				args = append(args, key)
			}
			rows, err := db.QueryContext(
				ctx,
				s.dialect.Rebind(`
SELECT DISTINCT pc.hash, utxo.payment_script
FROM utxo
JOIN credential AS pc ON pc.id = utxo.payment_key_id
WHERE utxo.credential_tag = ?
  AND utxo.staking_key_id = `+credentialIDSubquery+`
  AND pc.hash IN (`+bindPlaceholders(len(chunk))+`)`),
				args...,
			)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var key []byte
				var script sql.NullBool
				if err := rows.Scan(&key, &script); err != nil {
					return err
				}
				ret[hex.EncodeToString(key)] = script.Bool
			}
			return rows.Err()
		}()
		if err != nil {
			return nil, fmt.Errorf(
				"get payment script by stake credential: %w",
				err,
			)
		}
	}
	return ret, nil
}

func liveUtxosByAssetPolicyQuery() string {
	return `-- name: GetLiveUtxosByAssetPolicy :many
SELECT ` + utxoRowColumns + `
FROM utxo` + utxoSpendJoin + `
WHERE utxo.id IN (
      SELECT h.utxo_id
      FROM asset_identity i
      JOIN asset_holding h ON h.asset_id = i.id
      WHERE i.policy_id = ?
        AND ` + liveUtxoOf("h.utxo_id") + `
  )
ORDER BY utxo.id`
}

func liveUtxosByAssetQuery() string {
	return `-- name: GetLiveUtxosByAsset :many
SELECT ` + utxoRowColumns + `
FROM utxo` + utxoSpendJoin + `
WHERE utxo.id IN (
      SELECT h.utxo_id
      FROM asset_identity i
      JOIN asset_holding h ON h.asset_id = i.id
      WHERE i.policy_id = ? AND i.name = ?
        AND ` + liveUtxoOf("h.utxo_id") + `
  )
ORDER BY utxo.id`
}

func (s *Store) GetUtxosByAssets(
	policyID []byte,
	assetName []byte,
	txn types.Txn,
) ([]models.Utxo, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	var ret []models.Utxo
	if assetName == nil {
		ret, err = s.queryUtxoModels(
			ctx, db, liveUtxosByAssetPolicyQuery(), policyID,
		)
	} else {
		ret, err = s.queryUtxoModels(
			ctx, db, liveUtxosByAssetQuery(), policyID, assetName,
		)
	}
	if err != nil {
		return nil, err
	}
	pointers := make([]*models.Utxo, len(ret))
	for i := range ret {
		pointers[i] = &ret[i]
	}
	if err := s.loadUtxoAssets(ctx, db, pointers); err != nil {
		return nil, err
	}
	return ret, nil
}

// utxoAddressOrderSet copies a UTxO's page position onto its utxo_address
// row: the producing transaction's application position, or the output's
// added_slot and 0 while the producer has no application row. The ordering
// index on utxo_address is built from these columns, so an address page reads
// it in order rather than sorting the address's live set.
const utxoAddressOrderSet = `
SET tx_id = (SELECT u.tx_id FROM utxo u WHERE u.id = utxo_address.utxo_id),
    output_idx = (
        SELECT u.output_idx FROM utxo u WHERE u.id = utxo_address.utxo_id
    ),
    slot = (
        SELECT COALESCE(a.slot, u.added_slot)
        FROM utxo u
        LEFT JOIN applied_transaction a ON a.tx_id = u.tx_id
        WHERE u.id = utxo_address.utxo_id
    ),
    block_index = (
        SELECT COALESCE(a.block_index, 0)
        FROM utxo u
        LEFT JOIN applied_transaction a ON a.tx_id = u.tx_id
        WHERE u.id = utxo_address.utxo_id
    )`

// fillUtxoAddressOrderByIDs refreshes the page position of the utxo_address
// rows of the given UTxO ids. Callers pass at most the dialect's parameter
// limit.
func fillUtxoAddressOrderByIDs(
	ctx context.Context,
	db Execer,
	ids []int64,
) error {
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	_, err := db.ExecContext(ctx,
		"-- name: FillUtxoAddressOrder :exec\nUPDATE utxo_address"+
			utxoAddressOrderSet+"\nWHERE utxo_id IN ("+
			strings.TrimSuffix(strings.Repeat("?, ", len(ids)), ", ")+")",
		args...,
	)
	if err != nil {
		return fmt.Errorf("fill UTxO address order: %w", err)
	}
	return nil
}

// fillUtxoAddressOrderByTransactionSQL refreshes the page position of every
// output a transaction produced, after its application row is written or
// its position changes.
const fillUtxoAddressOrderByTransactionSQL = `-- name: FillUtxoAddressOrderByTransaction :exec
UPDATE utxo_address` + utxoAddressOrderSet + `
WHERE utxo_id IN (SELECT id FROM utxo WHERE tx_id = ?)`

// addressIDSubquery selects the dictionary id of the address bound to its
// placeholder. It is uncorrelated, so the planner evaluates it once and reads
// utxo_address through idx_utxo_address_order; an address the dictionary does
// not hold yields NULL and matches no row.
const addressIDSubquery = "(SELECT id FROM address WHERE address = ?)"

// upsertUtxoAddress writes the utxo_address row of one output, adding the
// address to the dictionary when it is new, then fills the row's page
// position.
func upsertUtxoAddress(
	ctx context.Context,
	db queryer,
	s *Store,
	parameterLimit int,
	utxoID int64,
	address []byte,
) error {
	ids, err := ensureAddresses(ctx, db, s, [][]byte{address}, parameterLimit)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx,
		"-- name: UpsertUtxoAddress :exec\n"+
			"INSERT INTO utxo_address (utxo_id, address_id) VALUES (?, ?) "+
			"ON CONFLICT (utxo_id) DO UPDATE SET address_id = excluded.address_id",
		utxoID,
		ids[string(address)],
	)
	if err != nil {
		return fmt.Errorf("persist UTxO address: %w", err)
	}
	return fillUtxoAddressOrderByIDs(ctx, db, []int64{utxoID})
}

func persistUtxoAddress(
	ctx context.Context,
	db queryer,
	s *Store,
	parameterLimit int,
	utxoID int64,
	utxo *models.Utxo,
) error {
	address, err := utxoAddress(utxo)
	if err != nil {
		return err
	}
	if len(address) == 0 {
		return nil
	}
	return upsertUtxoAddress(ctx, db, s, parameterLimit, utxoID, address)
}

func (s *Store) persistUtxoAddress(
	ctx context.Context,
	db queryer,
	utxoID int64,
	utxo *models.Utxo,
) error {
	if s.storageMode != types.StorageModeAPI {
		return nil
	}
	return persistUtxoAddress(
		ctx, db, s, s.dialect.ParameterLimit(), utxoID, utxo,
	)
}

func utxoAddress(utxo *models.Utxo) ([]byte, error) {
	address := utxo.Address
	if len(address) == 0 && len(utxo.Cbor) > 0 {
		output, err := utxo.Decode()
		if err != nil {
			return nil, fmt.Errorf("decode UTxO address: %w", err)
		}
		address = []byte(output.Address().String())
	}
	if len(address) == 0 {
		return nil, errors.New("persist UTxO address: address is unavailable")
	}
	return address, nil
}

func (s *Store) GetUtxosMissingAddress(
	afterID uint,
	limit int,
	txn types.Txn,
) ([]models.Utxo, error) {
	if limit <= 0 {
		return nil, errors.New("missing UTxO address limit must be positive")
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		`SELECT `+utxoRowColumns+` FROM utxo`+utxoSpendJoin+`
WHERE utxo.id > ?
  AND NOT EXISTS (SELECT 1 FROM utxo_address WHERE utxo_address.utxo_id = utxo.id)
ORDER BY utxo.id LIMIT ?`,
	), afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := make([]models.Utxo, 0, limit)
	for rows.Next() {
		row, err := scanSQLiteUtxo(rows)
		if err != nil {
			return nil, err
		}
		utxo, err := utxoFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, *utxo)
	}
	return ret, rows.Err()
}

func (s *Store) SetUtxoAddress(
	utxoID uint,
	address []byte,
	txn types.Txn,
) error {
	if len(address) == 0 {
		return errors.New("UTxO address must not be empty")
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return upsertUtxoAddress(
				ctx, db, s, s.dialect.ParameterLimit(), int64(utxoID), address,
			)
		},
	)
}

func (s *Store) GetUtxoAddresses(
	ids []uint,
	txn types.Txn,
) (map[uint][]byte, error) {
	ret := make(map[uint][]byte, len(ids))
	if len(ids) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	limit := s.dialect.ParameterLimit()
	for start := 0; start < len(ids); start += limit {
		end := min(start+limit, len(ids))
		args := make([]any, 0, end-start)
		for _, id := range ids[start:end] {
			args = append(args, id)
		}
		if err := func() error {
			rows, err := db.QueryContext(ctx, s.dialect.Rebind(
				`SELECT ua.utxo_id, a.address FROM utxo_address AS ua `+
					`JOIN address AS a ON a.id = ua.address_id `+
					`WHERE ua.utxo_id IN (`+
					bindPlaceholders(end-start)+`)`,
			), args...)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var id uint
				var address []byte
				if err := rows.Scan(&id, &address); err != nil {
					return err
				}
				ret[id] = address
			}
			return rows.Err()
		}(); err != nil {
			return nil, fmt.Errorf("get UTxO addresses: %w", err)
		}
	}
	return ret, nil
}

func (s *Store) IterateLiveUtxos(
	txn types.Txn,
	fn func(*models.Utxo) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	return iterateLiveUtxos(ctx, db, fn)
}

// IterateLiveUtxosContext binds the scan to ctx while preserving txn's
// snapshot.
func (s *Store) IterateLiveUtxosContext(
	ctx context.Context,
	txn types.Txn,
	fn func(*models.Utxo) error,
) error {
	db, _, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	return iterateLiveUtxos(ctx, db, fn)
}

func iterateLiveUtxos(
	ctx context.Context,
	db queryer,
	fn func(*models.Utxo) error,
) error {
	if fn == nil {
		return errors.New("iterate live UTxOs: callback is nil")
	}
	rows, err := db.QueryContext(
		ctx,
		"SELECT "+utxoRowColumns+" FROM utxo"+utxoSpendJoin+
			" WHERE "+liveJoined,
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		row, err := scanSQLiteUtxo(rows)
		if err != nil {
			return err
		}
		model, err := utxoFromSQLite(row)
		if err != nil {
			return err
		}
		if err := fn(model); err != nil {
			return err
		}
	}
	return rows.Err()
}

// IterateUtxosAsOf invokes fn once for each UTxO row live as of atSlot --
// added at or before atSlot, and either never spent or spent strictly
// after atSlot -- the predicate GetUtxosByRefsAsOf applies to a bounded ref
// list, here applied to the whole table. See the
// MetadataStore interface doc comment for why this has no indexed
// shortcut, unlike IterateLiveUtxos' live-row filter.
func (s *Store) IterateUtxosAsOf(
	atSlot uint64,
	txn types.Txn,
	fn func(*models.Utxo) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	return s.iterateUtxosAsOf(ctx, db, atSlot, fn)
}

// IterateUtxosAsOfContext binds the scan to ctx while preserving txn's
// snapshot.
func (s *Store) IterateUtxosAsOfContext(
	ctx context.Context,
	atSlot uint64,
	txn types.Txn,
	fn func(*models.Utxo) error,
) error {
	db, _, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	return s.iterateUtxosAsOf(ctx, db, atSlot, fn)
}

func (s *Store) iterateUtxosAsOf(
	ctx context.Context,
	db queryer,
	atSlot uint64,
	fn func(*models.Utxo) error,
) error {
	if fn == nil {
		return errors.New("iterate UTxOs as of slot: callback is nil")
	}
	sqlSlot, err := checkedInt64(atSlot)
	if err != nil {
		return err
	}
	query := s.dialect.Rebind(
		"SELECT " + utxoRowColumns + ` FROM utxo` + utxoSpendJoin + `
WHERE added_slot <= ? AND ` + liveAtSlotJoined,
	)
	rows, err := db.QueryContext(ctx, query, sqlSlot, sqlSlot)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		row, err := scanSQLiteUtxo(rows)
		if err != nil {
			return err
		}
		model, err := utxoFromSQLite(row)
		if err != nil {
			return err
		}
		if err := fn(model); err != nil {
			return err
		}
	}
	return rows.Err()
}

// UtxoRefsAsOfAfterID implements metadata.UtxoStore.
func (s *Store) UtxoRefsAsOfAfterID(
	ctx context.Context,
	atSlot uint64,
	afterID uint,
	limit int,
	txn types.Txn,
) ([]models.Utxo, error) {
	if limit <= 0 {
		return nil, errors.New("utxo refs as of slot: limit must be positive")
	}
	db, _, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	sqlSlot, err := checkedInt64(atSlot)
	if err != nil {
		return nil, err
	}
	sqlAfterID, err := checkedInt64(uint64(afterID))
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(`SELECT id, (SELECT p.hash FROM "transaction" AS p WHERE p.id = utxo.tx_id),
       output_idx FROM utxo
WHERE id > ? AND added_slot <= ? AND `+liveAtSlot+`
ORDER BY id LIMIT ?`),
		sqlAfterID,
		sqlSlot,
		sqlSlot,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := make([]models.Utxo, 0, limit)
	for rows.Next() {
		var (
			id        int64
			txID      []byte
			outputIdx int64
		)
		if err := rows.Scan(&id, &txID, &outputIdx); err != nil {
			return nil, err
		}
		if id <= 0 || outputIdx < 0 || outputIdx > math.MaxUint32 {
			return nil, fmt.Errorf(
				"utxo refs as of slot: row id %d output index %d out of range",
				id, outputIdx,
			)
		}
		ret = append(ret, models.Utxo{
			ID:        uint(id),
			TxId:      txID,
			OutputIdx: uint32(outputIdx),
		})
	}
	return ret, rows.Err()
}

// queryUtxos runs predicate/args against the utxo table and returns the
// matching rows without loading assets -- callers that need to deduplicate
// candidates across multiple queries (e.g. chunked GetUtxosByAddress) should
// use this and load assets once on the final deduplicated set, rather than
// paying the asset-load cost once per query. limit <= 0 means unbounded; a
// positive limit appends a SQL LIMIT clause so a broad predicate cannot
// force an unbounded result set to be materialized.
func (s *Store) queryUtxos(
	txn types.Txn,
	predicate string,
	args []any,
	order string,
	limit int,
) ([]models.Utxo, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	query := "SELECT " + utxoRowColumns + " FROM utxo" + utxoSpendJoin +
		" WHERE " + predicate
	if order != "" {
		query += " ORDER BY " + order
	}
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(query),
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := make([]models.Utxo, 0)
	for rows.Next() {
		row, err := scanSQLiteUtxo(rows)
		if err != nil {
			return nil, err
		}
		model, err := utxoFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, *model)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ret, nil
}

func (s *Store) queryUtxosWithAssets(
	txn types.Txn,
	predicate string,
	args []any,
	order string,
) ([]models.Utxo, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	ret, err := s.queryUtxos(txn, predicate, args, order, 0)
	if err != nil {
		return nil, err
	}
	pointers := make([]*models.Utxo, len(ret))
	for i := range ret {
		pointers[i] = &ret[i]
	}
	if err := s.loadUtxoAssets(ctx, db, pointers); err != nil {
		return nil, err
	}
	return ret, nil
}

func (s *Store) loadUtxoAssets(
	ctx context.Context,
	db queryer,
	utxos []*models.Utxo,
) error {
	if len(utxos) == 0 {
		return nil
	}
	return s.loadUtxoAssetsPointers(ctx, db, utxos)
}

func (s *Store) loadUtxoAssetsBatch(
	ctx context.Context,
	db queryer,
	groups ...map[string][]models.Utxo,
) error {
	pointers := make([]*models.Utxo, 0)
	for _, group := range groups {
		for _, items := range group {
			for i := range items {
				pointers = append(pointers, &items[i])
			}
		}
	}
	return s.loadUtxoAssetsPointers(ctx, db, pointers)
}

func (s *Store) loadUtxoAssetsPointers(
	ctx context.Context,
	db queryer,
	utxos []*models.Utxo,
) error {
	if len(utxos) == 0 || !s.storesUtxoAssets() {
		return nil
	}
	for _, utxo := range utxos {
		utxo.Assets = make([]models.Asset, 0)
	}
	// The same UTxO can be present in multiple association groups (for
	// example, when hydrating transactions by block/hash/address).  Keep the
	// fan-out map keyed by ID, but deduplicate IDs before chunking the query;
	// otherwise a repeated ID straddling two parameter chunks causes its asset
	// rows to be loaded twice and appended twice to every instance.
	ids := make([]uint, 0, len(utxos))
	byID := make(map[uint][]*models.Utxo, len(utxos))
	for _, utxo := range utxos {
		if _, exists := byID[utxo.ID]; !exists {
			ids = append(ids, utxo.ID)
		}
		byID[utxo.ID] = append(byID[utxo.ID], utxo)
	}
	chunkSize := s.dialect.ParameterLimit()
	for start := 0; start < len(ids); start += chunkSize {
		end := min(start+chunkSize, len(ids))
		args := make([]any, 0, end-start)
		for _, id := range ids[start:end] {
			args = append(args, id)
		}
		rows, err := db.QueryContext(ctx, s.dialect.Rebind(
			"-- name: GetAssetsByUtxoIDs :many\n"+
				"SELECT h.utxo_id, i.policy_id, i.name, h.amount "+
				"FROM asset_holding h JOIN asset_identity i ON i.id = h.asset_id "+
				"WHERE h.utxo_id IN ("+bindPlaceholders(end-start)+
				") ORDER BY h.utxo_id, h.asset_id",
		), args...)
		if err != nil {
			return err
		}
		err = func() error {
			defer rows.Close()
			for rows.Next() {
				var name, policyID []byte
				var utxoID int64
				var amount sql.NullString
				if err := rows.Scan(&utxoID, &policyID, &name, &amount); err != nil {
					return err
				}
				value := uint64(0)
				if amount.Valid {
					value, err = parseUint64("asset amount", amount.String)
					if err != nil {
						return err
					}
				}
				asset := models.Asset{
					Name:     name,
					PolicyId: policyID,
					Amount:   types.Uint64(value),
				}
				for _, utxo := range byID[uint(utxoID)] { //nolint:gosec
					utxo.Assets = append(utxo.Assets, asset)
				}
			}
			return rows.Err()
		}()
		if err != nil {
			return err
		}
	}
	// Holdings arrive in asset_identity id order, which is the order the
	// node first saw each asset, not canonical order.
	for _, utxo := range utxos {
		models.SortAssetsCanonical(utxo.Assets)
	}
	return nil
}

// queryUtxoModels runs a statement whose select list is utxoRowColumns.
func (s *Store) queryUtxoModels(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) ([]models.Utxo, error) {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []models.Utxo{}
	for rows.Next() {
		row, err := scanSQLiteUtxo(rows)
		if err != nil {
			return nil, err
		}
		utxo, err := utxoFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, *utxo)
	}
	return ret, rows.Err()
}

// utxoRow is one output as utxoRowColumns selects it.
type utxoRow struct {
	TxID                    int64
	TxHash                  []byte
	CollateralReturnForTxID sql.NullInt64
	SpentAtTxID             sql.NullInt64
	SpentAtTxHash           []byte
	PaymentKey              []byte
	StakingKey              []byte
	CredentialTag           int64
	DatumHash               []byte
	ID                      int64
	AddedSlot               sql.NullInt64
	DeletedSlot             sql.NullInt64
	Amount                  sql.NullString
	OutputIdx               sql.NullInt64
	PaymentScript           sql.NullBool
}

// scanArgs returns the destinations of utxoRowColumns, in order.
func (r *utxoRow) scanArgs() []any {
	return []any{
		&r.TxID,
		&r.TxHash,
		&r.CollateralReturnForTxID,
		&r.SpentAtTxID,
		&r.SpentAtTxHash,
		&r.PaymentKey,
		&r.StakingKey,
		&r.CredentialTag,
		&r.DatumHash,
		&r.ID,
		&r.AddedSlot,
		&r.DeletedSlot,
		&r.Amount,
		&r.OutputIdx,
		&r.PaymentScript,
	}
}

func utxoFromSQLite(row utxoRow) (*models.Utxo, error) {
	amount := uint64(0)
	var err error
	if row.Amount.Valid {
		amount, err = parseUint64("UTxO amount", row.Amount.String)
		if err != nil {
			return nil, err
		}
	}
	txID := uint(row.TxID)
	return &models.Utxo{
		TransactionID:           &txID,
		CollateralReturnForTxID: uintPointer(row.CollateralReturnForTxID),
		TxId:                    row.TxHash,
		PaymentKey:              row.PaymentKey,
		StakingKey:              row.StakingKey,
		CredentialTag:           uint8(row.CredentialTag),
		DatumHash:               row.DatumHash,
		SpentAtTxID:             uintPointer(row.SpentAtTxID),
		SpentAtTxHash:           types.NullableHash(row.SpentAtTxHash),
		ID:                      uint(row.ID),
		AddedSlot:               uint64(row.AddedSlot.Int64),
		DeletedSlot:             uint64(row.DeletedSlot.Int64),
		Amount:                  types.Uint64(amount),
		OutputIdx:               uint32(row.OutputIdx.Int64),
		PaymentScript:           row.PaymentScript.Bool,
	}, nil
}

func scanSQLiteUtxo(rows *sql.Rows) (utxoRow, error) {
	var row utxoRow
	err := rows.Scan(row.scanArgs()...)
	return row, err
}

func scanUtxoWithOrdering(
	rows *sql.Rows,
) (models.UtxoWithOrdering, error) {
	var raw utxoRow
	var slot sql.NullInt64
	var blockIndex sql.NullInt64
	err := rows.Scan(append(raw.scanArgs(), &slot, &blockIndex)...)
	if err != nil {
		return models.UtxoWithOrdering{}, err
	}
	utxo, err := utxoFromSQLite(raw)
	if err != nil {
		return models.UtxoWithOrdering{}, err
	}
	return models.UtxoWithOrdering{
		Utxo:         *utxo,
		TxSlot:       uint64(slot.Int64),
		TxBlockIndex: uint32(blockIndex.Int64),
	}, nil
}

func scanUtxoWithHistory(
	rows *sql.Rows,
) (models.UtxoWithHistory, error) {
	var raw utxoRow
	var slot sql.NullInt64
	var blockIndex sql.NullInt64
	var createdBlockHash []byte
	var spentBlockHash []byte
	err := rows.Scan(append(
		raw.scanArgs(), &slot, &blockIndex, &createdBlockHash, &spentBlockHash,
	)...)
	if err != nil {
		return models.UtxoWithHistory{}, err
	}
	utxo, err := utxoFromSQLite(raw)
	if err != nil {
		return models.UtxoWithHistory{}, err
	}
	return models.UtxoWithHistory{
		Utxo:             *utxo,
		TxSlot:           uint64(slot.Int64),
		TxBlockIndex:     uint32(blockIndex.Int64),
		CreatedBlockHash: createdBlockHash,
		SpentBlockHash:   spentBlockHash,
	}, nil
}

func uintPointer(value sql.NullInt64) *uint {
	if !value.Valid {
		return nil
	}
	ret := uint(value.Int64)
	return &ret
}

// utxoInsertParams are the values of one utxo insert, in insertUtxoQuery's
// placeholder order. TxID is a transaction row id; a model that names its
// producer only by hash is resolved first, see resolveUtxoIdentities. A spent
// model's spend is a utxo_spend row, see persistUtxoSpend.
type utxoInsertParams struct {
	TxID                    int64
	OutputIdx               sql.NullInt64
	CollateralReturnForTxID sql.NullInt64
	PaymentKey              []byte
	StakingKey              []byte
	CredentialTag           int64
	DatumHash               []byte
	Amount                  sql.NullString
	PaymentScript           sql.NullBool
	AddedSlot               sql.NullInt64
	// PaymentKeyID, StakingKeyID and DatumID are the dictionary ids of
	// PaymentKey, StakingKey and DatumHash. They are NULL until
	// resolveUtxoParams fills them, and stay NULL for a value the output
	// does not carry.
	PaymentKeyID sql.NullInt64
	StakingKeyID sql.NullInt64
	DatumID      sql.NullInt64
	// BlockIndex is the producer's position in its block when the writer
	// knows it, else 0.
	BlockIndex int64
	CborOffset []byte
}

// args returns the values in insertUtxoQuery's placeholder order.
func (p utxoInsertParams) args() []any {
	return []any{
		p.TxID,
		p.OutputIdx,
		p.CollateralReturnForTxID,
		p.PaymentKeyID,
		p.StakingKeyID,
		p.CredentialTag,
		p.DatumID,
		p.Amount,
		p.PaymentScript,
		p.AddedSlot,
		p.TxID,
		p.AddedSlot,
		p.TxID,
		p.BlockIndex,
		p.CborOffset,
	}
}

// overlayArgs returns the values in overlayUtxoInsertValues' placeholder
// order.
func (p utxoInsertParams) overlayArgs() []any {
	return []any{
		p.TxID,
		p.OutputIdx,
		p.CollateralReturnForTxID,
		p.PaymentKeyID,
		p.StakingKeyID,
		p.CredentialTag,
		p.DatumID,
		p.Amount,
		p.PaymentScript,
		p.AddedSlot,
		p.TxID,
		p.AddedSlot,
		p.TxID,
		p.CborOffset,
	}
}

// createUtxoParams converts a model whose producer is already resolved to a
// row id: utxo.TransactionID, or utxo.CollateralReturnForTxID for a
// collateral return.
func createUtxoParams(
	utxo *models.Utxo,
) (utxoInsertParams, error) {
	addedSlot, err := checkedInt64(utxo.AddedSlot)
	if err != nil {
		return utxoInsertParams{}, err
	}
	var blockIndex int64
	if utxo.BlockIndex != nil {
		blockIndex = int64(*utxo.BlockIndex)
	}
	var producer uint
	switch {
	case utxo.TransactionID != nil:
		producer = *utxo.TransactionID
	case utxo.CollateralReturnForTxID != nil:
		producer = *utxo.CollateralReturnForTxID
	default:
		return utxoInsertParams{}, fmt.Errorf(
			"UTxO %x:%d has no resolved producer transaction",
			utxo.TxId, utxo.OutputIdx,
		)
	}
	return utxoInsertParams{
		TxID:                    int64(producer),
		CollateralReturnForTxID: nullableUint(utxo.CollateralReturnForTxID),
		PaymentKey:              utxo.PaymentKey,
		StakingKey:              utxo.StakingKey,
		CredentialTag:           int64(utxo.CredentialTag),
		DatumHash:               utxo.DatumHash,
		AddedSlot: sql.NullInt64{
			Int64: addedSlot,
			Valid: true,
		},
		Amount: sql.NullString{
			String: decimalUint64(utxo.Amount),
			Valid:  true,
		},
		OutputIdx: sql.NullInt64{
			Int64: int64(utxo.OutputIdx),
			Valid: true,
		},
		PaymentScript: sql.NullBool{
			Bool:  utxo.PaymentScript,
			Valid: true,
		},
		BlockIndex: blockIndex,
		CborOffset: utxo.CborOffset,
	}, nil
}

// resolveUtxoParams fills the dictionary ids of params, adding the
// credentials and datum hashes that are missing. Ids are resolved inside the
// caller's transaction, so a rollback leaves none behind.
func (s *Store) resolveUtxoParams(
	ctx context.Context,
	db queryer,
	params []*utxoInsertParams,
) error {
	limit := s.dialect.ParameterLimit()
	credentials := make([][]byte, 0, 2*len(params))
	datums := make([][]byte, 0, len(params))
	for _, p := range params {
		credentials = append(credentials, p.PaymentKey, p.StakingKey)
		datums = append(datums, p.DatumHash)
	}
	credentialIDs, err := credentialDictionary.ensure(
		ctx, db, s, credentials, limit,
	)
	if err != nil {
		return err
	}
	datumIDs, err := datumDictionary.ensure(ctx, db, s, datums, limit)
	if err != nil {
		return err
	}
	lookup := func(ids map[string]int64, key []byte) sql.NullInt64 {
		if id, ok := ids[string(key)]; ok && len(key) > 0 {
			return sql.NullInt64{Int64: id, Valid: true}
		}
		return sql.NullInt64{}
	}
	for _, p := range params {
		p.PaymentKeyID = lookup(credentialIDs, p.PaymentKey)
		p.StakingKeyID = lookup(credentialIDs, p.StakingKey)
		p.DatumID = lookup(datumIDs, p.DatumHash)
	}
	return nil
}

// utxoParams converts a model whose producer is resolved to its insert
// values, with the dictionary ids resolved.
func (s *Store) utxoParams(
	ctx context.Context,
	db queryer,
	utxo *models.Utxo,
) (utxoInsertParams, error) {
	params, err := createUtxoParams(utxo)
	if err != nil {
		return utxoInsertParams{}, err
	}
	if err := s.resolveUtxoParams(
		ctx, db, []*utxoInsertParams{&params},
	); err != nil {
		return utxoInsertParams{}, err
	}
	return params, nil
}

func nullableUint(value *uint) sql.NullInt64 {
	if value == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: int64(*value), Valid: true}
}

// cursorTxID resolves the transaction hash of a keyset cursor to its row id,
// the final ordering key. Cursors carry the hash so their format does not
// depend on row ids. An empty hash resolves to NULL, which makes the
// tie-break comparison false: a cursor without a hash resumes after the
// last row of its slot, block index and output index. A hash with no row
// resolves to zero, which orders before every stored transaction.
func (s *Store) cursorTxID(
	ctx context.Context,
	db queryer,
	hash []byte,
) (any, error) {
	if len(hash) == 0 {
		return nil, nil
	}
	ids, err := s.transactionIdentityIDs(ctx, db, [][]byte{hash}, false)
	if err != nil {
		return nil, err
	}
	return ids[string(hash)], nil
}
