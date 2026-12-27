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

package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// utxoSpendRow is one row of utxo_spend: the output it spends, the
// transaction that spent it, NULL when the spender is not known, and the slot.
type utxoSpendRow struct {
	utxoID      int64
	spenderTxID sql.NullInt64
	slot        int64
	// hash and index name the spent output for the live map; hash is nil
	// when the writer does not know them.
	hash  []byte
	index uint32
}

// insertUtxoSpends appends spend rows. The primary key is the output's id, so
// an output cannot be spent twice: a second spend is a types.ErrUtxoConflict.
// The callers' lookups find no spend row before inserting, but a concurrent
// transaction can insert one after the lookup, and only the key sees it.
func (s *Store) insertUtxoSpends(
	ctx context.Context,
	db queryer,
	rows []utxoSpendRow,
) error {
	u := s.utxoSQL()
	for start := 0; start < len(rows); start += utxoInsertBatchSize {
		chunk := rows[start:min(start+utxoInsertBatchSize, len(rows))]
		args := make([]any, 0, len(chunk)*3)
		for _, row := range chunk {
			args = append(args, row.utxoID, row.spenderTxID, row.slot)
		}
		if _, err := s.execCached(
			ctx, db, u.spendInsert(len(chunk)), args...,
		); err != nil {
			if isUniqueViolation(err) {
				return fmt.Errorf(
					"%w: insert UTxO spends: %w", types.ErrUtxoConflict, err,
				)
			}
			return fmt.Errorf("insert UTxO spends: %w", err)
		}
	}
	for _, row := range rows {
		if row.hash != nil {
			s.live.spend(row.hash, row.index)
		}
	}
	return s.removeSpentScriptLocked(ctx, db, rows)
}

// scriptLockedSpendLookupChunk is the most outputs one script-locked amount
// lookup names.
const scriptLockedSpendLookupChunk = 400

// removeSpentScriptLocked takes the script outputs the spend rows just
// inserted out of the script-locked total, at each spend's slot. Spends name
// the output only by id, so the amount and payment credential are read back
// from utxo, one statement for each chunk of the call's rows. Every spend
// writer inserts through insertUtxoSpends, which is what keeps the total
// complete.
func (s *Store) removeSpentScriptLocked(
	ctx context.Context,
	db queryer,
	rows []utxoSpendRow,
) error {
	if len(rows) == 0 {
		return nil
	}
	slots := make(map[int64]int64, len(rows))
	ids := make([]int64, 0, len(rows))
	for _, row := range rows {
		slots[row.utxoID] = row.slot
		ids = append(ids, row.utxoID)
	}
	var deltas scriptLockedDeltas
	for start := 0; start < len(ids); start += scriptLockedSpendLookupChunk {
		chunk := ids[start:min(start+scriptLockedSpendLookupChunk, len(ids))]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		found, err := db.QueryContext(ctx, s.dialect.Rebind(
			"-- name: GetScriptLockedAmountsByID :many\n"+
				"SELECT id, amount FROM utxo "+
				"WHERE payment_script = TRUE AND id IN ("+
				bindPlaceholders(len(chunk))+")"), args...)
		if err != nil {
			return fmt.Errorf("read spent script outputs: %w", err)
		}
		err = func() error {
			defer found.Close()
			for found.Next() {
				var (
					id     int64
					amount sql.NullString
				)
				if err := found.Scan(&id, &amount); err != nil {
					return err
				}
				value, err := scriptLockedAmount(amount.String)
				if err != nil {
					return err
				}
				if err := deltas.add(slots[id], -value); err != nil {
					return err
				}
			}
			return found.Err()
		}()
		if err != nil {
			return fmt.Errorf("read spent script outputs: %w", err)
		}
	}
	return s.applyScriptLockedDeltas(ctx, db, deltas)
}

// persistUtxoSpend records the spend a model that was inserted already spent
// carries: an imported or restored output with a DeletedSlot.
func (s *Store) persistUtxoSpend(
	ctx context.Context,
	db queryer,
	id int64,
	utxo *models.Utxo,
) error {
	if utxo.DeletedSlot == 0 {
		return nil
	}
	slot, err := checkedInt64(utxo.DeletedSlot)
	if err != nil {
		return err
	}
	return s.insertUtxoSpends(ctx, db, []utxoSpendRow{{
		hash:        utxo.TxId,
		index:       utxo.OutputIdx,
		utxoID:      id,
		spenderTxID: nullableUint(utxo.SpentAtTxID),
		slot:        slot,
	}})
}

// spendUtxos records the spend of the outputs refs name by transaction
// spenderTxID at slot, and returns the negative stake delta each spent output
// carries. An output that already has a spend row is left alone and returns a
// zero delta for its credential, when it was spent by spenderTxID itself or
// tolerateConflict is set, and is a types.ErrUtxoConflict otherwise. A
// reference with no stored output spends nothing.
func (s *Store) spendUtxos(
	ctx context.Context,
	db queryer,
	refs []models.UtxoId,
	slot uint64,
	spenderTxID int64,
	tolerateConflict bool,
) (spent, skipped []stakeCredentialDelta, err error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, nil, err
	}
	targets, err := s.lookupUtxoSpendTargets(ctx, db, refs)
	if err != nil {
		return nil, nil, err
	}
	rows := make([]utxoSpendRow, 0, len(refs))
	for _, ref := range refs {
		target, ok := targets[utxoIdentityKey(ref.Hash, ref.Idx)]
		if !ok {
			continue
		}
		delta, hasDelta, err := consumedUtxoStakeDelta(
			target.credentialTag, target.stakingKey, target.amount,
		)
		if err != nil {
			return nil, nil, err
		}
		if target.spent {
			if !tolerateConflict &&
				(!target.spenderTxID.Valid ||
					target.spenderTxID.Int64 != spenderTxID) {
				return nil, nil, fmt.Errorf(
					"%w: %x:%d (already unavailable: spender_tx_id=%v, slot=%v, this_tx_id=%d)",
					types.ErrUtxoConflict,
					ref.Hash,
					ref.Idx,
					target.spenderTxID.Int64,
					target.slot,
					spenderTxID,
				)
			}
			if hasDelta {
				delta.delta = 0
				skipped = append(skipped, delta)
			}
			continue
		}
		rows = append(rows, utxoSpendRow{
			hash:        ref.Hash,
			index:       ref.Idx,
			utxoID:      target.id,
			spenderTxID: sql.NullInt64{Int64: spenderTxID, Valid: true},
			slot:        slotValue,
		})
		if hasDelta {
			spent = append(spent, delta)
		}
	}
	if err := s.insertUtxoSpends(ctx, db, rows); err != nil {
		return nil, nil, err
	}
	return spent, skipped, nil
}

// utxoSpendTarget is an output a spend names, as stored.
type utxoSpendTarget struct {
	id            int64
	credentialTag int64
	stakingKey    []byte
	amount        sql.NullString
	spent         bool
	spenderTxID   sql.NullInt64
	slot          sql.NullInt64
	paymentKey    []byte
	paymentScript sql.NullBool
}

// lookupUtxoSpendTargets reads the outputs refs name, keyed by
// utxoIdentityKey. A reference with no stored output is absent.
func (s *Store) lookupUtxoSpendTargets(
	ctx context.Context,
	db queryer,
	refs []models.UtxoId,
) (map[string]utxoSpendTarget, error) {
	txIDs, wanted := distinctUtxoTxIDs(refs)
	targets := make(map[string]utxoSpendTarget, len(refs))
	for start := 0; start < len(txIDs); start += 400 {
		end := min(start+400, len(txIDs))
		query, args := s.utxoSQL().spendLookup(txIDs[start:end])
		rows, err := s.queryRowsCached(ctx, db, query, args...)
		if err != nil {
			return nil, err
		}
		scanErr := func() error {
			defer rows.Close()
			for rows.Next() {
				var (
					txID      []byte
					outputIdx sql.NullInt64
					target    utxoSpendTarget
					spendID   sql.NullInt64
				)
				if err := rows.Scan(
					&txID, &outputIdx, &target.id, &target.credentialTag,
					&target.stakingKey, &target.amount,
					&target.spenderTxID, &spendID, &target.slot,
					&target.paymentKey, &target.paymentScript,
				); err != nil {
					return err
				}
				if !outputIdx.Valid || outputIdx.Int64 < 0 ||
					outputIdx.Int64 > math.MaxUint32 {
					continue
				}
				index := uint32(outputIdx.Int64)
				if _, ok := wanted[string(txID)][index]; !ok {
					continue
				}
				target.spent = spendID.Valid
				targets[utxoIdentityKey(txID, index)] = target
			}
			return rows.Err()
		}()
		if scanErr != nil {
			return nil, scanErr
		}
	}
	return targets, nil
}
