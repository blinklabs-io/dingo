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
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// script_locked_supply is the running total of lovelace held in live
// script-addressed outputs, kept as cumulative checkpoint rows: a row is the
// sum of every change at or below its slot, which is what lets a rollback to a
// slot keep the rows at or below it and drop the rest without looking at the
// outputs it removes. A change at a slot below the newest row moves the rows
// from its slot on and gets a row of its own only if a row exists below it.
//
// An output is live while it has no utxo_spend row, so the total changes in
// exactly three ways, each recorded in the transaction that makes it, at the
// slot the output or spend row carries:
//
//   - a script output is inserted: its amount is added at added_slot;
//   - a spend row is inserted for a script output: its amount is removed at
//     the spend's slot (insertUtxoSpends joins back to utxo for the amount);
//   - a spend row of a script output is deleted without the rollback sweep,
//     or a script output is deleted outright: the change is reversed
//     (restoreStaleScriptLocked, removeScriptLockedByRef,
//     removeScriptLockedOfTransactions).
//
// A rollback deletes the spends and outputs above its slot; its last step,
// SetUtxosNotDeletedAfterSlot, deletes the rows above the slot and rebuilds
// the total by a scan only when that leaves no row at or below it. The earlier
// steps leave the rows alone, because the rebuild is told apart from a total
// of zero, which an empty table also reads as, only by the rows that last step
// removes.
const (
	scriptSupplyLatestQuery = `-- name: GetLatestScriptLockedSupply :one
SELECT total FROM script_locked_supply ORDER BY slot DESC LIMIT 1`
	scriptSupplyBelowQuery = `-- name: GetScriptLockedSupplyBelowSlot :one
SELECT total FROM script_locked_supply
WHERE slot < ? ORDER BY slot DESC LIMIT 1`
	scriptSupplyFromQuery = `-- name: ListScriptLockedSupplyFromSlot :many
SELECT slot, total FROM script_locked_supply WHERE slot >= ? ORDER BY slot`
	scriptSupplyInsertQuery = `-- name: InsertScriptLockedSupply :exec
INSERT INTO script_locked_supply (slot, total) VALUES (?, ?)`
	scriptSupplySetQuery = `-- name: SetScriptLockedSupply :exec
UPDATE script_locked_supply SET total = ? WHERE slot = ?`
	scriptSupplyRangeQuery = `-- name: SubtractScriptLockedSupplyInRange :exec
UPDATE script_locked_supply SET total = total - ?
WHERE slot >= ? AND slot < ?`
	scriptSupplyOpenRangeQuery = `-- name: SubtractScriptLockedSupplyFromSlot :exec
UPDATE script_locked_supply SET total = total - ? WHERE slot >= ?`
	scriptSupplyTrimQuery = `-- name: DeleteScriptLockedSupplyAfterSlot :execrows
DELETE FROM script_locked_supply WHERE slot > ?`
	scriptSupplyCountQuery = `-- name: CountScriptLockedSupply :one
SELECT COUNT(*) FROM script_locked_supply`
	scriptSupplyLiveScanQuery = `-- name: SumLiveScriptLockedUtxos :many
SELECT amount FROM utxo
WHERE payment_script = TRUE AND ` + liveUtxo
)

// scriptLockedDeltas accumulates the signed lovelace change of the script
// outputs a write inserts or spends, by the slot of the row that changes it.
// The zero value is empty and ready to use.
type scriptLockedDeltas struct {
	bySlot map[int64]int64
}

// clone returns an independent copy.
func (d *scriptLockedDeltas) clone() scriptLockedDeltas {
	return scriptLockedDeltas{bySlot: maps.Clone(d.bySlot)}
}

// add records delta at slot.
func (d *scriptLockedDeltas) add(slot, delta int64) error {
	if delta == 0 {
		return nil
	}
	if d.bySlot == nil {
		d.bySlot = make(map[int64]int64, 1)
	}
	sum, err := checkedSupplyStep(d.bySlot[slot], delta)
	if err != nil {
		return err
	}
	d.bySlot[slot] = sum
	return nil
}

// addAll records every change of other.
func (d *scriptLockedDeltas) addAll(other scriptLockedDeltas) error {
	for slot, delta := range other.bySlot {
		if err := d.add(slot, delta); err != nil {
			return err
		}
	}
	return nil
}

// addScriptOutput records the amount a script output inserted at slot adds;
// an output with another payment credential changes nothing.
func (d *scriptLockedDeltas) addScriptOutput(
	slot int64,
	paymentScript bool,
	amount string,
) error {
	if !paymentScript {
		return nil
	}
	value, err := scriptLockedAmount(amount)
	if err != nil {
		return err
	}
	return d.add(slot, value)
}

// addInsertedOutput records the change a script output about to be inserted
// with params makes to the total.
func (d *scriptLockedDeltas) addInsertedOutput(p utxoInsertParams) error {
	return d.addScriptOutput(
		p.AddedSlot.Int64, p.PaymentScript.Bool, p.Amount.String,
	)
}

// scriptLockedAmount parses a stored amount. An empty amount reads as zero,
// as the scan always did.
func scriptLockedAmount(amount string) (int64, error) {
	if amount == "" {
		return 0, nil
	}
	value, err := parseUint64("script-locked UTxO amount", amount)
	if err != nil {
		return 0, err
	}
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("script-locked UTxO amount overflow: %d", value)
	}
	return int64(value), nil
}

func checkedSupplyStep(total, delta int64) (int64, error) {
	if (delta > 0 && total > math.MaxInt64-delta) ||
		(delta < 0 && total < math.MinInt64-delta) {
		return 0, fmt.Errorf(
			"script-locked supply %d out of range after delta %d",
			total, delta,
		)
	}
	return total + delta, nil
}

type scriptSupplyRow struct {
	slot  int64
	total int64
}

// applyScriptLockedDeltas writes the changes of one flush: each slot's row
// becomes the total of everything at or below it. Slots normally arrive above
// the newest row, which costs two reads and one write per slot. A slot below
// the newest row (an output recovered or imported after later slots were
// written) also shifts every row at or above it, because each row is a
// cumulative total.
//
// The reads and writes are not one atomic statement. They rely on the
// metadata write transaction serialising writers, as every other aggregate
// here does.
func (s *Store) applyScriptLockedDeltas(
	ctx context.Context,
	db queryer,
	deltas scriptLockedDeltas,
) error {
	slots := make([]int64, 0, len(deltas.bySlot))
	for slot, delta := range deltas.bySlot {
		if delta != 0 {
			slots = append(slots, slot)
		}
	}
	if len(slots) == 0 {
		return nil
	}
	slices.Sort(slots)
	first := slots[0]

	var base int64
	err := db.QueryRowContext(
		ctx, s.dialect.Rebind(scriptSupplyBelowQuery), first,
	).Scan(&base)
	hasBase := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read script-locked supply: %w", err)
	}
	tail, err := s.scriptSupplyRowsFrom(ctx, db, first)
	if err != nil {
		return err
	}
	// Without a row below the first slot there is a base to count from only
	// if the table is empty: a lone row above is a seed or a rebuild that
	// already counts what this flush adds, so the flush only shifts the rows
	// above it, and a rollback into this range rebuilds by scan.
	emptyTable := !hasBase && len(tail) == 0
	if emptyTable {
		hasBase = true
	}

	// Walk the slots and the existing rows in slot order. prev is the total
	// of the newest original row below the position walked; run is the sum of
	// the changes at or below it.
	var (
		run     int64
		prev    = base
		hasPrev = hasBase
		ti, di  int
	)
	for ti < len(tail) || di < len(slots) {
		switch {
		case ti < len(tail) &&
			(di >= len(slots) || tail[ti].slot <= slots[di]):
			row := tail[ti]
			if di < len(slots) && slots[di] == row.slot {
				run, err = checkedSupplyStep(run, deltas.bySlot[slots[di]])
				if err != nil {
					return err
				}
				di++
			}
			next, err := checkedSupplyStep(row.total, run)
			if err != nil {
				return err
			}
			if _, err := db.ExecContext(
				ctx, s.dialect.Rebind(scriptSupplySetQuery), next, row.slot,
			); err != nil {
				return fmt.Errorf("update script-locked supply: %w", err)
			}
			prev, hasPrev = row.total, true
			ti++
		default:
			slot := slots[di]
			run, err = checkedSupplyStep(run, deltas.bySlot[slot])
			if err != nil {
				return err
			}
			di++
			if !hasPrev {
				continue
			}
			next, err := checkedSupplyStep(prev, run)
			if err != nil {
				return err
			}
			if _, err := db.ExecContext(
				ctx, s.dialect.Rebind(scriptSupplyInsertQuery), slot, next,
			); err != nil {
				return fmt.Errorf("insert script-locked supply: %w", err)
			}
		}
	}
	return nil
}

func (s *Store) scriptSupplyRowsFrom(
	ctx context.Context,
	db queryer,
	slot int64,
) ([]scriptSupplyRow, error) {
	rows, err := db.QueryContext(
		ctx, s.dialect.Rebind(scriptSupplyFromQuery), slot,
	)
	if err != nil {
		return nil, fmt.Errorf("list script-locked supply: %w", err)
	}
	defer rows.Close()
	var ret []scriptSupplyRow
	for rows.Next() {
		var row scriptSupplyRow
		if err := rows.Scan(&row.slot, &row.total); err != nil {
			return nil, err
		}
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

// GetScriptLockedSupply returns the lovelace held in live outputs whose
// payment credential is a script: the newest row of the running total, or
// zero when no row exists.
func (s *Store) GetScriptLockedSupply(txn types.Txn) (uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	var total int64
	err = db.QueryRowContext(ctx, s.dialect.Rebind(scriptSupplyLatestQuery)).
		Scan(&total)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read script-locked supply: %w", err)
	}
	if total < 0 {
		return 0, fmt.Errorf("script-locked supply is negative: %d", total)
	}
	return uint64(total), nil
}

// trimScriptLockedSupply drops the rows above slot, which a rollback of that
// slot makes stale, and reports how many it dropped.
func (s *Store) trimScriptLockedSupply(
	ctx context.Context,
	db queryer,
	slot int64,
) (int64, error) {
	result, err := db.ExecContext(
		ctx, s.dialect.Rebind(scriptSupplyTrimQuery), slot,
	)
	if err != nil {
		return 0, fmt.Errorf("trim script-locked supply: %w", err)
	}
	return result.RowsAffected()
}

// rollbackScriptLockedSupply drops the rows above slot after a rollback has
// restored the utxo rows to that slot. When that leaves no row although rows
// existed above it -- the only row was a seed or rebuild written at a later
// slot -- the base is gone, so the total is rebuilt by a scan of the restored
// rows and stamped at slot, rather than read as zero. A rebuilt total of zero
// is stamped too: a deeper rollback only rebuilds when it deletes a row.
func (s *Store) rollbackScriptLockedSupply(
	ctx context.Context,
	db queryer,
	slot int64,
) error {
	removed, err := s.trimScriptLockedSupply(ctx, db, slot)
	if err != nil || removed == 0 {
		return err
	}
	var remaining int64
	if err := db.QueryRowContext(
		ctx, s.dialect.Rebind(scriptSupplyCountQuery),
	).Scan(&remaining); err != nil {
		return fmt.Errorf("count script-locked supply: %w", err)
	}
	if remaining > 0 {
		return nil
	}
	total, err := sumUint64Rows(
		ctx, db, s.dialect.Rebind(scriptSupplyLiveScanQuery),
	)
	if err != nil {
		return fmt.Errorf("scan script-locked supply: %w", err)
	}
	if total > math.MaxInt64 {
		return fmt.Errorf("script-locked supply exceeds int64: %d", total)
	}
	if _, err := db.ExecContext(
		ctx, s.dialect.Rebind(scriptSupplyInsertQuery), slot, int64(total),
	); err != nil {
		return fmt.Errorf("rebuild script-locked supply: %w", err)
	}
	return nil
}

// scriptLockedLifetime is a deleted script output's interval of liveness:
// from its slot until its spend's, or without end while it is live. A live
// output carries no end slot, because every int64 is a valid slot and none can
// stand for "never".
type scriptLockedLifetime struct {
	added int64
	until int64
	live  bool
}

// removeScriptLockedLifetimes takes outputs that are about to be deleted out
// of every row they were live at. Their amounts sum per lifetime, so a
// deletion of many outputs updates the rows once per distinct lifetime.
func (s *Store) removeScriptLockedLifetimes(
	ctx context.Context,
	db queryer,
	lifetimes map[scriptLockedLifetime]int64,
) error {
	for life, amount := range lifetimes {
		if amount == 0 || (!life.live && life.until <= life.added) {
			continue
		}
		query, args := scriptSupplyRangeQuery, []any{
			amount, life.added, life.until,
		}
		if life.live {
			query, args = scriptSupplyOpenRangeQuery, args[:2]
		}
		if _, err := db.ExecContext(
			ctx, s.dialect.Rebind(query), args...,
		); err != nil {
			return fmt.Errorf("remove script-locked outputs: %w", err)
		}
	}
	return nil
}

// scanScriptLockedLifetimes reads rows of (added_slot, amount, spend row id,
// spend slot)
// into per-lifetime sums. A spend with no slot never counted the output, so
// it is left out.
func scanScriptLockedLifetimes(
	rows *sql.Rows,
) (map[scriptLockedLifetime]int64, error) {
	defer rows.Close()
	ret := make(map[scriptLockedLifetime]int64)
	for rows.Next() {
		var (
			added   sql.NullInt64
			amount  sql.NullString
			spendID sql.NullInt64
			spent   sql.NullInt64
		)
		if err := rows.Scan(&added, &amount, &spendID, &spent); err != nil {
			return nil, err
		}
		if !added.Valid || (spendID.Valid && !spent.Valid) {
			continue
		}
		value, err := scriptLockedAmount(amount.String)
		if err != nil {
			return nil, err
		}
		life := scriptLockedLifetime{added: added.Int64, live: !spent.Valid}
		if spent.Valid {
			life.until = spent.Int64
		}
		sum, err := checkedSupplyStep(ret[life], value)
		if err != nil {
			return nil, err
		}
		ret[life] = sum
	}
	return ret, rows.Err()
}

// scriptLockedByIDQuery reads the lifetime of the script outputs of a list of
// row ids: where each was added, its amount, and the spend row and slot that
// ended it, if any.
const scriptLockedByIDQuery = `-- name: GetScriptLockedLifetimesByID :many
SELECT u.added_slot, u.amount, sp.utxo_id, sp.slot
FROM utxo u LEFT JOIN utxo_spend sp ON sp.utxo_id = u.id
WHERE u.payment_script = TRUE AND u.id IN (`

// scriptLockedByTxQuery is scriptLockedByIDQuery for the outputs of a list of
// producing transactions added at or below a slot.
const scriptLockedByTxQuery = `-- name: GetScriptLockedLifetimesByTx :many
SELECT u.added_slot, u.amount, sp.utxo_id, sp.slot
FROM utxo u LEFT JOIN utxo_spend sp ON sp.utxo_id = u.id
WHERE u.payment_script = TRUE AND u.added_slot <= ? AND u.tx_id IN (`

// removeScriptLockedByRef takes the script outputs refs name out of the rows
// they were live at, ahead of their deletion.
func (s *Store) removeScriptLockedByRef(
	ctx context.Context,
	db queryer,
	refs []models.UtxoId,
) error {
	targets, err := s.lookupUtxoSpendTargets(ctx, db, refs)
	if err != nil {
		return err
	}
	ids := make([]any, 0, len(targets))
	for _, target := range targets {
		if target.paymentScript.Valid && target.paymentScript.Bool {
			ids = append(ids, target.id)
		}
	}
	for start := 0; start < len(ids); start += scriptLockedSpendLookupChunk {
		chunk := ids[start:min(start+scriptLockedSpendLookupChunk, len(ids))]
		rows, err := db.QueryContext(ctx, s.dialect.Rebind(
			scriptLockedByIDQuery+bindPlaceholders(len(chunk))+")"),
			chunk...)
		if err != nil {
			return fmt.Errorf("read script-locked outputs: %w", err)
		}
		lifetimes, err := scanScriptLockedLifetimes(rows)
		if err != nil {
			return fmt.Errorf("read script-locked outputs: %w", err)
		}
		if err := s.removeScriptLockedLifetimes(
			ctx, db, lifetimes,
		); err != nil {
			return err
		}
	}
	return nil
}

// removeScriptLockedOfTransactions takes the script outputs of the
// transactions txIDs name, added at or below slot, out of the rows they were
// live at, ahead of their deletion. The outputs a rollback deletes above its
// slot need no such care: the rows above the slot go with them when the
// rollback's last step deletes them.
func (s *Store) removeScriptLockedOfTransactions(
	ctx context.Context,
	db queryer,
	txIDs []any,
	slot int64,
) error {
	args := append([]any{slot}, txIDs...)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		scriptLockedByTxQuery+bindPlaceholders(len(txIDs))+")"), args...)
	if err != nil {
		return fmt.Errorf("read script-locked outputs: %w", err)
	}
	lifetimes, err := scanScriptLockedLifetimes(rows)
	if err != nil {
		return fmt.Errorf("read script-locked outputs: %w", err)
	}
	return s.removeScriptLockedLifetimes(ctx, db, lifetimes)
}

// restoreStaleScriptLocked returns the amount of a script output whose spend
// row is about to be cleared to the rows from the spend's slot on. A spend
// with no slot never took the output out of any row.
func (s *Store) restoreStaleScriptLocked(
	ctx context.Context,
	db queryer,
	u *utxoSQL,
	hash []byte,
	idx uint32,
) error {
	var (
		slot   sql.NullInt64
		amount sql.NullString
	)
	err := db.QueryRowContext(ctx, s.dialect.Rebind(
		"-- name: GetStaleScriptLockedSpend :one\n"+
			"SELECT sp.slot, u.amount FROM utxo u "+
			"JOIN utxo_spend sp ON sp.utxo_id = u.id "+
			"WHERE u.payment_script = TRUE AND sp.slot IS NOT NULL AND u.id = "+
			"(SELECT id FROM utxo WHERE "+u.text(refEq)+")"),
		u.refArgs(hash, idx)...).Scan(&slot, &amount)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read stale script-locked spend: %w", err)
	}
	value, err := scriptLockedAmount(amount.String)
	if err != nil {
		return err
	}
	var deltas scriptLockedDeltas
	if err := deltas.add(slot.Int64, value); err != nil {
		return err
	}
	return s.applyScriptLockedDeltas(ctx, db, deltas)
}
