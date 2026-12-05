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

package migrations

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// assetMintBurnEmptyNameBatchSize is the number of NULL-named
// asset_mint_burn rows one repair batch examines.
const assetMintBurnEmptyNameBatchSize = 1000

// assetMintBurnEmptyNameChunk bounds the ids one statement binds, under
// SQLite's oldest default of 999 bound parameters.
const assetMintBurnEmptyNameChunk = 500

// assetMintBurnEmptyNameBackfill rewrites the NULL name that earlier writers
// stored for the empty asset name as a zero-length value, which the asset
// reads bind.
//
// NULLs are distinct under the (tx_hash, policy_id, name) unique key, so a
// re-applied transaction could store one event twice, and a later writer may
// already have stored the event with the zero-length name. Of the rows that
// hold one (tx_hash, policy_id) event under a NULL or zero-length name, the
// lowest id is kept and the others are deleted before the update, so the
// update cannot collide with the key. The cursor is the last id examined.
func assetMintBurnEmptyNameBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var last int64
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse asset mint/burn name cursor: %w", err,
			)
		}
		last = parsed
	}
	type event struct {
		id               int64
		txHash, policyID []byte
	}
	var events []event
	err := func() error {
		rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT id, tx_hash, policy_id FROM asset_mint_burn
WHERE id > ? AND name IS NULL ORDER BY id LIMIT ?`), last, batch.Limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e event
			if err := rows.Scan(&e.id, &e.txHash, &e.policyID); err != nil {
				return err
			}
			events = append(events, e)
		}
		return rows.Err()
	}()
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read NULL-named asset mint/burn rows: %w", err,
		)
	}
	if len(events) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	empty := []byte{}
	var stale, repaired []int64
	// A NULL duplicate in this batch is deleted as a duplicate of its
	// event's keeper, so it is not examined again as an event of its own.
	deleted := make(map[int64]struct{})
	for _, e := range events {
		if _, ok := deleted[e.id]; ok {
			continue
		}
		// A NULL tx_hash or policy_id matches nothing here, not even the
		// row itself; such a row cannot collide with the key either.
		keeper := e.id
		var duplicates []int64
		err := func() error {
			rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT id FROM asset_mint_burn
WHERE tx_hash = ? AND policy_id = ? AND (name IS NULL OR name = ?)
ORDER BY id`), e.txHash, e.policyID, empty)
			if err != nil {
				return err
			}
			defer rows.Close()
			first := true
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					return err
				}
				if first {
					keeper = id
					first = false
					continue
				}
				duplicates = append(duplicates, id)
			}
			return rows.Err()
		}()
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"read asset mint/burn rows of one event: %w", err,
			)
		}
		if keeper != e.id {
			stale = append(stale, e.id)
			continue
		}
		for _, id := range duplicates {
			deleted[id] = struct{}{}
		}
		stale = append(stale, duplicates...)
		repaired = append(repaired, e.id)
	}
	exec := func(statement string, prefix []any, ids []int64) error {
		for start := 0; start < len(ids); start += assetMintBurnEmptyNameChunk {
			chunk := ids[start:min(start+assetMintBurnEmptyNameChunk, len(ids))]
			args := append([]any(nil), prefix...)
			for _, id := range chunk {
				args = append(args, id)
			}
			in := strings.TrimSuffix(strings.Repeat("?, ", len(chunk)), ", ")
			if _, err := batch.Tx.ExecContext(
				ctx, batch.Rebind(statement+" WHERE id IN ("+in+")"), args...,
			); err != nil {
				return err
			}
		}
		return nil
	}
	if err := exec(`DELETE FROM asset_mint_burn`, nil, stale); err != nil {
		return BatchResult{}, fmt.Errorf(
			"delete duplicate asset mint/burn rows: %w", err,
		)
	}
	if err := exec(
		`UPDATE asset_mint_burn SET name = ?`, []any{empty}, repaired,
	); err != nil {
		return BatchResult{}, fmt.Errorf(
			"store empty asset mint/burn names: %w", err,
		)
	}
	return BatchResult{
		Cursor: strconv.FormatInt(events[len(events)-1].id, 10),
		Rows:   int64(len(stale) + len(repaired)),
	}, nil
}
