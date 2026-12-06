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
	"fmt"
	"strings"
)

// Column positions of an asset_mint_burn row as assetMintBurnShape queues it.
const (
	mintBurnPolicyCol  = 1
	mintBurnNameCol    = 2
	mintBurnSlotCol    = 4
	mintBurnTxIndexCol = 6
)

// mintedAssetRow is the first event of one asset within a set of queued
// asset_mint_burn rows.
type mintedAssetRow struct {
	policy  []byte
	name    []byte
	slot    int64
	txIndex int64
}

// mintedAssetRows reduces queued asset_mint_burn rows to one row per asset
// holding its smallest (slot, tx_index): PostgreSQL refuses to update a row
// twice in one INSERT, and the summary needs only the minimum.
func mintedAssetRows(rows [][]any) ([]mintedAssetRow, error) {
	index := make(map[string]int, len(rows))
	out := make([]mintedAssetRow, 0, len(rows))
	for _, row := range rows {
		policy, _ := row[mintBurnPolicyCol].([]byte)
		name, _ := row[mintBurnNameCol].([]byte)
		name = nonNilName(name)
		slot, err := sqlInt64(row[mintBurnSlotCol])
		if err != nil {
			return nil, fmt.Errorf("minted asset slot: %w", err)
		}
		txIndex, err := sqlInt64(row[mintBurnTxIndexCol])
		if err != nil {
			return nil, fmt.Errorf("minted asset tx index: %w", err)
		}
		key := string(policy) + "\x00" + string(name)
		at, seen := index[key]
		if !seen {
			index[key] = len(out)
			out = append(out, mintedAssetRow{policy, name, slot, txIndex})
			continue
		}
		current := out[at]
		if slot < current.slot ||
			(slot == current.slot && txIndex < current.txIndex) {
			out[at] = mintedAssetRow{policy, name, slot, txIndex}
		}
	}
	return out, nil
}

func sqlInt64(value any) (int64, error) {
	switch v := value.(type) {
	case uint64:
		return checkedInt64(v)
	case uint32:
		return int64(v), nil
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	default:
		return 0, fmt.Errorf("unsupported value type %T", value)
	}
}

// mintedAssetUpsertSuffix keeps the earlier of the stored and the incoming
// first event. first_tx_index is assigned before first_slot because MySQL
// applies assignments in order and the tx_index condition reads the stored
// slot; the slot condition reads no other assigned column.
const mintedAssetUpsertSuffix = `ON CONFLICT (policy_id, name) DO UPDATE SET
first_tx_index = CASE
    WHEN excluded.first_slot < minted_asset.first_slot
        THEN excluded.first_tx_index
    WHEN excluded.first_slot = minted_asset.first_slot
        AND excluded.first_tx_index < minted_asset.first_tx_index
        THEN excluded.first_tx_index
    ELSE minted_asset.first_tx_index END,
first_slot = CASE
    WHEN excluded.first_slot < minted_asset.first_slot
        THEN excluded.first_slot
    ELSE minted_asset.first_slot END`

// recordMintedAssets folds the first events of the asset_mint_burn rows just
// written into minted_asset. It runs wherever those rows are written, so the
// summary and the history cannot disagree about which assets exist or where
// each was first seen.
func (s *Store) recordMintedAssets(
	ctx context.Context,
	db queryer,
	rows [][]any,
	parameterLimit int,
) error {
	assets, err := mintedAssetRows(rows)
	if err != nil {
		return err
	}
	const width = 4
	perStatement := max(1, parameterLimit/width)
	for start := 0; start < len(assets); start += perStatement {
		end := min(start+perStatement, len(assets))
		args := make([]any, 0, (end-start)*width)
		for _, asset := range assets[start:end] {
			args = append(
				args, asset.policy, asset.name, asset.slot, asset.txIndex,
			)
		}
		query := "-- name: UpsertMintedAssetBatch :exec\n" +
			"INSERT INTO minted_asset " +
			"(policy_id, name, first_slot, first_tx_index) VALUES " +
			strings.TrimSuffix(
				strings.Repeat("(?, ?, ?, ?), ", end-start), ", ",
			) + "\n" + mintedAssetUpsertSuffix
		if err := s.execBatch(ctx, db, query, args...); err != nil {
			return fmt.Errorf("upsert minted assets: %w", err)
		}
	}
	return nil
}
