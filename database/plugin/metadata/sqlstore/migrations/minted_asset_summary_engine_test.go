//go:build dingo_extra_plugins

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

package migrations_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

func TestMintedAssetSummaryMigrationOnPostgres(t *testing.T) {
	t.Parallel()
	exerciseMintedAssetSummary(
		t, newPostgresAssetSplitEngine(t, "dingo_minted_asset_summary"),
	)
}

func TestMintedAssetSummaryMigrationOnMySQL(t *testing.T) {
	t.Parallel()
	exerciseMintedAssetSummary(
		t, newMySQLAssetSplitEngine(t, "dingo_minted_asset_summary"),
	)
}

// exerciseMintedAssetSummary runs the backfill on a real server over the
// history TestMintedAssetSummaryBackfillSummarisesHistory uses: the policy
// cursor, the window ranking, and the NULL name bound as an empty value are
// the dialect-sensitive parts.
func exerciseMintedAssetSummary(t *testing.T, e *assetSplitEngine) {
	t.Helper()
	index := slices.IndexFunc(e.registry, func(m migrations.Migration) bool {
		return m.Name == "minted-asset-summary"
	})
	require.GreaterOrEqual(t, index, 1)
	e.run(t, e.registry[:index])

	type event struct {
		policy  byte
		name    any
		slot    any
		txIndex any
	}
	events := []event{
		{0x01, []byte("a"), 20, 5}, {0x01, []byte("a"), 20, 2},
		{0x01, []byte("a"), 30, 0},
		{0x02, []byte("a"), 7, 4},
		{0x03, nil, 9, 1}, {0x03, []byte{}, 8, 3},
		{0x04, []byte("b"), 5, nil},
		{0x05, []byte("c"), nil, 1},
		{0x06, []byte("d"), 50, 0}, {0x07, []byte("e"), 51, 0},
	}
	for i, ev := range events {
		_, err := e.db.Exec(e.query(`
INSERT INTO asset_mint_burn (tx_hash, policy_id, name, fingerprint, slot, quantity, tx_index)
VALUES (?, ?, ?, ?, ?, '1', ?)`),
			fmt.Appendf(nil, "tx-%02d", i),
			slices.Repeat([]byte{ev.policy}, 28), ev.name, []byte{0},
			ev.slot, ev.txIndex)
		require.NoError(t, err)
	}

	// Two policies per batch, so the seven policies need several batches.
	e.registry[index].BatchSize = 2
	e.run(t, e.registry[:index+1])

	rows, err := e.db.Query(`
SELECT policy_id, name, first_slot, first_tx_index
FROM minted_asset ORDER BY policy_id, name`)
	require.NoError(t, err)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var policy, name []byte
		var slot, txIndex int64
		require.NoError(t, rows.Scan(&policy, &name, &slot, &txIndex))
		got = append(got, fmt.Sprintf("%02x:%x@%d.%d",
			policy[0], name, slot, txIndex))
	}
	require.NoError(t, rows.Err())
	// Policy 05's only event has no slot and is skipped.
	require.Equal(t, []string{
		"01:61@20.2", "02:61@7.4", "03:@8.3", "04:62@5.0",
		"06:64@50.0", "07:65@51.0",
	}, got)
}
