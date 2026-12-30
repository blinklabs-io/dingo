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
	"regexp"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// The pending-round index holds only unfolded spendable credits, so its size
// follows them and not the reward history. Every reader that relies on it
// must name the same predicate, or SQLite stops matching the partial index
// (INDEXED BY then fails outright) and the read scans the table.
func TestPendingRoundIndexHoldsOnlyUnfoldedCredits(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	require.NoError(t, store.SetPendingRewardCreditRounds(
		[]models.RewardCreditRound{
			{SnapshotEpoch: 1, BoundarySlot: 100},
			{SnapshotEpoch: 2, BoundarySlot: 200},
		},
		nil,
	))
	const rows = 120
	outputs := make([]*models.RewardAccountOutput, 0, rows)
	for i := range rows {
		key := bytesRepeat(0xd0, 28)
		key[27] = byte(i)
		outputs = append(outputs, &models.RewardAccountOutput{
			Epoch: uint64(1 + i%2), CredentialTag: 0, StakingKey: key,
			PoolKeyHash: bytesRepeat(0xd1, 28), RewardType: "member",
			Amount: types.Uint64(uint64(10 + i)), Spendable: i%5 != 0,
			Guarded: i%7 == 1, CapturedSlot: 100, BoundarySlot: 100,
		})
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	// Fold most of the history, as a withdrawal or a fold of old epochs does.
	_, err := store.writeDB.Exec(
		`UPDATE reward_account_output SET folded = (amount % 3 <> 0)`,
	)
	require.NoError(t, err)

	var unfolded int
	require.NoError(t, store.writeDB.QueryRow(`
SELECT COUNT(*) FROM reward_account_output
WHERE spendable = TRUE AND guarded = FALSE AND folded = FALSE`,
	).Scan(&unfolded))
	require.Positive(t, unfolded)
	require.Less(t, unfolded, rows/2, "most of the history is folded")

	var definition string
	require.NoError(t, store.writeDB.QueryRow(`
SELECT sql FROM sqlite_master
WHERE type = 'index' AND name = 'idx_reward_account_output_pending_round'`,
	).Scan(&definition))
	require.Contains(t, definition,
		"WHERE `spendable` = TRUE AND `guarded` = FALSE AND `folded` = FALSE")

	// Every index entry sits in a leaf cell, so the cells are the entries.
	var entries int
	require.NoError(t, store.writeDB.QueryRow(`
SELECT COALESCE(SUM(ncell), 0) FROM dbstat
WHERE name = 'idx_reward_account_output_pending_round'
  AND pagetype = 'leaf'`,
	).Scan(&entries))
	require.Equal(t, unfolded, entries,
		"folded and non-spendable credits are not indexed")

	// INDEXED BY fails when the partial index cannot serve the query, so
	// running the read proves its predicate matches.
	read, err := store.readDB.Query(store.pendingRewardCreditRowsSQL())
	require.NoError(t, err)
	var readRows int
	for read.Next() {
		readRows++
	}
	require.NoError(t, read.Err())
	require.NoError(t, read.Close())
	require.Equal(t, unfolded, readRows)

	for _, analyze := range []bool{false, true} {
		if analyze {
			analyzeStore(t, store)
		}
		seeksIndex := regexp.MustCompile(
			`(?m)^SEARCH \w+ USING (COVERING )?INDEX ` +
				`idx_reward_account_output_pending_round ` +
				`\(spendable=\? AND guarded=\? AND folded=\? AND epoch[=>]\?\)`,
		)
		for name, query := range map[string]struct {
			sql  string
			args []any
		}{
			"pending credit rows": {
				sql: store.pendingRewardCreditRowsSQL(),
			},
			"next unfolded rows of an epoch": {
				sql: store.claimUnfoldedRewardCreditsSQL(
					store.claimRoundFrom(), claimRoundWhere, 0, true,
				),
				args: []any{1, 10},
			},
			"next unfolded epoch": {
				sql:  store.dialect.Rebind(unfoldedEpochProbeSQL),
				args: []any{-1},
			},
		} {
			plan := queryPlan(t, store.readDB, query.sql, query.args...)
			require.Regexp(t, seeksIndex, plan, "%s (analyze=%v)", name, analyze)
			require.NotRegexp(t, `(?m)^SCAN (reward_account_output|rao|o)\b`, plan, "%s (analyze=%v)", name, analyze)
		}
	}
}
