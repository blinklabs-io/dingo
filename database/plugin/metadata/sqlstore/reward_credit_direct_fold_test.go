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
	"testing"

	"github.com/stretchr/testify/require"
)

// An epoch below the bound with no recorded round was credited straight to
// the accounts: its outputs are folded and its DRep pending-credit rows,
// which no read adds, are dropped. A recorded round and the round above the
// bound, still to be credited, keep both.
func TestFoldUncreditedRewardOutputsBeforeLeavesRecordedAndNewerRounds(
	t *testing.T,
) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	db := store.writeDB
	for _, epoch := range []int{1, 2, 4} {
		_, err := db.Exec(`INSERT INTO reward_account_output
 (staking_key, pool_key_hash, reward_type, epoch, amount, spendable,
  captured_slot, boundary_slot)
 VALUES (randomblob(28), randomblob(28), 'member', ?, '5', TRUE, 1, 1)`,
			epoch)
		require.NoError(t, err)
		_, err = db.Exec(`INSERT INTO drep_pending_credit
 (epoch, drep_type, drep, amount) VALUES (?, 2, x'', 5)`, epoch)
		require.NoError(t, err)
		_, err = db.Exec(`INSERT INTO drep_expiring_pending_credit
 (epoch, drep_type, drep, expiration_epoch, amount) VALUES (?, 2, x'', 9, 5)`,
			epoch)
		require.NoError(t, err)
	}
	_, err := db.Exec(`INSERT INTO reward_credit_round
 (snapshot_epoch, boundary_slot) VALUES (2, 2000)`)
	require.NoError(t, err)

	folded, err := store.FoldUncreditedRewardOutputsBefore(3, nil)
	require.NoError(t, err)
	require.Equal(t, 1, folded)
	folded, err = store.FoldUncreditedRewardOutputsBefore(3, nil)
	require.NoError(t, err)
	require.Zero(t, folded, "nothing is left to fold")

	epochs := func(query string) []int {
		rows, err := db.Query(query)
		require.NoError(t, err)
		defer func() { require.NoError(t, rows.Close()) }()
		var out []int
		for rows.Next() {
			var epoch int
			require.NoError(t, rows.Scan(&epoch))
			out = append(out, epoch)
		}
		require.NoError(t, rows.Err())
		return out
	}
	require.Equal(t, []int{1, 2, 4}, epochs(
		`SELECT epoch FROM reward_account_output ORDER BY epoch`,
	), "folding keeps every output")
	require.Equal(t, []int{2, 4}, epochs(
		`SELECT epoch FROM reward_account_output WHERE folded = FALSE ORDER BY epoch`,
	))
	require.Equal(t, []int{2, 4}, epochs(
		`SELECT epoch FROM drep_pending_credit ORDER BY epoch`,
	))
	require.Equal(t, []int{2, 4}, epochs(
		`SELECT epoch FROM drep_expiring_pending_credit ORDER BY epoch`,
	))
}
