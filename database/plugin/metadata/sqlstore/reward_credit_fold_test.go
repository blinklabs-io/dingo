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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

const foldEpoch = uint64(1)

// seedFoldFixture registers credentials across pools and credits a round to
// them without writing their accounts: every credential holds a pending
// credit in the round, some hold a second one, some delegate to a DRep, and
// some move to another pool after the credit. Pool and DRep assignments
// depend only on the credential's index, so two stores get the same rows.
func seedFoldFixture(t *testing.T, store *Store, creds int) {
	t.Helper()
	w := newStakeWorkload(t, store, creds, 3)
	for _, pool := range w.pools {
		seedActivePool(t, store, pool)
	}
	seedPoolTip(t, store)
	w.register(10)
	w.slot += 20
	delegate := func(c *stakeWorkloadCred, state certificateAccountState) {
		t.Helper()
		state.active = true
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(
					ctx, db, 0, c.stake.Bytes(), w.slot, state,
				)
			}))
	}
	var outputs []*models.RewardAccountOutput
	for i, c := range w.creds {
		switch i % 4 {
		case 0:
			delegate(c, certificateAccountState{
				drepType: models.DrepTypeAlwaysAbstain,
			})
		case 1:
			delegate(c, certificateAccountState{
				drep: bytesRepeat(0xd1, 28), drepType: 0,
			})
		}
		kinds := []string{"member"}
		if i%3 == 0 {
			kinds = append(kinds, "leader")
		}
		for k, kind := range kinds {
			outputs = append(outputs, &models.RewardAccountOutput{
				StakingKey:   c.stake.Bytes(),
				PoolKeyHash:  c.pool,
				RewardType:   kind,
				Epoch:        foldEpoch,
				Amount:       types.Uint64(1_000 + 17*i + k),
				Spendable:    true,
				CapturedSlot: w.slot,
				BoundarySlot: w.slot,
			})
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: foldEpoch, BoundarySlot: w.slot},
		nil,
	))
	for i, c := range w.creds {
		if i%5 != 2 {
			continue
		}
		pool := w.pools[(i+1)%3]
		w.block(func(txn types.Txn) {
			w.apply(txn, stakeTxSpec{
				outputs:     []*stakeWorkloadCred{c},
				delegate:    pool,
				outputValue: 3_000_000,
			})
		})
	}
}

// foldRound folds the credits of foldEpoch chunk at a time as the indexer's
// compaction does: claim a chunk, then credit it to the accounts. It returns
// the number of chunks.
func foldRound(t *testing.T, store *Store, chunk int) (chunks int) {
	t.Helper()
	for {
		claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, chunk, nil)
		require.NoError(t, err)
		if len(claimed) == 0 {
			return chunks
		}
		chunks++
		credits := make([]models.AccountRewardCredit, 0, len(claimed))
		for _, o := range claimed {
			credits = append(credits, models.AccountRewardCredit{
				CredentialTag: o.CredentialTag,
				StakingKey:    o.StakingKey,
				Amount:        uint64(o.Amount),
				Slot:          o.BoundarySlot,
				SourceHash: models.StakeRewardSourceHash(
					o.Epoch, o.PoolKeyHash, 0, o.StakingKey, o.RewardType,
				),
			})
		}
		require.NoError(t, store.AddAccountRewardsByCredential(credits, nil))
		if len(claimed) < chunk {
			return chunks
		}
	}
}

// foldStateDigest digests every row, without its surrogate id, of the tables
// a fold writes or a reader of its result consults.
func foldStateDigest(t *testing.T, store *Store) string {
	t.Helper()
	var tables []string
	rows, err := store.writeDB.Query(`
SELECT name FROM sqlite_master
WHERE type = 'table' AND (name LIKE 'drep\_%' ESCAPE '\'
  OR name IN ('account', 'account_reward_delta', 'reward_account_output',
              'reward_live_stake', 'reward_stake_dirty', 'pool_live_stake',
              'pool_expiring_stake', 'reward_credit_round'))
ORDER BY name`)
	require.NoError(t, err)
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Contains(t, tables, "drep_voting_power")
	require.Contains(t, tables, "pool_live_stake")

	var lines []string
	for _, table := range tables {
		data, err := store.writeDB.Query(`SELECT * FROM ` + table)
		require.NoError(t, err)
		columns, err := data.Columns()
		require.NoError(t, err)
		var tableLines []string
		for data.Next() {
			values := make([]any, len(columns))
			ptrs := make([]any, len(columns))
			for i := range values {
				ptrs[i] = &values[i]
			}
			require.NoError(t, data.Scan(ptrs...))
			var parts []string
			for i, column := range columns {
				if column == "id" {
					continue
				}
				parts = append(parts, fmt.Sprintf("%s=%v", column, values[i]))
			}
			tableLines = append(tableLines, strings.Join(parts, " "))
		}
		require.NoError(t, data.Err())
		require.NoError(t, data.Close())
		slices.Sort(tableLines)
		lines = append(lines, "== "+table)
		lines = append(lines, tableLines...)
	}
	sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return hex.EncodeToString(sum[:])
}

// foldDigest is foldStateDigest of the fixture after folding it in chunks of
// 7 credits, recorded from the store as it was before a fold stopped reading
// each credential's pool on its own.
const foldDigest = "998161d19e4730adcf1d6eaaca58dfd65436e8122057577560214f45384edd5e"

// TestFoldRewardCreditsMatchesRecordedState folds a round with credentials
// that share pools, delegate to DReps, hold several credits and changed pool
// after the credit, across chunk boundaries, and requires every table the
// fold touches to equal the state recorded from the per-credential path.
func TestFoldRewardCreditsMatchesRecordedState(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	seedFoldFixture(t, store, 40)
	require.Equal(t, 8, foldRound(t, store, 7))
	requirePoolLiveStakeMatchesRows(t, store)
	got := foldStateDigest(t, store)
	require.Equal(t, foldDigest, got)
}

// TestFoldRewardCreditsStatementsDoNotGrowWithCredentials folds the same
// round for four times as many credentials and requires the same number of
// statements: a fold may not issue one per credential.
func TestFoldRewardCreditsStatementsDoNotGrowWithCredentials(t *testing.T) {
	t.Parallel()
	count := func(creds int) int {
		store, recorder := newRecordingSQLiteStore(t)
		seedFoldFixture(t, store, creds)
		mark := len(recorder.snapshot())
		require.Equal(t, 1, foldRound(t, store, 1_000))
		return len(recorder.snapshot()) - mark
	}
	small, large := count(20), count(80)
	require.Equal(t, small, large,
		"statements to fold 20 and 80 credentials")
}
