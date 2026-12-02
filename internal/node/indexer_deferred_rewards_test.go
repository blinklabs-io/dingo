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

package node

import (
	"context"
	"database/sql"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/indexer"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/stretchr/testify/require"
)

// rewardCredentials are the stake credentials the fixture chain's pools pay
// their leader rewards to, read from the recorded reward outputs. The chain
// never registers them, so every reward is unspendable until a test registers
// them.
func rewardCredentials(t *testing.T) [][]byte {
	t.Helper()
	re := regexp.MustCompile(`staking_key=\[([0-9 ]+)\]`)
	seen := map[string]struct{}{}
	var creds [][]byte
	for _, row := range readGolden(t)["reward_account_output"] {
		m := re.FindStringSubmatch(row)
		require.NotNil(t, m)
		var key []byte
		for f := range strings.FieldsSeq(m[1]) {
			b, err := strconv.ParseUint(f, 10, 8)
			require.NoError(t, err)
			key = append(key, byte(b))
		}
		if _, ok := seen[string(key)]; !ok {
			seen[string(key)] = struct{}{}
			creds = append(creds, key)
		}
	}
	sort.Slice(creds, func(i, j int) bool {
		return string(creds[i]) < string(creds[j])
	})
	return creds
}

// registerRewardAccounts makes the reward credentials registered accounts
// delegated to AlwaysAbstain, so their rewards are credited and count toward
// a predefined DRep's power.
func registerRewardAccounts(
	t *testing.T,
	idx *database.Database,
	creds [][]byte,
) {
	t.Helper()
	require.NoError(t, idx.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			for _, key := range creds {
				if err := idx.CreateAccount(t.Context(), txn, &models.Account{
					StakingKey: key, Active: true, DrepType: 2,
				}); err != nil {
					return err
				}
			}
			return nil
		},
	))
}

// rewardSnapshot is what a reader sees of the reward state: every fact row
// except the ones that record where a credit is held, each credential's
// balance with its unfolded credits, and the DRep power.
type rewardSnapshot struct {
	facts    map[string][]string
	balances map[string]uint64
	drep     map[uint64]uint64
}

var foldedFlag = regexp.MustCompile(`folded=\d\|`)

func readRewardSnapshot(
	t *testing.T,
	idx *database.Database,
	raw *sql.DB,
	creds [][]byte,
) rewardSnapshot {
	t.Helper()
	facts := factDump(t, idx, raw)
	// The account rows and the credit journal differ by the credits a round
	// has not folded yet; the balances below compare them with those added.
	delete(facts, "account")
	delete(facts, "account_reward_delta")
	for i, row := range facts["reward_account_output"] {
		facts["reward_account_output"][i] = foldedFlag.ReplaceAllString(row, "")
	}
	snap := rewardSnapshot{facts: facts, balances: map[string]uint64{}}
	txn := idx.Transaction(t.Context(), false)
	defer txn.Release()
	for _, key := range creds {
		account, err := idx.GetAccountByCredential(t.Context(), 0, key, false, txn)
		require.NoError(t, err)
		if account == nil {
			continue
		}
		pending, err := ledger.PendingRewardCreditIn(idx, txn, 0, key)
		require.NoError(t, err)
		snap.balances[string(key)] = uint64(account.Reward) + pending
	}
	var err error
	snap.drep, err = idx.GetDRepVotingPowerByType(
		t.Context(), []uint64{2}, 0, txn,
	)
	require.NoError(t, err)
	// A DRep type whose power netted to zero keeps its maintained row, and a
	// type never credited has none; a reader takes either as zero.
	for k, v := range snap.drep {
		if v == 0 {
			delete(snap.drep, k)
		}
	}
	return snap
}

// roundsAhead counts the reward outputs computed for a boundary the replay
// has not crossed yet.
func roundsAhead(t *testing.T, raw *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, raw.QueryRow(
		"SELECT COUNT(*) FROM reward_pool_output WHERE boundary_slot >"+
			" (SELECT COALESCE(MAX(boundary_slot), 0) FROM epoch_summary)",
	).Scan(&n))
	return n
}

// unfoldedRewardRows counts the credited outputs no account holds yet.
func unfoldedRewardRows(t *testing.T, raw *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, raw.QueryRow(
		"SELECT COUNT(*) FROM reward_account_output rao"+
			" WHERE spendable AND NOT guarded AND NOT folded"+
			" AND epoch IN (SELECT snapshot_epoch FROM reward_credit_round)",
	).Scan(&n))
	return n
}

// Rewards the fixture chain's single reward credential earns, in lovelace,
// when it is registered and delegated before the chain starts: the leader
// rewards of its three pools from the round of each snapshot epoch, applied at
// the boundary slot. The ledger's golden outputs hold the unregistered chain's
// rounds, whose reward pots differ, so the registered chain's totals are
// recorded here; the round of snapshot epoch 2 pays less than the golden
// round by the reward the registered credential's earlier credit takes out of
// the pots.
var registeredRewardRounds = []struct {
	boundary uint64
	amount   uint64
}{
	{345600, 97977631422 + 102798429642 + 96076471561},
	{432000, 295053827834},
}

// ledgerRewardTotals is the reward the credential earned from the rounds
// applied at or before slot.
func ledgerRewardTotals(t *testing.T, slot uint64) uint64 {
	t.Helper()
	var total uint64
	for _, round := range registeredRewardRounds {
		if round.boundary <= slot {
			total += round.amount
		}
	}
	return total
}

// Replaying the fixture chain with credits left unfolded gives every
// registered credential the reward the ledger computed for it, and the same
// DRep power, whatever the batch size and however often the writer restarts.
// After a rollback across the boundary that credited them the balances are
// gone, and replaying forward again restores them.
func TestDeferredRewardsMatchTheLedger(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	creds := rewardCredentials(t)
	require.Len(t, creds, 1)
	src := indexer.NewDatabaseSource(consensus)
	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)

	for _, batch := range []int{37, 700} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			idx, raw := newEquivalenceIndexer(t, consensus)
			registerRewardAccounts(t, idx, creds)

			// A writer built from nothing but the IndexerDB, as after a
			// restart, replays up to each point.
			replay := func(limit models.Block, size int) {
				store, bf, d := deriveParts(t, idx)
				require.NoError(t, deriveWriterOver(
					store, &truncatedSource{ChainSource: src, limit: limit},
					bf, bf, d, size,
				).CatchUp(ctx))
			}
			requireLedgerRewards := func(label string, limit models.Block) {
				snap := readRewardSnapshot(t, idx, raw, creds)
				want := ledgerRewardTotals(t, limit.Slot)
				require.Equal(t, want, snap.balances[string(creds[0])], label)
				require.Equal(t, want, snap.drep[2], label+" DRep power")
			}

			var ahead bool
			for _, frac := range [][2]uint64{{1, 5}, {2, 5}, {3, 5}, {4, 5}, {1, 1}} {
				point := pointAt(t, src, tip.Point.Slot, frac[0], frac[1])
				replay(point, batch)
				requireLedgerRewards("forward "+strconv.FormatUint(frac[0], 10), point)
				ahead = ahead || roundsAhead(t, raw) > 0
			}
			require.True(t, ahead,
				"no round was computed before its boundary, so the precompute did not run")
			require.Positive(t, unfoldedRewardRows(t, raw),
				"no credit is left unfolded, so the unfolded path was not exercised")

			back := pointAt(t, src, tip.Point.Slot, 6, 10)
			replay(back, 700)
			requireLedgerRewards("rollback", back)
			end := pointAt(t, src, tip.Point.Slot, 1, 1)
			replay(end, 700)
			requireLedgerRewards("replay", end)
		})
	}
}
