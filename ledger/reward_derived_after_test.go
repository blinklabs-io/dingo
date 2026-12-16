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

package ledger

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// randomRewardRow is an output over a small key space, so that staged rows
// collide with committed ones and with each other. Keys avoid '/', which
// accountOutputID joins its parts with.
func randomRewardRow(
	rng *rand.Rand, epoch uint64,
) *models.RewardAccountOutput {
	return &models.RewardAccountOutput{
		Epoch:         epoch,
		CredentialTag: uint8(rng.IntN(2)),
		StakingKey:    []byte{byte(1 + rng.IntN(25))},
		PoolKeyHash:   []byte{byte(1 + rng.IntN(2))},
		RewardType:    []string{"leader", "member"}[rng.IntN(2)],
		Amount:        types.Uint64(rng.Uint64N(1000)),
		CapturedSlot:  uint64(rng.IntN(100)),
	}
}

func randomRewardChange(rng *rand.Rand) RewardDerivedChange {
	epoch := uint64(6)
	if rng.IntN(4) == 0 {
		epoch = 8
	}
	var accounts []*models.RewardAccountOutput
	for range 1 + rng.IntN(12) {
		accounts = append(accounts, randomRewardRow(rng, epoch))
	}
	return RewardDerivedChange{
		Kind: RewardDerivedAccounts, Epoch: epoch, Accounts: accounts,
	}
}

// Paging through a transaction's batch reads each staged change once: the
// pages after the first read only the changes staged since the page before.
// Staged changes are only ever appended to, so the test rewrites one the index
// has already read; a page that scanned the staged changes again would return
// the rewritten output, where one that reads each once returns the original.
func TestRewardAccountsAfterReadsEachStagedChangeOnce(t *testing.T) {
	t.Parallel()
	var committedRows []*models.RewardAccountOutput
	for i := 1; i <= 20; i++ {
		committedRows = append(committedRows, pagedRewardRow(i, 1))
	}
	committed := committedRewardRows{rows: committedRows}
	ahead := RewardDerivedChange{Kind: RewardDerivedAccounts, Epoch: 6}
	for i := 30; i < 40; i++ {
		ahead.Accounts = append(ahead.Accounts, pagedRewardRow(i, 5))
	}
	ownTxn := &overlayTxn{}
	own := &utxoSetBatch{
		txn: ownTxn, seq: 2, rewardDerived: []RewardDerivedChange{ahead},
	}
	ls := overlayLedger(&utxoSetBatch{
		rewardDerived: []RewardDerivedChange{{
			Kind: RewardDerivedAccounts, Epoch: 6,
			Accounts: []*models.RewardAccountOutput{pagedRewardRow(25, 7)},
		}},
	})
	ls.utxoSetBatches[ownTxn] = own

	amounts := map[byte]uint64{}
	var after *models.RewardAccountOutput
	for page := 0; ; page++ {
		require.Less(t, page, 40, "paging does not end")
		out, err := ls.rewardAccountsAfter(committed, ownTxn, 6, after, 4)
		require.NoError(t, err)
		if len(out) == 0 {
			break
		}
		fix := RewardDerivedChange{Kind: RewardDerivedAccounts, Epoch: 6}
		for _, o := range out {
			_, dup := amounts[o.StakingKey[0]]
			require.False(t, dup, "output %d returned twice", o.StakingKey[0])
			amounts[o.StakingKey[0]] = uint64(o.Amount)
			c := cloneRewardOutput(o)
			c.Amount++
			fix.Accounts = append(fix.Accounts, &c)
		}
		own.rewardDerived = append(own.rewardDerived, fix)
		after = out[len(out)-1]
		if page == 0 {
			own.rewardDerived[0].Accounts[0] = pagedRewardRow(30, 999)
			// Control: a scan of every staged change sees the rewrite.
			st := rewardDerivedStagedOf([]epochStateOps{epochStateOpsOf(own)})
			scan, err := rewardDerivedView{r: committed, st: st}.accountsAfter(
				6, after, 100,
			)
			require.NoError(t, err)
			i := slices.IndexFunc(scan, func(o *models.RewardAccountOutput) bool {
				return o.StakingKey[0] == 30
			})
			require.GreaterOrEqual(t, i, 0)
			require.Equal(t, uint64(999), uint64(scan[i].Amount))
		}
	}
	require.Len(t, amounts, 31)
	require.Equal(t, uint64(7), amounts[25])
	require.Equal(t, uint64(5), amounts[30],
		"a page read the staged output the first page had already indexed")
}

// The staged output index returns, page for page, what the view's scan of
// every staged change returns, over staged changes in several batches, a
// staged rollback, a clear of the epoch, keys repeated across changes,
// corrections staged between pages the way a recheck saves them, a batch that
// appears or is replaced between pages and a read of another epoch between
// pages.
func TestRewardAfterIndexMatchesViewScan(t *testing.T) {
	t.Parallel()
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 7))
		var committedRows []*models.RewardAccountOutput
		for range rng.IntN(40) {
			committedRows = append(committedRows, randomRewardRow(rng, 6))
		}
		for range rng.IntN(5) {
			committedRows = append(committedRows, randomRewardRow(rng, 8))
		}
		slices.SortStableFunc(committedRows, accountOutputLess)
		committedRows = slices.CompactFunc(
			committedRows,
			func(a, b *models.RewardAccountOutput) bool {
				return a.Epoch == b.Epoch && accountOutputLess(a, b) == 0
			},
		)
		committed := committedRewardRows{rows: committedRows}

		batches := make([]*utxoSetBatch, 1+rng.IntN(3))
		for i := range batches {
			batches[i] = &utxoSetBatch{}
			for range rng.IntN(4) {
				batches[i].rewardDerived = append(
					batches[i].rewardDerived, randomRewardChange(rng),
				)
			}
			switch rng.IntN(6) {
			case 0:
				batches[i].rewardDerived = append(
					batches[i].rewardDerived,
					RewardDerivedChange{Kind: RewardDerivedReplace, Epoch: 6},
				)
			case 1:
				batches[i].rollbackTo = &ocommon.Point{Slot: uint64(rng.IntN(100))}
			}
		}
		own := batches[len(batches)-1]
		opsOf := func() []epochStateOps {
			ops := make([]epochStateOps, len(batches))
			for i, b := range batches {
				ops[i] = epochStateOpsOf(b)
			}
			return ops
		}

		for limit := 1; limit <= len(committedRows)+3; limit += 1 + rng.IntN(3) {
			own.rewardAfter = &rewardAfterIndex{}
			x := own.rewardAfter
			var after *models.RewardAccountOutput
			var trail []*models.RewardAccountOutput
			for page := 0; ; page++ {
				require.Less(t, page, 500, "seed %d limit %d: no end", seed, limit)
				ops := opsOf()
				st := rewardDerivedStagedOf(ops)
				want, err := rewardDerivedView{r: committed, at: st.ceiling, st: st}.
					accountsAfter(6, after, limit)
				require.NoError(t, err)

				cleared, ceiling := x.advance(6, after, batches, ops)
				require.Equal(t, st.ceiling, ceiling)
				var got []*models.RewardAccountOutput
				if !cleared {
					got, err = committed.RewardAccountOutputRowsAfter(
						6, after, limit, ceiling,
					)
					require.NoError(t, err)
				}
				have := x.merge(got, limit)
				require.Equal(t, want, have,
					"seed %d limit %d page %d", seed, limit, page)
				if len(want) == 0 {
					break
				}
				trail = append(trail, after)
				after = want[len(want)-1]

				// The recheck's corrections of the page, and now and then an
				// output past it or a clear of the epoch.
				fix := RewardDerivedChange{Kind: RewardDerivedAccounts, Epoch: 6}
				for _, o := range want {
					c := cloneRewardOutput(o)
					c.Amount++
					fix.Accounts = append(fix.Accounts, &c)
				}
				grown := own
				switch rng.IntN(10) {
				case 2:
					// A rollback staged between pages.
					own.rollbackTo = &ocommon.Point{Slot: uint64(rng.IntN(100))}
				case 3:
					// A change staged on a batch that is not the last.
					grown = batches[rng.IntN(len(batches))]
					for range 8 {
						fix.Accounts = append(fix.Accounts, randomRewardRow(rng, 6))
					}
				case 4:
					// The next read starts at a page already read.
					after = trail[rng.IntN(len(trail))]
					fix.Accounts = nil
				case 0:
					fix.Accounts = append(fix.Accounts, randomRewardRow(rng, 6))
				case 1:
					own.rewardDerived = append(own.rewardDerived,
						RewardDerivedChange{Kind: RewardDerivedReplace, Epoch: 6})
				case 5:
					// A batch committed after the last page appears.
					batches = append(batches, &utxoSetBatch{
						rewardDerived: []RewardDerivedChange{randomRewardChange(rng)},
					})
				case 6:
					// A read of another epoch between pages.
					x.advance(8, nil, batches, opsOf())
				case 7:
					// A batch applied and another committed between pages.
					for i, b := range batches {
						if b != own {
							batches[i] = &utxoSetBatch{rewardDerived: []RewardDerivedChange{
								randomRewardChange(rng),
							}}
							break
						}
					}
				}
				grown.rewardDerived = append(grown.rewardDerived, fix)
			}
		}
	}
}
