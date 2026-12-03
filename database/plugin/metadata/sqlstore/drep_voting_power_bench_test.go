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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// BenchmarkDRepVotingPowerAtBoundary reads 50 DReps' voting power as the
// epoch boundary does, with the CIP-0163 gate off ("ungated") and at epoch 5
// ("gated"), where the i-th delegator expires at epoch i/50%10 and those expiring
// at 1 to 4 are left out. "recompute" is the delegator-summing query the
// maintained reads replaced. The maintained reads must not grow with the
// delegator count. Reproduce with:
//
//	go test ./database/plugin/metadata/sqlstore -run '^$' \
//	  -bench BenchmarkDRepVotingPowerAtBoundary -benchtime=20x -count=1
func BenchmarkDRepVotingPowerAtBoundary(b *testing.B) {
	const dreps = 50
	for _, delegators := range []int{10_000, 50_000, 100_000} {
		b.Run(fmt.Sprintf("delegators=%d", delegators), func(b *testing.B) {
			store := newMigratedSQLiteStore(b)
			tx, err := store.writeDB.Begin()
			require.NoError(b, err)
			accountStmt, err := tx.Prepare(`
INSERT INTO account (staking_key, credential_tag, drep, drep_type, added_slot,
    created_slot, reward, active, expiration_epoch)
VALUES (?, 0, ?, 0, 1, 1, '3', TRUE, ?)`)
			require.NoError(b, err)
			liveStmt, err := tx.Prepare(`
INSERT INTO reward_live_stake (credential_tag, staking_key, utxo_stake,
    reward_stake, total_stake, registered, updated_slot, calculation_version)
VALUES (0, ?, '1000', '0', '1000', TRUE, 1, ?)`)
			require.NoError(b, err)
			refs := make([]models.StakeCredentialRef, dreps)
			for i := range refs {
				refs[i] = models.NewStakeCredentialRef(
					0, []byte(fmt.Sprintf("drep-%03d-credential-28-bytes-pad", i)),
				)
			}
			for i := range delegators {
				key := []byte(fmt.Sprintf("stake-%08d-key-28-bytes-padding", i))
				_, err := accountStmt.Exec(key, refs[i%dreps].Key, i/dreps%10)
				require.NoError(b, err)
				_, err = liveStmt.Exec(key, models.RewardStakeCalculationVersion)
				require.NoError(b, err)
			}
			require.NoError(b, tx.Commit())
			require.NoError(b, rebuildDRepVotingPower(store))

			values := make([]any, len(refs))
			for i, ref := range refs {
				values[i] = ref.Key
			}
			for _, expiry := range []uint64{0, 5} {
				recomputed, incomplete := gatedDRepPowerScan(
					b, store, "drep", values, expiry,
				)
				require.Empty(b, incomplete)
				maintained, err := store.GetDRepVotingPowerBatch(refs, expiry, nil)
				require.NoError(b, err)
				require.Equal(b, recomputed.byCredential, maintained)
				require.NotEmpty(b, maintained)
			}

			for _, variant := range []struct {
				name   string
				expiry uint64
			}{{"ungated", 0}, {"gated", 5}} {
				b.Run(variant.name, func(b *testing.B) {
					for b.Loop() {
						_, err := store.GetDRepVotingPowerBatch(
							refs, variant.expiry, nil,
						)
						require.NoError(b, err)
					}
				})
			}
			b.Run("recompute-gated", func(b *testing.B) {
				for b.Loop() {
					gatedDRepPowerScan(b, store, "drep", values, 5)
				}
			})
		})
	}
}

func seedDRepPowerFixture(b *testing.B, store *Store, delegators, dreps int) {
	b.Helper()
	tx, err := store.writeDB.Begin()
	require.NoError(b, err)
	accountStmt, err := tx.Prepare(`
INSERT INTO account (staking_key, credential_tag, drep, drep_type, added_slot,
    created_slot, reward, active)
VALUES (?, 0, ?, 0, 1, 1, '3', TRUE)`)
	require.NoError(b, err)
	liveStmt, err := tx.Prepare(`
INSERT INTO reward_live_stake (credential_tag, staking_key, utxo_stake,
    reward_stake, total_stake, registered, updated_slot, calculation_version)
VALUES (0, ?, '1000', '0', '1000', TRUE, 1, ?)`)
	require.NoError(b, err)
	for i := range delegators {
		key := []byte(fmt.Sprintf("stake-%08d-key-28-bytes-padding", i))
		drep := []byte(fmt.Sprintf("drep-%03d-credential-28-bytes-pad", i%dreps))
		_, err := accountStmt.Exec(key, drep)
		require.NoError(b, err)
		_, err = liveStmt.Exec(key, models.RewardStakeCalculationVersion)
		require.NoError(b, err)
	}
	require.NoError(b, tx.Commit())
	require.NoError(b, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			return store.drepPower().rebuildDRepPower(ctx, db)
		}))
}

// BenchmarkDRepVotingPowerWrites measures the write paths that carry the DRep
// maintenance: a reward credit round over 50k delegators and a block's UTxO
// moves across 10k delegated credentials. Reproduce with:
//
//	go test ./database/plugin/metadata/sqlstore -run '^$' \
//	  -bench BenchmarkDRepVotingPowerWrites -benchtime=5x -count=3
func BenchmarkDRepVotingPowerWrites(b *testing.B) {
	const delegators = 50_000
	b.Run("rewardCredits", func(b *testing.B) {
		store := newMigratedSQLiteStore(b)
		seedDRepPowerFixture(b, store, delegators, 50)
		credits := make([]models.AccountRewardCredit, delegators)
		for i := range credits {
			credits[i] = models.AccountRewardCredit{
				StakingKey: []byte(fmt.Sprintf("stake-%08d-key-28-bytes-padding", i)),
				Amount:     1,
			}
		}
		round := uint64(0)
		for b.Loop() {
			// Only the fields that keep a round's credits unique change.
			round++
			sourceHash := []byte(fmt.Sprintf("round-%d", round))
			for i := range credits {
				credits[i].SourceHash = sourceHash
				credits[i].Slot = 100 + round
			}
			require.NoError(b, store.AddAccountRewardsByCredential(credits, nil))
		}
	})
	b.Run("utxoMoves", func(b *testing.B) {
		store := newMigratedSQLiteStore(b)
		seedDRepPowerFixture(b, store, delegators, 50)
		const moved = 10_000
		deltas := make([]stakeCredentialDelta, moved)
		for i := range deltas {
			deltas[i].ref = models.NewStakeCredentialRef(0,
				[]byte(fmt.Sprintf("stake-%08d-key-28-bytes-padding", i)))
		}
		slot := uint64(100)
		for b.Loop() {
			slot++
			delta := int64(10)
			if slot%2 == 0 {
				delta = -10
			}
			for i := range deltas {
				deltas[i].delta = delta
			}
			require.NoError(b, store.withWriteTransaction(nil,
				func(db queryer, ctx context.Context) error {
					return store.refreshRewardLiveStakeDeltas(ctx, db, deltas, slot)
				}))
		}
	})
}
