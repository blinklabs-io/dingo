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

package indexer

import (
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

func seedCreditRound(
	tb testing.TB,
	d *Deriver,
	db *database.Database,
	delegators int,
	drep bool,
) {
	tb.Helper()
	meta := db.Metadata()
	const epoch = uint64(7)
	outputs := make([]*models.RewardAccountOutput, 0, delegators)
	for i := range delegators {
		key := make([]byte, 28)
		key[0] = 0x60
		key[20], key[21], key[22], key[23] = byte(i>>24), byte(i>>16), byte(i>>8), byte(i)
		account := &models.Account{StakingKey: key, Active: true}
		if drep {
			// Delegated to AlwaysAbstain and to a pool, so the account
			// counts toward the maintained DRep power.
			account.DrepType = 2
			account.Pool = make([]byte, 28)
		}
		require.NoError(tb, meta.CreateAccount(nil, account))
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey:  key,
			PoolKeyHash: make([]byte, 28),
			RewardType:  "member",
			Epoch:       epoch,
			Amount:      types.Uint64(1_000 + i),
			Spendable:   true,
		})
	}
	require.NoError(tb, d.ldb.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(tb, d.ldb.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: epoch, BoundarySlot: 1_000}, nil,
	))
}

// BenchmarkDRepPowerWithUnfoldedCredits times the DRep power read of an epoch
// boundary (the maintained table, expiry gate off) for delegators that all
// hold an unfolded credit, against the same read once the credits are folded.
func BenchmarkDRepPowerWithUnfoldedCredits(b *testing.B) {
	for _, delegators := range []int{10_000, 50_000} {
		b.Run(fmt.Sprintf("delegators=%d", delegators), func(b *testing.B) {
			var unfolded, folded time.Duration
			for range b.N {
				b.StopTimer()
				consensus, err := dbtest.NewDatabase(b, &database.Config{
					DataDir: b.TempDir(), Network: "preview",
				})
				require.NoError(b, err)
				db, err := dbtest.NewIndexerDatabase(
					b, consensus, dbtest.IndexerOptions{},
				)
				require.NoError(b, err)
				d, err := NewDeriver(db, DeriveConfig{})
				require.NoError(b, err)
				seedCreditRound(b, d, db, delegators, true)
				require.NoError(b, db.Transaction(b.Context(), true).Do(
					func(txn *database.Txn) error {
						return db.RebuildRewardLiveStake(b.Context(), 1, txn)
					},
				))
				read := func() time.Duration {
					start := time.Now()
					txn := db.Transaction(b.Context(), false)
					defer txn.Release()
					_, err := db.GetDRepVotingPowerByType(
						b.Context(), []uint64{2}, 0, txn,
					)
					require.NoError(b, err)
					return time.Since(start)
				}
				b.StartTimer()
				unfolded += read()
				b.StopTimer()
				require.NoError(b, db.Transaction(b.Context(), true).Do(
					func(txn *database.Txn) error {
						outputs, err := d.ldb.ClaimUnfoldedRewardCredits(
							7, delegators, txn,
						)
						if err != nil {
							return err
						}
						return d.writeClaimedCredits(b.Context(), txn, outputs)
					},
				))
				folded += read()
			}
			n := float64(b.N)
			b.ReportMetric(float64(unfolded.Microseconds())/n, "unfolded-us/op")
			b.ReportMetric(float64(folded.Microseconds())/n, "folded-us/op")
		})
	}
}
