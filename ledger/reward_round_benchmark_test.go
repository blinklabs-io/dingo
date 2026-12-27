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
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

func BenchmarkStageRewardAccountOutputs(b *testing.B) {
	const count = 1000
	ls, _, release := newRewardBenchmarkLedger(b, 100_000_000)
	defer release()
	outputs := make([]*models.RewardAccountOutput, count)
	for i := range outputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint32(key[24:], uint32(i))
		outputs[i] = &models.RewardAccountOutput{
			Epoch: 4, CredentialTag: 0, StakingKey: key,
			PoolKeyHash: make([]byte, 28), RewardType: "member",
			Amount: 1, Spendable: true, CapturedSlot: 200,
			BoundarySlot: 1200,
		}
	}
	ldb := ls.ledgerDB()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		txn := ldb.Begin(context.Background(), true)
		b.StartTimer()
		if err := ldb.SaveRewardAccountOutputs(outputs, txn); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		txn.Release()
		b.StartTimer()
	}
}

// newRewardBenchmarkLedger is newRewardCalculationTestLedger with a supply
// large enough that the fixture's delegated stake stays below the circulation
// the reward formula divides by. It also returns the function that releases the
// ledger and its database; the caller runs it after each iteration so that the
// iterations do not hold their stores until the benchmark ends, and the
// benchmark's cleanup runs it for an iteration that fails.
func newRewardBenchmarkLedger(
	b testing.TB,
	maxSupply uint64,
) (*LedgerState, *database.Database, func()) {
	b.Helper()
	cfg := &cardano.CardanoNodeConfig{
		ShelleyGenesisHash: strings.Repeat("11", 32),
	}
	require.NoError(b, completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(strings.NewReader(
		completeTestShelleyGenesisJSON(b, map[string]any{
			"activeSlotsCoeff":  0.1,
			"epochLength":       100,
			"maxLovelaceSupply": maxSupply,
			"securityParam":     10,
			"slotLength":        1,
			"systemStart":       "2022-10-25T00:00:00Z",
		}, nil),
	)))
	db, err := dbtest.NewDatabase(b, &database.Config{DataDir: b.TempDir()})
	require.NoError(b, err)
	ls := &LedgerState{
		db:         db,
		currentEra: eras.ShelleyEraDesc,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(b, ls)
	var closeOnce sync.Once
	release := func() { closeOnce.Do(func() { require.NoError(b, ls.Close()) }) }
	b.Cleanup(release)
	return ls, db, release
}

// BenchmarkRewardRound splits one epoch boundary's reward round at a growing
// delegator count into the per-pool calculation with its output rows, which
// the ledger runs during the epoch, and the boundary's application of the
// finished round. The credit write is measured by the IndexerDB deriver's
// BenchmarkCreditRewardRounds.
func BenchmarkRewardRound(b *testing.B) {
	benchmarkRewardRound(b, 7)
}

func BenchmarkRewardRoundPrefilter(b *testing.B) {
	benchmarkRewardRound(b, 6)
}

func benchmarkRewardRound(b *testing.B, protocolMajor uint) {
	for _, delegators := range []int{10_000, 100_000, 500_000} {
		b.Run(fmt.Sprintf("delegators=%d", delegators), func(b *testing.B) {
			const (
				poolCount           = 100
				newEpoch            = uint64(4)
				rewardSnapshotEpoch = uint64(1)
				potsEpoch           = uint64(3)
				boundarySlot        = uint64(1_200)
			)
			var calc, apply time.Duration
			for range b.N {
				b.StopTimer()
				perPool := delegators / poolCount
				ls, db, release := newRewardBenchmarkLedger(
					b, 100_000_000+uint64(delegators)*uint64(100+4*perPool)*3,
				)
				seedMultiPoolRewardInputs(b, db, poolCount, perPool, protocolMajor)
				capturedSlot := uint64(200)
				if protocolMajor <= 6 {
					prefilterSlot, err := ls.engine().RewardPrefilterSlot(
						ls.ledgerDB(), nil, potsEpoch,
					)
					require.NoError(b, err)
					require.Less(b, prefilterSlot, boundarySlot)
					capturedSlot = prefilterSlot
				}
				b.StartTimer()

				start := time.Now()
				handled, err := ls.runChunkedStakeRewardPrecomputeRound(
					newEpoch, capturedSlot, boundarySlot, ls.rewardInputVersion(),
				)
				calc += time.Since(start)
				b.StopTimer()
				require.NoError(b, err)
				require.True(b, handled)
				poolOutputs, err := ls.ledgerDB().GetRewardPoolOutputs(
					rewardSnapshotEpoch, nil,
				)
				require.NoError(b, err)
				require.Len(b, poolOutputs, poolCount)
				b.StartTimer()

				start = time.Now()
				txn := ls.ledgerDB().Begin(context.Background(), true)
				require.NoError(b, ls.ledgerDB().Run(txn,
					func(txn ledgerdb.Txn) error {
						return ls.engine().ApplyStakeRewards(
							context.Background(), txn, newEpoch,
							boundarySlot, false,
						)
					}))
				apply += time.Since(start)
				b.StopTimer()
				release()
			}
			n := float64(b.N)
			b.ReportMetric(float64(calc.Milliseconds())/n, "calc-ms/op")
			b.ReportMetric(float64(apply.Milliseconds())/n, "apply-ms/op")
		})
	}
}
