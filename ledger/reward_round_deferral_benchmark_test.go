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
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/stretchr/testify/require"
)

// BenchmarkRewardBoundaryDeferral compares where a reward round is computed
// at a growing delegator count: at the boundary ("boundary"), as the IndexerDB
// deriver did, or in chunks ahead of it ("ahead"), where the boundary only
// completes and registers the round (boundary-ms) and the chunks are the
// epoch's work (epoch-ms). The credit write the deriver no longer does at the
// boundary is measured by the deriver's BenchmarkCreditRewardRounds.
func BenchmarkRewardBoundaryDeferral(b *testing.B) {
	for _, delegators := range []int{10_000, 50_000} {
		for _, mode := range []string{"boundary", "ahead"} {
			b.Run(fmt.Sprintf("%s/delegators=%d", mode, delegators), func(b *testing.B) {
				const (
					poolCount    = 100
					newEpoch     = uint64(4)
					capturedSlot = uint64(200)
					boundarySlot = uint64(1_200)
				)
				var epochWork, boundary time.Duration
				for range b.N {
					b.StopTimer()
					perPool := delegators / poolCount
					ls, db, release := newRewardBenchmarkLedger(
						b,
						100_000_000+uint64(delegators)*uint64(100+4*perPool)*3,
					)
					seedMultiPoolRewardInputs(b, db, poolCount, perPool, 7)
					b.StartTimer()

					if mode == "ahead" {
						start := time.Now()
						require.NoError(b, ls.runChunkedStakeRewardPrecompute(
							newEpoch, capturedSlot, boundarySlot,
						))
						epochWork += time.Since(start)
					}
					start := time.Now()
					txn := ls.ledgerDB().Begin(context.Background(), true)
					require.NoError(b, ls.ledgerDB().Run(txn,
						func(txn ledgerdb.Txn) error {
							return ls.engine().ApplyStakeRewards(
								context.Background(), txn, newEpoch,
								boundarySlot, false,
							)
						}))
					boundary += time.Since(start)
					b.StopTimer()
					release()
				}
				n := float64(b.N)
				b.ReportMetric(float64(epochWork.Milliseconds())/n, "epoch-ms/op")
				b.ReportMetric(float64(boundary.Milliseconds())/n, "boundary-ms/op")
			})
		}
	}
}
