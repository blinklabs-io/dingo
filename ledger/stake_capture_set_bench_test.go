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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

func BenchmarkPendingCreditRefs(b *testing.B) {
	h := newStakeCaptureHarness(b, false)
	const count = 10_000
	credits := make(map[string]uint64, count)
	for i := range count {
		name := fmt.Sprint(i)
		h.keys[name] = binary.BigEndian.AppendUint32(make([]byte, 24), uint32(i))
		credits[name] = 1
	}
	h.credit(1, h.poolA, credits)
	read := h.db.Transaction(context.Background(), false)
	require.NoError(b, read.Do(func(txn *database.Txn) error {
		src := liveStakeSource{accountSource: accountSource{
			ls: h.ls, txn: txn, rr: h.ls.rewardOutputReader(txn),
		}}
		require.NotNil(b, src.rr)
		b.ResetTimer()
		for range b.N {
			refs, err := src.pendingCreditRefs()
			if err != nil {
				return err
			}
			if len(refs) != count {
				b.Fatalf("got %d refs, want %d", len(refs), count)
			}
		}
		b.StopTimer()
		return nil
	}))
}

// BenchmarkSetBoundaryCapture measures an epoch-boundary capture through the
// LedgerDB set after 100 of 100,000 credentials changed since the previous
// boundary, reading the changed credentials or, as "full", every credential.
func BenchmarkSetBoundaryCapture(b *testing.B) {
	for _, n := range []int{100_000} {
		for _, mode := range []string{"incremental", "full"} {
			b.Run(fmt.Sprintf("%s/credentials=%d", mode, n), func(b *testing.B) {
				benchSetBoundaryCapture(b, n, 100, mode == "full")
			})
		}
	}
}

func benchSetBoundaryCapture(b *testing.B, n, changed int, full bool) {
	h := newStakeCaptureHarness(b, false)
	if full {
		h.mgr = h.full
	}
	pools := [][]byte{h.poolA, h.poolB}
	key := func(i int) []byte {
		return binary.BigEndian.AppendUint32(make([]byte, 24), uint32(i)) //nolint:gosec // a bench index
	}
	point := stakeCapturePoint(5)
	var accounts []AccountChange
	var events []UtxoEvent
	flush := func() {
		if len(accounts) > 0 {
			fxSeed(b, h.db, LedgerChanges{Accounts: accounts})
			accounts = nil
		}
		if len(events) > 0 {
			require.NoError(b, h.ls.config.UtxoSet.ApplyUtxoChanges(nil, events))
			events = nil
		}
	}
	for i := range n {
		h.keys[fmt.Sprint("c", i)] = key(i)
		accounts = append(accounts, AccountChange{Account: models.Account{
			StakingKey: key(i), Pool: bytes.Clone(pools[i%len(pools)]),
			Active: true, CreatedSlot: 1,
		}})
		events = append(events, h.output(
			point, fmt.Sprint("o", i), fmt.Sprint("c", i), 1_000_000,
		))
		if len(accounts) == 2_000 {
			flush()
		}
	}
	flush()
	require.NoError(b, h.capture(h.mgr, 1, nil, nil).Commit())

	epoch := uint64(1)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		epoch++
		var changes []AccountChange
		for j := range changed {
			c := (i*changed + j) % n
			changes = append(changes, AccountChange{Account: models.Account{
				StakingKey: key(c), Pool: bytes.Clone(pools[c%len(pools)]),
				Active: true, CreatedSlot: 1,
				Reward: types.Uint64(uint64(i) + 1),
			}})
		}
		fxSeed(b, h.db, LedgerChanges{Accounts: changes})
		b.StartTimer()
		require.NoError(b, h.capture(h.mgr, epoch, nil, nil).Commit())
	}
	b.StopTimer()
	if !full {
		b.ReportMetric(float64(h.spy.full), "full-reads")
	}
}
