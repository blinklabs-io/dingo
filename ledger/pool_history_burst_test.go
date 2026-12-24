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
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// stagedPoolHistoryReader serves a fixed committed pool history.
type stagedPoolHistoryReader struct {
	committed map[string][]PoolEvent
	pools     [][]byte
}

func (stagedPoolHistoryReader) PoolHistoryLoaded() (bool, error) {
	return true, nil
}

func (r stagedPoolHistoryReader) PoolHistory(pool []byte) ([]PoolEvent, error) {
	return slices.Clone(r.committed[string(pool)]), nil
}

func (r stagedPoolHistoryReader) PoolHistoryPools() ([][]byte, error) {
	return r.pools, nil
}

func testPoolKey(i int) []byte {
	k := make([]byte, 28)
	//nolint:gosec // a small test index
	binary.BigEndian.PutUint32(k, uint32(i))
	return k
}

func testPoolRegistration(vrf byte, tag uint64) *models.PoolRegistration {
	return &models.PoolRegistration{
		VrfKeyHash: bytes.Repeat([]byte{vrf}, 32),
		Pledge:     types.Uint64(tag),
	}
}

// TestPoolBookReRegistrationBurstStaysFast stages, in one apply transaction,
// 1500 re-registrations of one pool among 500 other registered pools (a
// Musashi endorser block run staged 4427 of one pool in one chunk). After
// each certificate it makes the pool book reads that certificate's validation
// makes: the VRF-key lookup's walk of every pool's history (poolByKey's
// withEvents) and the pool's own history for its deposit. Each read used to
// scan every staged event once per staged event of the pool and copy every
// staged batch once per pool, so the chunk ran for hours. It does not run in
// parallel with the package's other tests, so they do not eat its budget.
func TestPoolBookReRegistrationBurstStaysFast(t *testing.T) {
	testutil.SkipUnderRace(t, "single-goroutine timing of the pool history "+
		"reads; TestStagedPoolHistoryViewMatchesSequentialApply covers "+
		"their result")
	const (
		otherPools = 500
		certs      = 1500
		budget     = 10 * time.Second
	)
	hot := testPoolKey(0)
	r := stagedPoolHistoryReader{committed: map[string][]PoolEvent{}}
	r.pools = append(r.pools, hot)
	r.committed[string(hot)] = []PoolEvent{{
		Slot: 100, Registration: testPoolRegistration(0xaa, 0),
	}}
	for i := 1; i <= otherPools; i++ {
		p := testPoolKey(i)
		r.pools = append(r.pools, p)
		n := uint64(i) //nolint:gosec // i > 0
		r.committed[string(p)] = []PoolEvent{
			{Slot: n, Registration: testPoolRegistration(1, n)},
			{Slot: 200 + n, Registration: testPoolRegistration(2, n)},
		}
	}
	txn := &overlayTxn{}
	batch := &utxoSetBatch{txn: txn, seq: 1}
	ls := &LedgerState{
		utxoSetBatches: map[ledgerdb.Txn]*utxoSetBatch{txn: batch},
	}
	book := func() *poolBook {
		return &poolBook{ls: ls, txn: txn, hist: r, lister: r}
	}
	vrf := testPoolRegistration(0xaa, 0).VrfKeyHash
	start := time.Now()
	for i := range certs {
		n := uint64(i) //nolint:gosec // i >= 0
		ls.stagePoolEvent(txn, hot, PoolEvent{
			Slot:         1000 + n/50,
			Position:     PoolEventPosition(uint32(n%50), 0),
			Registration: testPoolRegistration(0xaa, n),
		})
		claimed := 0
		require.NoError(t, book().withEvents(
			func(_ []byte, events []PoolEvent) error {
				for _, e := range events {
					if e.Registration != nil &&
						bytes.Equal(e.Registration.VrfKeyHash, vrf) {
						claimed++
						break
					}
				}
				return nil
			},
		))
		require.Equal(t, 1, claimed)
		events, err := book().events(hot)
		require.NoError(t, err)
		require.Len(t, events, i+2)
		if elapsed := time.Since(start); elapsed > budget {
			t.Fatalf(
				"pool history reads took %s for %d of %d certificates",
				elapsed, i+1, certs,
			)
		}
	}
	t.Logf("%d certificates read in %s", certs, time.Since(start))
}
