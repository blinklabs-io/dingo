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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// TestQueryPoolState_PastPointWalksTheJournalOnce bounds the work of
// GetPoolState for every pool at a point behind the tip. Every pool whose
// state changed after the point has its earlier state in the set's journal,
// and reading that state one pool at a time walks the journal after the point
// once per pool: quadratic in the changes since the point.
func TestQueryPoolState_PastPointWalksTheJournalOnce(t *testing.T) {
	t.Parallel()

	const pools = 200
	// The journal after the point holds one entry per pool. The query walks
	// it a bounded number of times; one walk per pool would visit about
	// pools*pools entries.
	const bound = uint64(10 * pools)

	ls, key, visited := newPastPoolStateLedger(t, pools)

	before := visited()
	got, err := ls.Query(t.Context(), poolStateQuery(nil), poolStateAt(130))
	require.NoError(t, err)
	n := visited() - before

	wire, err := cbor.Encode(got)
	require.NoError(t, err)
	var wrapped []olocalstatequery.PoolStateResult
	_, err = cbor.Decode(wire, &wrapped)
	require.NoError(t, err)
	require.Len(t, wrapped, 1)
	// The deposits as of the point are the seeded ones, not the tip's.
	want := make(map[gledger.Blake2b224]uint64, pools)
	for i := range pools {
		want[gledger.NewBlake2b224(key(i))] = 100
	}
	require.Equal(t, want, wrapped[0].Deposits)
	require.LessOrEqual(t, n, bound,
		"GetPoolState behind the tip walked the state journal once per pool")
}

// TestQueryPoolState_PastPointStopsWhenCancelled checks that GetPoolState for
// every pool at a point behind the tip stops reading once the query's context
// is cancelled, as it is when the client's connection closes, rather than
// walking the state journal on for a reply nothing will receive.
func TestQueryPoolState_PastPointStopsWhenCancelled(t *testing.T) {
	t.Parallel()

	ls, _, visited := newPastPoolStateLedger(t, 200)
	before := visited()
	_, err := ls.Query(t.Context(), poolStateQuery(nil), poolStateAt(130))
	require.NoError(t, err)
	full := visited() - before

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	before = visited()
	_, err = ls.Query(cancelOnceWalking{
		Context: ctx,
		cancel:  cancel,
		walking: func() bool { return visited() > before },
	}, poolStateQuery(nil), poolStateAt(130))
	require.Less(t, visited()-before, full,
		"GetPoolState cancelled during its reads walked the state journal on")
	require.ErrorIs(t, err, context.Canceled)
}

// TestPoolDepositsAt_FewPoolsReadNoMoreThanEachPool checks that
// GetPoolDepositsHeldAtSlot behind the tip reads no more of the state journal
// for no pool or one pool than reading that pool's state does: the walk that
// reads every pool state at once pays off only for more than one pool.
func TestPoolDepositsAt_FewPoolsReadNoMoreThanEachPool(t *testing.T) {
	t.Parallel()

	ls, key, visited := newPastPoolStateLedger(t, 200)
	set, ok := LiveSetOfForTest(ls.db)
	require.True(t, ok)
	r, ok := set.(interface {
		PoolStateAt(pool []byte, slot uint64) (*PoolState, error)
	})
	require.True(t, ok)

	before := visited()
	held, err := ls.ledgerDB().GetPoolDepositsHeldAtSlot(nil, 130, nil)
	require.NoError(t, err)
	require.Empty(t, held)
	require.Zero(t, visited()-before,
		"deposits for no pool walked the state journal")

	pool := key(0)
	before = visited()
	st, err := r.PoolStateAt(pool, 130)
	require.NoError(t, err)
	require.NotNil(t, st)
	one := visited() - before
	before = visited()
	held, err = ls.ledgerDB().GetPoolDepositsHeldAtSlot(
		[]lcommon.PoolKeyHash{lcommon.PoolKeyHash(lcommon.NewBlake2b224(pool))},
		130, nil,
	)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{string(pool): 100}, held)
	require.LessOrEqual(t, visited()-before, one,
		"deposits for one pool walked more of the state journal than its state read")
}

// TestPoolDepositsAt_OnePoolStopsDuringTheWalk checks that
// GetPoolDepositsHeldAtSlot for one pool behind the tip stops partway through
// its walk of the state journal when the query is cancelled during it. A pool
// with no change after the slot walks the whole journal after it.
func TestPoolDepositsAt_OnePoolStopsDuringTheWalk(t *testing.T) {
	t.Parallel()

	// The journal after the slot holds one entry per pool, more than a walk
	// visits between two checks of its context.
	const pools = 3000
	ls, key, visited := newPastPoolStateLedger(t, pools)
	unchanged := []lcommon.PoolKeyHash{
		lcommon.PoolKeyHash(lcommon.NewBlake2b224(key(pools))),
	}
	before := visited()
	held, err := ls.ledgerDB().GetPoolDepositsHeldAtSlot(unchanged, 130, nil)
	require.NoError(t, err)
	require.Empty(t, held)
	full := visited() - before

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	before = visited()
	_, err = ls.ledgerDBContext(cancelOnceWalking{
		Context: ctx,
		cancel:  cancel,
		walking: func() bool { return visited() > before },
	}).GetPoolDepositsHeldAtSlot(unchanged, 130, nil)
	require.Less(t, visited()-before, full,
		"a one-pool deposit read cancelled during its journal walk walked on")
	require.ErrorIs(t, err, context.Canceled)
}

// TestPoolDepositsAt_CancelledRequestReadsNothing checks that
// GetPoolDepositsHeldAtSlot for a request already cancelled reads no pool
// state, including from a set that reads pool states as of a slot only one
// pool at a time.
func TestPoolDepositsAt_CancelledRequestReadsNothing(t *testing.T) {
	t.Parallel()

	ls, key, _ := newPastPoolStateLedger(t, 2)
	set, ok := LiveSetOfForTest(ls.db)
	require.True(t, ok)
	ls.config.UtxoSet = poolReaderOnlySet{
		UtxoSetWriter: set,
		UtxoSetReader: set.(UtxoSetReader),
		AccountReader: set.(AccountReader),
		PoolReader:    set.(PoolReader),
		StateHistory:  set.(StateHistory),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, n := range []int{0, 1, 2} {
		pools := make([]lcommon.PoolKeyHash, 0, n)
		for i := range n {
			pools = append(pools,
				lcommon.PoolKeyHash(lcommon.NewBlake2b224(key(i))))
		}
		held, err := ls.ledgerDBContext(ctx).GetPoolDepositsHeldAtSlot(
			pools, 130, nil,
		)
		require.ErrorIs(t, err, context.Canceled,
			"a cancelled deposit read of %d pools read on", n)
		require.Nil(t, held)
	}
}

// poolReaderOnlySet is a live set that reads pool states as of a slot only
// one pool at a time: it is not a PoolAsOfReader.
type poolReaderOnlySet struct {
	UtxoSetWriter
	UtxoSetReader
	AccountReader
	PoolReader
	StateHistory
}

// newPastPoolStateLedger returns a ledger with pools pools registered at slot
// 5 with a deposit of 100 that is 300 from slot 150, the tip being slot 160,
// the key of the i-th pool, and a counter of the state journal entries the
// live set's reads visit.
func newPastPoolStateLedger(
	t *testing.T,
	pools int,
) (*LedgerState, func(int) []byte, func() uint64) {
	t.Helper()
	ls := newStakePoolStateLedger(t)
	placeStakePoolStateTip(t, ls, 160)
	seedBlockAtSlot(t, ls, 130, repeatedBytes(32, 130))
	key := func(i int) []byte {
		k := make([]byte, 28)
		k[0] = 0xb0
		binary.BigEndian.PutUint32(k[1:], uint32(i))
		return k
	}
	var changed LedgerChanges
	for i := range pools {
		pool := key(i)
		reg := &models.PoolRegistration{
			PoolKeyHash:   pool,
			VrfKeyHash:    repeatedBytes(32, 0xaa),
			RewardAccount: repeatedBytes(28, 0x22),
			AddedSlot:     5,
		}
		require.NoError(t, fxImportPool(t, ls.db, t.Context(), nil, &models.Pool{
			PoolKeyHash:   pool,
			VrfKeyHash:    reg.VrfKeyHash,
			RewardAccount: reg.RewardAccount,
		}, reg))
		fxPoolDeposit(t, ls.db, pool, 5, 100)
		later := uint64(300)
		// The changes are spread over slots 131 to 150, so the journal after
		// slot 130 is long without any slot holding enough entries for a walk
		// to seek within it.
		changed.Pools = append(changed.Pools, PoolChange{Slot: 131 + uint64(i%20), State: PoolState{
			Pool: pool, Params: CleanPoolRegistration(reg), DepositHeld: &later,
		}})
	}
	fxCommitAt(t, ls.db, ocommon.NewPoint(150, repeatedBytes(32, 150)), changed)
	set, ok := LiveSetOfForTest(ls.db)
	require.True(t, ok)
	counter, ok := set.(interface{ JournalEntriesVisited() uint64 })
	require.True(t, ok, "the set counts the journal entries it reads")
	return ls, key, counter.JournalEntriesVisited

}
