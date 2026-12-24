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
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestBoundaryStakePastSlotWalksTheJournalOnce bounds the work of the stake
// reads GetStakeDistribution2 and GetRewardInfoPools make at a slot behind the
// tip. Every account changed after the slot has its earlier state in the set's
// journal, and reading that state one account at a time walks the journal
// after the slot once per account: quadratic in the changes since the slot,
// so a point a few hundred blocks back takes minutes.
func TestBoundaryStakePastSlotWalksTheJournalOnce(t *testing.T) {
	t.Parallel()

	const accounts = 300
	// The journal after the slot holds one entry per account. Each read
	// walks it a bounded number of times; one walk per account would visit
	// about accounts*accounts entries.
	const bound = uint64(10 * accounts)
	const msg = "a stake read behind the tip walked the state journal once per account"

	t.Run("snapshot slot", func(t *testing.T) {
		t.Parallel()
		ls, pool, visited := newPastBoundaryStakeLedger(t, accounts)
		before := visited()
		stakes, delegators, err := ls.ledgerDB().GetEpochBoundaryStakeByPools(
			[][]byte{pool}, 100, 0, nil, 0, 0, nil,
		)
		require.NoError(t, err)
		inputs, err := ls.ledgerDB().GetEpochBoundaryRewardStakeInputsForPools(
			[][]byte{pool}, 100, 0, nil, 0, 0, nil,
		)
		require.NoError(t, err)
		n := visited() - before

		// The balance as of slot 100 is the seeded one, not the one at the tip.
		require.Equal(t, uint64(accounts), stakes[string(pool)])
		require.Equal(t, uint64(accounts), delegators[string(pool)])
		requireUnitStakeInputs(t, inputs, accounts)
		require.LessOrEqual(t, n, bound, msg)
	})

	// The reward balances count at the boundary slot, a second slot
	// behind the tip.
	t.Run("boundary slot", func(t *testing.T) {
		t.Parallel()
		ls, pool, visited := newPastBoundaryStakeLedger(t, accounts)
		before := visited()
		inputs, err := ls.ledgerDB().GetEpochBoundaryRewardStakeInputsForPools(
			[][]byte{pool}, 100, 105, nil, 0, 0, nil,
		)
		require.NoError(t, err)
		n := visited() - before

		requireUnitStakeInputs(t, inputs, accounts)
		require.LessOrEqual(t, n, bound, msg)
	})

	// A set that has not loaded its reward rows serves no pending credits,
	// so the accounts are read without them.
	t.Run("no reward rows", func(t *testing.T) {
		t.Parallel()
		ls, pool, visited := newPastBoundaryStakeLedger(t, accounts)
		b, err := ls.boundaryStakeFor(context.Background(), nil, 100, 0, true)
		require.NoError(t, err)
		b.rr = nil
		before := visited()
		rows, err := b.inputs(poolSet([][]byte{pool}), 0, 0, nil)
		require.NoError(t, err)
		n := visited() - before

		require.Len(t, rows, accounts)
		for _, in := range rows {
			require.Equal(t, uint64(1), in.stake)
		}
		require.LessOrEqual(t, n, bound, msg)
	})
}

// TestBoundaryStakePastSlotStopsWhenCancelled checks that the stake
// reconstruction GetStakeDistribution2 and GetRewardInfoPools make at a slot
// behind the tip returns once the query's context is cancelled, as it is when
// the client's connection closes, rather than reading on for a reply nothing
// will receive.
func TestBoundaryStakePastSlotStopsWhenCancelled(t *testing.T) {
	t.Parallel()

	const accounts = 300
	at := QueryPoint{Slot: 100, Hash: repeatedBytes(32, 0x0a)}
	cancelled := func() context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}

	t.Run("stake distribution", func(t *testing.T) {
		t.Parallel()
		ls, _, visited := newPastBoundaryStakeLedger(t, accounts)
		before := visited()
		_, err := ls.liveStakeDistribution(cancelled(), at, nil)
		require.Zero(t, visited()-before, "a cancelled read walked the journal")
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("reward info pools", func(t *testing.T) {
		t.Parallel()
		ls, _, visited := newPastBoundaryStakeLedger(t, accounts)
		before := visited()
		_, err := ls.nonMyopicState(cancelled(), at, nil)
		require.Zero(t, visited()-before, "a cancelled read walked the journal")
		require.ErrorIs(t, err, context.Canceled)
	})

	// The set's reads stop as well, not only the calls into them.
	for _, rewardRows := range []bool{true, false} {
		t.Run(fmt.Sprintf("set read reward rows %t", rewardRows), func(t *testing.T) {
			t.Parallel()
			ls, pool, visited := newPastBoundaryStakeLedger(t, accounts)
			b, err := ls.boundaryStakeFor(cancelled(), nil, 100, 0, true)
			require.NoError(t, err)
			if !rewardRows {
				b.rr = nil
			}
			before := visited()
			_, err = b.inputs(poolSet([][]byte{pool}), 0, 0, nil)
			require.Zero(t, visited()-before, "a cancelled read walked the journal")
			require.ErrorIs(t, err, context.Canceled)
		})
	}

	// Cancelled during the walk that lists the candidate credentials, the
	// read stops before it walks the journal again for their accounts.
	t.Run("set read cancelled listing credentials", func(t *testing.T) {
		t.Parallel()
		ls, pool, visited := newPastBoundaryStakeLedger(t, accounts)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		before := visited()
		b, err := ls.boundaryStakeFor(cancelOnceWalking{
			Context: ctx,
			cancel:  cancel,
			walking: func() bool { return visited() > before },
		}, nil, 100, 0, true)
		require.NoError(t, err)
		b.rr = nil
		_, err = b.inputs(poolSet([][]byte{pool}), 0, 0, nil)
		// The journal after the slot holds one entry per account.
		require.LessOrEqual(t, visited()-before, uint64(accounts),
			"a read cancelled listing its credentials walked the journal again")
		require.ErrorIs(t, err, context.Canceled)
	})
}

// TestBoundaryActivePoolsPastSlotStopsDuringTheWalk checks that the active
// pool read GetStakeDistribution2 and GetRewardInfoPools make at a slot behind
// the tip stops partway through its walk of the state journal when the query
// is cancelled during it, not only when it is cancelled before the read.
func TestBoundaryActivePoolsPastSlotStopsDuringTheWalk(t *testing.T) {
	t.Parallel()

	// The journal after the slot holds one entry per account, more than a
	// walk visits between two checks of its context.
	const accounts = 3000
	ls, pool, visited := newPastBoundaryStakeLedger(t, accounts)
	before := visited()
	active, err := ls.ledgerDB().GetEpochBoundaryActivePoolKeyHashes(100, 0, nil)
	require.NoError(t, err)
	require.Equal(t, [][]byte{pool}, active)
	full := visited() - before

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	before = visited()
	walking := cancelOnceWalking{
		Context: ctx,
		cancel:  cancel,
		walking: func() bool { return visited() > before },
	}
	_, err = ls.ledgerDBContext(walking).GetEpochBoundaryActivePoolKeyHashes(
		100, 0, nil,
	)
	require.Less(t, visited()-before, full,
		"an active pool read cancelled during its journal walk walked on")
	require.ErrorIs(t, err, context.Canceled)
}

// cancelOnceWalking is a context that is cancelled the first time it is
// checked after walking reports that a journal walk has started.
type cancelOnceWalking struct {
	context.Context
	cancel  context.CancelFunc
	walking func() bool
}

func (c cancelOnceWalking) Err() error {
	if c.walking() {
		c.cancel()
	}
	return c.Context.Err()
}

// newPastBoundaryStakeLedger returns a ledger whose accounts all delegate to
// pool, registered at slot 10, with a reward balance of 1 at slot 10 and of 6 from slot 110, the tip,
// and a counter of the state journal entries the live set's reads visit.
func newPastBoundaryStakeLedger(
	t *testing.T,
	accounts int,
) (*LedgerState, []byte, func() uint64) {
	t.Helper()
	epoch := models.Epoch{
		EpochId: 1, StartSlot: 100, LengthInSlots: 432_000,
		EraId: eras.ConwayEraDesc.Id,
	}
	ls, db := newGovStateLedger(t, epoch)
	ls.currentPParams.(*conway.ConwayProtocolParameters).NOpt = 150
	pool := repeatedBytes(28, 0xa5)
	key := func(i int) []byte {
		k := make([]byte, 28)
		k[0] = 0xa0
		binary.BigEndian.PutUint32(k[1:], uint32(i))
		return k
	}
	account := func(i int, slot uint64, reward uint64) AccountChange {
		return AccountChange{Slot: slot, Account: models.Account{
			StakingKey: key(i), Active: true, Pool: pool,
			CreatedSlot: 10, AddedSlot: slot,
			Reward: dbtypes.Uint64(reward),
		}}
	}
	seeded := LedgerChanges{
		Epochs: []models.Epoch{epoch},
		NetworkStates: []models.NetworkState{{
			Treasury: 1_000, Reserves: 1_000_000, Slot: 10,
		}},
	}
	var changed LedgerChanges
	for i := range accounts {
		seeded.Accounts = append(seeded.Accounts, account(i, 10, 1))
		changed.Accounts = append(changed.Accounts, account(i, 110, 6))
	}
	fxSeed(t, db, seeded)
	poolSeedRegistered(t, db, pool, &models.PoolRegistration{
		PoolKeyHash: pool,
		VrfKeyHash:  repeatedBytes(32, 0xa6),
		AddedSlot:   10,
		Pledge:      dbtypes.Uint64(1),
		Cost:        dbtypes.Uint64(1),
	})
	tip := ocommon.NewPoint(110, repeatedBytes(32, 0x0b))
	fxCommitAt(t, db, tip, changed)
	require.NoError(t, db.SetTip(ochainsync.Tip{Point: tip}, nil))
	set, ok := LiveSetOfForTest(db)
	require.True(t, ok)
	counter, ok := set.(interface{ JournalEntriesVisited() uint64 })
	require.True(t, ok, "the set counts the journal entries it reads")
	return ls, pool, counter.JournalEntriesVisited
}

// requireUnitStakeInputs checks that inputs holds n credentials of stake 1:
// the balance before the tip's change.
func requireUnitStakeInputs(
	t *testing.T,
	inputs []*models.RewardStakeInput,
	n int,
) {
	t.Helper()
	require.Len(t, inputs, n)
	for _, in := range inputs {
		require.Equal(t, dbtypes.Uint64(1), in.Stake)
	}
}

// TestBoundaryStakePastSlotQueriesWalkTheJournalOnce bounds the journal walks
// of the whole GetStakeDistribution2 and GetRewardInfoPools reconstructions at
// a point behind the tip, not only of the LedgerDB reads they are built from.
func TestBoundaryStakePastSlotQueriesWalkTheJournalOnce(t *testing.T) {
	t.Parallel()

	const accounts = 300
	const bound = uint64(10 * accounts)
	at := QueryPoint{Slot: 100, Hash: repeatedBytes(32, 0x0a)}

	t.Run("stake distribution", func(t *testing.T) {
		t.Parallel()
		ls, _, visited := newPastBoundaryStakeLedger(t, accounts)
		before := visited()
		live, err := ls.liveStakeDistribution(t.Context(), at, nil)
		require.NoError(t, err)
		require.Len(t, live.pools, 1)
		require.Equal(t, uint64(accounts), live.pools[0].stake)
		require.LessOrEqual(t, visited()-before, bound,
			"GetStakeDistribution2 behind the tip walked the journal once per account")
	})

	t.Run("reward info pools", func(t *testing.T) {
		t.Parallel()
		ls, _, visited := newPastBoundaryStakeLedger(t, accounts)
		require.NoError(t, ls.rewardLikelihoodDB().SaveRewardLikelihoodState(
			&models.RewardLikelihoodState{
				Epoch: 0, RewardPot: 1, CapturedSlot: 40, BoundarySlot: 50,
				Complete: true,
			},
			nil, nil,
		))
		before := visited()
		state, err := ls.nonMyopicState(t.Context(), at, nil)
		require.NoError(t, err)
		// The balances as of the point are the seeded ones, not the tip's.
		require.Len(t, state.credentialStake, accounts)
		for _, stake := range state.credentialStake {
			require.Equal(t, uint64(1), stake)
		}
		require.LessOrEqual(t, visited()-before, bound,
			"GetRewardInfoPools behind the tip walked the journal once per account")
	})
}

// A set that cannot read every pool's state as of a slot cannot answer a past
// active pool read; it says so rather than failing a type assertion.
func TestBoundaryActivePoolsPastSlotNeedsPoolStatesAt(t *testing.T) {
	t.Parallel()

	ls, _, _ := newPastBoundaryStakeLedger(t, 1)
	set, ok := LiveSetOfForTest(ls.db)
	require.True(t, ok)
	ls.config.UtxoSet = struct {
		poolReaderOnlySet
		EpochStateReader
	}{
		poolReaderOnlySet: poolReaderOnlySet{
			UtxoSetWriter: set,
			UtxoSetReader: set.(UtxoSetReader),
			AccountReader: set.(AccountReader),
			PoolReader:    set.(PoolReader),
			StateHistory:  set.(StateHistory),
		},
		EpochStateReader: set.(EpochStateReader),
	}
	require.NotPanics(t, func() {
		_, err := ls.ledgerDB().GetEpochBoundaryActivePoolKeyHashes(100, 0, nil)
		require.ErrorIs(t, err, ErrLedgerStateAsOfUnavailable)
	})
}

// walkCountingSet passes a live set's history through, counting the walks of
// every output its views make. Its views keep the set's running sums.
type walkCountingSet struct {
	UtxoSetWriter
	walks *atomic.Int32
}

func (s walkCountingSet) UtxoSetAt(point ocommon.Point) (UtxoSetView, error) {
	v, err := s.UtxoSetWriter.(UtxoSetHistory).UtxoSetAt(point)
	if err != nil {
		return nil, err
	}
	return walkCountingView{UtxoSetView: v, walks: s.walks}, nil
}

type walkCountingView struct {
	UtxoSetView
	walks *atomic.Int32
}

func (v walkCountingView) EachUtxo(
	fn func(txID []byte, index uint32, cbor []byte) error,
) error {
	v.walks.Add(1)
	return v.UtxoSetView.EachUtxo(fn)
}

func (v walkCountingView) EachSumContext(
	ctx context.Context,
	fn func(key []byte, lovelace uint64) error,
) error {
	s, ok := v.UtxoSetView.(UtxoSetPastSums)
	if !ok {
		return fmt.Errorf("view keeps no sums: %w", ErrUtxoSetUnserved)
	}
	return s.EachSumContext(ctx, fn)
}

// TestBoundaryStakePastSlotReadsTheSetsSums checks that the UTxO stake of a
// slot behind the tip, which GetStakeDistribution2 and GetRewardInfoPools
// read there, comes from the set's running sums moved back to the slot by the
// outputs changed since, not from a walk of every output live at the slot,
// and that it equals the stake of those outputs.
func TestBoundaryStakePastSlotReadsTheSetsSums(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1_000, repeatedBytes(32, 0x0B)),
	}, nil))
	addr := func(payment, stake byte) lcommon.Address {
		a, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey,
			lcommon.AddressNetworkTestnet,
			bytes.Repeat([]byte{payment}, lcommon.AddressHashSize),
			bytes.Repeat([]byte{stake}, lcommon.AddressHashSize),
		)
		require.NoError(t, err)
		return a
	}
	output := func(a lcommon.Address, txByte byte, amount uint64) UtxoOutput {
		txID := seedAddressUtxoAt(t, db, a, txByte, amount)
		return UtxoOutput{
			Ref:  models.UtxoId{Hash: txID},
			Cbor: queryTestOutputCBOR(t, db, txID, 0),
		}
	}
	spent := output(addr(0xB1, 0xC1), 0x63, 4_000_000)
	set := attachQueryUtxoHistory(t, ls, map[uint64][]UtxoEvent{
		100: {{Added: []UtxoOutput{
			output(addr(0xB1, 0xC1), 0x61, 1_000_000),
			output(addr(0xB2, 0xC2), 0x62, 2_000_000),
			spent,
		}}},
		500: {{
			Removed: []models.UtxoId{spent.Ref},
			Added: []UtxoOutput{
				output(addr(0xB3, 0xC2), 0x64, 8_000_000),
				output(addr(0xB4, 0xC3), 0x65, 16_000_000),
			},
		}},
	})
	var walks atomic.Int32
	ls.config.UtxoSet = walkCountingSet{UtxoSetWriter: set, walks: &walks}
	t.Cleanup(func() { ls.config.UtxoSet = set })

	stake := func(b byte) string {
		return string(CredentialStakeKey(
			0, bytes.Repeat([]byte{b}, lcommon.AddressHashSize),
		))
	}
	for slot, want := range map[uint64]map[string]uint64{
		300: {stake(0xC1): 5_000_000, stake(0xC2): 2_000_000},
		700: {
			stake(0xC1): 1_000_000,
			stake(0xC2): 10_000_000,
			stake(0xC3): 16_000_000,
		},
	} {
		b := &boundaryStake{
			liveStakeSource: liveStakeSource{
				accountSource: accountSource{ls: ls},
			},
			ctx:  t.Context(),
			slot: slot,
			past: true,
		}
		got, err := b.pastSums()
		require.NoError(t, err)
		require.Equal(t, want, got, "stake sums at slot %d", slot)
	}
	require.Zero(
		t, walks.Load(),
		"a stake read behind the tip walked every output live at its slot",
	)

	// A cancelled query stops before reading the sums, as the walk does.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b := &boundaryStake{
		liveStakeSource: liveStakeSource{
			accountSource: accountSource{ls: ls},
		},
		ctx:  ctx,
		slot: 300,
		past: true,
	}
	_, err := b.pastSums()
	require.ErrorIs(t, err, context.Canceled)
}
