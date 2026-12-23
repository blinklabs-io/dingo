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

package nodeadapter

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

const ogmiosTestHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// ogmiosTestView answers a ledger query view's queries from a table of fixed
// replies and records what it was asked.
type ogmiosTestView struct {
	// during runs inside a query, before it answers.
	during  func() error
	mu      sync.Mutex
	replies map[string]any
	asked   []any
	closed  int
}

func (v *ogmiosTestView) Query(
	_ context.Context,
	query any,
	_ uint16,
) (any, error) {
	v.mu.Lock()
	v.asked = append(v.asked, query)
	during := v.during
	v.mu.Unlock()
	if during != nil {
		if err := during(); err != nil {
			return nil, err
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	name := ogmiosQueryName(query)
	reply, ok := v.replies[name]
	if !ok && name == "point" {
		// A view with no scripted tip is one over an empty chain.
		return ocommon.NewPoint(0, nil), nil
	}
	return reply, nil
}

func (v *ogmiosTestView) Close() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed++
}

func (v *ogmiosTestView) closes() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.closed
}

// failingQueryView answers no query.
type failingQueryView struct{ closed int }

func (v *failingQueryView) Query(context.Context, any, uint16) (any, error) {
	return nil, errors.New("view broke")
}

func (v *failingQueryView) Close() { v.closed++ }

type failingQueryBackend struct {
	*ogmiosTestBackend
	view *failingQueryView
}

func (b *failingQueryBackend) AcquireQueryView(
	context.Context,
	ledger.QueryPoint,
) (ogmiosQueryView, error) {
	return b.view, nil
}

func ogmiosQueryName(query any) string {
	switch q := query.(type) {
	case *olocalstatequery.ChainPointQuery:
		return "point"
	case *ledger.ChainDepNoncesQuery:
		return "nonces"
	case *ledger.RewardsProvenanceQuery:
		return "provenance"
	case *olocalstatequery.BlockQuery:
		switch inner := q.Query.(type) {
		case *olocalstatequery.HardForkQuery:
			switch inner.Query.(type) {
			case *olocalstatequery.HardForkCurrentEraQuery:
				return "era"
			case *olocalstatequery.HardForkEraHistoryQuery:
				return "history"
			}
		case *olocalstatequery.ShelleyQuery:
			switch inner.Query.(type) {
			case *olocalstatequery.ShelleyCurrentProtocolParamsQuery:
				return "pparams"
			case *olocalstatequery.ShelleyAccountStateQuery:
				return "account"
			case *olocalstatequery.ShelleyPoolDistr2Query:
				return "pooldistr"
			case *olocalstatequery.ShelleyNonMyopicMemberRewardsQuery:
				return "nonmyopic"
			case *olocalstatequery.ShelleyUtxoWholeQuery,
				*olocalstatequery.ShelleyUtxoByTxinQuery,
				*olocalstatequery.ShelleyUtxoByAddressQuery:
				return "utxo"
			case *olocalstatequery.ShelleyFilteredDelegationAndRewardAccountsQuery:
				return "delegations"
			case *olocalstatequery.ShelleyStakeDelegDepositsQuery:
				return "deposits"
			case *olocalstatequery.ShelleyFilteredVoteDelegateesQuery:
				return "votedelegatees"
			case *olocalstatequery.ShelleyStakePoolsQuery:
				return "stakepools"
			case *olocalstatequery.ShelleyStakePoolParamsQuery:
				return "poolparams"
			case *olocalstatequery.ShelleySPOStakeDistrQuery:
				return "spodistr"
			case *olocalstatequery.ShelleyRewardInfoPoolsQuery:
				return "rewardinfo"
			case *olocalstatequery.ShelleyDebugChainDepStateQuery:
				return "chaindep"
			case *olocalstatequery.ShelleyConstitutionQuery:
				return "constitution"
			case *olocalstatequery.ShelleyCommitteeMembersStateQuery:
				return "committee"
			case *olocalstatequery.ShelleyGovStateQuery:
				return "govstate"
			case *olocalstatequery.ShelleyDRepDelegationsQuery:
				return "drepdelegs"
			case *olocalstatequery.ShelleyDRepStateQuery:
				return "drepstate"
			case *olocalstatequery.ShelleyDRepStakeDistrQuery:
				return "drepdistr"
			}
			return "epoch"
		}
	}
	return "unknown"
}

// ogmiosTestBackend opens views and records the points they were opened at.
type ogmiosTestBackend struct {
	mu       sync.Mutex
	opened   []ledger.QueryPoint
	views    []*ogmiosTestView
	failWith error
	pinned   []uint64
	unpinned int
	newView  func() *ogmiosTestView
}

func (b *ogmiosTestBackend) AcquireQueryView(
	_ context.Context,
	at ledger.QueryPoint,
) (ogmiosQueryView, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failWith != nil {
		return nil, b.failWith
	}
	b.opened = append(b.opened, at)
	view := b.newView()
	b.views = append(b.views, view)
	return view, nil
}

func (b *ogmiosTestBackend) PinAcquiredPoint(slot uint64) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pinned = append(b.pinned, slot)
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.unpinned++
	}
}

func (b *ogmiosTestBackend) view(i int) *ogmiosTestView {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.views[i]
}

func (b *ogmiosTestBackend) pins() (int, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.pinned), b.unpinned
}

func newOgmiosTestBackend(replies map[string]any) *ogmiosTestBackend {
	return &ogmiosTestBackend{
		newView: func() *ogmiosTestView {
			return &ogmiosTestView{replies: replies}
		},
	}
}

// ogmiosEraHistory is an era history as the ledger answers it: a Byron era
// and an open Shelley era, whose summary starts where Byron's ends.
func ogmiosEraHistory() cbor.IndefLengthList {
	byronEnd := []any{
		big.NewInt(1_728_000_000_000_000),
		uint64(86400),
		uint64(4),
	}
	return cbor.IndefLengthList{
		[]any{
			[]any{big.NewInt(0), uint64(0), uint64(0)},
			byronEnd,
			[]any{
				uint(21600), uint(20000),
				[]any{uint64(0), uint64(4320), []any{uint64(0)}},
				uint64(0),
			},
		},
		[]any{
			byronEnd,
			nil,
			[]any{uint(432000), uint(1000), []any{uint64(1)}, uint64(0)},
		},
	}
}

func TestOgmiosLedgerStateAcquireAtAPointPinsItAndClosingReleasesIt(
	t *testing.T,
) {
	t.Parallel()
	backend := newOgmiosTestBackend(nil)
	states := ogmiosLedgerStates{backend: backend}

	state, err := states.Acquire(
		t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash},
	)
	require.NoError(t, err)
	require.Equal(t, []uint64{7}, backend.pinned)
	require.Equal(t, []ledger.QueryPoint{{
		Slot: 7, Hash: bytesOf(t, ogmiosTestHash),
	}}, backend.opened)

	state.Close()
	state.Close()
	pinned, released := backend.pins()
	require.Equal(t, 1, pinned)
	require.Equal(t, 1, released, "the pin is released once")
	require.Equal(t, 1, backend.view(0).closes())
}

func bytesOf(t *testing.T, hexText string) []byte {
	t.Helper()
	out := make([]byte, len(hexText)/2)
	for i := range out {
		var b byte
		for _, c := range hexText[2*i : 2*i+2] {
			b <<= 4
			switch {
			case c >= 'a':
				b |= byte(c-'a') + 10
			default:
				b |= byte(c - '0')
			}
		}
		out[i] = b
	}
	return out
}

func TestOgmiosLedgerStateAcquireAtTheTipOpensLiveAndPinsWhatItFroze(
	t *testing.T,
) {
	t.Parallel()
	tip := ocommon.NewPoint(42, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{"point": tip})
	states := ogmiosLedgerStates{backend: backend}

	state, err := states.Acquire(t.Context(), nil)
	require.NoError(t, err)
	defer state.Close()
	require.Equal(t, []uint64{42}, backend.pinned)
	require.Equal(t, []ledger.QueryPoint{
		{},
		{Slot: 42, Hash: bytesOf(t, ogmiosTestHash)},
	}, backend.opened, "opens at the live tip, then again at what it froze")
	require.Equal(t, 1, backend.view(0).closes(), "the first view is closed")

	point, err := state.Point(t.Context())
	require.NoError(t, err)
	require.Equal(t, ogmios.ChainPoint{Slot: 42, ID: ogmiosTestHash}, point)
}

// forkedTipBackend has lost the block at slot lost, as after a slot battle.
type forkedTipBackend struct {
	*ogmiosTestBackend
	lost uint64
}

func (b *forkedTipBackend) AcquireQueryView(
	ctx context.Context,
	at ledger.QueryPoint,
) (ogmiosQueryView, error) {
	if at.Slot == b.lost {
		return nil, ledger.ErrPointNotOnChain
	}
	return b.ogmiosTestBackend.AcquireQueryView(ctx, at)
}

// A tip that a rollback takes before it is pinned is not a point the caller
// asked for, so the state is acquired at the tip that replaced it.
func TestOgmiosLedgerStateAcquireAtTheTipFollowsARollback(t *testing.T) {
	t.Parallel()
	hash := bytesOf(t, ogmiosTestHash)
	tips := []ocommon.Point{
		ocommon.NewPoint(42, hash), // read before the rollback
		ocommon.NewPoint(43, hash),
		ocommon.NewPoint(43, hash), // the view at the pinned point
	}
	backend := newOgmiosTestBackend(nil)
	backend.newView = func() *ogmiosTestView {
		tip := tips[0]
		tips = tips[1:]
		return &ogmiosTestView{replies: map[string]any{"point": tip}}
	}
	states := ogmiosLedgerStates{
		backend: &forkedTipBackend{ogmiosTestBackend: backend, lost: 42},
	}

	state, err := states.Acquire(t.Context(), nil)
	require.NoError(t, err)
	point, err := state.Point(t.Context())
	require.NoError(t, err)
	require.Equal(t, ogmios.ChainPoint{Slot: 43, ID: ogmiosTestHash}, point)
	state.Close()
	pinned, released := backend.pins()
	require.Equal(t, 2, pinned)
	require.Equal(t, 2, released, "the pin of the lost tip is released too")
	for i := range 3 {
		require.Equal(t, 1, backend.view(i).closes(), "view %d", i)
	}
}

func TestOgmiosLedgerStateAcquireFailuresAreMappedAndUnpinned(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err      error
		expected error
	}{
		"not on chain": {ledger.ErrPointNotOnChain, ogmios.ErrLedgerPointNotOnChain},
		"too old": {
			ledger.ErrHistoricalStateUnavailable, ogmios.ErrLedgerStateTooOld,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			backend := newOgmiosTestBackend(nil)
			backend.failWith = tc.err
			_, err := ogmiosLedgerStates{backend: backend}.Acquire(
				t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash},
			)
			require.ErrorIs(t, err, tc.expected)
			pinned, released := backend.pins()
			require.Equal(t, 1, pinned)
			require.Equal(t, 1, released, "a refused point is not left pinned")
		})
	}

	t.Run("other failures are not mapped", func(t *testing.T) {
		t.Parallel()
		backend := newOgmiosTestBackend(nil)
		backend.failWith = errors.New("disk")
		_, err := ogmiosLedgerStates{backend: backend}.Acquire(
			t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash},
		)
		require.EqualError(t, err, "disk")
	})

	t.Run("the origin cannot be queried", func(t *testing.T) {
		t.Parallel()
		backend := newOgmiosTestBackend(nil)
		_, err := ogmiosLedgerStates{backend: backend}.Acquire(
			t.Context(), &ogmios.ChainPoint{Origin: true},
		)
		require.ErrorIs(t, err, ogmios.ErrLedgerStateTooOld)
		require.Empty(t, backend.opened)
	})
}

// A view the lifetime closed is opened again at the point the state was
// acquired at, and the pin keeps that point until the state is closed.
func TestOgmiosLedgerStateReopensAfterItsLifetime(t *testing.T) {
	t.Parallel()
	backend := newOgmiosTestBackend(map[string]any{
		"point": ocommon.NewPoint(7, bytesOf(t, ogmiosTestHash)),
	})
	state, err := ogmiosLedgerStates{
		backend: backend, lifetime: 20 * time.Millisecond,
	}.Acquire(t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash})
	require.NoError(t, err)
	defer state.Close()

	testutil.WaitForCondition(t, func() bool {
		return backend.view(0).closes() == 1
	}, 5*time.Second, "the lifetime closes the view")
	point, err := state.Point(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(7), point.Slot)
	require.Len(t, backend.opened, 2)
	require.Equal(t, backend.opened[0], backend.opened[1], "at the same point")
	_, released := backend.pins()
	require.Zero(t, released, "the pin outlives the view")

	state.Close()
	require.Equal(t, 1, backend.view(0).closes(), "closed once")
	require.Equal(t, 1, backend.view(1).closes())
}

func TestOgmiosLedgerStateReportsAPointThePruningTookBack(t *testing.T) {
	t.Parallel()
	backend := newOgmiosTestBackend(nil)
	state, err := ogmiosLedgerStates{
		backend: backend, lifetime: 20 * time.Millisecond,
	}.Acquire(t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash})
	require.NoError(t, err)
	defer state.Close()
	testutil.WaitForCondition(t, func() bool {
		return backend.view(0).closes() == 1
	}, 5*time.Second, "the lifetime closes the view")

	backend.mu.Lock()
	backend.failWith = ledger.ErrHistoricalStateUnavailable
	backend.mu.Unlock()
	_, err = state.Point(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerStateExpired)
	require.ErrorIs(t, err, ogmios.ErrLedgerStateTooOld)
}

func TestOgmiosLedgerStateTipStateReopensAtTheTipItFroze(t *testing.T) {
	t.Parallel()
	tip := ocommon.NewPoint(42, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{"point": tip})
	state, err := ogmiosLedgerStates{
		backend: backend, lifetime: 20 * time.Millisecond,
	}.Acquire(t.Context(), nil)
	require.NoError(t, err)
	defer state.Close()
	testutil.WaitForCondition(t, func() bool {
		return backend.view(0).closes() == 1
	}, 5*time.Second, "the lifetime closes the view")

	_, err = state.Point(t.Context())
	require.NoError(t, err)
	require.Equal(
		t,
		ledger.QueryPoint{Slot: 42, Hash: bytesOf(t, ogmiosTestHash)},
		backend.opened[1],
		"not the tip the chain has reached since",
	)
}

func TestOgmiosLedgerStateEpoch(t *testing.T) {
	t.Parallel()
	t.Run("asks in the ledger's era", func(t *testing.T) {
		t.Parallel()
		backend := newOgmiosTestBackend(map[string]any{
			"era":   eras.ConwayEraDesc.Id,
			"epoch": []any{uint64(12)},
		})
		state, err := ogmiosLedgerStates{
			backend: backend,
		}.Acquire(
			t.Context(),
			nil,
		)
		require.NoError(t, err)
		defer state.Close()
		epoch, err := state.Epoch(t.Context())
		require.NoError(t, err)
		require.Equal(t, uint64(12), epoch)
		asked := backend.view(0).asked
		shelley, ok := asked[len(asked)-1].(*olocalstatequery.BlockQuery).
			Query.(*olocalstatequery.ShelleyQuery)
		require.True(t, ok)
		require.Equal(t, eras.ConwayEraDesc.Id, shelley.Era)
	})
	t.Run("Byron has no epoch query", func(t *testing.T) {
		t.Parallel()
		backend := newOgmiosTestBackend(map[string]any{
			"era": eras.ByronEraDesc.Id,
		})
		state, err := ogmiosLedgerStates{
			backend: backend,
		}.Acquire(
			t.Context(),
			nil,
		)
		require.NoError(t, err)
		defer state.Close()
		_, err = state.Epoch(t.Context())
		require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	})
}

func TestOgmiosEraSummariesReadTheLedgersEraHistory(t *testing.T) {
	t.Parallel()
	summaries, err := ogmiosEraSummaries(ogmiosEraHistory())
	require.NoError(t, err)
	require.Len(t, summaries, 2)

	byron := summaries[0]
	require.Zero(t, byron.Start.Picoseconds.Sign())
	require.Equal(t, uint64(86400), byron.End.Slot)
	require.Equal(t, uint64(4), byron.End.Epoch)
	require.Equal(
		t, "1728000000000000", byron.End.Picoseconds.String(),
	)
	require.Equal(t, ogmios.EraParameters{
		EpochLength:            21600,
		SlotLengthMilliseconds: 20000,
		SafeZone:               new(uint64(4320)),
	}, byron.Parameters)

	shelley := summaries[1]
	require.Equal(t, byron.End.Slot, shelley.Start.Slot)
	require.Nil(t, shelley.End, "an era with no known end has no end")
	require.Equal(t, ogmios.EraParameters{
		EpochLength:            432000,
		SlotLengthMilliseconds: 1000,
	}, shelley.Parameters)
}

func TestOgmiosEraSummariesRejectWhatIsNotAnEraHistory(t *testing.T) {
	t.Parallel()
	_, err := ogmiosEraSummaries("history")
	require.Error(t, err)
}

func TestOgmiosLedgerStateEraStartIsTheCurrentErasStart(t *testing.T) {
	t.Parallel()
	history := ogmiosEraHistory()
	t.Run("the era's own summary", func(t *testing.T) {
		t.Parallel()
		backend := newOgmiosTestBackend(map[string]any{
			"era":     eras.ShelleyEraDesc.Id,
			"history": history,
		})
		state, err := ogmiosLedgerStates{
			backend: backend,
		}.Acquire(
			t.Context(),
			nil,
		)
		require.NoError(t, err)
		defer state.Close()
		start, err := state.EraStart(t.Context())
		require.NoError(t, err)
		require.Equal(t, uint64(86400), start.Slot)
		require.Equal(t, uint64(4), start.Epoch)
	})
	t.Run("an era the history does not reach", func(t *testing.T) {
		t.Parallel()
		backend := newOgmiosTestBackend(map[string]any{
			"era":     eras.ConwayEraDesc.Id,
			"history": history,
		})
		state, err := ogmiosLedgerStates{
			backend: backend,
		}.Acquire(
			t.Context(),
			nil,
		)
		require.NoError(t, err)
		defer state.Close()
		_, err = state.EraStart(t.Context())
		require.Error(t, err, "an unanswerable query is an error, not zero")
	})
}

// The summaries are positional, so a state in an era a hard fork has since
// closed reads its own era's start, not the last era's.
func TestOgmiosLedgerStateEraStartAcrossAHardFork(t *testing.T) {
	t.Parallel()
	history := append(
		ogmiosEraHistory()[:1:1],
		[]any{
			[]any{big.NewInt(1_728_000_000_000_000), uint64(86400), uint64(4)},
			[]any{big.NewInt(2_000_000_000_000_000), uint64(172800), uint64(6)},
			[]any{uint(432000), uint(1000), []any{uint64(1)}, uint64(0)},
		},
		[]any{
			[]any{big.NewInt(2_000_000_000_000_000), uint64(172800), uint64(6)},
			nil,
			[]any{uint(432000), uint(1000), []any{uint64(1)}, uint64(0)},
		},
	)
	for era, want := range map[uint]struct{ slot, epoch uint64 }{
		eras.ShelleyEraDesc.Id: {86400, 4},
		eras.AllegraEraDesc.Id: {172800, 6},
	} {
		backend := newOgmiosTestBackend(map[string]any{
			"era":     era,
			"history": history,
		})
		state, err := ogmiosLedgerStates{
			backend: backend,
		}.Acquire(
			t.Context(),
			nil,
		)
		require.NoError(t, err)
		start, err := state.EraStart(t.Context())
		state.Close()
		require.NoError(t, err)
		require.Equal(t, want.slot, start.Slot, "era %d", era)
		require.Equal(t, want.epoch, start.Epoch, "era %d", era)
	}
}

// An acquired state keeps answering for its own point after the chain has
// rolled back past it; only a reopen discovers that the point is gone, and
// that is reported as an expired state, never answered from another point.
func TestOgmiosLedgerStateAfterARollback(t *testing.T) {
	t.Parallel()
	point := ocommon.NewPoint(7, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{"point": point})
	state, err := ogmiosLedgerStates{
		backend: backend, lifetime: 20 * time.Millisecond,
	}.Acquire(t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash})
	require.NoError(t, err)
	defer state.Close()

	got, err := state.Point(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(7), got.Slot)

	testutil.WaitForCondition(t, func() bool {
		return backend.view(0).closes() == 1
	}, 5*time.Second, "the lifetime closes the view")
	backend.mu.Lock()
	backend.failWith = ledger.ErrPointNotOnChain
	backend.mu.Unlock()
	_, err = state.Point(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerStateExpired)
	require.ErrorIs(t, err, ogmios.ErrLedgerPointNotOnChain)
}

func TestOgmiosLedgerStateAcquireOfARolledBackPoint(t *testing.T) {
	t.Parallel()
	backend := newOgmiosTestBackend(nil)
	backend.failWith = ledger.ErrPointNotOnChain
	_, err := ogmiosLedgerStates{backend: backend}.Acquire(
		t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash},
	)
	require.ErrorIs(t, err, ogmios.ErrLedgerPointNotOnChain)
	pinned, released := backend.pins()
	require.Equal(t, pinned, released, "a refused acquire leaves no pin")
}

func TestOgmiosLedgerStateAtTheTipIsPinnedUntilClosed(t *testing.T) {
	t.Parallel()
	tip := ocommon.NewPoint(42, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{"point": tip})
	state, err := ogmiosLedgerStates{backend: backend}.Acquire(t.Context(), nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{42}, backend.pinned)
	_, released := backend.pins()
	require.Zero(t, released)
	state.Close()
	_, released = backend.pins()
	require.Equal(t, 1, released)
}

func TestOgmiosLedgerStateAtAnEmptyChainIsNotPinned(t *testing.T) {
	t.Parallel()
	backend := newOgmiosTestBackend(map[string]any{
		"point": ocommon.NewPoint(0, nil),
	})
	state, err := ogmiosLedgerStates{backend: backend}.Acquire(t.Context(), nil)
	require.NoError(t, err)
	defer state.Close()
	require.Empty(t, backend.pinned)
}

// A view that cannot say where the tip is leaves nothing to reopen at, so the
// acquisition fails rather than answering later from whatever the tip is then.
func TestOgmiosLedgerStateAtTheTipFailsWhenTheTipIsUnreadable(t *testing.T) {
	t.Parallel()
	view := &failingQueryView{}
	backend := &failingQueryBackend{
		ogmiosTestBackend: newOgmiosTestBackend(nil), view: view,
	}
	_, err := ogmiosLedgerStates{backend: backend}.Acquire(t.Context(), nil)
	require.ErrorContains(t, err, "view broke")
	require.Equal(t, 1, view.closed, "the view is closed")
	pinned, released := backend.pins()
	require.Equal(t, pinned, released)
}

// A lifetime timer that fires after its view was replaced belongs to the old
// view and must leave the new one open.
func TestOgmiosLedgerStateStaleLifetimeLeavesTheReopenedViewOpen(t *testing.T) {
	t.Parallel()
	point := ocommon.NewPoint(7, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{"point": point})
	acquired, err := ogmiosLedgerStates{
		backend: backend, lifetime: time.Hour,
	}.Acquire(t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash})
	require.NoError(t, err)
	state, ok := acquired.(*ogmiosLedgerState)
	require.True(t, ok)
	defer state.Close()
	state.mu.Lock()
	first := state.generation
	state.mu.Unlock()
	state.expire(first)
	require.Equal(
		t,
		1,
		backend.view(0).closes(),
		"the lifetime closes the view",
	)

	_, err = state.Point(t.Context())
	require.NoError(t, err)
	require.Len(t, backend.opened, 2)
	state.expire(first)
	require.Zero(t, backend.view(1).closes(), "the reopened view stays open")
}

// The lifetime can close the view after a query took it and before the query
// reached it. That reopens the state rather than failing the query.
func TestOgmiosLedgerStateReopensWhenTheLifetimeEndsMidQuery(t *testing.T) {
	t.Parallel()
	point := ocommon.NewPoint(7, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{"point": point})
	acquired, err := ogmiosLedgerStates{
		backend: backend, lifetime: time.Hour,
	}.Acquire(t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash})
	require.NoError(t, err)
	state, ok := acquired.(*ogmiosLedgerState)
	require.True(t, ok)
	defer state.Close()

	first := backend.view(0)
	first.mu.Lock()
	first.during = func() error {
		state.mu.Lock()
		generation := state.generation
		state.mu.Unlock()
		state.expire(generation)
		return ledger.ErrQueryViewClosed
	}
	first.mu.Unlock()
	got, err := state.Point(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(7), got.Slot)
	require.Len(t, backend.opened, 2)
	require.Equal(t, backend.opened[0], backend.opened[1])
}

// A query still holding a view its lifetime closed may find that another query
// already reopened the state. The acquisition is open, so it asks the new view.
func TestOgmiosLedgerStateQueryOutlivedByAConcurrentReopenRetries(
	t *testing.T,
) {
	t.Parallel()
	point := ocommon.NewPoint(7, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{"point": point})
	acquired, err := ogmiosLedgerStates{
		backend: backend, lifetime: time.Hour,
	}.Acquire(t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash})
	require.NoError(t, err)
	state, ok := acquired.(*ogmiosLedgerState)
	require.True(t, ok)
	defer state.Close()

	first := backend.view(0)
	first.mu.Lock()
	first.during = func() error {
		state.mu.Lock()
		generation := state.generation
		state.mu.Unlock()
		state.expire(generation)
		if _, err := state.openView(t.Context()); err != nil {
			return err
		}
		return ledger.ErrQueryViewClosed
	}
	first.mu.Unlock()
	got, err := state.Point(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(7), got.Slot)
	require.Len(t, backend.opened, 2, "the concurrent reopen is reused")
	require.NotEmpty(t, backend.view(1).asked, "the new view answered")
}

// A state acquired on an empty chain froze the origin. Once the chain has a
// block a reopened view would answer for it, so the state expires instead.
func TestOgmiosLedgerStateFrozenAtTheOriginExpiresOnceTheChainMovesOn(
	t *testing.T,
) {
	t.Parallel()
	replies := map[string]any{"point": ocommon.NewPoint(0, nil)}
	backend := newOgmiosTestBackend(replies)
	acquired, err := ogmiosLedgerStates{
		backend: backend, lifetime: time.Hour,
	}.Acquire(t.Context(), nil)
	require.NoError(t, err)
	state, ok := acquired.(*ogmiosLedgerState)
	require.True(t, ok)
	defer state.Close()
	state.mu.Lock()
	generation := state.generation
	state.mu.Unlock()
	state.expire(generation)

	backend.mu.Lock()
	backend.newView = func() *ogmiosTestView {
		return &ogmiosTestView{replies: map[string]any{
			"point": ocommon.NewPoint(99, bytesOf(t, ogmiosTestHash)),
		}}
	}
	backend.mu.Unlock()
	_, err = state.Point(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerStateExpired)
	require.Equal(t, 1, backend.view(1).closes(), "the stray view is closed")
}

// The era history a state answered first stays the answer, though a view
// opened later forecasts differently.
func TestOgmiosLedgerStateEraSummariesStayTheSameAcrossAReopen(t *testing.T) {
	t.Parallel()
	point := ocommon.NewPoint(7, bytesOf(t, ogmiosTestHash))
	backend := newOgmiosTestBackend(map[string]any{
		"point": point, "history": ogmiosEraHistory(),
	})
	acquired, err := ogmiosLedgerStates{
		backend: backend, lifetime: time.Hour,
	}.Acquire(t.Context(), &ogmios.ChainPoint{Slot: 7, ID: ogmiosTestHash})
	require.NoError(t, err)
	state, ok := acquired.(*ogmiosLedgerState)
	require.True(t, ok)
	defer state.Close()
	first, err := state.EraSummaries(t.Context())
	require.NoError(t, err)
	require.Len(t, first, 2)

	state.mu.Lock()
	generation := state.generation
	state.mu.Unlock()
	state.expire(generation)
	backend.mu.Lock()
	backend.newView = func() *ogmiosTestView {
		return &ogmiosTestView{replies: map[string]any{
			"point": point, "history": ogmiosEraHistory()[:1],
		}}
	}
	backend.mu.Unlock()
	second, err := state.EraSummaries(t.Context())
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.Len(t, backend.opened, 2, "the lapsed state was reopened")

	state.Close()
	_, err = state.EraSummaries(t.Context())
	require.ErrorIs(t, err, ledger.ErrQueryViewClosed)
}

// A state frozen at the origin whose chain has moved on is expired, even for
// the era history it answered before.
func TestOgmiosLedgerStateCachedEraSummariesExpireWithTheOrigin(
	t *testing.T,
) {
	t.Parallel()
	backend := newOgmiosTestBackend(map[string]any{
		"point": ocommon.NewPoint(0, nil), "history": ogmiosEraHistory(),
	})
	acquired, err := ogmiosLedgerStates{
		backend: backend, lifetime: time.Hour,
	}.Acquire(t.Context(), nil)
	require.NoError(t, err)
	state, ok := acquired.(*ogmiosLedgerState)
	require.True(t, ok)
	defer state.Close()
	_, err = state.EraSummaries(t.Context())
	require.NoError(t, err)

	state.mu.Lock()
	generation := state.generation
	state.mu.Unlock()
	state.expire(generation)
	backend.mu.Lock()
	backend.newView = func() *ogmiosTestView {
		return &ogmiosTestView{replies: map[string]any{
			"point":   ocommon.NewPoint(99, bytesOf(t, ogmiosTestHash)),
			"history": ogmiosEraHistory(),
		}}
	}
	backend.mu.Unlock()
	_, err = state.EraSummaries(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerStateExpired)
}

func TestOgmiosBlockHeightReadsTheLedgersWithOriginBlockNumber(t *testing.T) {
	t.Parallel()
	height, ok, err := ogmiosBlockHeight([]any{0})
	require.NoError(t, err)
	require.False(t, ok, "[0] is the origin")
	require.Zero(t, height)

	height, ok, err = ogmiosBlockHeight([]any{1, uint64(42)})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(42), height)

	for _, reply := range []any{
		nil, []any{}, []any{1}, []any{0, uint64(3)}, []any{2, uint64(3)},
		[]any{1, "42"},
	} {
		_, _, err := ogmiosBlockHeight(reply)
		require.Error(t, err, "%v is not a block number", reply)
	}
}

func TestOgmiosSystemStartReadsYearDayAndPicoseconds(t *testing.T) {
	t.Parallel()
	picos := func(h, m, s int64, fraction int64) *big.Int {
		return big.NewInt((h*3600+m*60+s)*1_000_000_000_000 + fraction)
	}
	for _, tc := range []struct {
		year  int64
		day   int64
		picos *big.Int
		want  time.Time
	}{
		// The first day of a year is day 1.
		{2022, 1, picos(0, 0, 0, 0),
			time.Date(2022, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{2022, 298, picos(0, 0, 0, 0),
			time.Date(2022, time.October, 25, 0, 0, 0, 0, time.UTC)},
		// 2024 is a leap year, so day 366 is the last of it.
		{2024, 366, picos(13, 45, 30, 500_000_000_000),
			time.Date(2024, time.December, 31, 13, 45, 30, 500_000_000, time.UTC)},
	} {
		got, err := ogmiosSystemStart(olocalstatequery.SystemStartResult{
			Year: *big.NewInt(tc.year), Day: tc.day, Picoseconds: *tc.picos,
		})
		require.NoError(t, err)
		require.True(t, tc.want.Equal(got), "want %s, got %s", tc.want, got)
	}

	_, err := ogmiosSystemStart(olocalstatequery.SystemStartResult{
		Year: *big.NewInt(2022), Day: 0,
	})
	require.Error(t, err, "days are counted from 1")
}
