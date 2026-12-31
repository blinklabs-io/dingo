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

package leios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosvotes "github.com/blinklabs-io/gouroboros/protocol/leiosvotes"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// committeeCoalesceWindow is how long a test waits to conclude that a second
// committee computation is never going to start. Coalescing makes the second
// provider call impossible rather than merely late -- the leader is held
// inside the provider for the whole window, so no other caller can find a
// populated memo to hit instead -- so this window only has to be long enough
// for a would-be second caller to be scheduled.
const committeeCoalesceWindow = 500 * time.Millisecond

// gatedParamsProvider holds committee computation open inside
// LeiosCommitteeSize, the first provider call
// committeeAndParamsForEpoch makes, so a test can park additional callers
// behind an in-flight computation deterministically instead of racing them.
//
// The first call signals firstCall and blocks until release is closed. Every
// later call signals extraCall (non-blocking, so the provider is never the
// thing that deadlocks a test) and, unless blockAll is set, returns
// immediately: a test asserting that no second computation starts must not
// depend on the second computation also being blocked.
type gatedParamsProvider struct {
	mu        sync.Mutex
	calls     int
	blockAll  bool
	firstCall chan struct{}
	extraCall chan struct{}
	release   chan struct{}
	firstOnce sync.Once
}

func newGatedParamsProvider() *gatedParamsProvider {
	return &gatedParamsProvider{
		firstCall: make(chan struct{}),
		extraCall: make(chan struct{}, 64),
		release:   make(chan struct{}),
	}
}

func (p *gatedParamsProvider) LeiosCommitteeSize(uint64) (uint16, error) {
	p.mu.Lock()
	p.calls++
	n := p.calls
	blockAll := p.blockAll
	p.mu.Unlock()
	if n == 1 {
		p.firstOnce.Do(func() { close(p.firstCall) })
	} else {
		select {
		case p.extraCall <- struct{}{}:
		default:
		}
	}
	if n == 1 || blockAll {
		<-p.release
	}
	return 10, nil
}

func (p *gatedParamsProvider) LeiosQuorumThreshold(
	uint64,
) (*big.Rat, error) {
	return big.NewRat(7, 10), nil
}

func (p *gatedParamsProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func (p *gatedParamsProvider) releaseAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.release:
	default:
		close(p.release)
	}
}

// panickingStakeProvider panics on its first GetStakeDistribution call and
// serves the distribution normally afterwards, so a test can drive a
// committee computation into a panic and then verify the epoch is still
// computable.
type panickingStakeProvider struct {
	mu     sync.Mutex
	pools  map[string]uint64
	total  uint64
	calls  int
	panics int
}

func (p *panickingStakeProvider) GetStakeDistribution(
	uint64,
) (map[string]uint64, uint64, error) {
	p.mu.Lock()
	p.calls++
	shouldPanic := p.calls <= p.panics
	pools := maps.Clone(p.pools)
	total := p.total
	p.mu.Unlock()
	if shouldPanic {
		panic("stake distribution exploded")
	}
	return pools, total, nil
}

func (p *panickingStakeProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// committeeCall runs CommitteeForEpoch on its own goroutine and reports the
// outcome on a buffered channel, so a test can hold several callers against
// one in-flight computation.
type committeeCall struct {
	committee *Committee
	err       error
}

func startCommitteeCall(
	mgr *VoteManager,
	epoch uint64,
) <-chan committeeCall {
	ch := make(chan committeeCall, 1)
	go func() {
		committee, err := mgr.CommitteeForEpoch(epoch)
		ch <- committeeCall{committee: committee, err: err}
	}()
	return ch
}

// committeeEpochClaimed reports whether an in-flight computation is recorded
// for epoch.
func committeeEpochClaimed(m *VoteManager, epoch uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.committeeInFlight[epoch]
	return ok
}

// committeeMemoEntry reads the memoized entry for epoch, if any.
func committeeMemoEntry(m *VoteManager, epoch uint64) *epochEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.committees[epoch]
}

// Concurrent same-epoch cache miss: the callers that arrive while a committee
// computation is already in flight join it instead of repeating the parameter
// lookup, the stake-distribution read, the committee sort, and the
// proof-of-possession verifications. Every path into
// committeeAndParamsForEpoch is peer-driven, so before coalescing one
// announcement diffused to N peers started N identical computations and
// discarded N-1 of the results.
func TestVoteManagerCommitteeCoalescesConcurrentSameEpochMisses(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const callers = 8
		params := newGatedParamsProvider()
		defer params.releaseAll()
		fixture := newManagerFixture(
			t,
			func(_ *managerFixture, cfg *VoteManagerConfig) {
				cfg.ParamsProvider = params
			},
		)

		// The leader claims epoch 5 and is held inside the params provider, so
		// no later caller can find a populated memo to hit instead of joining.
		leader := startCommitteeCall(fixture.mgr, 5)
		testutil.RequireReceive(
			t,
			params.firstCall,
			testutil.AsyncWait,
			"leader did not reach the committee params provider",
		)

		followers := make([]<-chan committeeCall, 0, callers-1)
		for range callers - 1 {
			followers = append(followers, startCommitteeCall(fixture.mgr, 5))
		}

		// Every follower must have run to completion or a durable wait while
		// the leader is still blocked. No caller can have hit a populated memo.
		synctest.Wait()
		require.Equal(t, 1, params.callCount(), "followers started a second computation")
		for i, follower := range followers {
			require.Emptyf(t, follower, "follower %d returned before the leader", i)
		}

		params.releaseAll()

		leaderResult := testutil.RequireReceive(
			t, leader, testutil.AsyncWait, "leader did not return",
		)
		require.NoError(t, leaderResult.err)
		require.NotNil(t, leaderResult.committee)
		for i, follower := range followers {
			got := testutil.RequireReceive(
				t, follower, testutil.AsyncWait, "follower did not return",
			)
			require.NoErrorf(t, got.err, "follower %d", i)
			require.Samef(
				t, leaderResult.committee, got.committee,
				"follower %d must receive the leader's committee", i,
			)
		}
		require.Equal(
			t,
			1,
			params.callCount(),
			"committee parameters must be resolved once per epoch, not once per caller",
		)
		require.Equal(
			t,
			1,
			fixture.stake.callCount(),
			"the stake distribution must be read once per epoch, not once per caller",
		)
	})
}

// Absence case: a single, uncontended cache miss still performs the
// computation exactly once -- coalescing must not turn a lone miss into zero
// computations (a caller that parks on a claim nobody owns) or two.
func TestVoteManagerCommitteeSingleMissComputesOnce(t *testing.T) {
	t.Parallel()

	params := newGatedParamsProvider()
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)
	params.releaseAll()

	first, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	require.NotNil(t, first)
	require.Equal(t, 1, params.callCount())
	require.Equal(t, 1, fixture.stake.callCount())

	// And the claim was released, not left held: a second call is served
	// from the memo rather than parking on an in-flight computation that
	// nobody is running.
	second, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	require.Same(t, first, second)
	require.Equal(t, 1, params.callCount())
	require.Equal(t, 1, fixture.stake.callCount())
}

// A failed computation releases its waiters with the error and is not
// memoized, so the epoch stays retryable. Caching the failure would pin the
// epoch to a keyless committee, and leaving the claim held would park every
// later caller on a computation that had already finished.
func TestVoteManagerCommitteeFailureReleasesWaiters(t *testing.T) {
	t.Parallel()

	params := newGatedParamsProvider()
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)
	snapshotErr := errors.New("snapshot not ready")
	fixture.stake.setError(snapshotErr)

	leader := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireReceive(
		t,
		params.firstCall,
		testutil.AsyncWait,
		"leader did not reach the committee params provider",
	)
	waiter := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireNoReceive(
		t,
		params.extraCall,
		committeeCoalesceWindow,
		"the waiter started its own committee computation",
	)

	params.releaseAll()

	leaderResult := testutil.RequireReceive(
		t, leader, testutil.AsyncWait, "leader did not return",
	)
	require.ErrorIs(t, leaderResult.err, snapshotErr)
	waiterResult := testutil.RequireReceive(
		t, waiter, testutil.AsyncWait, "waiter was not released by the failure",
	)
	require.ErrorIs(
		t, waiterResult.err, snapshotErr,
		"a waiter must receive the leader's failure, not park on it",
	)
	require.Nil(t, waiterResult.committee)

	// Retryable: the failure was not memoized and the claim was released.
	fixture.stake.setError(nil)
	committee, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	require.Equal(t, uint64(10), committee.Size())
}

// Cancellation: a waiter parked on another caller's in-flight computation is
// released when the manager stops. The leader can be blocked inside the stake
// or key provider on a read carrying no deadline, so a waiter that only ever
// woke on the leader's completion would hold a connection's protocol worker
// across shutdown.
func TestVoteManagerCommitteeWaiterReleasedOnStop(t *testing.T) {
	t.Parallel()

	params := newGatedParamsProvider()
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)
	t.Cleanup(params.releaseAll)

	leader := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireReceive(
		t,
		params.firstCall,
		testutil.AsyncWait,
		"leader did not reach the committee params provider",
	)
	waiter := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireNoReceive(
		t,
		params.extraCall,
		committeeCoalesceWindow,
		"the waiter started its own committee computation",
	)

	// Stop while the leader is still blocked in the provider.
	require.NoError(t, fixture.mgr.Stop())

	waiterResult := testutil.RequireReceive(
		t, waiter, testutil.AsyncWait, "waiter was not released at shutdown",
	)
	require.ErrorIs(t, waiterResult.err, ErrVoteManagerStopped)
	require.Nil(t, waiterResult.committee)

	// The leader still runs to completion; its result is simply no longer
	// wanted by anyone.
	params.releaseAll()
	leaderResult := testutil.RequireReceive(
		t, leader, testutil.AsyncWait, "leader did not return after the stop",
	)
	require.NoError(t, leaderResult.err)
}

// A panic unwinding through the leader releases its waiters with an error and
// gives up the epoch's claim, rather than leaving the epoch permanently
// uncomputable with every later caller parked on a claim nobody owns. The
// panic itself still reaches the leader's caller: a fault in this node's own
// stake handling must not be laundered into a routine per-epoch error.
func TestVoteManagerCommitteePanicReleasesWaiters(t *testing.T) {
	t.Parallel()

	params := newGatedParamsProvider()
	stake := &panickingStakeProvider{panics: 1}
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			stake.pools = f.stake.pools
			stake.total = f.stake.total
			cfg.StakeProvider = stake
		},
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)

	type panicResult struct {
		recovered any
	}
	leaderPanic := make(chan panicResult, 1)
	go func() {
		defer func() { leaderPanic <- panicResult{recovered: recover()} }()
		_, _ = fixture.mgr.CommitteeForEpoch(5)
	}()
	testutil.RequireReceive(
		t,
		params.firstCall,
		testutil.AsyncWait,
		"leader did not reach the committee params provider",
	)
	waiter := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireNoReceive(
		t,
		params.extraCall,
		committeeCoalesceWindow,
		"the waiter started its own committee computation",
	)

	params.releaseAll()

	got := testutil.RequireReceive(
		t, leaderPanic, testutil.AsyncWait, "leader goroutine did not finish",
	)
	require.NotNil(
		t, got.recovered,
		"the panic must keep unwinding to the leader's caller",
	)
	waiterResult := testutil.RequireReceive(
		t, waiter, testutil.AsyncWait, "waiter was not released by the panic",
	)
	require.ErrorIs(t, waiterResult.err, ErrCommitteeComputationAborted)
	require.Nil(t, waiterResult.committee)

	// The claim was released: the epoch is computable again.
	committee, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	require.Equal(t, uint64(10), committee.Size())
	require.Equal(t, 2, stake.callCount())
}

// The coalescing map is size-bounded like every other admission structure
// here: once committeeInFlightMaxEpochs distinct epochs are computing, a
// further distinct epoch is refused instead of admitted into unbounded
// concurrent work. The refusal is not memoized.
func TestVoteManagerCommitteeInFlightEpochsAreBounded(t *testing.T) {
	t.Parallel()

	params := newGatedParamsProvider()
	params.blockAll = true
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)
	t.Cleanup(params.releaseAll)

	leaders := make([]<-chan committeeCall, 0, committeeInFlightMaxEpochs)
	for i := range uint64(committeeInFlightMaxEpochs) {
		leaders = append(leaders, startCommitteeCall(fixture.mgr, 1000+i))
	}
	testutil.WaitForCondition(
		t,
		func() bool {
			return params.callCount() == committeeInFlightMaxEpochs
		},
		testutil.AsyncWait,
		"not every epoch reached the committee params provider",
	)

	_, err := fixture.mgr.CommitteeForEpoch(2000)
	require.ErrorIs(t, err, ErrCommitteeComputationBacklog)

	params.releaseAll()
	for i, leader := range leaders {
		got := testutil.RequireReceive(
			t, leader, testutil.AsyncWait, "in-flight leader did not return",
		)
		require.NoErrorf(t, got.err, "leader %d", i)
	}

	// Nothing was memoized for the refused epoch, and the backlog cleared,
	// so it is computable now.
	committee, err := fixture.mgr.CommitteeForEpoch(2000)
	require.NoError(t, err)
	require.Equal(t, uint64(10), committee.Size())
}

// A rollback landing while a committee computation is in flight must not have
// its memo clear undone by that computation completing afterwards: the
// in-flight result was derived from a stake snapshot the rollback may have
// invalidated. The value is still delivered to the callers waiting on it, and
// the next caller recomputes from the post-rollback snapshot.
func TestVoteManagerCommitteeRollbackDuringComputationIsNotMemoized(
	t *testing.T,
) {
	t.Parallel()

	params := newGatedParamsProvider()
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)

	leader := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireReceive(
		t,
		params.firstCall,
		testutil.AsyncWait,
		"leader did not reach the committee params provider",
	)
	waiter := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireNoReceive(
		t,
		params.extraCall,
		committeeCoalesceWindow,
		"the waiter started its own committee computation",
	)

	fixture.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.NewPoint(
			400,
			lcommon.NewBlake2b256([]byte("rollback")).Bytes(),
		),
	})
	params.releaseAll()

	leaderResult := testutil.RequireReceive(
		t, leader, testutil.AsyncWait, "leader did not return",
	)
	require.NoError(t, leaderResult.err)
	require.NotNil(t, leaderResult.committee)
	waiterResult := testutil.RequireReceive(
		t, waiter, testutil.AsyncWait, "waiter was not released",
	)
	require.NoError(t, waiterResult.err)
	require.Same(t, leaderResult.committee, waiterResult.committee)

	// Not memoized: the next caller recomputes rather than reading the
	// pre-rollback committee back out of the memo the rollback cleared.
	require.Equal(t, 1, fixture.stake.callCount())
	recomputed, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	require.Equal(
		t, 2, fixture.stake.callCount(),
		"a rollback must force recomputation, not be undone by an "+
			"in-flight computation completing after it",
	)
	require.NotSame(t, leaderResult.committee, recomputed)
}

// A leader still blocked in a provider when Stop returns must not leave its
// claim behind for the next lifecycle.
//
// Stop closes committeeStopCh, which releases the waiters that exist then, but
// the leader itself outlives the stop. If its claim stayed in the map, a caller
// arriving after the next Start would join a computation belonging to the
// previous lifecycle and park on the fresh stop channel until that leader
// returned -- or forever, since the provider read it is blocked in carries no
// deadline of its own.
func TestVoteManagerCommitteeClaimNotInheritedAcrossRestart(t *testing.T) {
	t.Parallel()

	params := newGatedParamsProvider()
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)
	t.Cleanup(params.releaseAll)

	leader := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireReceive(
		t,
		params.firstCall,
		testutil.AsyncWait,
		"leader did not reach the committee params provider",
	)

	// Stop while the leader is still blocked in the provider.
	require.NoError(t, fixture.mgr.Stop())
	require.False(
		t,
		committeeEpochClaimed(fixture.mgr, 5),
		"a stopped lifecycle must not retain the epoch's in-flight claim",
	)

	require.NoError(t, fixture.mgr.Start(context.Background()))
	t.Cleanup(func() { _ = fixture.mgr.Stop() })

	// The new lifecycle's caller must compute for itself. Joining the stopped
	// lifecycle's leader would mean no second provider call ever happens.
	next := startCommitteeCall(fixture.mgr, 5)
	testutil.RequireReceive(
		t,
		params.extraCall,
		testutil.AsyncWait,
		"the new lifecycle's caller joined the stopped lifecycle's computation instead of computing",
	)

	params.releaseAll()
	nextResult := testutil.RequireReceive(
		t, next, testutil.AsyncWait, "the new lifecycle's caller did not return",
	)
	require.NoError(t, nextResult.err)
	leaderResult := testutil.RequireReceive(
		t, leader, testutil.AsyncWait, "leader did not return after the stop",
	)
	require.NoError(t, leaderResult.err)

	// The stopped lifecycle's leader must not have installed its result as
	// the new lifecycle's memo. Clearing the claim stops a new caller
	// joining it; only the generation bump stops it installing.
	memo := committeeMemoEntry(fixture.mgr, 5)
	require.NotNil(
		t,
		memo,
		"the new lifecycle's own computation must be memoized",
	)
	require.Same(
		t,
		nextResult.committee,
		memo.committee,
		"the memo must hold the new lifecycle's committee, not the stopped leader's",
	)
}

// Timings taken from a block producer measured on a 1s-slot Leios network:
// the endorser block is in hand a median of one slot after the announcing
// ranking block's slot, but that ranking block only finishes applying a
// median of 32 slots later, because applying it is what waits on fetching
// the endorser block. The vote window is 10 slots wide.
const (
	headerArmingRbSlot        = 577
	headerArmingEbAcquiredAt  = headerArmingRbSlot + 1
	headerArmingRbAppliedAt   = headerArmingRbSlot + 32
	headerArmingVoteWindow    = 10
	headerArmingSeatedVoterId = 3
)

// newHeaderArmingFixture builds a fixture whose local pool is seated on the
// committee with a loaded signing key, with the vote window and wall-clock
// slot under the test's control.
func newHeaderArmingFixture(
	t *testing.T,
	slots *fakeSlotProvider,
	extra ...func(*managerFixture, *VoteManagerConfig),
) *managerFixture {
	t.Helper()
	opts := []func(*managerFixture, *VoteManagerConfig){
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = slots
			f.params.headerPeriod = time.Nanosecond
			f.params.votePeriod = 10 * time.Minute
		},
	}
	opts = append(opts, extra...)
	fixture := newManagerFixture(t, opts...)
	_, err := slots.SlotToTime(slots.CurrentOrTipSlot())
	require.NoError(t, err)
	member := fixture.members[headerArmingSeatedVoterId]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[headerArmingSeatedVoterId]
	require.NotNil(t, key)
	require.NoError(t, fixture.mgr.EnableVoting(poolKeyHash, key))
	return fixture
}

// publishHeaderAnnouncement delivers the announcement the way chainsync
// roll-forward does: from the ranking block's header, before the block body
// has been fetched or applied.
func publishHeaderAnnouncement(
	fixture *managerFixture,
	slot uint64,
	rbHash, ebHash lcommon.Blake2b256,
	seq uint64,
) {
	arrivedAt := time.Now()
	if slotTimes, ok := fixture.mgr.slotProvider.(SlotTimeProvider); ok {
		if slotStart, err := slotTimes.SlotToTime(slot); err == nil {
			arrivedAt = slotStart
		}
	}
	fixture.eventBus.Publish(
		chain.ChainHeaderEventType,
		event.NewEvent(
			chain.ChainHeaderEventType,
			chain.ChainHeaderAnnouncementEvent{
				Slot:      slot,
				RbHash:    rbHash,
				EbHash:    ebHash,
				Seq:       seq,
				ArrivedAt: arrivedAt,
			},
		),
	)
}

func observeOnTimeAnnouncement(
	t *testing.T,
	fixture *managerFixture,
	slot uint64,
	rbHash, ebHash lcommon.Blake2b256,
) {
	t.Helper()
	slotTimes, ok := fixture.mgr.slotProvider.(SlotTimeProvider)
	require.True(t, ok)
	arrivedAt, err := slotTimes.SlotToTime(slot)
	require.NoError(t, err)
	fixture.mgr.observeAnnouncement(slot, rbHash, ebHash, 0, arrivedAt)
}

// TestVoteManagerVotesFromHeaderArrivalBeforeRankingBlockApplies is the
// regression test for a seated committee member that never emitted a vote.
// The announcement was armed only when the announcing ranking block applied,
// which for an EB-announcing block is a median of 32 slots after its own
// slot -- outside the 10-slot vote window it is measured against. The
// announcement is in the header and available from chainsync roll-forward
// long before that.
func TestVoteManagerVotesFromHeaderArrivalBeforeRankingBlockApplies(
	t *testing.T,
) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingRbSlot}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))

	// The ranking block's header arrives from chainsync roll-forward at its
	// own slot. Its body has not been fetched, let alone applied.
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 1)

	// The announced endorser block is acquired one slot later.
	slots.setSlot(headerArmingEbAcquiredAt)
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)

	emittedEvent := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote emitted while the vote window is still open",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, emitted.Vote.AnnouncingRbHash)
	assert.Equal(
		t,
		uint64(headerArmingSeatedVoterId),
		emitted.Vote.VoterId,
	)
	require.NoError(t, VerifyVoteSignature(
		fixture.keys[headerArmingSeatedVoterId].PublicKey(),
		rbHash.Bytes(),
		emitted.Vote.VoteSignature,
	))

	// The announcing ranking block finally applies 32 slots later. By then
	// the vote window is long closed; the vote must already exist.
	slots.setSlot(headerArmingRbAppliedAt)
	fixture.mgr.ObserveAnnouncement(headerArmingRbSlot, rbHash, ebHash)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		300*time.Millisecond,
		"the post-apply backstop must not emit a second vote",
	)
	assert.Len(
		t,
		fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
			SlotNo:  headerArmingRbSlot,
			VoterId: headerArmingSeatedVoterId,
		}}),
		1,
		"exactly one vote for the announcement",
	)
}

func TestVoteManagerVotesOnlyForValidatedAnnouncement(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("shared-eb"))
	validatedRbHash := lcommon.NewBlake2b256([]byte("validated-rb"))
	otherRbHash := lcommon.NewBlake2b256([]byte("other-rb"))

	fixture.mgr.HandleValidatedEndorserBlock(
		headerArmingRbSlot,
		validatedRbHash,
		ebHash,
	)
	observeOnTimeAnnouncement(
		t,
		fixture,
		headerArmingRbSlot-1,
		otherRbHash,
		ebHash,
	)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		300*time.Millisecond,
		"vote for an announcement that was not semantically validated",
	)

	observeOnTimeAnnouncement(
		t,
		fixture,
		headerArmingRbSlot,
		validatedRbHash,
		ebHash,
	)
	emitted := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote for the validated announcement",
	)
	vote, ok := emitted.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, validatedRbHash, vote.Vote.AnnouncingRbHash)
}

func newCIP164TimingFixture(
	t *testing.T,
	base time.Time,
	currentSlot uint64,
) *managerFixture {
	t.Helper()
	slots := &fakeSlotProvider{
		slot:       currentSlot,
		originSlot: 600,
		originTime: base,
	}
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = slots
			f.params.headerPeriod = time.Second
			f.params.votePeriod = 4 * time.Second
		},
	)
	return fixture
}

func enableFixtureVoting(t *testing.T, fixture *managerFixture) {
	t.Helper()
	member := fixture.members[headerArmingSeatedVoterId]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	require.NoError(
		t,
		fixture.mgr.EnableVoting(
			poolKeyHash,
			fixture.keys[headerArmingSeatedVoterId],
		),
	)
}

func TestVoteManagerCIP164LocalVoteTiming(t *testing.T) {
	t.Parallel()

	t.Run("waits through equivocation detection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 601)
			rbHash := lcommon.NewBlake2b256([]byte("wait-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("wait-eb"))
			time.Sleep(time.Until(base.Add(time.Second)))
			fixture.mgr.observeAnnouncement(600, rbHash, ebHash, 1, base)
			fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)

			fixture.mgr.mu.Lock()
			record := fixture.mgr.announcements[rbHash]
			fixture.mgr.mu.Unlock()
			wait, _, reason, err := fixture.mgr.localVoteReadiness(rbHash, record)
			require.NoError(t, err)
			assert.Empty(t, reason)
			assert.Equal(t, 2*time.Second, wait)
		})
	})

	t.Run("rejects a header after L-hdr", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			enableFixtureVoting(t, fixture)
			rbHash := lcommon.NewBlake2b256([]byte("late-header-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("late-header-eb"))
			time.Sleep(time.Until(base.Add(3 * time.Second)))
			fixture.mgr.observeAnnouncement(
				600,
				rbHash,
				ebHash,
				1,
				base.Add(time.Second+time.Nanosecond),
			)
			fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)

			assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}))
		})
	})

	// Equivocation is one block producer issuing two headers for one slot,
	// so the replaced header's issuer decides whether the slot is
	// equivocal. A chain holds one header per slot, so the replaced header
	// is rolled back before the announcing one is admitted.
	for _, tc := range []struct {
		name           string
		replacedIssuer lcommon.PoolKeyHash
		wantVote       bool
	}{
		{
			name:           "rejects an equivocating RB slot",
			replacedIssuer: lcommon.PoolKeyHash{0x01},
		},
		{
			name:           "votes when another issuer shares the RB slot",
			replacedIssuer: lcommon.PoolKeyHash{0x02},
			wantVote:       true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := time.Now()
				fixture := newCIP164TimingFixture(t, base, 603)
				firstIssuer := lcommon.PoolKeyHash{0x01}
				firstRb := lcommon.NewBlake2b256([]byte("first-rb"))
				replacedRb := lcommon.NewBlake2b256([]byte("replaced-rb"))
				firstEb := lcommon.NewBlake2b256([]byte("first-eb"))
				time.Sleep(time.Until(base.Add(2 * time.Second)))
				fixture.mgr.handleChainHeaderObserved(
					chain.ChainHeaderObservedEvent{
						Slot:   600,
						RbHash: replacedRb,
						Issuer: tc.replacedIssuer,
						Seq:    1,
					},
				)
				fixture.mgr.handleChainHeaderInvalidation(
					chain.ChainHeaderInvalidationEvent{
						Point:    ocommon.Point{Slot: 599},
						RbHashes: []lcommon.Blake2b256{replacedRb},
						Reason:   chain.HeaderInvalidationRollback,
						Seq:      2,
					},
				)
				fixture.mgr.handleChainHeaderAnnouncement(
					chain.ChainHeaderAnnouncementEvent{
						Slot:      600,
						RbHash:    firstRb,
						EbHash:    firstEb,
						Issuer:    firstIssuer,
						Seq:       3,
						ArrivedAt: base,
					},
				)
				fixture.mgr.HandleValidatedEndorserBlock(600, firstRb, firstEb)
				enableFixtureVoting(t, fixture)
				time.Sleep(time.Until(base.Add(3 * time.Second)))

				fixture.mgr.mu.Lock()
				first := fixture.mgr.announcements[firstRb]
				lifecycle := fixture.mgr.lifecycle
				fixture.mgr.mu.Unlock()
				fixture.mgr.emitPrototypeVote(firstRb, first, lifecycle)

				votes := fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
					SlotNo: 600, VoterId: headerArmingSeatedVoterId,
				}})
				if tc.wantVote {
					assert.Len(t, votes, 1)
					return
				}
				assert.Empty(t, votes)
			})
		})
	}

	t.Run("uses the protocol vote deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 607)
			enableFixtureVoting(t, fixture)
			rbHash := lcommon.NewBlake2b256([]byte("deadline-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("deadline-eb"))
			time.Sleep(time.Until(base.Add(7 * time.Second)))
			fixture.mgr.observeAnnouncement(600, rbHash, ebHash, 1, base)
			fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)

			assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}))
		})
	})

	t.Run("rechecks the deadline after signing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			enableFixtureVoting(t, fixture)
			rbHash := lcommon.NewBlake2b256([]byte("signing-deadline-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("signing-deadline-eb"))
			time.Sleep(time.Until(base.Add(3 * time.Second)))
			m := fixture.mgr
			m.observeAnnouncement(600, rbHash, ebHash, 1, base)
			m.localEmissionMu.Lock()
			defer m.localEmissionMu.Unlock()
			commit := stageValidatedVote(t, m, 600, rbHash, ebHash)
			time.Sleep(time.Until(base.Add(7 * time.Second)))
			commit()

			assert.Empty(t, m.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}))
		})
	})

	// Two pools elected in one slot is a slot battle, not equivocation, so
	// the slot alone cannot say which header is the latest RB: the
	// announcing header must be that header itself.
	t.Run("rejects a same-slot announcement that is no longer the latest RB", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			announcingRb := lcommon.NewBlake2b256([]byte("same-slot-announcing-rb"))
			announcedEb := lcommon.NewBlake2b256([]byte("same-slot-announced-eb"))
			time.Sleep(time.Until(base.Add(2 * time.Second)))
			fixture.mgr.handleChainHeaderAnnouncement(
				chain.ChainHeaderAnnouncementEvent{
					Slot:      600,
					RbHash:    announcingRb,
					EbHash:    announcedEb,
					Issuer:    lcommon.PoolKeyHash{0x01},
					Seq:       1,
					ArrivedAt: base,
				},
			)
			fixture.mgr.handleChainHeaderObserved(chain.ChainHeaderObservedEvent{
				Slot:   600,
				RbHash: lcommon.NewBlake2b256([]byte("same-slot-latest-rb")),
				Issuer: lcommon.PoolKeyHash{0x02},
				Seq:    2,
			})
			fixture.mgr.HandleValidatedEndorserBlock(600, announcingRb, announcedEb)
			enableFixtureVoting(t, fixture)
			time.Sleep(time.Until(base.Add(3 * time.Second)))

			fixture.mgr.mu.Lock()
			record := fixture.mgr.announcements[announcingRb]
			lifecycle := fixture.mgr.lifecycle
			fixture.mgr.mu.Unlock()
			_, _, reason, err := fixture.mgr.localVoteReadiness(announcingRb, record)
			require.NoError(t, err)
			assert.Equal(t, voteNotEmittedNotLatestRb, reason)
			fixture.mgr.emitPrototypeVote(announcingRb, record, lifecycle)

			assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}))
		})
	})

	t.Run("rechecks the latest RB after signing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			enableFixtureVoting(t, fixture)
			rbHash := lcommon.NewBlake2b256([]byte("signing-latest-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("signing-latest-eb"))
			time.Sleep(time.Until(base.Add(3 * time.Second)))
			m := fixture.mgr
			m.handleChainHeaderAnnouncement(
				chain.ChainHeaderAnnouncementEvent{
					Slot:      600,
					RbHash:    rbHash,
					EbHash:    ebHash,
					Issuer:    lcommon.PoolKeyHash{0x01},
					Seq:       1,
					ArrivedAt: base,
				},
			)
			m.localEmissionMu.Lock()
			defer m.localEmissionMu.Unlock()
			commit := stageValidatedVote(t, m, 600, rbHash, ebHash)
			m.handleChainHeaderObserved(chain.ChainHeaderObservedEvent{
				Slot:   600,
				RbHash: lcommon.NewBlake2b256([]byte("signing-same-slot-rb")),
				Issuer: lcommon.PoolKeyHash{0x02},
				Seq:    2,
			})
			commit()

			assert.Empty(t, m.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}))
		})
	})

	t.Run("votes only when the announcement is the latest RB", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 604)
			oldRb := lcommon.NewBlake2b256([]byte("old-rb"))
			oldEb := lcommon.NewBlake2b256([]byte("old-eb"))
			time.Sleep(time.Until(base.Add(2 * time.Second)))
			fixture.mgr.observeAnnouncement(600, oldRb, oldEb, 1, base)
			fixture.mgr.handleChainHeaderObserved(chain.ChainHeaderObservedEvent{
				Slot: 601,
				Seq:  2,
			})
			fixture.mgr.HandleValidatedEndorserBlock(600, oldRb, oldEb)
			enableFixtureVoting(t, fixture)
			time.Sleep(time.Until(base.Add(4 * time.Second)))

			fixture.mgr.mu.Lock()
			oldRecord := fixture.mgr.announcements[oldRb]
			lifecycle := fixture.mgr.lifecycle
			fixture.mgr.mu.Unlock()
			fixture.mgr.emitPrototypeVote(oldRb, oldRecord, lifecycle)

			assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}))
		})
	})
}

// TestVoteManagerHeaderAndApplyArmingDoNotDoubleVote pins the idempotency of
// arming the same announcement twice. Both observations happen while the vote
// window is open, so only the per-ranking-block dedup can prevent the second
// vote.
func TestVoteManagerHeaderAndApplyArmingDoNotDoubleVote(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))

	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 1)
	testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote emitted from the header path",
	)

	// The apply path observes the same announcement, still inside the vote
	// window, and both an EB re-acquisition and a repeated header
	// observation land on top of it.
	fixture.mgr.ObserveAnnouncement(headerArmingRbSlot, rbHash, ebHash)
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 2)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		500*time.Millisecond,
		"no duplicate vote for an announcement already voted on",
	)
	assert.Len(
		t,
		fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
			SlotNo:  headerArmingRbSlot,
			VoterId: headerArmingSeatedVoterId,
		}}),
		1,
		"exactly one vote for the announcement",
	)
}

// TestVoteManagerRolledBackHeaderAnnouncementDoesNotVote covers the risk
// header arming introduces: the announcing ranking block is not applied and
// may never be. If it is rolled away before the endorser block is acquired,
// no vote may be emitted for it.
func TestVoteManagerRolledBackHeaderAnnouncementDoesNotVote(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))

	// Arm from the header. ObserveAnnouncement is the entrypoint the header
	// event handler calls; using it directly keeps the rollback ordering
	// below deterministic.
	fixture.mgr.ObserveAnnouncement(headerArmingRbSlot, rbHash, ebHash)

	// A peer vote above the rollback point gives the test an observable
	// signal for the rollback having been processed.
	require.NoError(t, fixture.mgr.HandleLegacyVote(
		"conn-a",
		fixture.makeVote(t, 1, headerArmingRbSlot, ebHash),
	))
	fixture.eventBus.Publish(
		chain.ChainUpdateEventType,
		event.NewEvent(
			chain.ChainUpdateEventType,
			chain.ChainRollbackEvent{
				Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
			},
		),
	)
	testutil.WaitForCondition(t, func() bool {
		return len(fixture.retainedVotes([]lcommon.LeiosVoteId{{
			SlotNo: headerArmingRbSlot, VoterId: 1,
		}})) == 0
	}, testutil.AsyncWait, "rollback pruned state above the rollback point")

	// The endorser block arrives after the rollback. The announcement it
	// would have satisfied is gone, so nothing is emitted.
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		500*time.Millisecond,
		"no vote for an announcement rolled off our chain",
	)
	assert.Empty(
		t,
		fixture.retainedVotes([]lcommon.LeiosVoteId{{
			SlotNo:  headerArmingRbSlot,
			VoterId: headerArmingSeatedVoterId,
		}}),
	)
}

func TestVoteManagerValidationDeadlineDeclineIsCounted(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	slots := &fakeSlotProvider{slot: 1000}
	fixture := newHeaderArmingFixture(
		t,
		slots,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.PromRegistry = reg
			f.params.headerPeriod = time.Nanosecond
			f.params.votePeriod = 2 * time.Second
		},
	)

	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	// An announcement whose ranking block slot is far behind the wall clock,
	// exactly what the apply-driven path used to hand the emitter.
	staleSlot := uint64(1000 - headerArmingVoteWindow - 100)
	slotStart, err := slots.SlotToTime(staleSlot)
	require.NoError(t, err)
	fixture.mgr.observeAnnouncement(staleSlot, rbHash, ebHash, 1, slotStart)
	fixture.mgr.HandleValidatedEndorserBlock(staleSlot, rbHash, ebHash)

	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo:  staleSlot,
		VoterId: headerArmingSeatedVoterId,
	}}))
	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			fixture.mgr.metrics.votesNotEmittedTotal.WithLabelValues(
				voteNotEmittedValidationDeadline,
			),
		),
		"validation-deadline decline is counted",
	)
}

func TestVoteManagerTimingDeclinePrecedesCommitteeLookup(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	slots := &fakeSlotProvider{slot: 1000}
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = slots
			cfg.PromRegistry = reg
			f.params.headerPeriod = time.Nanosecond
			f.params.votePeriod = 2 * time.Second
			f.registeredKeys[testPoolHash(99)] = registeredVoteKey(t, f.keys[headerArmingSeatedVoterId])
		},
	)
	var poolHash lcommon.PoolKeyHash
	decoded, err := hex.DecodeString(testPoolHash(99))
	require.NoError(t, err)
	copy(poolHash[:], decoded)
	require.NoError(
		t,
		fixture.mgr.EnableVoting(
			poolHash,
			fixture.keys[headerArmingSeatedVoterId],
		),
	)

	ebHash := lcommon.NewBlake2b256([]byte("unseated-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("unseated-rb"))
	staleSlot := uint64(1000 - headerArmingVoteWindow - 100)
	slotStart, err := slots.SlotToTime(staleSlot)
	require.NoError(t, err)
	fixture.mgr.observeAnnouncement(staleSlot, rbHash, ebHash, 1, slotStart)
	fixture.mgr.HandleValidatedEndorserBlock(staleSlot, rbHash, ebHash)

	assert.Equal(t, float64(0), promtestutil.ToFloat64(
		fixture.mgr.metrics.votesNotEmittedTotal.WithLabelValues(
			voteNotEmittedNotSeated,
		),
	))
	assert.Equal(t, float64(1), promtestutil.ToFloat64(
		fixture.mgr.metrics.votesNotEmittedTotal.WithLabelValues(
			voteNotEmittedValidationDeadline,
		),
	))
}

// TestVoteManagerVotesNotEmittedCountsMissingKey pins a second reason label so
// the counter is usable to tell "not configured" apart from "too late".
func TestVoteManagerVotesNotEmittedCountsMissingKey(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = slots
			cfg.PromRegistry = reg
		},
	)
	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(headerArmingRbSlot, rbHash, ebHash)
	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			fixture.mgr.metrics.votesNotEmittedTotal.WithLabelValues(
				voteNotEmittedNoKey,
			),
		),
	)
}

// publishHeaderInvalidation delivers the counterpart signal: queued headers
// above point left the chain without becoming blocks.
func publishHeaderInvalidation(
	fixture *managerFixture,
	slot uint64,
	reason string,
	seq uint64,
) {
	publishHeaderInvalidationNaming(fixture, slot, reason, seq, nil)
}

// publishHeaderInvalidationNaming is publishHeaderInvalidation for a discard
// the point cannot describe, where the chain grew past the dropped headers and
// they are named individually instead.
func publishHeaderInvalidationNaming(
	fixture *managerFixture,
	slot uint64,
	reason string,
	seq uint64,
	rbHashes []lcommon.Blake2b256,
) {
	fixture.eventBus.Publish(
		chain.ChainHeaderEventType,
		event.NewEvent(
			chain.ChainHeaderEventType,
			chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.Point{Slot: slot},
				RbHashes: rbHashes,
				Reason:   reason,
				Seq:      seq,
			},
		),
	)
}

// TestVoteManagerInvalidatedHeaderAnnouncementDoesNotVote is the ordering
// regression test. The chain rolls back and then re-queues the peer's fork
// headers, so an announcement and the invalidation that voids it are produced
// back to back. They ride one event type precisely so the manager cannot
// observe them out of order: here the announcement is armed first and the
// invalidation follows, and the endorser block arriving afterwards must not
// produce a vote for a ranking block that is no longer on our chain.
func TestVoteManagerInvalidatedHeaderAnnouncementDoesNotVote(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
		fixture := newHeaderArmingFixture(t, slots)
		subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
		defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

		ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
		rbHash := lcommon.NewBlake2b256([]byte("orphaned-rb"))

		publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 1)
		publishHeaderInvalidation(
			fixture,
			headerArmingRbSlot-1,
			chain.HeaderInvalidationRollback,
			2,
		)
		// Let the manager drain both queued events before delivering the EB.
		synctest.Wait()

		fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
		testutil.RequireNoReceive(
			t,
			emittedCh,
			500*time.Millisecond,
			"no vote for an announcement the chain invalidated",
		)
		assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
			SlotNo:  headerArmingRbSlot,
			VoterId: headerArmingSeatedVoterId,
		}}))
		fixture.mgr.mu.Lock()
		defer fixture.mgr.mu.Unlock()
		assert.NotContains(t, fixture.mgr.announcements, rbHash)
	})
}

// TestVoteManagerLateRollbackDoesNotDropRearmedAnnouncement is the other half
// of the same hazard. chain.update and the header stream are delivered on
// independent channels, so the ChainRollbackEvent for a fork resolution can
// arrive after the header stream has already replayed the winning fork's
// headers. Pruning announcements on that late rollback would delete the
// replacement chain's announcement and put the node back to not voting.
func TestVoteManagerLateRollbackDoesNotDropRearmedAnnouncement(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("replacement-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("replacement-rb"))

	// Chain-mutation order: roll back to S-1, then admit the replacement
	// chain's announcing header at S.
	publishHeaderInvalidation(
		fixture,
		headerArmingRbSlot-1,
		chain.HeaderInvalidationRollback,
		7,
	)
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 8)
	waitForAnnouncement(t, fixture, rbHash)

	// The matching rollback finally arrives on chain.update, carrying the
	// sequence number of the mutation the header stream already moved past.
	fixture.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
		Seq:   7,
	})

	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
	emitted := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote for the replacement chain's announcement",
	)
	vote, ok := emitted.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, vote.Vote.AnnouncingRbHash)
}

// TestVoteManagerUnsequencedRollbackStillPrunes keeps the pre-existing
// contract for a rollback that did not come from the chain's sequencer: with
// no sequence number there is nothing to supersede it, so it prunes as before.
func TestVoteManagerUnsequencedRollbackStillPrunes(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("orphaned-rb"))
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 4)
	waitForAnnouncement(t, fixture, rbHash)

	fixture.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
	})
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		500*time.Millisecond,
		"an unsequenced rollback still prunes announcements",
	)
}

// TestVoteManagerHeaderStreamRecoversFromClosedChannel covers the header
// stream closing under the event loop. It is ordering-critical and the only
// thing that arms a vote inside the window, so losing it silently would put
// the node back to never voting. The loop must keep serving chain events and
// re-arm header delivery instead of exiting.
func TestVoteManagerHeaderStreamRecoversFromClosedChannel(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(
		t,
		slots,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.PromRegistry = reg
		},
	)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	// Close the manager's header subscription out from under the loop,
	// exactly as a bus-side detach would.
	fixture.mgr.mu.Lock()
	var headerSubId event.EventSubscriberId
	for _, sub := range fixture.mgr.subs {
		if sub.eventType == chain.ChainHeaderEventType {
			headerSubId = sub.id
		}
	}
	fixture.mgr.mu.Unlock()
	require.NotZero(t, headerSubId)
	fixture.eventBus.Unsubscribe(chain.ChainHeaderEventType, headerSubId)

	testutil.WaitForCondition(t, func() bool {
		return promtestutil.ToFloat64(
			fixture.mgr.metrics.headerStreamResubscribeTotal,
		) == 1
	}, testutil.AsyncWait, "header stream resubscribed")

	// The replacement subscription arms announcements again.
	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 3)
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
	emitted := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote emitted after the header stream was recovered",
	)
	vote, ok := emitted.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, vote.Vote.AnnouncingRbHash)
}

// waitForAnnouncement blocks until the manager inserts the announcement.
// The latest ranking block is recorded before epoch resolution and the
// separate critical section that inserts the announcement itself.
func waitForAnnouncement(
	t *testing.T,
	fixture *managerFixture,
	rbHash lcommon.Blake2b256,
) {
	t.Helper()
	testutil.WaitForCondition(t, func() bool {
		fixture.mgr.mu.Lock()
		defer fixture.mgr.mu.Unlock()
		_, ok := fixture.mgr.announcements[rbHash]
		return ok
	}, testutil.AsyncWait, "announcement record present")
}

// armAndVote drives one announcement from header arrival to an emitted local
// vote and returns the emitted event, so the tests below start from a node
// that has genuinely voted rather than from hand-placed state.
func armAndVote(
	t *testing.T,
	fixture *managerFixture,
	emittedCh <-chan event.Event,
	slot uint64,
	rbHash, ebHash lcommon.Blake2b256,
	seq uint64,
) VoteEmittedEvent {
	t.Helper()
	publishHeaderAnnouncement(fixture, slot, rbHash, ebHash, seq)
	waitForAnnouncement(t, fixture, rbHash)
	fixture.mgr.HandleValidatedEndorserBlock(slot, rbHash, ebHash)
	emitted := testutil.RequireReceive(
		t, emittedCh, testutil.AsyncWait, "local vote emitted",
	)
	vote, ok := emitted.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, vote.Vote.AnnouncingRbHash)
	return vote
}

// TestVoteManagerLateRollbackKeepsReplacementVoteAndTally is the second half of
// the cross-stream ordering hazard. Protecting only the announcement is not
// enough: the vote, its tally, its dedup record and the acquired endorser
// block are all keyed by slot, and the replacement chain occupies the same
// slot, so a late rollback would erase a vote this node had already emitted
// correctly -- and, because the announcement survives and is marked voted,
// never re-emit it.
func TestVoteManagerLateRollbackKeepsReplacementVoteAndTally(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("replacement-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("replacement-rb"))

	// Chain-mutation order: roll back to S-1 (seq 7), then admit the
	// replacement chain's announcing header at S (seq 8), which this node
	// votes on.
	publishHeaderInvalidation(
		fixture,
		headerArmingRbSlot-1,
		chain.HeaderInvalidationRollback,
		7,
	)
	armAndVote(
		t, fixture, emittedCh, headerArmingRbSlot, rbHash, ebHash, 8,
	)
	voteId := lcommon.LeiosVoteId{
		SlotNo:  headerArmingRbSlot,
		VoterId: headerArmingSeatedVoterId,
	}
	require.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}), 1)

	// The matching rollback finally arrives on chain.update, carrying the
	// sequence number of the mutation the header stream already moved past.
	fixture.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
		Seq:   7,
	})

	assert.Len(
		t,
		fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}),
		1,
		"the replacement chain's vote survives a superseded rollback",
	)
	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.Contains(t, fixture.mgr.announcements, rbHash)
	assert.Contains(t, fixture.mgr.voteRecords, voteId)
	assert.Contains(t, fixture.mgr.acquiredEbs, ebHash)
	var tallied bool
	for key := range fixture.mgr.tallies {
		if key.announcingRbHash == rbHash {
			tallied = true
		}
	}
	assert.True(t, tallied, "the replacement chain's tally survives")
}

// TestVoteManagerLateRollbackStillPrunesAbandonedChainState is the guard's
// other side: state belonging to the chain the rollback abandons must still be
// removed, even while the replacement chain's state at the same slot is
// protected.
func TestVoteManagerLateRollbackStillPrunesAbandonedChainState(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)

	abandonedRb := lcommon.NewBlake2b256([]byte("abandoned-rb"))
	abandonedEb := lcommon.NewBlake2b256([]byte("abandoned-eb"))
	replacementRb := lcommon.NewBlake2b256([]byte("replacement-rb"))
	replacementEb := lcommon.NewBlake2b256([]byte("replacement-eb"))

	// Armed before the rollback (seq 3) and after it (seq 9), both above
	// the rollback point.
	publishHeaderAnnouncement(
		fixture, headerArmingRbSlot, abandonedRb, abandonedEb, 3,
	)
	publishHeaderAnnouncement(
		fixture, headerArmingRbSlot, replacementRb, replacementEb, 9,
	)
	waitForAnnouncement(t, fixture, abandonedRb)
	waitForAnnouncement(t, fixture, replacementRb)

	fixture.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
		Seq:   7,
	})

	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.NotContains(
		t,
		fixture.mgr.announcements,
		abandonedRb,
		"an announcement armed before the rollback is still pruned",
	)
	assert.Contains(
		t,
		fixture.mgr.announcements,
		replacementRb,
		"an announcement armed after the rollback is protected",
	)
}

// Header cleanup drops fork-specific serving and tally state while local
// signing history still forbids a second vote in the abandoned election.
func TestVoteManagerInvalidationPreservesLocalSigningHistory(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	orphanRb := lcommon.NewBlake2b256([]byte("orphan-rb"))
	orphanEb := lcommon.NewBlake2b256([]byte("orphan-eb"))
	voteId := lcommon.LeiosVoteId{
		SlotNo:  headerArmingRbSlot,
		VoterId: headerArmingSeatedVoterId,
	}

	armAndVote(
		t, fixture, emittedCh, headerArmingRbSlot, orphanRb, orphanEb, 1,
	)
	require.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}), 1)

	// The queue holding that header is discarded.
	publishHeaderInvalidation(
		fixture,
		headerArmingRbSlot-1,
		chain.HeaderInvalidationQueueCleared,
		2,
	)
	testutil.WaitForCondition(t, func() bool {
		return len(
			fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}),
		) == 0
	}, testutil.AsyncWait, "the vote derived from the cleared header is dropped")

	fixture.mgr.mu.Lock()
	assert.NotContains(t, fixture.mgr.announcements, orphanRb)
	assert.NotContains(t, fixture.mgr.votedAnnouncements, orphanRb)
	assert.NotContains(t, fixture.mgr.voteRecords, voteId)
	assert.NotContains(t, fixture.mgr.acquiredEbs, orphanEb)
	assert.Empty(t, fixture.mgr.tallies)
	fixture.mgr.mu.Unlock()

	replacementRb := lcommon.NewBlake2b256([]byte("replacement-rb"))
	replacementEb := lcommon.NewBlake2b256([]byte("replacement-eb"))
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, replacementRb, replacementEb, 3)
	waitForAnnouncement(t, fixture, replacementRb)
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, replacementRb, replacementEb)
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}))
}

// TestVoteManagerInvalidationKeepsUnrelatedAnnouncementState pins that the
// derived-state cleanup is keyed by announcing ranking block, not swept by
// slot: an announcement the invalidation does not cover keeps its own vote,
// tally, dedup record and acquired endorser block.
func TestVoteManagerInvalidationKeepsUnrelatedAnnouncementState(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	// Below the invalidation point: survives.
	keptRb := lcommon.NewBlake2b256([]byte("kept-rb"))
	keptEb := lcommon.NewBlake2b256([]byte("kept-eb"))
	keptSlot := uint64(headerArmingRbSlot - 5)
	armAndVote(t, fixture, emittedCh, keptSlot, keptRb, keptEb, 1)
	keptVoteId := lcommon.LeiosVoteId{
		SlotNo:  keptSlot,
		VoterId: headerArmingSeatedVoterId,
	}

	// Above the invalidation point: dropped, along with everything derived
	// from it.
	orphanRb := lcommon.NewBlake2b256([]byte("orphan-rb"))
	orphanEb := lcommon.NewBlake2b256([]byte("orphan-eb"))
	armAndVote(
		t, fixture, emittedCh, headerArmingRbSlot, orphanRb, orphanEb, 2,
	)
	orphanVoteId := lcommon.LeiosVoteId{
		SlotNo:  headerArmingRbSlot,
		VoterId: headerArmingSeatedVoterId,
	}
	require.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{
		keptVoteId, orphanVoteId,
	}), 2)

	publishHeaderInvalidation(
		fixture,
		headerArmingRbSlot-1,
		chain.HeaderInvalidationRollback,
		3,
	)
	testutil.WaitForCondition(t, func() bool {
		return len(fixture.mgr.VotesByIds(
			[]lcommon.LeiosVoteId{orphanVoteId},
		)) == 0
	}, testutil.AsyncWait, "the invalidated announcement's vote is dropped")

	assert.Len(
		t,
		fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{keptVoteId}),
		1,
		"an announcement the invalidation does not cover keeps its vote",
	)
	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.Contains(t, fixture.mgr.announcements, keptRb)
	assert.Contains(t, fixture.mgr.voteRecords, keptVoteId)
	assert.Contains(t, fixture.mgr.acquiredEbs, keptEb)
	assert.NotContains(t, fixture.mgr.announcements, orphanRb)
	assert.NotContains(t, fixture.mgr.voteRecords, orphanVoteId)
	assert.NotContains(t, fixture.mgr.acquiredEbs, orphanEb)
	var keptTally, orphanTally bool
	for key := range fixture.mgr.tallies {
		switch key.announcingRbHash {
		case keptRb:
			keptTally = true
		case orphanRb:
			orphanTally = true
		}
	}
	assert.True(t, keptTally, "the surviving announcement keeps its tally")
	assert.False(t, orphanTally, "the invalidated announcement's tally is gone")
}

// TestVoteManagerRollbackDeliveredBeforeHeaderStreamIsSafe answers the
// remaining two-channel case directly. chain.update and chain.header are still
// separate subscriptions, so the event loop's select can process a rollback
// before header events that the chain produced earlier. That inversion is now
// harmless rather than prevented: the rollback's own invalidation rides the
// header stream behind the announcement it voids, so the authoritative removal
// still happens in chain-mutation order, and the rollback's slot sweep is
// sequence-guarded so it cannot delete anything the header stream armed later.
func TestVoteManagerRollbackDeliveredBeforeHeaderStreamIsSafe(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
		fixture := newHeaderArmingFixture(t, slots)
		subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
		defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

		ebHash := lcommon.NewBlake2b256([]byte("orphan-eb"))
		rbHash := lcommon.NewBlake2b256([]byte("orphan-rb"))

		// Chain-mutation order is: announcing header admitted (seq 3), then
		// rolled back (seq 4). The rollback wins the race to the manager and is
		// applied before either header event.
		fixture.mgr.handleRollback(chain.ChainRollbackEvent{
			Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
			Seq:   4,
		})

		// The header stream then delivers both events, still in order.
		publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 3)
		publishHeaderInvalidation(
			fixture,
			headerArmingRbSlot-1,
			chain.HeaderInvalidationRollback,
			4,
		)
		synctest.Wait()

		fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)
		testutil.RequireNoReceive(
			t,
			emittedCh,
			500*time.Millisecond,
			"no vote for a header the rollback removed, whatever order the two streams arrived in",
		)
		fixture.mgr.mu.Lock()
		defer fixture.mgr.mu.Unlock()
		assert.NotContains(t, fixture.mgr.announcements, rbHash)
	})
}

// TestVoteManagerLocalBlockInvalidationDropsNamedAnnouncement covers the
// discard a locally forged block causes. The chain grows rather than shrinks,
// so the discarded peer header can sit at or below the new tip and the point
// alone cannot name it -- the invalidation names it explicitly. Without this,
// a producer that admits an announcing header and then forges on the same
// parent keeps that announcement armed and votes for a ranking block that is
// not on its chain, leaving the vote id occupied by an abandoned fork.
func TestVoteManagerLocalBlockInvalidationDropsNamedAnnouncement(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	peerRb := lcommon.NewBlake2b256([]byte("peer-rb"))
	peerEb := lcommon.NewBlake2b256([]byte("peer-eb"))
	voteId := lcommon.LeiosVoteId{
		SlotNo:  headerArmingRbSlot,
		VoterId: headerArmingSeatedVoterId,
	}
	armAndVote(
		t, fixture, emittedCh, headerArmingRbSlot, peerRb, peerEb, 1,
	)
	require.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}), 1)

	// The locally forged block lands at a HIGHER slot than the discarded
	// peer header, so a point-based rule would keep the announcement.
	publishHeaderInvalidationNaming(
		fixture,
		headerArmingRbSlot+10,
		chain.HeaderInvalidationLocalBlock,
		2,
		[]lcommon.Blake2b256{peerRb},
	)
	testutil.WaitForCondition(t, func() bool {
		return len(
			fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}),
		) == 0
	}, testutil.AsyncWait, "the discarded header's vote is dropped")

	fixture.mgr.mu.Lock()
	assert.NotContains(t, fixture.mgr.announcements, peerRb)
	assert.NotContains(t, fixture.mgr.votedAnnouncements, peerRb)
	assert.NotContains(t, fixture.mgr.voteRecords, voteId)
	assert.NotContains(t, fixture.mgr.acquiredEbs, peerEb)
	assert.Empty(t, fixture.mgr.tallies)
	fixture.mgr.mu.Unlock()

	localRb := lcommon.NewBlake2b256([]byte("local-rb"))
	localEb := lcommon.NewBlake2b256([]byte("local-eb"))
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, localRb, localEb, 3)
	waitForAnnouncement(t, fixture, localRb)
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, localRb, localEb)
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}))
}

// TestVoteManagerLocalBlockInvalidationKeepsUnnamedAnnouncements pins that a
// named-header invalidation drops only what it names. The forged block's own
// announcement, and any other header still on the chain, must survive -- the
// producer must not invalidate its own vote.
func TestVoteManagerLocalBlockInvalidationKeepsUnnamedAnnouncements(
	t *testing.T,
) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	discardedRb := lcommon.NewBlake2b256([]byte("discarded-rb"))
	discardedEb := lcommon.NewBlake2b256([]byte("discarded-eb"))
	keptRb := lcommon.NewBlake2b256([]byte("kept-rb"))
	keptEb := lcommon.NewBlake2b256([]byte("kept-eb"))
	keptSlot := uint64(headerArmingRbSlot - 5)

	armAndVote(t, fixture, emittedCh, keptSlot, keptRb, keptEb, 1)
	armAndVote(
		t, fixture, emittedCh, headerArmingRbSlot, discardedRb, discardedEb, 2,
	)
	keptVoteId := lcommon.LeiosVoteId{
		SlotNo:  keptSlot,
		VoterId: headerArmingSeatedVoterId,
	}

	// Point is above both announcements, so only the naming saves the one
	// that is still on the chain.
	publishHeaderInvalidationNaming(
		fixture,
		headerArmingRbSlot+10,
		chain.HeaderInvalidationLocalBlock,
		3,
		[]lcommon.Blake2b256{discardedRb},
	)
	testutil.WaitForCondition(t, func() bool {
		fixture.mgr.mu.Lock()
		defer fixture.mgr.mu.Unlock()
		_, still := fixture.mgr.announcements[discardedRb]
		return !still
	}, testutil.AsyncWait, "named announcement dropped")

	assert.Len(
		t,
		fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{keptVoteId}),
		1,
		"an announcement the invalidation does not name keeps its vote",
	)
	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.Contains(t, fixture.mgr.announcements, keptRb)
	assert.Contains(t, fixture.mgr.voteRecords, keptVoteId)
	assert.Contains(t, fixture.mgr.acquiredEbs, keptEb)
}

// A locally forged replacement must not induce a second local vote in the
// same election, even after the competing header's serving state is removed.
func TestVoteManagerSameSlotLocalForgeDoesNotRevote(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	fixture := newHeaderArmingFixture(t, slots)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)

	peerRb := lcommon.NewBlake2b256([]byte("peer-rb"))
	peerEb := lcommon.NewBlake2b256([]byte("peer-eb"))
	localRb := lcommon.NewBlake2b256([]byte("local-rb"))
	localEb := lcommon.NewBlake2b256([]byte("local-eb"))
	voteId := lcommon.LeiosVoteId{
		SlotNo:  headerArmingRbSlot,
		VoterId: headerArmingSeatedVoterId,
	}

	// The peer's header wins first and takes the vote id.
	peerVote := armAndVote(
		t, fixture, emittedCh, headerArmingRbSlot, peerRb, peerEb, 1,
	)
	assert.Equal(t, peerRb, peerVote.Vote.AnnouncingRbHash)
	require.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}), 1)

	// The local block's endorser block is already in hand when it is forged.
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, localRb, localEb)

	// The apply-driven backstop arms the forged block first, while the id is
	// still held by the peer vote. The attempt is rejected, but it must not
	// mark the announcement as voted.
	observeOnTimeAnnouncement(
		t, fixture, headerArmingRbSlot, localRb, localEb,
	)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		300*time.Millisecond,
		"the vote id is still held by the peer vote",
	)

	// Chain-mutation order on the header stream: the invalidation naming the
	// discarded peer header, then the forged block's own announcement.
	publishHeaderInvalidationNaming(
		fixture,
		headerArmingRbSlot,
		chain.HeaderInvalidationLocalBlock,
		2,
		[]lcommon.Blake2b256{peerRb},
	)
	publishHeaderAnnouncement(
		fixture, headerArmingRbSlot, localRb, localEb, 3,
	)

	testutil.WaitForCondition(t, func() bool {
		fixture.mgr.mu.Lock()
		defer fixture.mgr.mu.Unlock()
		return fixture.mgr.latestRbSeq >= 3
	}, testutil.AsyncWait, "replacement announcement follows invalidation")
	testutil.RequireNoReceive(
		t, emittedCh, 300*time.Millisecond,
		"an emitted vote cannot be contradicted by a local replacement",
	)
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteId}))
	assert.Empty(t, fixture.retainedVotes([]lcommon.LeiosVoteId{voteId}))

	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.NotContains(t, fixture.mgr.announcements, peerRb)
	assert.NotContains(t, fixture.mgr.acquiredEbs, peerEb)
	assert.Contains(t, fixture.mgr.announcements, localRb)
	assert.NotContains(t, fixture.mgr.votedAnnouncements, localRb)
	for key := range fixture.mgr.tallies {
		assert.NotEqual(
			t,
			peerRb,
			key.announcingRbHash,
			"the discarded peer announcement's tally is gone",
		)
	}
}

// TestReplacementHeaderSubscriptionIsUndoneWhenStopWins is the regression test
// for the header-stream resubscribe racing Stop.
//
// replaceHeaderStream checks the lifecycle, releases m.mu to subscribe, then
// takes it again to record the subscription. A Stop landing in that gap has
// already snapshotted and unsubscribed m.subs, which cannot contain the id
// being created, so recording it afterwards left a subscriber that no
// goroutine drains -- the event loop is on its way out. The header stream uses
// SubscriberBackpressureBlock precisely so the bus will not drop its events
// under load, so the orphan is not harmless: the next publisher on this event
// type blocks on it rather than having its event dropped, which stalls whoever
// is publishing chain header lifecycle events.
//
// The interleaving is reproduced exactly rather than by racing goroutines: the
// subscription is created, then Stop runs to completion, then the registration
// step is invoked -- which is the ordering the bug requires.
func TestReplacementHeaderSubscriptionIsUndoneWhenStopWins(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	mgr := fixture.mgr
	require.NoError(t, mgr.Start(context.Background()))

	// The replacement subscription, created while the manager was still
	// running, as replaceHeaderStream creates it.
	subId, ch := mgr.subscribeHeaderStream()
	require.NotNil(t, ch)

	// Stop wins the race. It unsubscribes the subscriptions recorded in
	// m.subs, which cannot include the one just created.
	require.NoError(t, mgr.Stop())
	require.True(
		t,
		fixture.eventBus.HasSubscribers(chain.ChainHeaderEventType),
		"fixture must leave the replacement subscription attached, or there is no race to test",
	)

	// The registration step now runs, as it does on the far side of the
	// subscribe call in replaceHeaderStream.
	require.False(
		t,
		mgr.registerReplacementHeaderSubscription(subId),
		"a manager that stopped must not adopt the replacement stream",
	)

	require.False(
		t,
		fixture.eventBus.HasSubscribers(chain.ChainHeaderEventType),
		"the replacement subscription must be undone, not left for a publisher to block on",
	)

	mgr.mu.Lock()
	subs := mgr.subs
	mgr.mu.Unlock()
	require.Empty(
		t,
		subs,
		"a stopped manager must not carry a header subscription",
	)
}

// TestReplaceHeaderStreamAdoptsTheReplacementWhileRunning is the other side of
// the branch: with no Stop in flight the replacement is adopted and recorded,
// so the test above is pinning a distinction rather than a constant.
func TestReplaceHeaderStreamAdoptsTheReplacementWhileRunning(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	mgr := fixture.mgr
	require.NoError(t, mgr.Start(context.Background()))
	t.Cleanup(func() { _ = mgr.Stop() })

	ch, ok := mgr.replaceHeaderStream()
	require.True(t, ok)
	require.NotNil(t, ch)

	mgr.mu.Lock()
	var headerSubs int
	for _, sub := range mgr.subs {
		if sub.eventType == chain.ChainHeaderEventType {
			headerSubs++
		}
	}
	mgr.mu.Unlock()
	require.Equal(
		t,
		1,
		headerSubs,
		"the replacement must take the place of the previous header subscription, not add to it",
	)
	require.True(
		t,
		fixture.eventBus.HasSubscribers(chain.ChainHeaderEventType),
	)
}

// TestVoteManagerValidateVotingKeyErrorsNamePoolInSingleHex pins the pool id in
// the ValidateVotingKey rejections to its 56-character hex form.
//
// lcommon.PoolKeyHash is an alias for Blake2b224, which implements fmt.Stringer
// with a hex String method, and fmt routes the x verb through String for such
// operands. Formatting the value itself with %x therefore hex-encoded its hex
// string, so an operator whose voting key was rejected could not match the
// logged pool id against the id they registered.
func TestVoteManagerValidateVotingKeyErrorsNamePoolInSingleHex(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	member := fixture.members[3]

	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	registeredHex := hex.EncodeToString(member.PoolKeyHash)
	require.Len(t, registeredHex, 2*lcommon.Blake2b224Size)

	// The key registered for the seat is accepted.
	require.NoError(
		t,
		fixture.mgr.ValidateVotingKey(
			poolKeyHash,
			fixture.keys[member.VoterId],
		),
	)

	wrongKey, err := ParseVoteSigningKey(fmt.Sprintf("%064x", 999))
	require.NoError(t, err)

	// Key mismatch for a pool that does resolve.
	err = fixture.mgr.ValidateVotingKey(poolKeyHash, wrongKey)
	require.Error(t, err)
	require.Contains(t, err.Error(), "public key for pool "+registeredHex)
	require.NotContains(
		t,
		err.Error(),
		hex.EncodeToString([]byte(registeredHex)),
		"pool id must not be hex-encoded twice",
	)

	// Pool with no resolvable key at all.
	var missingPool lcommon.PoolKeyHash
	missingPool[0] = 0xff
	missingHex := hex.EncodeToString(missingPool[:])

	err = fixture.mgr.ValidateVotingKey(missingPool, wrongKey)
	require.Error(t, err)
	require.Contains(t, err.Error(), "for pool "+missingHex)
	require.NotContains(
		t,
		err.Error(),
		hex.EncodeToString([]byte(missingHex)),
		"pool id must not be hex-encoded twice",
	)
}

const testSlotsPerEpoch = 100

type fakeStakeProvider struct {
	mu    sync.Mutex
	pools map[string]uint64
	total uint64
	err   error
	calls int
}

func (f *fakeStakeProvider) GetStakeDistribution(
	epoch uint64,
) (map[string]uint64, uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, 0, f.err
	}
	return maps.Clone(f.pools), f.total, nil
}

func (f *fakeStakeProvider) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeStakeProvider) setError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

type fakeLeiosKeyProvider struct {
	mu            sync.Mutex
	keys          map[string]*lcommon.LeiosKey
	err           error
	failOnCall    int
	failErr       error
	calls         int
	snapshotEpoch uint64
}

type blockingInitialLeiosKeyProvider struct {
	blockedSnapshot uint64
	blockedKeys     map[string]*lcommon.LeiosKey
	blockedErr      error
	currentKeys     map[string]*lcommon.LeiosKey
	currentErr      error
	currentFailCall int
	currentCalls    int
	blockCurrent    bool
	entered         chan struct{}
	release         chan struct{}
	currentEntered  chan struct{}
	currentRelease  chan struct{}
	enteredOnce     sync.Once
	releaseOnce     sync.Once
	currentOnce     sync.Once
	currentRelOnce  sync.Once
	mu              sync.Mutex
}

type blockingFirstLeiosKeyProvider struct {
	keys        map[string]*lcommon.LeiosKey
	err         error
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
	mu          sync.Mutex
	calls       int
}

func newBlockingFirstLeiosKeyProvider() *blockingFirstLeiosKeyProvider {
	return &blockingFirstLeiosKeyProvider{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (f *blockingFirstLeiosKeyProvider) GetLeiosKeys(
	uint64,
	[]string,
) (map[string]*lcommon.LeiosKey, error) {
	f.mu.Lock()
	f.calls++
	first := f.calls == 1
	keys := maps.Clone(f.keys)
	err := f.err
	f.mu.Unlock()
	if first {
		f.enteredOnce.Do(func() { close(f.entered) })
		<-f.release
	}
	return keys, err
}

func (f *blockingFirstLeiosKeyProvider) releaseFirstLookup() {
	f.releaseOnce.Do(func() { close(f.release) })
}

func newBlockingInitialLeiosKeyProvider(
	blockedSnapshot uint64,
) *blockingInitialLeiosKeyProvider {
	return &blockingInitialLeiosKeyProvider{
		blockedSnapshot: blockedSnapshot,
		entered:         make(chan struct{}),
		release:         make(chan struct{}),
		currentEntered:  make(chan struct{}),
		currentRelease:  make(chan struct{}),
	}
}

func (f *blockingInitialLeiosKeyProvider) GetLeiosKeys(
	snapshotEpoch uint64,
	_ []string,
) (map[string]*lcommon.LeiosKey, error) {
	if snapshotEpoch == f.blockedSnapshot {
		f.enteredOnce.Do(func() { close(f.entered) })
		<-f.release
		return maps.Clone(f.blockedKeys), f.blockedErr
	}
	if f.blockCurrent {
		f.currentOnce.Do(func() { close(f.currentEntered) })
		<-f.currentRelease
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.currentCalls++
	if f.currentFailCall == f.currentCalls {
		return nil, errors.New("current snapshot temporarily unavailable")
	}
	return maps.Clone(f.currentKeys), f.currentErr
}

func (f *blockingInitialLeiosKeyProvider) releaseInitialLookup() {
	f.releaseOnce.Do(func() { close(f.release) })
}

func (f *blockingInitialLeiosKeyProvider) releaseCurrentLookup() {
	f.currentRelOnce.Do(func() { close(f.currentRelease) })
}

func (f *fakeLeiosKeyProvider) GetLeiosKeys(
	snapshotEpoch uint64,
	_ []string,
) (map[string]*lcommon.LeiosKey, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.snapshotEpoch = snapshotEpoch
	if f.calls == f.failOnCall {
		return nil, f.failErr
	}
	if f.err != nil {
		return nil, f.err
	}
	return maps.Clone(f.keys), nil
}

type fakeEpochProvider struct {
	currentEpoch uint64
}

func (f *fakeEpochProvider) CurrentEpoch() uint64 {
	return f.currentEpoch
}

func (f *fakeEpochProvider) EpochForSlot(slot uint64) (uint64, error) {
	return slot / testSlotsPerEpoch, nil
}

type fakeSlotProvider struct {
	mu         sync.Mutex
	slot       uint64
	originSlot uint64
	originTime time.Time
}

func (f *fakeSlotProvider) CurrentOrTipSlot() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.slot
}

func (f *fakeSlotProvider) SlotToTime(slot uint64) (time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.originTime.IsZero() {
		f.originSlot = f.slot
		f.originTime = time.Now()
	}
	offset := int64(slot) - int64(f.originSlot) // #nosec G115 -- test slots
	return f.originTime.Add(time.Duration(offset) * time.Second), nil
}

// setSlot advances (or rewinds) the wall-clock slot the vote window is
// measured against.
func (f *fakeSlotProvider) setSlot(slot uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.slot = slot
}

func (f *fakeSlotProvider) setOnset(slot uint64, onset time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.slot = slot
	f.originSlot = slot
	f.originTime = onset
}

func currentVoteSlot(slot uint64) func(*managerFixture, *VoteManagerConfig) {
	return func(_ *managerFixture, cfg *VoteManagerConfig) {
		cfg.SlotProvider = &fakeSlotProvider{slot: slot}
	}
}

// voteWindowsOpenThrough dates the fixture's slot onsets so the vote window of
// every slot up to last is already open, for tests that announce slots past
// the current one and are not about vote timing. It follows currentVoteSlot.
func voteWindowsOpenThrough(
	last uint64,
) func(*managerFixture, *VoteManagerConfig) {
	return func(_ *managerFixture, cfg *VoteManagerConfig) {
		slots := cfg.SlotProvider.(*fakeSlotProvider)
		slots.originSlot = last
		slots.originTime = time.Now().Add(-time.Second)
	}
}

type fakeParamsProvider struct {
	mu            sync.Mutex
	committeeSize uint16
	tau           *big.Rat
	tauByEpoch    map[uint64]*big.Rat
	tauErr        error
	sizeEpochs    []uint64
	tauEpochs     []uint64
	err           error
	headerPeriod  time.Duration
	votePeriod    time.Duration
}

func (f *fakeParamsProvider) LeiosVotingParameters(uint64) (
	time.Duration,
	time.Duration,
	error,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, 0, f.err
	}
	headerPeriod := f.headerPeriod
	if headerPeriod == 0 {
		headerPeriod = time.Nanosecond
	}
	votePeriod := f.votePeriod
	if votePeriod == 0 {
		votePeriod = 2 * time.Second
	}
	return headerPeriod, votePeriod, nil
}

type blockingParamsProvider struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingParamsProvider() *blockingParamsProvider {
	return &blockingParamsProvider{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (f *blockingParamsProvider) LeiosCommitteeSize(uint64) (uint16, error) {
	f.once.Do(func() { close(f.entered) })
	<-f.release
	return 10, nil
}

func (f *blockingParamsProvider) LeiosQuorumThreshold(
	uint64,
) (*big.Rat, error) {
	return big.NewRat(7, 10), nil
}

func (f *fakeParamsProvider) LeiosCommitteeSize(
	snapshotEpoch uint64,
) (uint16, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sizeEpochs = append(f.sizeEpochs, snapshotEpoch)
	if f.err != nil {
		return 0, f.err
	}
	return f.committeeSize, nil
}

// LeiosQuorumThreshold answers tauByEpoch for an epoch it names and tau
// otherwise, and fails with tauErr when set, so a test can give the quorum
// epoch a threshold different from the snapshot epoch's.
func (f *fakeParamsProvider) LeiosQuorumThreshold(
	epoch uint64,
) (*big.Rat, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tauEpochs = append(f.tauEpochs, epoch)
	if f.err != nil {
		return nil, f.err
	}
	if f.tauErr != nil {
		return nil, f.tauErr
	}
	if tau, ok := f.tauByEpoch[epoch]; ok {
		return tau, nil
	}
	return f.tau, nil
}

// managerFixture wires a VoteManager against fake providers. The default
// committee has 10 members with stakes 100,90,...,10 (total active stake
// 550), tau = 7/10 (385 stake required for quorum), current
// epoch 5, and a registered key for each committee member.
type managerFixture struct {
	mgr            *VoteManager
	eventBus       *event.EventBus
	stake          *fakeStakeProvider
	params         *fakeParamsProvider
	epochs         *fakeEpochProvider
	keys           map[uint64]*VoteSigningKey
	members        []CommitteeMember
	registeredKeys map[string]*lcommon.LeiosKey
}

func TestNewVoteManagerRequiresKeyAndSlotProviders(t *testing.T) {
	t.Parallel()
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	valid := VoteManagerConfig{
		EventBus:       bus,
		StakeProvider:  &fakeStakeProvider{},
		EpochProvider:  &fakeEpochProvider{},
		ParamsProvider: &fakeParamsProvider{},
		KeyProvider:    &fakeLeiosKeyProvider{},
		SlotProvider:   &fakeSlotProvider{},
	}
	missingKeys := valid
	missingKeys.KeyProvider = nil
	_, err := NewVoteManager(missingKeys)
	require.ErrorContains(t, err, "nil key provider")
	missingSlots := valid
	missingSlots.SlotProvider = nil
	_, err = NewVoteManager(missingSlots)
	require.ErrorContains(t, err, "nil slot provider")
}

func newManagerFixture(
	t *testing.T,
	opts ...func(*managerFixture, *VoteManagerConfig),
) *managerFixture {
	t.Helper()
	poolStakes := make(map[string]uint64)
	var total uint64
	for i := range byte(10) {
		stake := uint64(10-i) * 10
		poolStakes[testPoolHash(i+1)] = stake
		total += stake
	}
	expected, err := ComputeCommittee(
		5, 3, poolStakes, total, 10,
	)
	require.NoError(t, err)

	keys := make(map[uint64]*VoteSigningKey)
	registeredKeys := make(map[string]*lcommon.LeiosKey)
	for _, member := range expected.Members {
		key, err := ParseVoteSigningKey(
			fmt.Sprintf("%064x", member.VoterId+1),
		)
		require.NoError(t, err)
		keys[member.VoterId] = key
		registeredKeys[hex.EncodeToString(member.PoolKeyHash)] = registeredVoteKey(t, key)
	}

	fixture := &managerFixture{
		eventBus: event.NewEventBus(nil, nil),
		stake: &fakeStakeProvider{
			pools: poolStakes,
			total: total,
		},
		params: &fakeParamsProvider{
			committeeSize: 10,
			tau:           big.NewRat(7, 10),
		},
		epochs:         &fakeEpochProvider{currentEpoch: 5},
		keys:           keys,
		members:        expected.Members,
		registeredKeys: registeredKeys,
	}
	t.Cleanup(fixture.eventBus.Close)
	cfg := VoteManagerConfig{
		EventBus:             fixture.eventBus,
		StakeProvider:        fixture.stake,
		EpochProvider:        fixture.epochs,
		ParamsProvider:       fixture.params,
		VotingParamsProvider: fixture.params,
		KeyProvider:          &fakeLeiosKeyProvider{keys: registeredKeys},
		SlotProvider:         &fakeSlotProvider{slot: 577},
	}
	for _, opt := range opts {
		opt(fixture, &cfg)
	}
	mgr, err := NewVoteManager(cfg)
	require.NoError(t, err)
	fixture.mgr = mgr
	require.NoError(t, mgr.Start(context.Background()))
	t.Cleanup(func() {
		_ = mgr.Stop()
	})
	return fixture
}

// observeLiveAnnouncement starts this slot's vote window at the fixture's
// clock and records the announcing header at its onset.
func (f *managerFixture) observeLiveAnnouncement(
	t *testing.T,
	slot uint64,
	rbHash, ebHash lcommon.Blake2b256,
) {
	t.Helper()
	slots := f.mgr.slotProvider.(*fakeSlotProvider)
	slots.setOnset(slot, time.Now().Add(-4*time.Nanosecond))
	observeOnTimeAnnouncement(t, f, slot, rbHash, ebHash)
}

func (f *managerFixture) makeVote(
	t *testing.T,
	voterId uint64,
	slot uint64,
	ebHash lcommon.Blake2b256,
) lcommon.LeiosLegacyVote {
	t.Helper()
	key, ok := f.keys[voterId]
	require.True(t, ok, "no key for voter %d", voterId)
	sig, err := SignVote(key, VoteMessageBytes(slot, ebHash))
	require.NoError(t, err)
	return lcommon.LeiosLegacyVote{
		SlotNo:            slot,
		EndorserBlockHash: ebHash,
		VoterId:           voterId,
		VoteSignature:     sig,
	}
}

// makeAnnouncedVote announces ebHash at slot from a ranking block derived
// from both, and returns voterId's CIP-0164 vote for that announcement.
func (f *managerFixture) makeAnnouncedVote(
	t *testing.T,
	voterId uint64,
	slot uint64,
	ebHash lcommon.Blake2b256,
) lcommon.LeiosVote {
	t.Helper()
	rbHash := lcommon.NewBlake2b256(
		fmt.Appendf(nil, "announcing-rb-%d-%x", slot, ebHash.Bytes()),
	)
	f.mgr.ObserveAnnouncement(slot, rbHash, ebHash)
	vote := f.makePrototypeVote(t, voterId, rbHash)
	require.LessOrEqual(t, voterId, uint64(math.MaxUint16))
	return lcommon.LeiosVote{
		AnnouncingRbHash: vote.AnnouncingRbHash,
		VoterId:          uint16(voterId),
		VoteSignature:    vote.VoteSignature,
	}
}

func (f *managerFixture) makePrototypeVote(
	t *testing.T,
	voterId uint64,
	rbHash lcommon.Blake2b256,
) lcommon.LeiosPrototypeVote {
	t.Helper()
	key, ok := f.keys[voterId]
	require.True(t, ok, "no key for voter %d", voterId)
	sig, err := SignVote(key, PrototypeVoteMessageBytes(rbHash))
	require.NoError(t, err)
	return lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: rbHash,
		VoterId:          voterId,
		VoteSignature:    sig,
	}
}

// TestVoteManagerAcceptsCertificateOverBareOrCborRankingBlockHash covers the
// two preimages a prototype certificate's aggregate signature may cover: the
// Musashi chain's early epochs certify the bare ranking block hash, later
// ones the CBOR byte-string encoding.
func TestVoteManagerAcceptsCertificateOverBareOrCborRankingBlockHash(
	t *testing.T,
) {
	t.Parallel()
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			keys := make(map[string]*lcommon.LeiosKey, len(f.members))
			for _, member := range f.members {
				key := f.keys[member.VoterId]
				proof, err := signWithDST(
					key,
					key.PublicKeyBytes(),
					LeiosPoPDST,
				)
				require.NoError(t, err)
				keys[hex.EncodeToString(member.PoolKeyHash)] = &lcommon.LeiosKey{
					PublicKey:       key.PublicKeyBytes(),
					PossessionProof: proof,
				}
			}
			cfg.KeyProvider = &fakeLeiosKeyProvider{keys: keys}
		},
	)
	rbHash := lcommon.NewBlake2b256([]byte("announcing ranking block"))
	otherHash := lcommon.NewBlake2b256([]byte("another ranking block"))
	signers := make([]byte, lcommon.LeiosSignerBitfieldSize(10))
	for voterID := range uint64(10) {
		signers[voterID/8] |= 1 << (7 - voterID%8)
	}
	certify := func(message []byte) []byte {
		t.Helper()
		signatures := make([][]byte, 0, 10)
		for voterID := range uint64(10) {
			signature, err := SignVote(fixture.keys[voterID], message)
			require.NoError(t, err)
			signatures = append(signatures, signature)
		}
		aggregate, err := AggregateSignatures(signatures)
		require.NoError(t, err)
		return aggregate
	}
	bareSignature := certify(rbHash.Bytes())
	cborMessage := append([]byte{0x58, 0x20}, rbHash.Bytes()...)
	cborSignature := certify(cborMessage)

	for name, signature := range map[string][]byte{
		"bare": bareSignature,
		"cbor": cborSignature,
	} {
		require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
			5,
			signers,
			signature,
			PrototypeCertificateMessages(rbHash)...,
		), name)
		require.ErrorIs(t, fixture.mgr.ValidateDijkstraCertificate(
			5,
			signers,
			signature,
			PrototypeCertificateMessages(otherHash)...,
		), ErrInvalidCertificate, name)
	}
	require.ErrorIs(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		signers,
		bareSignature,
		cborMessage,
	), ErrInvalidCertificate)
	err := fixture.mgr.ValidateDijkstraCertificate(5, signers, bareSignature)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrInvalidCertificate)
}

func TestVoteManagerValidatesDijkstraCertificateStrictly(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t, func(f *managerFixture, cfg *VoteManagerConfig) {
		keys := make(map[string]*lcommon.LeiosKey, len(f.members))
		for _, member := range f.members {
			key := f.keys[member.VoterId]
			proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
			require.NoError(t, err)
			keys[hex.EncodeToString(member.PoolKeyHash)] = &lcommon.LeiosKey{
				PublicKey:       key.PublicKeyBytes(),
				PossessionProof: proof,
			}
		}
		cfg.KeyProvider = &fakeLeiosKeyProvider{keys: keys}
	})

	message := []byte("certificate message")
	signers := make([]byte, lcommon.LeiosSignerBitfieldSize(10))
	signatures := make([][]byte, 0, 10)
	for voterID := range uint64(10) {
		key := fixture.keys[voterID]
		signature, err := SignVote(key, message)
		require.NoError(t, err)
		signatures = append(signatures, signature)
		signers[voterID/8] |= 1 << (7 - voterID%8)
	}
	aggregatedSignature, err := AggregateSignatures(signatures)
	require.NoError(t, err)
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		signers,
		aggregatedSignature,
		message,
	))

	require.ErrorIs(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		signers,
		aggregatedSignature,
		[]byte("wrong message"),
	), ErrInvalidCertificate)
	require.ErrorIs(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		signers[:1],
		aggregatedSignature,
		message,
	), ErrInvalidCertificate)

	wrongSizeAggregate := make([]byte, lcommon.LeiosBlsSignatureSize)
	require.ErrorIs(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		signers,
		wrongSizeAggregate,
		message,
	), ErrInvalidCertificate)

	// The reference reads only bit indices below the committee size, so
	// non-zero padding does not change the signer set.
	paddingBits := append([]byte(nil), signers...)
	paddingBits[len(paddingBits)-1] |= 1
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		paddingBits,
		aggregatedSignature,
		message,
	))

	belowQuorum := make([]byte, lcommon.LeiosSignerBitfieldSize(10))
	belowQuorum[1] = 1 << 6 // only voter 9, with 10 of 550 active stake
	belowQuorumSig, err := SignVote(fixture.keys[9], message)
	require.NoError(t, err)
	belowQuorumAggregate, err := AggregateSignatures([][]byte{belowQuorumSig})
	require.NoError(t, err)
	require.ErrorIs(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		belowQuorum,
		belowQuorumAggregate,
		message,
	), ErrQuorumNotMet)
	require.ErrorIs(t, fixture.mgr.ValidateDijkstraCertificate(
		5,
		belowQuorum,
		belowQuorumAggregate,
		message,
	), ErrInvalidCertificate)
}

func TestVoteManagerRejectsKeylessDijkstraCertificateSigner(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t, func(f *managerFixture, cfg *VoteManagerConfig) {
		keys := make(map[string]*lcommon.LeiosKey, len(f.members)-1)
		for _, member := range f.members[1:] {
			key := f.keys[member.VoterId]
			proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
			require.NoError(t, err)
			keys[hex.EncodeToString(member.PoolKeyHash)] = &lcommon.LeiosKey{
				PublicKey:       key.PublicKeyBytes(),
				PossessionProof: proof,
			}
		}
		cfg.KeyProvider = &fakeLeiosKeyProvider{keys: keys}
	})

	message := []byte("certificate message")
	signers := make([]byte, lcommon.LeiosSignerBitfieldSize(10))
	signatures := make([][]byte, 0, 10)
	for voterID := range uint64(10) {
		key := fixture.keys[voterID]
		signature, err := SignVote(key, message)
		require.NoError(t, err)
		signatures = append(signatures, signature)
		signers[voterID/8] |= 1 << (7 - voterID%8)
	}
	aggregatedSignature, err := AggregateSignatures(signatures)
	require.NoError(t, err)
	err = fixture.mgr.ValidateDijkstraCertificate(
		5,
		signers,
		aggregatedSignature,
		message,
	)
	require.ErrorContains(t, err, "no usable key")
	require.ErrorIs(t, err, ErrInvalidCertificate)
}

// A committee that cannot be resolved, including from an empty stake
// snapshot, means the certificate was never checked. Neither may read as a
// verdict, which would reject a certifying block that may be valid.
func TestVoteManagerDijkstraCertificateLocalFailureIsNotVerdict(t *testing.T) {
	t.Parallel()
	message := []byte("certificate message")
	signers := make([]byte, lcommon.LeiosSignerBitfieldSize(10))
	signers[0] = 0x80
	key, err := ParseVoteSigningKey(fmt.Sprintf("%064x", 1))
	require.NoError(t, err)
	aggregatedSignature, err := SignVote(key, message)
	require.NoError(t, err)

	t.Run("stake snapshot unavailable", func(t *testing.T) {
		t.Parallel()
		fixture := newManagerFixture(t)
		readErr := errors.New("stake snapshot read failed")
		fixture.stake.setError(readErr)
		err := fixture.mgr.ValidateDijkstraCertificate(
			5, signers, aggregatedSignature, message,
		)
		require.ErrorIs(t, err, readErr)
		require.NotErrorIs(t, err, ErrInvalidCertificate)
	})
	t.Run("leios keys unavailable", func(t *testing.T) {
		t.Parallel()
		readErr := errors.New("leios key read failed")
		fixture := newManagerFixture(
			t,
			func(_ *managerFixture, cfg *VoteManagerConfig) {
				cfg.KeyProvider = &fakeLeiosKeyProvider{err: readErr}
			},
		)
		err := fixture.mgr.ValidateDijkstraCertificate(
			5, signers, aggregatedSignature, message,
		)
		require.ErrorIs(t, err, readErr)
		require.NotErrorIs(t, err, ErrInvalidCertificate)
	})
	t.Run("empty stake snapshot", func(t *testing.T) {
		t.Parallel()
		fixture := newManagerFixture(
			t,
			func(f *managerFixture, _ *VoteManagerConfig) {
				f.stake.pools = map[string]uint64{}
				f.stake.total = 0
			},
		)
		err := fixture.mgr.ValidateDijkstraCertificate(
			5, nil, aggregatedSignature, message,
		)
		require.ErrorContains(t, err, "empty stake distribution")
		require.NotErrorIs(t, err, ErrInvalidCertificate)
	})
}

type nextVotesResult struct {
	votes []lcommon.LeiosVote
	err   error
}

func startNextVotes(
	f *managerFixture,
	done <-chan struct{},
	connKey string,
	count uint64,
) <-chan nextVotesResult {
	ch := make(chan nextVotesResult, 1)
	go func() {
		votes, err := f.mgr.NextVotes(done, connKey, count)
		ch <- nextVotesResult{votes: votes, err: err}
	}()
	return ch
}

func TestVoteManagerHandleVoteAndServe(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	vote := fixture.makeAnnouncedVote(t, 0, 577, ebHash)
	require.NoError(t, fixture.mgr.HandleVote("conn-a", vote))

	done := make(chan struct{})
	defer close(done)
	result := testutil.RequireReceive(
		t,
		startNextVotes(fixture, done, "conn-b", 1),
		testutil.AsyncWait,
		"vote served to other connection",
	)
	require.NoError(t, result.err)
	require.Len(t, result.votes, 1)
	assert.Equal(t, vote.AnnouncingRbHash, result.votes[0].AnnouncingRbHash)
	assert.Equal(t, vote.VoterId, result.votes[0].VoterId)
	assert.Equal(t, vote.VoteSignature, result.votes[0].VoteSignature)
	retained := fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
	)
	require.Len(t, retained, 1, "the vote counts in its announcing block's slot")
	assert.Equal(t, ebHash, retained[0].ebHash)
}

func withVoteRejectionMetrics(_ *managerFixture, cfg *VoteManagerConfig) {
	cfg.PromRegistry = prometheus.NewRegistry()
}

func (f *managerFixture) rejectedSignatures() float64 {
	return promtestutil.ToFloat64(
		f.mgr.metrics.votesRejectedTotal.WithLabelValues("signature"),
	)
}

func TestVoteManagerSkipsRepeatedVoteSignatureVerification(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t, withVoteRejectionMetrics)
	vote := fixture.makeVote(
		t,
		0,
		577,
		lcommon.NewBlake2b256([]byte("duplicate-vote")),
	)
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", vote))
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-b", vote))

	// Keep the vote identity and replace its signature with one that
	// verifies against another block. Reaching BLS would reject it.
	replay := vote
	replay.VoteSignature = fixture.makeVote(
		t, vote.VoterId, vote.SlotNo, lcommon.Blake2b256{1},
	).VoteSignature
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-b", replay))
	assert.Zero(t, fixture.rejectedSignatures())
	retained := fixture.retainedVotes([]lcommon.LeiosVoteId{{
		SlotNo: vote.SlotNo, VoterId: vote.VoterId,
	}})
	require.Len(t, retained, 1)
	assert.Equal(t, vote.VoteSignature, retained[0].signature)
}

func TestVoteManagerCoalescesConcurrentVoteVerification(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		params := newBlockingParamsProvider()
		fixture := newManagerFixture(
			t, withVoteRejectionMetrics,
			func(_ *managerFixture, cfg *VoteManagerConfig) {
				cfg.ParamsProvider = params
			},
		)
		release := sync.OnceFunc(func() { close(params.release) })
		defer release()

		vote := fixture.makeVote(
			t,
			0,
			577,
			lcommon.NewBlake2b256([]byte("in-flight-duplicate")),
		)
		first := make(chan error, 1)
		go func() { first <- fixture.mgr.HandleLegacyVote("conn-a", vote) }()
		testutil.RequireReceive(
			t, params.entered, testutil.AsyncWait, "first vote reached committee lookup",
		)

		// The first vote is still being validated. A duplicate must return
		// without joining the running committee lookup.
		second := make(chan error, 1)
		go func() { second <- fixture.mgr.HandleLegacyVote("conn-b", vote) }()
		require.NoError(t, testutil.RequireReceive(
			t, second, testutil.AsyncWait, "duplicate returned before releasing the first lookup",
		))

		ids := []lcommon.LeiosVoteId{{SlotNo: vote.SlotNo, VoterId: vote.VoterId}}
		assert.Empty(t, fixture.retainedVotes(ids))
		release()
		require.NoError(t, testutil.RequireReceive(
			t, first, testutil.AsyncWait, "first verification finished",
		))
		require.Len(t, fixture.retainedVotes(ids), 1)
		assert.Zero(t, fixture.rejectedSignatures())
	})
}

func TestVoteManagerInvalidSignatureDoesNotReserveVoteIdentity(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t, withVoteRejectionMetrics)
	valid := fixture.makeVote(
		t,
		0,
		577,
		lcommon.NewBlake2b256([]byte("invalid-then-valid")),
	)
	invalid := valid
	invalid.VoteSignature = fixture.makeVote(
		t, valid.VoterId, valid.SlotNo, lcommon.Blake2b256{1},
	).VoteSignature
	ids := []lcommon.LeiosVoteId{{SlotNo: valid.SlotNo, VoterId: valid.VoterId}}

	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", invalid))
	assert.Empty(t, fixture.retainedVotes(ids))
	assert.Equal(t, float64(1), fixture.rejectedSignatures())
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-b", valid))
	retained := fixture.retainedVotes(ids)
	require.Len(t, retained, 1)
	assert.Equal(t, valid.VoteSignature, retained[0].signature)
	assert.Equal(t, float64(1), fixture.rejectedSignatures())
}

func TestVoteManagerBoundsSignatureVerificationPerPeer(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	for idx := range voteVerificationMaxPerPeer {
		vote := resolvedVote{
			slotNo: uint64(idx), voterId: uint64(idx),
			ebHash: lcommon.NewBlake2b256(fmt.Appendf(nil, "vote-%d", idx)),
		}
		reserved, err := fixture.mgr.reserveIncomingVoteVerification("conn-a", vote)
		require.NoError(t, err)
		require.True(t, reserved)
		fixture.mgr.releaseIncomingVoteVerification(vote)
	}
	reserved, err := fixture.mgr.reserveIncomingVoteVerification(
		"conn-a",
		resolvedVote{slotNo: 1000, voterId: 1000},
	)
	require.ErrorContains(t, err, "peer vote verification budget exhausted")
	require.False(t, reserved)
	reserved, err = fixture.mgr.reserveIncomingVoteVerification(
		"conn-b",
		resolvedVote{slotNo: 1001, voterId: 1001},
	)
	require.NoError(t, err)
	require.True(t, reserved, "one peer's budget does not consume another peer's quota")
}

func TestVoteManagerDoesNotPenalizePeerForSharedVerificationBudget(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t)
	for idx := range voteVerificationMaxProcess {
		peer := fmt.Sprintf("conn-%d", idx/voteVerificationMaxPerPeer)
		vote := resolvedVote{
			slotNo: uint64(idx + 1), voterId: uint64(idx + 1),
			ebHash: lcommon.NewBlake2b256(
				fmt.Appendf(nil, "process-budget-%d", idx),
			),
		}
		reserved, err := fixture.mgr.reserveIncomingVoteVerification(peer, vote)
		require.NoError(t, err)
		require.True(t, reserved)
		fixture.mgr.releaseIncomingVoteVerification(vote)
	}

	blockedVote := resolvedVote{slotNo: voteVerificationMaxProcess + 1}
	reserved, err := fixture.mgr.reserveIncomingVoteVerification(
		"honest-peer",
		blockedVote,
	)
	require.False(t, reserved)
	require.ErrorIs(t, err, errVoteVerificationProcessBudget)
	require.NoError(t, fixture.mgr.rejectIncomingVote(
		"honest-peer",
		"admission",
		blockedVote,
		err,
	))

	invalid := errors.New("invalid vote")
	for range voteInvalidPeerLimit - 1 {
		require.NoError(t, fixture.mgr.rejectIncomingVote(
			"honest-peer", "structural", resolvedVote{}, invalid,
		))
	}
	require.ErrorIs(t, fixture.mgr.rejectIncomingVote(
		"honest-peer", "structural", resolvedVote{}, invalid,
	), ErrPeerMisbehavior)
}

func TestVoteManagerBoundsPrototypeSignatureVerificationPerPeer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const voterID = 3
		fixture := newManagerFixture(
			t,
			currentVoteSlot(500),
			voteWindowsOpenThrough(500+voteInvalidPeerLimit),
			withVoteRejectionMetrics,
		)
		ebHash := lcommon.NewBlake2b256([]byte("prototype-budget-eb"))
		// Consume conn-a's admission units directly: reserve and release
		// verification without verifying or storing a vote. A stored
		// prototype vote returns its unit (see
		// TestVoteManagerAdmitsFullCommitteeVotesForSeveralEndorserBlocksPerWindow),
		// so stored votes would not fill the budget.
		for idx := range voteVerificationMaxPerPeer {
			vote := resolvedVote{
				slotNo: uint64(10_000 + idx), voterId: uint64(idx),
				ebHash: ebHash,
			}
			reserved, err := fixture.mgr.reserveIncomingVoteVerification("conn-a", vote)
			require.NoError(t, err)
			require.True(t, reserved)
			fixture.mgr.releaseIncomingVoteVerification(vote)
		}

		// A signature for a different block would be rejected by BLS. The
		// admission limit should discard these first, with no peer strike.
		wrongBlock := fixture.makePrototypeVote(t, voterID, lcommon.Blake2b256{1})
		const lastSlot = uint64(500)
		for idx := range voteInvalidPeerLimit + 1 {
			slot := lastSlot + uint64(idx)
			rbHash := lcommon.NewBlake2b256(
				fmt.Appendf(nil, "prototype-rb-over-budget-%d", idx),
			)
			fixture.mgr.ObserveAnnouncement(slot, rbHash, ebHash)
			vote := wrongBlock
			vote.AnnouncingRbHash = rbHash
			require.NoError(t, fixture.mgr.HandlePrototypeVote("conn-a", vote))
			assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: slot, VoterId: voterID,
			}}))
		}
		assert.Zero(t, fixture.rejectedSignatures())

		otherSlot := lastSlot + 1
		otherRbHash := lcommon.NewBlake2b256([]byte("prototype-rb-other-peer"))
		fixture.mgr.ObserveAnnouncement(otherSlot, otherRbHash, ebHash)
		require.NoError(t, fixture.mgr.HandlePrototypeVote(
			"conn-b",
			fixture.makePrototypeVote(t, voterID, otherRbHash),
		))
		assert.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
			SlotNo: otherSlot, VoterId: voterID,
		}}), 1, "one peer's budget must not prevent another peer's signature verification")
	})
}

func TestVoteManagerDisconnectsPeerAfterRepeatedInvalidVotes(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t)
	invalid := lcommon.LeiosLegacyVote{}
	for range voteInvalidPeerLimit - 1 {
		require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", invalid))
	}
	err := fixture.mgr.HandleLegacyVote("conn-a", invalid)
	require.ErrorIs(t, err, ErrPeerMisbehavior)
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-b", invalid),
		"one connection's invalid-message count must not penalize another")
}

func TestVoteManagerDoesNotEchoToOrigin(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleVote(
			"conn-a",
			fixture.makeAnnouncedVote(t, 0, 577, ebHash),
		),
	)

	done := make(chan struct{})
	resultCh := startNextVotes(fixture, done, "conn-a", 1)
	testutil.RequireNoReceive(
		t,
		resultCh,
		300*time.Millisecond,
		"own vote must not be echoed back",
	)
	close(done)
	result := testutil.RequireReceive(
		t,
		resultCh,
		testutil.AsyncWait,
		"aborted NextVotes returns",
	)
	assert.Error(t, result.err)
}

func TestVoteManagerNextVotesCursorAdvances(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleVote(
			"conn-a",
			fixture.makeAnnouncedVote(t, 0, 577, ebHash),
		),
	)

	done := make(chan struct{})
	result := testutil.RequireReceive(
		t,
		startNextVotes(fixture, done, "conn-b", 1),
		testutil.AsyncWait,
		"first serve",
	)
	require.NoError(t, result.err)
	require.Len(t, result.votes, 1)

	// The cursor advanced: the same vote is not served again
	secondCh := startNextVotes(fixture, done, "conn-b", 1)
	testutil.RequireNoReceive(
		t,
		secondCh,
		300*time.Millisecond,
		"vote must be served at most once per connection",
	)
	close(done)
	result = testutil.RequireReceive(
		t,
		secondCh,
		testutil.AsyncWait,
		"aborted NextVotes returns",
	)
	assert.Error(t, result.err)
}

func TestVoteManagerRemoveConnectionResetsCursor(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleVote(
			"conn-a",
			fixture.makeAnnouncedVote(t, 0, 577, ebHash),
		),
	)

	done := make(chan struct{})
	defer close(done)
	result := testutil.RequireReceive(
		t,
		startNextVotes(fixture, done, "conn-b", 1),
		testutil.AsyncWait,
		"first serve",
	)
	require.NoError(t, result.err)

	// A reconnecting peer starts from the beginning of the retained log
	fixture.mgr.RemoveConnection("conn-b")
	result = testutil.RequireReceive(
		t,
		startNextVotes(fixture, done, "conn-b", 1),
		testutil.AsyncWait,
		"serve again after cursor reset",
	)
	require.NoError(t, result.err)
	require.Len(t, result.votes, 1)
}

func TestVoteManagerNextVotesRejectsOversizedCount(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	// A closed done channel makes an unbounded request return an abort
	// error instead of blocking, so only the count check can produce
	// ErrVoteRequestCount.
	done := make(chan struct{})
	close(done)
	for _, count := range []uint64{
		oleiosvotes.MaxRequestNextCount + 1,
		math.MaxUint64,
	} {
		votes, err := fixture.mgr.NextVotes(done, "conn-b", count)
		require.ErrorIs(t, err, ErrVoteRequestCount, "count %d", count)
		assert.Nil(t, votes)
	}
}

func TestVoteManagerNextVotesAcceptsMaxCount(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	done := make(chan struct{})
	close(done)
	_, err := fixture.mgr.NextVotes(
		done,
		"conn-b",
		oleiosvotes.MaxRequestNextCount,
	)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrVoteRequestCount)
}

func TestVoteManagerNextVotesAccumulatesAcrossInserts(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	done := make(chan struct{})
	defer close(done)
	resultCh := startNextVotes(fixture, done, "conn-b", 2)

	require.NoError(
		t,
		fixture.mgr.HandleVote(
			"conn-a",
			fixture.makeAnnouncedVote(t, 0, 577, ebHash),
		),
	)
	testutil.RequireNoReceive(
		t,
		resultCh,
		300*time.Millisecond,
		"NextVotes must wait for the full count",
	)
	require.NoError(
		t,
		fixture.mgr.HandleVote(
			"conn-a",
			fixture.makeAnnouncedVote(t, 1, 577, ebHash),
		),
	)
	result := testutil.RequireReceive(
		t,
		resultCh,
		testutil.AsyncWait,
		"NextVotes returns once count votes are available",
	)
	require.NoError(t, result.err)
	require.Len(t, result.votes, 2)
	assert.Equal(t, uint16(0), result.votes[0].VoterId)
	assert.Equal(t, uint16(1), result.votes[1].VoterId)
}

func TestVoteManagerStopUnblocksNextVotes(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	done := make(chan struct{})
	defer close(done)
	resultCh := startNextVotes(fixture, done, "conn-b", 1)
	testutil.RequireNoReceive(
		t,
		resultCh,
		200*time.Millisecond,
		"NextVotes waits while no votes stored",
	)
	require.NoError(t, fixture.mgr.Stop())
	result := testutil.RequireReceive(
		t,
		resultCh,
		testutil.AsyncWait,
		"Stop unblocks NextVotes",
	)
	assert.ErrorIs(t, result.err, ErrVoteManagerStopped)
}

func TestVoteManagerDedupIgnoresResubmission(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	vote := fixture.makeAnnouncedVote(t, 0, 577, ebHash)
	require.NoError(t, fixture.mgr.HandleVote("conn-a", vote))
	require.NoError(t, fixture.mgr.HandleVote("conn-c", vote))

	done := make(chan struct{})
	result := testutil.RequireReceive(
		t,
		startNextVotes(fixture, done, "conn-b", 1),
		testutil.AsyncWait,
		"vote served once",
	)
	require.NoError(t, result.err)
	secondCh := startNextVotes(fixture, done, "conn-b", 1)
	testutil.RequireNoReceive(
		t,
		secondCh,
		300*time.Millisecond,
		"duplicate vote must not be stored twice",
	)
	close(done)
	testutil.RequireReceive(
		t, secondCh, testutil.AsyncWait, "aborted NextVotes returns",
	)
}

func TestVoteManagerEquivocationFirstWins(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHashA := lcommon.NewBlake2b256([]byte("eb-a"))
	ebHashB := lcommon.NewBlake2b256([]byte("eb-b"))
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 577, ebHashA),
		),
	)
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 577, ebHashB),
		),
	)

	raws := fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
	)
	require.Len(t, raws, 1)
	assert.Equal(
		t, ebHashA, raws[0].ebHash,
		"first vote wins on equivocation",
	)
}

func TestVoteManagerEquivocationDoesNotPenalizeRelayingPeer(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t)
	hashA := lcommon.NewBlake2b256([]byte("eb-a"))
	hashB := lcommon.NewBlake2b256([]byte("eb-b"))
	for slot := uint64(600); slot < 600+voteInvalidPeerLimit; slot++ {
		first := fixture.makeVote(t, 0, slot, hashA)
		conflict := fixture.makeVote(t, 0, slot, hashB)
		require.NoError(t, fixture.mgr.HandleLegacyVote("first-peer", first))
		require.NoError(t, fixture.mgr.HandleLegacyVote("relaying-peer", conflict))
	}
}

func TestVoteManagerRejectsInvalidVotes(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))

	// Voter id out of committee range
	outOfRange := fixture.makeVote(t, 0, 577, ebHash)
	outOfRange.VoterId = 10
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", outOfRange))

	// Structurally invalid signature size
	badSize := fixture.makeVote(t, 1, 577, ebHash)
	badSize.VoteSignature = []byte{1, 2, 3}
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", badSize))

	// Signature by the wrong key (registry knows the right one)
	wrongKey := fixture.makeVote(t, 2, 577, ebHash)
	wrongKey.VoterId = 3
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", wrongKey))

	raws := fixture.retainedVotes([]lcommon.LeiosVoteId{
		{SlotNo: 577, VoterId: 10},
		{SlotNo: 577, VoterId: 1},
		{SlotNo: 577, VoterId: 3},
	})
	assert.Empty(t, raws, "invalid votes must not be stored")
}

func TestVoteManagerRejectsKeylessSeatVote(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.KeyProvider = &fakeLeiosKeyProvider{}
		},
	)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)

	// Without registered keys the votes cannot be verified, so they are
	// neither stored nor relayed.
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	for voterId := range uint64(10) {
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, voterId, 577, ebHash),
			),
		)
	}
	raws := fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 9}},
	)
	assert.Empty(t, raws, "keyless seat votes must not be stored")
	testutil.RequireNoReceive(
		t,
		quorumCh,
		300*time.Millisecond,
		"unverified votes alone must not certify",
	)
}

func TestVoteManagerQuorumBuildsCertificate(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	// Voters 0..4 hold 100+90+80+70+60 = 400 >= 385 (tau = 7/10 of 550)
	for voterId := range uint64(5) {
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, voterId, 577, ebHash),
			),
		)
	}
	evt := testutil.RequireReceive(
		t,
		quorumCh,
		testutil.AsyncWait,
		"quorum event published",
	)
	quorum, ok := evt.Data.(EbQuorumEvent)
	require.True(t, ok)
	assert.Equal(t, uint64(577), quorum.SlotNo)
	assert.Equal(t, ebHash, quorum.EndorserBlockHash)
	assert.Equal(t, uint64(5), quorum.Epoch)
	assert.Equal(t, uint64(400), quorum.VerifiedStake)
	assert.Equal(t, uint64(400), quorum.ObservedStake)
	assert.Equal(t, uint64(550), quorum.TotalActiveStake)
	require.NotNil(t, quorum.Certificate)

	cert := quorum.Certificate
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature,
		VoteMessageBytes(cert.SlotNo, cert.EndorserBlockHash),
	))

	// More votes after certification must not publish again
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 5, 577, ebHash),
		),
	)
	testutil.RequireNoReceive(
		t,
		quorumCh,
		300*time.Millisecond,
		"certificate is built once per endorser block",
	)
}

func TestVoteManagerQuorumRequiresVerifiedStake(t *testing.T) {
	t.Parallel()

	// Voter 0 has no registered key, their vote is dropped, so their
	// stake (100) is never observed.
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			partial := maps.Clone(f.registeredKeys)
			for _, member := range f.members {
				if member.VoterId == 0 {
					delete(
						partial,
						hex.EncodeToString(member.PoolKeyHash),
					)
				}
			}
			cfg.KeyProvider = &fakeLeiosKeyProvider{keys: partial}
		},
	)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	// Voter 0's keyless vote is dropped; voters 1..4 give 300 < 385.
	for voterId := range uint64(5) {
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, voterId, 577, ebHash),
			),
		)
	}
	testutil.RequireNoReceive(
		t,
		quorumCh,
		300*time.Millisecond,
		"keyless seat vote must not count toward the quorum",
	)

	// Verified 300+50+40 = 390 >= 385: certificate now builds
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 5, 577, ebHash),
		),
	)
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 6, 577, ebHash),
		),
	)
	evt := testutil.RequireReceive(
		t,
		quorumCh,
		testutil.AsyncWait,
		"quorum event after verified stake crosses tau",
	)
	quorum, ok := evt.Data.(EbQuorumEvent)
	require.True(t, ok)
	assert.Equal(t, uint64(390), quorum.VerifiedStake)
	assert.Equal(t, uint64(390), quorum.ObservedStake)
	// Voter 0's dropped vote must not be in the signers bitfield
	assert.False(t, quorum.Certificate.Signer(0))
	assert.True(t, quorum.Certificate.Signer(1))
}

func TestVoteManagerOwnVoteEmission(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)
	member := fixture.members[3]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[3]
	require.NotNil(t, key)
	fixture.mgr.EnableVoting(poolKeyHash, key)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		300*time.Millisecond,
		"acquiring an EB before its ranking block is adopted must not emit a vote",
	)
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	emittedEvent := testutil.RequireReceive(
		t, emittedCh, testutil.AsyncWait, "prototype vote emission",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, emitted.Vote.AnnouncingRbHash)
	assert.Equal(t, uint64(3), emitted.Vote.VoterId)
	require.NoError(t, VerifyVoteSignature(
		key.PublicKey(),
		PrototypeVoteMessageBytes(rbHash),
		emitted.Vote.VoteSignature,
	))

	raws := fixture.mgr.VotesByIds(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
	)
	require.Len(t, raws, 1)
	var vote lcommon.LeiosVote
	_, err := cbor.Decode(raws[0], &vote)
	require.NoError(t, err)
	assert.Equal(t, uint16(3), vote.VoterId)
	assert.Equal(t, rbHash, vote.AnnouncingRbHash)
	require.NoError(
		t,
		VerifyVoteSignature(
			key.PublicKey(),
			PrototypeVoteMessageBytes(rbHash),
			vote.VoteSignature,
		),
	)

	// Exactly one vote per EB per voter
	fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	raws = fixture.mgr.VotesByIds(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
	)
	assert.Len(t, raws, 1)

	// leios-votes carries the CIP-0164 shape, which a local vote has.
	done := make(chan struct{})
	defer close(done)
	result := testutil.RequireReceive(
		t,
		startNextVotes(fixture, done, "conn-b", 1),
		testutil.AsyncWait,
		"local vote served over leios-votes",
	)
	require.NoError(t, result.err)
	require.Len(t, result.votes, 1)
	assert.Equal(t, rbHash, result.votes[0].AnnouncingRbHash)
	assert.Equal(t, uint16(3), result.votes[0].VoterId)
}

func TestVoteManagerNextVotesExcludesLegacyVotes(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	legacy := fixture.makeVote(
		t,
		4,
		578,
		lcommon.NewBlake2b256([]byte("legacy-eb")),
	)
	require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", legacy))
	require.Len(t, fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 578, VoterId: 4}},
	), 1)
	assert.Empty(t, fixture.mgr.VotesByIds(
		[]lcommon.LeiosVoteId{{SlotNo: 578, VoterId: 4}},
	), "a legacy vote has no CIP-0164 form to serve over leios-fetch")

	done := make(chan struct{})
	resultCh := startNextVotes(fixture, done, "conn-b", 1)
	testutil.RequireNoReceive(
		t,
		resultCh,
		300*time.Millisecond,
		"legacy vote must stay off leios-votes",
	)

	rbHash := lcommon.NewBlake2b256([]byte("prototype-rb"))
	ebHash := lcommon.NewBlake2b256([]byte("prototype-eb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	received := fixture.makePrototypeVote(t, 3, rbHash)
	require.NoError(t, fixture.mgr.HandlePrototypeVote("conn-a", received))
	result := testutil.RequireReceive(
		t, resultCh, testutil.AsyncWait, "announced vote served after legacy",
	)
	close(done)
	require.NoError(t, result.err)
	require.Len(t, result.votes, 1)
	assert.Equal(t, rbHash, result.votes[0].AnnouncingRbHash)
	assert.Equal(t, uint16(3), result.votes[0].VoterId)
	assert.Equal(t, received.VoteSignature, result.votes[0].VoteSignature)
}

func TestVoteManagerDoesNotEmitVoteAfterReconfigurationBeforeCommit(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := &fakeLeiosKeyProvider{}
	var member CommitteeMember
	var key *VoteSigningKey
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			key = f.keys[member.VoterId]
			proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
			require.NoError(t, err)
			keyProvider.keys = map[string]*lcommon.LeiosKey{
				hex.EncodeToString(member.PoolKeyHash): {
					PublicKey:       key.PublicKeyBytes(),
					PossessionProof: proof,
				},
			}
			cfg.KeyProvider = keyProvider
		},
	)
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	require.Equal(t, VotingConfigurationEnabled, status)

	subID, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
	m := fixture.mgr
	m.mu.Lock()
	initialGeneration := m.votingLookupGeneration
	m.mu.Unlock()
	ebHash := lcommon.NewBlake2b256([]byte("reconfigured-signing-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("reconfigured-signing-rb"))
	fixture.observeLiveAnnouncement(t, 501, rbHash, ebHash)
	m.localEmissionMu.Lock()
	releaseEmission := sync.OnceFunc(m.localEmissionMu.Unlock)
	defer releaseEmission()
	commit := stageValidatedVote(t, m, 501, rbHash, ebHash)

	replacementKey := testSigningKey(t, 214)
	var replacementPool lcommon.PoolKeyHash
	replacementPool[0] = 0xfe
	type configureResult struct {
		status VotingConfigurationStatus
		err    error
	}
	configuredCh := make(chan configureResult, 1)
	go func() {
		configuredStatus, configureErr := fixture.mgr.ConfigureVoting(
			replacementPool,
			replacementKey,
		)
		configuredCh <- configureResult{
			status: configuredStatus,
			err:    configureErr,
		}
	}()
	testutil.WaitForCondition(t, func() bool {
		fixture.mgr.mu.Lock()
		defer fixture.mgr.mu.Unlock()
		return fixture.mgr.votingLookupGeneration > initialGeneration &&
			fixture.mgr.votingKey == nil &&
			fixture.mgr.deferredVotingKey == replacementKey &&
			slices.Equal(fixture.mgr.deferredVotingPool, replacementPool[:])
	}, testutil.AsyncWait, "replacement voting configuration installed")

	commit()
	releaseEmission()
	result := testutil.RequireReceive(
		t,
		configuredCh,
		testutil.AsyncWait,
		"replacement voting configuration",
	)
	require.NoError(t, result.err)
	require.Equal(t, VotingConfigurationAwaitingKey, result.status)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"stale signed vote must not be published",
	)
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo: 501, VoterId: member.VoterId,
	}}))
	fixture.mgr.mu.Lock()
	_, voted := fixture.mgr.votedAnnouncements[rbHash]
	fixture.mgr.mu.Unlock()
	assert.False(t, voted, "stale signed vote must not mutate vote state")
}

func TestVoteManagerQueuesPrototypeVoteUntilAnnouncement(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	vote := fixture.makePrototypeVote(t, 3, rbHash)

	require.NoError(t, fixture.mgr.HandlePrototypeVote("conn-a", vote))
	assert.Empty(t, fixture.mgr.VotesByIds(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
	))

	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	raws := fixture.mgr.VotesByIds(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
	)
	require.Len(t, raws, 1)
	var served lcommon.LeiosVote
	_, err := cbor.Decode(raws[0], &served)
	require.NoError(t, err)
	assert.Equal(t, rbHash, served.AnnouncingRbHash)
	assert.Equal(t, uint16(3), served.VoterId)
	assert.Equal(t, vote.VoteSignature, served.VoteSignature)
	resolved := fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
	)
	require.Len(t, resolved, 1)
	assert.Equal(t, uint64(577), resolved[0].slotNo)
	assert.Equal(t, ebHash, resolved[0].ebHash)
}

// TestVoteManagerPeerPrototypeVoteRequeuedForRelay guards relay re-diffusion: a
// relay stored a peer's vote for its own tally but never queued it back up
// for its other peers, so a block producer behind that relay never observed
// quorum. A newly accepted peer vote must publish VoteReceivedEventType
// (node_leios.go's subscriber feeds this into the origin-aware Ouroboros
// enqueue path) with the exact signed fields and connection key the peer sent.
func TestVoteManagerPeerPrototypeVoteRequeuedForRelay(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, receivedCh := fixture.eventBus.Subscribe(VoteReceivedEventType)
	defer fixture.eventBus.Unsubscribe(VoteReceivedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	vote := fixture.makePrototypeVote(t, 3, rbHash)
	require.NoError(t, fixture.mgr.HandlePrototypeVote("conn-a", vote))

	requeued := testutil.RequireReceive(
		t, receivedCh, testutil.AsyncWait, "peer vote requeued for relay",
	)
	data, ok := requeued.Data.(VoteReceivedEvent)
	require.True(t, ok)
	assert.Equal(t, vote, data.Vote)
	assert.Equal(t, "conn-a", data.OriginConnKey)
}

// TestVoteManagerQueuedPeerPrototypeVoteRequeuedForRelayAfterAnnouncement
// covers the other acceptance path into insertVote: a vote received before
// its announcing ranking block is known is queued, then resolved and
// inserted from ObserveAnnouncement's pending-vote flush rather than from
// HandlePrototypeVote directly. That path must requeue for relay too.
func TestVoteManagerQueuedPeerPrototypeVoteRequeuedForRelayAfterAnnouncement(
	t *testing.T,
) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, receivedCh := fixture.eventBus.Subscribe(VoteReceivedEventType)
	defer fixture.eventBus.Unsubscribe(VoteReceivedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	vote := fixture.makePrototypeVote(t, 3, rbHash)

	require.NoError(t, fixture.mgr.HandlePrototypeVote("conn-a", vote))
	testutil.RequireNoReceive(
		t,
		receivedCh,
		300*time.Millisecond,
		"a vote pending its announcing ranking block must not be relayed yet",
	)

	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	requeued := testutil.RequireReceive(
		t,
		receivedCh,
		testutil.AsyncWait,
		"queued peer vote requeued for relay once its ranking block resolves",
	)
	data, ok := requeued.Data.(VoteReceivedEvent)
	require.True(t, ok)
	assert.Equal(t, vote, data.Vote)
	assert.Equal(t, "conn-a", data.OriginConnKey)
}

// TestVoteManagerDuplicatePeerPrototypeVoteNotRequeuedForRelay confirms the
// requeue is gated by insertVote's dedup check, not fired unconditionally --
// a resubmission of a vote already on record must not cause a second
// diffusion round trip.
func TestVoteManagerDuplicatePeerPrototypeVoteNotRequeuedForRelay(
	t *testing.T,
) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, receivedCh := fixture.eventBus.Subscribe(VoteReceivedEventType)
	defer fixture.eventBus.Unsubscribe(VoteReceivedEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	vote := fixture.makePrototypeVote(t, 3, rbHash)
	require.NoError(t, fixture.mgr.HandlePrototypeVote("conn-a", vote))
	testutil.RequireReceive(
		t, receivedCh, testutil.AsyncWait, "first delivery requeued for relay",
	)

	require.NoError(t, fixture.mgr.HandlePrototypeVote("conn-b", vote))
	testutil.RequireNoReceive(
		t,
		receivedCh,
		300*time.Millisecond,
		"a resubmitted vote already on record must not be requeued again",
	)
}

func TestVoteManagerQueuedInvalidPrototypeVoteDoesNotSuppressValidVote(
	t *testing.T,
) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	valid := fixture.makePrototypeVote(t, 3, rbHash)
	// Neither signature can be checked before the ranking block identifies
	// reserve the voter id and suppress the valid vote.
	for i := range maxPendingPrototypeCandidatesPerVoter + 1 {
		forged := valid
		forged.VoteSignature = make([]byte, lcommon.LeiosBlsSignatureSize)
		copy(forged.VoteSignature, valid.VoteSignature)
		forged.VoteSignature[0] ^= byte(i + 1)
		require.NoError(t, fixture.mgr.HandlePrototypeVote("attacker", forged))
	}
	require.NoError(t, fixture.mgr.HandlePrototypeVote("peer", valid))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	raws := fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo: 577, VoterId: 3,
	}})
	require.Len(t, raws, 1)
	var resolved lcommon.LeiosVote
	_, err := cbor.Decode(raws[0], &resolved)
	require.NoError(t, err)
	assert.Equal(t, valid.VoteSignature, resolved.VoteSignature)
}

func TestVoteManagerPendingPrototypeVotesFairAtCapacity(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	oldRb := fixture.fillPendingPrototypeVotes(t, "first-peer")

	legitimateRb := lcommon.NewBlake2b256([]byte("legitimate-rb"))
	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"legitimate-peer",
		fixture.makePrototypeVote(t, 4, legitimateRb),
	))

	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.Equal(t, voteRecordMaxEntries, fixture.mgr.pendingVoteCount)
	assert.Equal(t, voteRecordMaxEntries-1,
		fixture.mgr.pendingVoteCountByConn["first-peer"])
	assert.Equal(t, 1, fixture.mgr.pendingVoteCountByConn["legitimate-peer"])
	assert.Contains(t, fixture.mgr.pendingVotes, legitimateRb)
	assert.NotContains(t, fixture.mgr.pendingVotes[oldRb], uint64(0),
		"the new peer displaces the oldest vote from the busiest peer")
}

func TestVoteManagerDuplicatePendingPrototypeVoteSkipsPrune(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	rbHash := lcommon.NewBlake2b256([]byte("unknown-rb"))
	vote := fixture.makePrototypeVote(t, 2, rbHash)
	require.NoError(t, fixture.mgr.HandlePrototypeVote("peer", vote))

	// An expired entry that any prune pass removes, so its survival shows
	// whether the resubmission paid for a scan of retained state.
	staleRb := lcommon.NewBlake2b256([]byte("stale-rb"))
	fixture.mgr.mu.Lock()
	expired := time.Now().Add(-2 * voteStoreTTL)
	fixture.mgr.announcementArrivals[staleRb] = announcementArrivalRecord{
		arrivedAt: expired,
		seenAt:    expired,
	}
	fixture.mgr.mu.Unlock()

	for range 3 {
		require.NoError(t, fixture.mgr.HandlePrototypeVote("peer", vote))
	}
	fixture.mgr.mu.Lock()
	assert.Contains(t, fixture.mgr.announcementArrivals, staleRb,
		"a duplicate of a queued vote must not trigger pruning")
	assert.Equal(t, 1, fixture.mgr.pendingVoteCount)
	assert.Len(t, fixture.mgr.pendingVotes[rbHash][vote.VoterId], 1)
	fixture.mgr.mu.Unlock()

	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"peer", fixture.makePrototypeVote(t, 3, rbHash),
	))
	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.NotContains(t, fixture.mgr.announcementArrivals, staleRb,
		"a newly queued vote still prunes expired state")
	assert.Equal(t, 2, fixture.mgr.pendingVoteCount)
}

func TestVoteManagerExpiredPendingPrototypeVoteRequeues(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	rbHash := lcommon.NewBlake2b256([]byte("unknown-rb"))
	vote := fixture.makePrototypeVote(t, 2, rbHash)
	require.NoError(t, fixture.mgr.HandlePrototypeVote("peer", vote))
	expired := time.Now().Add(-2 * voteStoreTTL)
	fixture.mgr.mu.Lock()
	fixture.mgr.pendingVotes[rbHash][vote.VoterId][0].seenAt = expired
	fixture.mgr.mu.Unlock()

	require.NoError(t, fixture.mgr.HandlePrototypeVote("peer", vote))
	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	candidates := fixture.mgr.pendingVotes[rbHash][vote.VoterId]
	require.Len(t, candidates, 1)
	assert.True(t, candidates[0].seenAt.After(expired),
		"a copy of an expired pending vote is queued afresh")
	assert.Equal(t, 1, fixture.mgr.pendingVoteCount)
	assert.Equal(t, 1, fixture.mgr.pendingVoteCountByConn["peer"])
}

func TestVoteManagerPrototypeQuorumPreservesSigningContext(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	// ComputeCommittee orders voter ids descending by stake. The five
	// largest members contribute 400 of 550 stake, crossing the 7/10
	// threshold.
	for voterId := range uint64(5) {
		require.NoError(t, fixture.mgr.HandlePrototypeVote(
			"peer",
			fixture.makePrototypeVote(t, voterId, rbHash),
		))
	}

	evt := testutil.RequireReceive(
		t,
		quorumCh,
		testutil.AsyncWait,
		"prototype quorum certificate",
	)
	quorum, ok := evt.Data.(EbQuorumEvent)
	require.True(t, ok)
	require.NotNil(t, quorum.Certificate)
	assert.Equal(t, rbHash, quorum.AnnouncingRbHash)
	assert.Equal(t, uint64(400), quorum.VerifiedStake)
	cert := quorum.Certificate
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature,
		PrototypeVoteMessageBytes(quorum.AnnouncingRbHash),
	))
	wrongRbHash := lcommon.NewBlake2b256([]byte("different-rb"))
	err := fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature,
		PrototypeVoteMessageBytes(wrongRbHash),
	)
	require.ErrorIs(t, err, ErrInvalidSignature)
	require.ErrorIs(t, err, ErrInvalidCertificate)
}

func TestVoteManagerPrototypeTalliesAreSeparatedByAnnouncingBlock(
	t *testing.T,
) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)
	ebHash := lcommon.NewBlake2b256([]byte("same-eb"))
	rbHashA := lcommon.NewBlake2b256([]byte("rb-a"))
	rbHashB := lcommon.NewBlake2b256([]byte("rb-b"))
	fixture.mgr.ObserveAnnouncement(577, rbHashA, ebHash)
	fixture.mgr.ObserveAnnouncement(577, rbHashB, ebHash)
	_, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)

	// ComputeCommittee orders voter ids descending by stake (id0=100 down
	// to id9=10). The two groups total 400 stake, but neither announcing
	// block reaches the 385 threshold independently. Their different
	// signed messages must never be aggregated into one certificate.
	for _, tc := range []struct {
		rbHash   lcommon.Blake2b256
		voterIds []uint64
	}{
		{rbHashA, []uint64{0, 1}},    // 190 stake
		{rbHashB, []uint64{2, 3, 4}}, // 210 stake
	} {
		for _, voterId := range tc.voterIds {
			require.NoError(t, fixture.mgr.HandlePrototypeVote(
				"peer",
				fixture.makePrototypeVote(t, voterId, tc.rbHash),
			))
		}
	}
	testutil.RequireNoReceive(
		t, quorumCh, 300*time.Millisecond,
		"different prototype signing contexts must not share a tally",
	)
}

func TestVoteManagerPrototypeRecordRetainedWhileContextTallyLive(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fixture := newManagerFixture(t)
		base := time.Now()
		ebHash := lcommon.NewBlake2b256([]byte("eb"))
		rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
		fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
		_, err := fixture.mgr.CommitteeForEpoch(5)
		require.NoError(t, err)
		submit := func(voterId uint64) {
			require.NoError(t, fixture.mgr.HandlePrototypeVote(
				"peer",
				fixture.makePrototypeVote(t, voterId, rbHash),
			))
		}

		submit(5)
		time.Sleep(time.Until(base.Add(9 * time.Minute)))
		submit(6) // keep the context-specific tally live
		time.Sleep(time.Until(base.Add(voteStoreTTL + time.Minute)))
		submit(5) // must deduplicate even though voter 5's record is old

		fixture.mgr.mu.Lock()
		tally := fixture.mgr.tallies[tallyKey{
			slotNo:           577,
			ebHash:           ebHash,
			announcingRbHash: rbHash,
		}]
		record := fixture.mgr.voteRecords[lcommon.LeiosVoteId{
			SlotNo: 577, VoterId: 5,
		}]
		fixture.mgr.mu.Unlock()
		require.NotNil(t, tally)
		assert.Len(t, tally.verifiedVotes, 2)
		assert.Equal(t, rbHash, record.announcingRbHash)
	})
}

func TestVoteManagerPrototypeUsesRegisteredKey(t *testing.T) {
	t.Parallel()

	key, err := ParseVoteSigningKey(fmt.Sprintf("%064x", 999))
	require.NoError(t, err)
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			hash := hex.EncodeToString(f.members[3].PoolKeyHash)
			cfg.KeyProvider = &fakeLeiosKeyProvider{keys: map[string]*lcommon.LeiosKey{
				hash: registeredVoteKey(t, key),
			}}
			// Let this one registered voter certify the block.
			f.params.tau = big.NewRat(0, 1)
		},
	)
	subID, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subID)
	poolMember := fixture.members[3]
	committee, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	voterID, ok := committee.VoterIdFor(poolMember.PoolKeyHash)
	require.True(t, ok)
	rbHash := lcommon.NewBlake2b256([]byte("registered-key-rb"))
	ebHash := lcommon.NewBlake2b256([]byte("registered-key-eb"))
	fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	signature, err := SignVote(key, PrototypeVoteMessageBytes(rbHash))
	require.NoError(t, err)

	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"peer",
		lcommon.LeiosPrototypeVote{
			AnnouncingRbHash: rbHash,
			VoterId:          voterID,
			VoteSignature:    signature,
		},
	))
	voteID := lcommon.LeiosVoteId{
		SlotNo: 577, VoterId: voterID,
	}
	raws := fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteID})
	require.Len(t, raws, 1)
	fixture.mgr.mu.Lock()
	stored, ok := fixture.mgr.votesById[voteID]
	if ok {
		storedCopy := *stored
		stored = &storedCopy
	}
	fixture.mgr.mu.Unlock()
	require.True(t, ok)
	assert.Equal(t, "peer", stored.originConn)
	assert.True(t, stored.verified)

	evt := testutil.RequireReceive(
		t, quorumCh, testutil.AsyncWait, "quorum with one registered voter",
	)
	quorum, ok := evt.Data.(EbQuorumEvent)
	require.True(t, ok)
	require.Equal(t, rbHash, quorum.AnnouncingRbHash)
	require.Equal(t, poolMember.Stake, quorum.VerifiedStake)
	cert := quorum.Certificate
	require.NotNil(t, cert)
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature,
		PrototypeVoteMessageBytes(rbHash),
	))
}

// TestVoteManagerValidatesAndEnablesVotingForPoolOutsideCommittee proves a
// pool with a real on-chain registered key, but zero stake in the current
// epoch's snapshot (so it can never be a ComputeCommittee member this
// epoch), can still ValidateVotingKey and EnableVoting: both must resolve
// the on-chain key for that specific pool independent of committee
// membership, since committee selection is re-evaluated every epoch and a
// pool not selected today may be selected once stake shifts.
func TestVoteManagerValidatesAndEnablesVotingForPoolOutsideCommittee(
	t *testing.T,
) {
	t.Parallel()

	key := testSigningKey(t, 210)
	proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	var poolKeyHash lcommon.PoolKeyHash
	poolKeyHash[0] = 0xfa // not one of the fixture's 10 staked pools
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(poolKeyHash[:]): {
						PublicKey:       key.PublicKeyBytes(),
						PossessionProof: proof,
					},
				},
			}
		},
	)
	committee, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	_, isMember := committee.VoterIdFor(poolKeyHash[:])
	require.False(
		t,
		isMember,
		"test setup: pool must have no stake and no committee seat",
	)

	require.NoError(t, fixture.mgr.ValidateVotingKey(poolKeyHash, key))
	require.NoError(t, fixture.mgr.EnableVoting(poolKeyHash, key))

	fixture.mgr.mu.Lock()
	votingKey := fixture.mgr.votingKey
	fixture.mgr.mu.Unlock()
	require.NotNil(t, votingKey)
	assert.True(t, votingKey.PublicKey().Equal(key.PublicKey()))
}

// TestVoteManagerResolvesOnChainKeyForSnapshot proves the core
// behavior of the Musashi w32 cutover: a committee member with a
// PoP-valid registered key verifies through KeyProvider alone, with no
// Registry entry and no derivation fallback involved.
func TestVoteManagerResolvesOnChainKeyForSnapshot(t *testing.T) {
	t.Parallel()

	key := testSigningKey(t, 123)
	proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	var member CommitteeMember
	var keyProvider *fakeLeiosKeyProvider
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			keyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       key.PublicKeyBytes(),
						PossessionProof: proof,
					},
				},
			}
			cfg.KeyProvider = keyProvider
		},
	)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	sig, err := SignVote(key, VoteMessageBytes(577, ebHash))
	require.NoError(t, err)
	require.NoError(t, fixture.mgr.HandleLegacyVote("peer", lcommon.LeiosLegacyVote{
		SlotNo:            577,
		EndorserBlockHash: ebHash,
		VoterId:           member.VoterId,
		VoteSignature:     sig,
	}))
	// keyProvider is assigned by the customize closure the fixture builder
	// above invokes synchronously; nilaway does not follow that callback.
	//nolint:nilaway // assigned by the fixture closure above
	keyProvider.mu.Lock()
	resolvedSnapshotEpoch := keyProvider.snapshotEpoch
	keyProvider.mu.Unlock()
	require.Equal(
		t,
		CommitteeSnapshotEpoch(5),
		resolvedSnapshotEpoch,
		"key lookup must use the same snapshot epoch as committee stake",
	)
	fixture.mgr.mu.Lock()
	stored, ok := fixture.mgr.votesById[lcommon.LeiosVoteId{
		SlotNo: 577, VoterId: member.VoterId,
	}]
	fixture.mgr.mu.Unlock()
	require.True(t, ok)
	assert.True(t, stored.verified)
}

// A prototype vote from a seat with no registered key must neither enter
// the store nor reach the relay.
func TestVoteManagerDoesNotRelayPrototypeVoteForKeylessSeat(
	t *testing.T,
) {
	t.Parallel()

	var member CommitteeMember
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{}
		},
	)
	rbHash := lcommon.NewBlake2b256([]byte("keyless-seat-rb"))
	ebHash := lcommon.NewBlake2b256([]byte("keyless-seat-eb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	subID, relayCh := fixture.eventBus.Subscribe(VoteReceivedEventType)
	defer fixture.eventBus.Unsubscribe(VoteReceivedEventType, subID)
	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"peer",
		fixture.makePrototypeVote(t, member.VoterId, rbHash),
	))
	testutil.RequireNoReceive(
		t,
		relayCh,
		300*time.Millisecond,
		"a keyless seat vote must not be relayed",
	)
	voteID := lcommon.LeiosVoteId{SlotNo: 577, VoterId: member.VoterId}
	fixture.mgr.mu.Lock()
	stored := fixture.mgr.votesById[voteID]
	tally := fixture.mgr.tallies[tallyKey{
		slotNo:           577,
		ebHash:           ebHash,
		announcingRbHash: rbHash,
	}]
	fixture.mgr.mu.Unlock()

	assert.Nil(
		t,
		stored,
		"a vote for a keyless seat must not be stored",
	)
	assert.Nil(t, tally, "a dropped vote must not create a tally")
}

// A pool must have a usable on-chain registration before it can vote.
func TestVoteManagerRejectsLocalVotingWithoutRegistration(t *testing.T) {
	t.Parallel()

	var member CommitteeMember
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{}
		},
	)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[member.VoterId]

	err := fixture.mgr.ValidateVotingKey(poolKeyHash, key)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "on-chain")
	err = fixture.mgr.EnableVoting(poolKeyHash, key)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "on-chain")

	fixture.mgr.mu.Lock()
	votingKey := fixture.mgr.votingKey
	fixture.mgr.mu.Unlock()
	assert.Nil(t, votingKey, "a keyless pool must remain non-voting")
}

// The registered key verifies a vote for its seat and a mismatched key fails.
func TestVoteManagerUsesOnlyRegisteredKeyForSeat(
	t *testing.T,
) {
	t.Parallel()

	onChainKey := testSigningKey(t, 203)
	proof, err := signWithDST(onChainKey, onChainKey.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	var member CommitteeMember
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       onChainKey.PublicKeyBytes(),
						PossessionProof: proof,
					},
				},
			}
		},
	)
	rbHash := lcommon.NewBlake2b256([]byte("on-chain-authority-rb"))
	ebHash := lcommon.NewBlake2b256([]byte("on-chain-authority-eb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	// The fixture's default signing key differs from the registered key.
	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"peer-mismatched",
		fixture.makePrototypeVote(t, member.VoterId, rbHash),
	))
	voteID := lcommon.LeiosVoteId{SlotNo: 577, VoterId: member.VoterId}
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{voteID}))

	sig, err := SignVote(onChainKey, PrototypeVoteMessageBytes(rbHash))
	require.NoError(t, err)
	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"peer-on-chain",
		lcommon.LeiosPrototypeVote{
			AnnouncingRbHash: rbHash,
			VoterId:          member.VoterId,
			VoteSignature:    sig,
		},
	))
	fixture.mgr.mu.Lock()
	stored := fixture.mgr.votesById[voteID]
	fixture.mgr.mu.Unlock()
	require.NotNil(t, stored)
	assert.True(t, stored.verified)
}

// TestVoteManagerTreatsInvalidPoPOnChainKeyAsAbsent proves an on-chain
// key whose proof of possession does not verify is excluded entirely,
// matching upstream's "invalid proofs are treated as absent" rule: the
// member's vote is dropped, exactly like a vote for a genuinely keyless
// committee seat.
func TestVoteManagerTreatsInvalidPoPOnChainKeyAsAbsent(t *testing.T) {
	t.Parallel()

	key := testSigningKey(t, 124)
	wrongKey := testSigningKey(t, 125)
	badProof, err := signWithDST(wrongKey, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	var member CommitteeMember
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       key.PublicKeyBytes(),
						PossessionProof: badProof,
					},
				},
			}
		},
	)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	sig, err := SignVote(key, VoteMessageBytes(577, ebHash))
	require.NoError(t, err)
	require.NoError(t, fixture.mgr.HandleLegacyVote("peer", lcommon.LeiosLegacyVote{
		SlotNo:            577,
		EndorserBlockHash: ebHash,
		VoterId:           member.VoterId,
		VoteSignature:     sig,
	}))
	fixture.mgr.mu.Lock()
	_, ok := fixture.mgr.votesById[lcommon.LeiosVoteId{
		SlotNo: 577, VoterId: member.VoterId,
	}]
	fixture.mgr.mu.Unlock()
	assert.False(t, ok, "a vote for a seat with an invalid-PoP key is dropped")
}

// TestVoteManagerRetriesOnChainKeyResolutionAfterTransientFailure proves a
// transient key-provider failure does not get memoized as "every seat
// keyless" for the epoch: committeeAndParamsForEpoch must fail outright
// (not cache an empty onChainKeys map) so a later, successful call can
// still resolve keys normally once the failure clears.
func TestVoteManagerRetriesOnChainKeyResolutionAfterTransientFailure(
	t *testing.T,
) {
	t.Parallel()

	key := testSigningKey(t, 126)
	proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	var member CommitteeMember
	keyProvider := &fakeLeiosKeyProvider{
		err: errors.New("store temporarily unavailable"),
	}
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = keyProvider
		},
	)

	_, err = fixture.mgr.CommitteeForEpoch(5)
	require.Error(t, err, "a failing key provider must not be papered over")
	fixture.mgr.mu.Lock()
	_, cached := fixture.mgr.committees[5]
	fixture.mgr.mu.Unlock()
	assert.False(t, cached, "a failed resolution must not be memoized")

	keyProvider.mu.Lock()
	keyProvider.err = nil
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: proof,
		},
	}
	keyProvider.mu.Unlock()

	committee, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err, "retrying after the store recovers must succeed")
	require.Equal(t, member.PoolKeyHash, committee.Members[3].PoolKeyHash)
}

func TestVoteManagerDeferredVotingReplaysLatestReadyAnnouncement(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := &fakeLeiosKeyProvider{}
	slots := &fakeSlotProvider{}
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.KeyProvider = keyProvider
			cfg.SlotProvider = slots
		},
	)
	member := fixture.members[3]
	key := fixture.keys[member.VoterId]
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)

	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	assert.Equal(t, VotingConfigurationAwaitingKey, status)
	subID, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Equal(t, member.PoolKeyHash, fixture.mgr.deferredVotingPool)
	fixture.mgr.mu.Unlock()
	slots.setOnset(602, time.Now().Add(-4*time.Nanosecond))
	staleEB := lcommon.NewBlake2b256([]byte("stale-eb"))
	staleRB := lcommon.NewBlake2b256([]byte("stale-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(599, staleRB, staleEB)
	observeOnTimeAnnouncement(t, fixture, 599, staleRB, staleEB)

	// Record both ready headers in reverse slot order. Only the latest
	// header is eligible under the production chain-choice rule.
	laterEB := lcommon.NewBlake2b256([]byte("later-eb"))
	laterRB := lcommon.NewBlake2b256([]byte("later-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(602, laterRB, laterEB)
	observeOnTimeAnnouncement(t, fixture, 602, laterRB, laterEB)
	earlierEB := lcommon.NewBlake2b256([]byte("earlier-eb"))
	earlierRB := lcommon.NewBlake2b256([]byte("earlier-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(601, earlierRB, earlierEB)
	observeOnTimeAnnouncement(t, fixture, 601, earlierRB, earlierEB)

	unacquiredEB := lcommon.NewBlake2b256([]byte("unacquired-eb"))
	unacquiredRB := lcommon.NewBlake2b256([]byte("unacquired-rb"))
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"a deferred signing key must not emit a vote",
	)

	proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	keyProvider.mu.Lock()
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: proof,
		},
	}
	keyProvider.mu.Unlock()

	fixture.eventBus.Publish(
		event.EpochTransitionEventType,
		event.NewEvent(
			event.EpochTransitionEventType,
			event.EpochTransitionEvent{NewEpoch: 6},
		),
	)
	firstEvent := testutil.RequireReceive(
		t, emittedCh, testutil.AsyncWait,
		"replay of the latest announcement after on-chain key resolution",
	)
	firstVote, ok := firstEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, laterRB, firstVote.Vote.AnnouncingRbHash)
	assert.Equal(t, member.VoterId, firstVote.Vote.VoterId)
	fixture.observeLiveAnnouncement(t, 603, unacquiredRB, unacquiredEB)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"older and unacquired announcements must not emit a vote",
	)
	fixture.mgr.mu.Lock()
	assert.Same(t, key, fixture.mgr.votingKey)
	assert.True(
		t,
		slices.Equal(fixture.mgr.votingPool, member.PoolKeyHash),
	)
	assert.Nil(t, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
	keyProvider.mu.Lock()
	assert.Equal(t, CommitteeSnapshotEpoch(6), keyProvider.snapshotEpoch)
	keyProvider.mu.Unlock()

	fixture.mgr.HandleValidatedEndorserBlock(603, unacquiredRB, unacquiredEB)
	emittedEvent := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote after the deferred announcement becomes acquired",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, unacquiredRB, emitted.Vote.AnnouncingRbHash)
	assert.Equal(t, member.VoterId, emitted.Vote.VoterId)
}

func TestVoteManagerConfigureVotingReplaysPreloadedAnnouncements(
	t *testing.T,
) {
	t.Parallel()

	var member CommitteeMember
	var key *VoteSigningKey
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			key = f.keys[member.VoterId]
			proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
			require.NoError(t, err)
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       key.PublicKeyBytes(),
						PossessionProof: proof,
					},
				},
			}
		},
	)
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)

	subID, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
	ebHash := lcommon.NewBlake2b256([]byte("preloaded-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("preloaded-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(501, rbHash, ebHash)
	fixture.observeLiveAnnouncement(t, 501, rbHash, ebHash)

	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	require.Equal(t, VotingConfigurationEnabled, status)
	emittedEvent := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"preloaded announcement replay during voting configuration",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, emitted.Vote.AnnouncingRbHash)
	assert.Equal(t, member.VoterId, emitted.Vote.VoterId)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"preloaded announcement must be replayed exactly once",
	)
}

func TestVoteManagerConfigureVotingDiscardsStaleLookupAfterActivation(
	t *testing.T,
) {
	t.Parallel()

	testCases := []struct {
		name        string
		staleResult string
	}{
		{name: "absence", staleResult: "absence"},
		{name: "mismatch", staleResult: "mismatch"},
		{name: "provider error", staleResult: "error"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			keyProvider := newBlockingInitialLeiosKeyProvider(
				CommitteeSnapshotEpoch(5),
			)
			defer keyProvider.releaseInitialLookup()
			var member CommitteeMember
			var key *VoteSigningKey
			fixture := newManagerFixture(
				t,
				func(f *managerFixture, cfg *VoteManagerConfig) {
					member = f.members[3]
					key = f.keys[member.VoterId]
					proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
					require.NoError(t, err)
					keyProvider.currentKeys = map[string]*lcommon.LeiosKey{
						hex.EncodeToString(member.PoolKeyHash): {
							PublicKey:       key.PublicKeyBytes(),
							PossessionProof: proof,
						},
					}
					cfg.KeyProvider = keyProvider
				},
			)
			require.NotNil(t, key)
			var poolKeyHash lcommon.PoolKeyHash
			copy(poolKeyHash[:], member.PoolKeyHash)

			switch testCase.staleResult {
			case "mismatch":
				staleKey := testSigningKey(t, 212)
				proof, err := signWithDST(staleKey, staleKey.PublicKeyBytes(), LeiosPoPDST)
				require.NoError(t, err)
				keyProvider.blockedKeys = map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       staleKey.PublicKeyBytes(),
						PossessionProof: proof,
					},
				}
			case "error":
				keyProvider.blockedErr = errors.New(
					"stale snapshot temporarily unavailable",
				)
			}

			subID, emittedCh := fixture.eventBus.Subscribe(
				VoteEmittedEventType,
			)
			defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
			ebHash := lcommon.NewBlake2b256([]byte("overlap-eb"))
			rbHash := lcommon.NewBlake2b256([]byte("overlap-rb"))
			fixture.mgr.HandleValidatedEndorserBlock(601, rbHash, ebHash)
			fixture.observeLiveAnnouncement(t, 601, rbHash, ebHash)

			type configureResult struct {
				status VotingConfigurationStatus
				err    error
			}
			configuredCh := make(chan configureResult, 1)
			go func() {
				status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
				configuredCh <- configureResult{status: status, err: err}
			}()
			testutil.RequireReceive(
				t,
				keyProvider.entered,
				testutil.AsyncWait,
				"initial epoch key lookup",
			)

			fixture.mgr.retryDeferredVoting(6)
			emittedEvent := testutil.RequireReceive(
				t,
				emittedCh,
				testutil.AsyncWait,
				"newer epoch voting activation",
			)
			emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
			require.True(t, ok)
			assert.Equal(t, rbHash, emitted.Vote.AnnouncingRbHash)

			keyProvider.releaseInitialLookup()
			result := testutil.RequireReceive(
				t,
				configuredCh,
				testutil.AsyncWait,
				"configuration after stale lookup release",
			)
			require.NoError(t, result.err)
			assert.Equal(t, VotingConfigurationSuperseded, result.status)
			testutil.RequireNoReceive(
				t,
				emittedCh,
				100*time.Millisecond,
				"stale lookup release must not emit a duplicate vote",
			)
		})
	}
}

func TestVoteManagerConfigureVotingReportsSupersededDifferentPoolReplacement(
	t *testing.T,
) {
	t.Parallel()

	testCases := []struct {
		name           string
		replacement    string
		expectedStatus VotingConfigurationStatus
		expectError    string
	}{
		{
			name:           "success",
			replacement:    "success",
			expectedStatus: VotingConfigurationEnabled,
		},
		{
			name:           "absence",
			replacement:    "absence",
			expectedStatus: VotingConfigurationAwaitingKey,
		},
		{
			name:           "invalid proof",
			replacement:    "invalid-proof",
			expectedStatus: VotingConfigurationAwaitingKey,
		},
		{
			name:           "mismatch",
			replacement:    "mismatch",
			expectedStatus: VotingConfigurationFailed,
			expectError:    "does not match",
		},
		{
			name:           "provider error",
			replacement:    "provider-error",
			expectedStatus: VotingConfigurationFailed,
			expectError:    "store temporarily unavailable",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			keyProvider := newBlockingFirstLeiosKeyProvider()
			defer keyProvider.releaseFirstLookup()
			fixture := newManagerFixture(
				t,
				func(_ *managerFixture, cfg *VoteManagerConfig) {
					cfg.KeyProvider = keyProvider
				},
			)
			originalMember := fixture.members[3]
			originalKey := fixture.keys[originalMember.VoterId]
			replacementMember := fixture.members[4]
			replacementKey := fixture.keys[replacementMember.VoterId]
			require.NotNil(t, originalKey)
			require.NotNil(t, replacementKey)
			var originalPool lcommon.PoolKeyHash
			copy(originalPool[:], originalMember.PoolKeyHash)
			var replacementPool lcommon.PoolKeyHash
			copy(replacementPool[:], replacementMember.PoolKeyHash)
			require.NotEqual(t, originalPool, replacementPool)

			switch testCase.replacement {
			case "success":
				proof, err := signWithDST(replacementKey, replacementKey.PublicKeyBytes(), LeiosPoPDST)
				require.NoError(t, err)
				keyProvider.keys = map[string]*lcommon.LeiosKey{
					hex.EncodeToString(replacementPool[:]): {
						PublicKey:       replacementKey.PublicKeyBytes(),
						PossessionProof: proof,
					},
				}
			case "invalid-proof":
				keyProvider.keys = map[string]*lcommon.LeiosKey{
					hex.EncodeToString(replacementPool[:]): {
						PublicKey: replacementKey.PublicKeyBytes(),
						PossessionProof: make(
							[]byte,
							lcommon.LeiosBlsSignatureSize,
						),
					},
				}
			case "mismatch":
				mismatchedKey := testSigningKey(t, 215)
				proof, err := signWithDST(mismatchedKey, mismatchedKey.PublicKeyBytes(), LeiosPoPDST)
				require.NoError(t, err)
				keyProvider.keys = map[string]*lcommon.LeiosKey{
					hex.EncodeToString(replacementPool[:]): {
						PublicKey:       mismatchedKey.PublicKeyBytes(),
						PossessionProof: proof,
					},
				}
			case "provider-error":
				keyProvider.err = errors.New(
					"store temporarily unavailable",
				)
			}

			type configureResult struct {
				status VotingConfigurationStatus
				err    error
			}
			originalResultCh := make(chan configureResult, 1)
			go func() {
				status, err := fixture.mgr.ConfigureVoting(
					originalPool,
					originalKey,
				)
				originalResultCh <- configureResult{status: status, err: err}
			}()
			testutil.RequireReceive(
				t,
				keyProvider.entered,
				testutil.AsyncWait,
				"original voting key lookup",
			)

			replacementStatus, replacementErr := fixture.mgr.ConfigureVoting(
				replacementPool,
				replacementKey,
			)
			assert.Equal(t, testCase.expectedStatus, replacementStatus)
			if testCase.expectError == "" {
				require.NoError(t, replacementErr)
			} else {
				require.ErrorContains(
					t,
					replacementErr,
					testCase.expectError,
				)
			}

			keyProvider.releaseFirstLookup()
			originalResult := testutil.RequireReceive(
				t,
				originalResultCh,
				testutil.AsyncWait,
				"superseded original voting configuration",
			)
			require.NoError(t, originalResult.err)
			assert.Equal(
				t,
				VotingConfigurationSuperseded,
				originalResult.status,
			)
		})
	}
}

func TestVoteManagerConfigureVotingDiscardsStaleLookupAfterDeferredRetry(
	t *testing.T,
) {
	t.Parallel()

	testCases := []struct {
		name   string
		result string
	}{
		{
			name:   "absence",
			result: "absence",
		},
		{
			name:   "invalid proof",
			result: "invalid-proof",
		},
		{
			name:   "provider error",
			result: "error",
		},
		{
			name:   "mismatch",
			result: "mismatch",
		},
		{
			name:   "replay preparation failure",
			result: "replay-failure",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			keyProvider := newBlockingInitialLeiosKeyProvider(
				CommitteeSnapshotEpoch(5),
			)
			defer keyProvider.releaseInitialLookup()
			var member CommitteeMember
			var key *VoteSigningKey
			fixture := newManagerFixture(
				t,
				func(f *managerFixture, cfg *VoteManagerConfig) {
					member = f.members[3]
					key = f.keys[member.VoterId]
					cfg.KeyProvider = keyProvider
				},
			)
			require.NotNil(t, key)
			var poolKeyHash lcommon.PoolKeyHash
			copy(poolKeyHash[:], member.PoolKeyHash)
			poolHash := hex.EncodeToString(member.PoolKeyHash)
			validProof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
			require.NoError(t, err)
			validKeys := map[string]*lcommon.LeiosKey{
				poolHash: {
					PublicKey:       key.PublicKeyBytes(),
					PossessionProof: validProof,
				},
			}
			keyProvider.blockedErr = errors.New("stale initial lookup failure")
			switch testCase.result {
			case "invalid-proof":
				keyProvider.currentKeys = map[string]*lcommon.LeiosKey{
					poolHash: {
						PublicKey: key.PublicKeyBytes(),
						PossessionProof: make(
							[]byte,
							lcommon.LeiosBlsSignatureSize,
						),
					},
				}
			case "error":
				keyProvider.currentErr = errors.New(
					"newer snapshot temporarily unavailable",
				)
			case "mismatch":
				otherKey := testSigningKey(t, 213)
				otherProof, signErr := signWithDST(otherKey, otherKey.PublicKeyBytes(), LeiosPoPDST)
				require.NoError(t, signErr)
				keyProvider.currentKeys = map[string]*lcommon.LeiosKey{
					poolHash: {
						PublicKey:       otherKey.PublicKeyBytes(),
						PossessionProof: otherProof,
					},
				}
			case "replay-failure":
				keyProvider.currentKeys = validKeys
				keyProvider.currentFailCall = 2
				ebHash := lcommon.NewBlake2b256([]byte("overlap-deferred-eb"))
				rbHash := lcommon.NewBlake2b256([]byte("overlap-deferred-rb"))
				fixture.mgr.HandleValidatedEndorserBlock(601, rbHash, ebHash)
				fixture.mgr.ObserveAnnouncement(601, rbHash, ebHash)
			}

			type configureResult struct {
				status VotingConfigurationStatus
				err    error
			}
			configuredCh := make(chan configureResult, 1)
			go func() {
				status, configureErr := fixture.mgr.ConfigureVoting(
					poolKeyHash,
					key,
				)
				configuredCh <- configureResult{
					status: status,
					err:    configureErr,
				}
			}()
			testutil.RequireReceive(
				t,
				keyProvider.entered,
				testutil.AsyncWait,
				"initial epoch key lookup",
			)

			fixture.mgr.retryDeferredVoting(6)
			keyProvider.releaseInitialLookup()
			result := testutil.RequireReceive(
				t,
				configuredCh,
				testutil.AsyncWait,
				"configuration after stale lookup release",
			)
			require.NoError(t, result.err)
			assert.Equal(t, VotingConfigurationSuperseded, result.status)
			fixture.mgr.mu.Lock()
			assert.Nil(t, fixture.mgr.votingKey)
			assert.Same(t, key, fixture.mgr.deferredVotingKey)
			fixture.mgr.mu.Unlock()

			keyProvider.mu.Lock()
			keyProvider.currentErr = nil
			keyProvider.currentFailCall = 0
			keyProvider.currentKeys = validKeys
			keyProvider.mu.Unlock()
			fixture.mgr.retryDeferredVoting(7)
			fixture.mgr.mu.Lock()
			assert.Same(t, key, fixture.mgr.votingKey)
			assert.Nil(t, fixture.mgr.deferredVotingKey)
			fixture.mgr.mu.Unlock()
		})
	}
}

func TestVoteManagerConfigureVotingDoesNotBeatNewerInFlightRetry(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := newBlockingInitialLeiosKeyProvider(
		CommitteeSnapshotEpoch(5),
	)
	keyProvider.blockCurrent = true
	defer keyProvider.releaseInitialLookup()
	defer keyProvider.releaseCurrentLookup()
	var member CommitteeMember
	var key *VoteSigningKey
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			key = f.keys[member.VoterId]
			cfg.KeyProvider = keyProvider
		},
	)
	require.NotNil(t, key)
	proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	keyProvider.blockedKeys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: proof,
		},
	}
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)

	type configureResult struct {
		status VotingConfigurationStatus
		err    error
	}
	configuredCh := make(chan configureResult, 1)
	go func() {
		status, configureErr := fixture.mgr.ConfigureVoting(poolKeyHash, key)
		configuredCh <- configureResult{status: status, err: configureErr}
	}()
	testutil.RequireReceive(
		t,
		keyProvider.entered,
		testutil.AsyncWait,
		"initial epoch key lookup",
	)
	retryDone := make(chan struct{})
	go func() {
		fixture.mgr.retryDeferredVoting(6)
		close(retryDone)
	}()
	testutil.RequireReceive(
		t,
		keyProvider.currentEntered,
		testutil.AsyncWait,
		"newer retry key lookup",
	)

	keyProvider.releaseInitialLookup()
	result := testutil.RequireReceive(
		t,
		configuredCh,
		testutil.AsyncWait,
		"configuration while newer retry remains in flight",
	)
	require.NoError(t, result.err)
	assert.Equal(t, VotingConfigurationSuperseded, result.status)
	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Same(t, key, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()

	keyProvider.releaseCurrentLookup()
	testutil.RequireReceive(t, retryDone, testutil.AsyncWait, "newer deferred retry")
	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Same(t, key, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

func TestVoteManagerConfigureVotingReportsReplayPreparationFailure(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := &fakeLeiosKeyProvider{failOnCall: 2}
	var member CommitteeMember
	var key *VoteSigningKey
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			key = f.keys[member.VoterId]
			proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
			require.NoError(t, err)
			keyProvider.keys = map[string]*lcommon.LeiosKey{
				hex.EncodeToString(member.PoolKeyHash): {
					PublicKey:       key.PublicKeyBytes(),
					PossessionProof: proof,
				},
			}
			keyProvider.failErr = errors.New(
				"committee keys temporarily unavailable",
			)
			cfg.KeyProvider = keyProvider
		},
	)
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)

	subID, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
	ebHash := lcommon.NewBlake2b256([]byte("failed-preparation-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("failed-preparation-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(501, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(501, rbHash, ebHash)

	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	assert.Equal(t, VotingConfigurationRetryPending, status)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"failed replay preparation must leave voting disabled",
	)
	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Same(t, key, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

func TestVoteManagerDeferredVotingRetriesFailedReplayLookup(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := &fakeLeiosKeyProvider{}
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.KeyProvider = keyProvider
		},
	)
	member := fixture.members[3]
	key := fixture.keys[member.VoterId]
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)

	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	require.Equal(t, VotingConfigurationAwaitingKey, status)
	subID, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
	ebHash := lcommon.NewBlake2b256([]byte("replay-provider-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("replay-provider-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(501, rbHash, ebHash)
	fixture.observeLiveAnnouncement(t, 501, rbHash, ebHash)

	proof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	keyProvider.mu.Lock()
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: proof,
		},
	}
	// ConfigureVoting made call 1. The deferred authorization lookup below
	// is call 2; fail call 3, when replay resolves the full committee.
	keyProvider.failOnCall = 3
	keyProvider.failErr = errors.New(
		"committee key store temporarily unavailable",
	)
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(5)

	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"failed replay lookup must not emit a vote",
	)
	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Same(t, key, fixture.mgr.deferredVotingKey)
	assert.True(
		t,
		slices.Equal(fixture.mgr.deferredVotingPool, member.PoolKeyHash),
	)
	fixture.mgr.mu.Unlock()

	keyProvider.mu.Lock()
	keyProvider.failOnCall = 0
	keyProvider.failErr = nil
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(5)

	emittedEvent := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"announcement replay after committee provider recovery",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, emitted.Vote.AnnouncingRbHash)
	assert.Equal(t, member.VoterId, emitted.Vote.VoterId)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"recovered replay must emit the announcement exactly once",
	)
	fixture.mgr.mu.Lock()
	assert.Same(t, key, fixture.mgr.votingKey)
	assert.Nil(t, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

func TestVoteManagerDeferredVotingRejectsInvalidAuthorization(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := &fakeLeiosKeyProvider{}
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.KeyProvider = keyProvider
		},
	)
	member := fixture.members[3]
	key := fixture.keys[member.VoterId]
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)

	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	require.Equal(t, VotingConfigurationAwaitingKey, status)

	keyProvider.mu.Lock()
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: make([]byte, lcommon.LeiosBlsSignatureSize),
		},
	}
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(6)

	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Same(t, key, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()

	validProof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	keyProvider.mu.Lock()
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: validProof,
		},
	}
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(7)

	fixture.mgr.mu.Lock()
	assert.Same(t, key, fixture.mgr.votingKey)
	assert.Nil(t, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

func TestVoteManagerDeferredVotingRetryRetainsMismatchedKeyUntilRecovery(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := &fakeLeiosKeyProvider{}
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.KeyProvider = keyProvider
		},
	)
	member := fixture.members[3]
	key := fixture.keys[member.VoterId]
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	require.Equal(t, VotingConfigurationAwaitingKey, status)

	subID, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
	firstEB := lcommon.NewBlake2b256([]byte("mismatch-first-eb"))
	firstRB := lcommon.NewBlake2b256([]byte("mismatch-first-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(601, firstRB, firstEB)
	fixture.observeLiveAnnouncement(t, 601, firstRB, firstEB)

	mismatchedKey := testSigningKey(t, 211)
	mismatchedProof, err := signWithDST(mismatchedKey, mismatchedKey.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	keyProvider.mu.Lock()
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       mismatchedKey.PublicKeyBytes(),
			PossessionProof: mismatchedProof,
		},
	}
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(6)

	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Same(t, key, fixture.mgr.deferredVotingKey)
	assert.True(
		t,
		slices.Equal(fixture.mgr.deferredVotingPool, member.PoolKeyHash),
	)
	fixture.mgr.mu.Unlock()
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo: 601, VoterId: member.VoterId,
	}}))
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"a mismatched deferred key must not emit a vote",
	)

	secondEB := lcommon.NewBlake2b256([]byte("mismatch-recovery-eb"))
	secondRB := lcommon.NewBlake2b256([]byte("mismatch-recovery-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(701, secondRB, secondEB)
	fixture.observeLiveAnnouncement(t, 701, secondRB, secondEB)
	validProof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	keyProvider.mu.Lock()
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: validProof,
		},
	}
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(7)

	emittedEvent := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote emission after mismatched registration recovers",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, secondRB, emitted.Vote.AnnouncingRbHash)
	fixture.mgr.mu.Lock()
	assert.Same(t, key, fixture.mgr.votingKey)
	assert.Nil(t, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

func TestVoteManagerDeferredVotingRetryRetainsProviderFailureUntilRecovery(
	t *testing.T,
) {
	t.Parallel()

	keyProvider := &fakeLeiosKeyProvider{}
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.KeyProvider = keyProvider
		},
	)
	member := fixture.members[3]
	key := fixture.keys[member.VoterId]
	require.NotNil(t, key)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	status, err := fixture.mgr.ConfigureVoting(poolKeyHash, key)
	require.NoError(t, err)
	require.Equal(t, VotingConfigurationAwaitingKey, status)

	subID, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subID)
	firstEB := lcommon.NewBlake2b256([]byte("provider-first-eb"))
	firstRB := lcommon.NewBlake2b256([]byte("provider-first-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(601, firstRB, firstEB)
	fixture.observeLiveAnnouncement(t, 601, firstRB, firstEB)
	keyProvider.mu.Lock()
	keyProvider.err = errors.New("store temporarily unavailable")
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(6)

	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Same(t, key, fixture.mgr.deferredVotingKey)
	assert.True(
		t,
		slices.Equal(fixture.mgr.deferredVotingPool, member.PoolKeyHash),
	)
	fixture.mgr.mu.Unlock()
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo: 601, VoterId: member.VoterId,
	}}))
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"a failed deferred provider lookup must not emit a vote",
	)

	secondEB := lcommon.NewBlake2b256([]byte("provider-recovery-eb"))
	secondRB := lcommon.NewBlake2b256([]byte("provider-recovery-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(701, secondRB, secondEB)
	fixture.observeLiveAnnouncement(t, 701, secondRB, secondEB)
	validProof, err := signWithDST(key, key.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	keyProvider.mu.Lock()
	keyProvider.err = nil
	keyProvider.keys = map[string]*lcommon.LeiosKey{
		hex.EncodeToString(member.PoolKeyHash): {
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: validProof,
		},
	}
	keyProvider.mu.Unlock()
	fixture.mgr.retryDeferredVoting(7)

	emittedEvent := testutil.RequireReceive(
		t,
		emittedCh,
		testutil.AsyncWait,
		"vote emission after deferred provider recovery",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, secondRB, emitted.Vote.AnnouncingRbHash)
	fixture.mgr.mu.Lock()
	assert.Same(t, key, fixture.mgr.votingKey)
	assert.Nil(t, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

func TestVoteManagerConfigureVotingRejectsResolvedMismatch(t *testing.T) {
	t.Parallel()

	onChainKey := testSigningKey(t, 210)
	proof, err := signWithDST(onChainKey, onChainKey.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	var member CommitteeMember
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       onChainKey.PublicKeyBytes(),
						PossessionProof: proof,
					},
				},
			}
		},
	)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[member.VoterId]
	require.NotNil(t, key)

	status, err := fixture.mgr.ConfigureVoting(
		poolKeyHash,
		key,
	)
	require.Error(t, err)
	assert.Equal(t, VotingConfigurationFailed, status)
	assert.Contains(t, err.Error(), "does not match")
	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Nil(t, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

func TestVoteManagerConfigureVotingPropagatesKeyProviderFailure(
	t *testing.T,
) {
	t.Parallel()

	member := CommitteeMember{}
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				err: errors.New("store temporarily unavailable"),
			}
		},
	)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[member.VoterId]
	require.NotNil(t, key)

	status, err := fixture.mgr.ConfigureVoting(
		poolKeyHash,
		key,
	)
	require.Error(t, err)
	assert.Equal(t, VotingConfigurationFailed, status)
	assert.Contains(t, err.Error(), "store temporarily unavailable")
	fixture.mgr.mu.Lock()
	assert.Nil(t, fixture.mgr.votingKey)
	assert.Nil(t, fixture.mgr.deferredVotingKey)
	fixture.mgr.mu.Unlock()
}

// TestVoteManagerEnableVotingUsesRotatedRegistration proves
// a real on-chain key rotation is not blocked by a private-harness Registry
// entry still holding the pre-rotation key: a non-nil KeyProvider is the
// authoritative, PoP-verified trust source.
func TestVoteManagerEnableVotingUsesRotatedRegistration(
	t *testing.T,
) {
	t.Parallel()

	rotatedKey := testSigningKey(t, 200)
	proof, err := signWithDST(rotatedKey, rotatedKey.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	var member CommitteeMember
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       rotatedKey.PublicKeyBytes(),
						PossessionProof: proof,
					},
				},
			}
		},
	)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	staleKey := fixture.keys[member.VoterId]
	require.False(t, staleKey.PublicKey().Equal(rotatedKey.PublicKey()))
	require.Error(t, fixture.mgr.EnableVoting(poolKeyHash, staleKey))
	require.NoError(t, fixture.mgr.ValidateVotingKey(poolKeyHash, rotatedKey))
	require.NoError(t, fixture.mgr.EnableVoting(poolKeyHash, rotatedKey))

	fixture.mgr.mu.Lock()
	votingKey := fixture.mgr.votingKey
	fixture.mgr.mu.Unlock()
	require.NotNil(t, votingKey)
	assert.True(t, votingKey.PublicKey().Equal(rotatedKey.PublicKey()))
}

// TestVoteManagerEnableVotingRejectsKeyMismatchingOnChainRegistration
// proves EnableVoting hard-rejects a configured key that disagrees with a
// resolvable on-chain key for the pool, rather than falling back to the
// registry and succeeding with a key that would never actually verify:
// resolveVoterKey (checked by every emission) prefers the same on-chain
// key, so silently enabling voting here would just make every subsequent
// emission fail instead of failing loudly now.
func TestVoteManagerEnableVotingRejectsKeyMismatchingOnChainRegistration(
	t *testing.T,
) {
	t.Parallel()

	onChainKey := testSigningKey(t, 201)
	proof, err := signWithDST(onChainKey, onChainKey.PublicKeyBytes(), LeiosPoPDST)
	require.NoError(t, err)
	wrongKey := testSigningKey(t, 202)
	var member CommitteeMember
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				keys: map[string]*lcommon.LeiosKey{
					hex.EncodeToString(member.PoolKeyHash): {
						PublicKey:       onChainKey.PublicKeyBytes(),
						PossessionProof: proof,
					},
				},
			}
		},
	)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	require.Error(t, fixture.mgr.EnableVoting(poolKeyHash, wrongKey))

	fixture.mgr.mu.Lock()
	votingKey := fixture.mgr.votingKey
	fixture.mgr.mu.Unlock()
	assert.Nil(t, votingKey, "a rejected key must not be enabled")
}

// Validation must report the provider error when registration is unavailable.
func TestVoteManagerValidateVotingKeyPropagatesKeyProviderFailure(
	t *testing.T,
) {
	t.Parallel()

	member := CommitteeMember{}
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				err: errors.New("store temporarily unavailable"),
			}
		},
	)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	err := fixture.mgr.ValidateVotingKey(
		poolKeyHash,
		fixture.keys[member.VoterId],
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "store temporarily unavailable")
}

// EnableVoting must report the provider error and leave voting disabled.
func TestVoteManagerEnableVotingPropagatesKeyProviderFailure(t *testing.T) {
	t.Parallel()

	member := CommitteeMember{}
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			member = f.members[3]
			cfg.KeyProvider = &fakeLeiosKeyProvider{
				err: errors.New("store temporarily unavailable"),
			}
		},
	)
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	err := fixture.mgr.EnableVoting(poolKeyHash, fixture.keys[member.VoterId])
	require.Error(t, err)
	assert.Contains(t, err.Error(), "store temporarily unavailable")

	fixture.mgr.mu.Lock()
	votingKey := fixture.mgr.votingKey
	fixture.mgr.mu.Unlock()
	assert.Nil(t, votingKey, "a failed lookup must not enable voting")
}

func TestVoteManagerOwnVoteRequiresCommitteeMembership(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	var poolKeyHash lcommon.PoolKeyHash
	poolKeyHash[0] = 0xee // not a committee member
	key, err := ParseVoteSigningKey(fmt.Sprintf("%064x", 999))
	require.NoError(t, err)
	fixture.mgr.EnableVoting(poolKeyHash, key)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	for voterId := range uint64(10) {
		raws := fixture.mgr.VotesByIds(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: voterId}},
		)
		assert.Empty(t, raws)
	}
}

func TestVoteManagerNoVoteWithoutVotingEnabled(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	for voterId := range uint64(10) {
		raws := fixture.mgr.VotesByIds(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: voterId}},
		)
		assert.Empty(t, raws)
	}
}

func TestVoteManagerVotesByIdsSubset(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 577, ebHash),
		),
	)
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 1, 577, ebHash),
		),
	)
	raws := fixture.retainedVotes([]lcommon.LeiosVoteId{
		{SlotNo: 577, VoterId: 0},
		{SlotNo: 577, VoterId: 9}, // unknown: omitted
	})
	require.Len(t, raws, 1)
	assert.Equal(t, uint64(0), raws[0].voterId)
}

func TestVoteManagerRollbackPrunesVotes(t *testing.T) {
	t.Parallel()

	slots := &fakeSlotProvider{slot: 510}
	fixture := newManagerFixture(t, func(_ *managerFixture, cfg *VoteManagerConfig) {
		cfg.SlotProvider = slots
	})
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 510, ebHash),
		),
	)
	slots.setSlot(590)
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 1, 590, ebHash),
		),
	)
	callsBefore := fixture.stake.callCount()

	fixture.eventBus.Publish(
		chain.ChainUpdateEventType,
		event.NewEvent(
			chain.ChainUpdateEventType,
			chain.ChainRollbackEvent{
				Point: ocommon.Point{Slot: 550},
			},
		),
	)

	testutil.WaitForCondition(t, func() bool {
		return len(fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 590, VoterId: 1}},
		)) == 0
	}, testutil.AsyncWait, "votes after the rollback point are pruned")
	assert.Len(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 510, VoterId: 0}},
		),
		1,
		"votes at or before the rollback point are retained",
	)

	// The committee memo is cleared: next lookup recomputes
	_, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	assert.Greater(t, fixture.stake.callCount(), callsBefore)
}

func TestVoteManagerEpochTransitionPrunes(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	// Epoch 3 vote (slot 350) and epoch 5 vote (slot 577)
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 350, ebHash),
		),
	)
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 1, 577, ebHash),
		),
	)

	fixture.eventBus.Publish(
		event.EpochTransitionEventType,
		event.NewEvent(
			event.EpochTransitionEventType,
			event.EpochTransitionEvent{
				PreviousEpoch: 5,
				NewEpoch:      6,
			},
		),
	)

	testutil.WaitForCondition(t, func() bool {
		return len(fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 350, VoterId: 0}},
		)) == 0
	}, testutil.AsyncWait, "votes older than the previous epoch are pruned")
	assert.Len(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 1}},
		),
		1,
		"previous-epoch votes are retained",
	)
}

func TestVoteManagerEpochTransitionPrunesPrototypeStateAndCounts(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	oldRb := lcommon.NewBlake2b256([]byte("old-rb"))
	oldEb := lcommon.NewBlake2b256([]byte("old-eb"))
	currentRb := lcommon.NewBlake2b256([]byte("current-rb"))
	currentEb := lcommon.NewBlake2b256([]byte("current-eb"))

	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"old-peer", fixture.makePrototypeVote(t, 0, oldRb),
	))
	require.NoError(t, fixture.mgr.HandlePrototypeVote(
		"current-peer", fixture.makePrototypeVote(t, 1, currentRb),
	))
	now := time.Now()
	fixture.mgr.mu.Lock()
	fixture.mgr.announcements[oldRb] = announcementRecord{
		slot: 350, epoch: 3, ebHash: oldEb, seenAt: now,
	}
	fixture.mgr.announcements[currentRb] = announcementRecord{
		slot: 577, epoch: 5, ebHash: currentEb, seenAt: now,
	}
	fixture.mgr.mu.Unlock()
	fixture.mgr.HandleValidatedEndorserBlock(350, oldRb, oldEb)
	fixture.mgr.HandleValidatedEndorserBlock(577, currentRb, currentEb)

	fixture.mgr.handleEpochTransition(event.EpochTransitionEvent{
		PreviousEpoch: 5,
		NewEpoch:      6,
	})

	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.NotContains(t, fixture.mgr.announcements, oldRb)
	assert.NotContains(t, fixture.mgr.pendingVotes, oldRb)
	assert.NotContains(t, fixture.mgr.acquiredEbs, oldEb)
	assert.Contains(t, fixture.mgr.announcements, currentRb)
	assert.Contains(t, fixture.mgr.pendingVotes, currentRb)
	assert.Contains(t, fixture.mgr.acquiredEbs, currentEb)
	assert.Equal(t, 1, fixture.mgr.pendingVoteCount)
	assert.Empty(t, fixture.mgr.pendingVoteCountByConn["old-peer"])
	assert.Equal(t, 1, fixture.mgr.pendingVoteCountByConn["current-peer"])
}

func TestVoteManagerTTLPrune(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fixture := newManagerFixture(t)

		ebHash := lcommon.NewBlake2b256([]byte("eb"))
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, 0, 577, ebHash),
			),
		)
		time.Sleep(voteStoreTTL + time.Minute)
		// Inserting another vote triggers pruning of the expired one
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, 1, 578, ebHash),
			),
		)
		assert.Empty(
			t,
			fixture.retainedVotes(
				[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
			),
			"expired votes are pruned",
		)
		assert.Len(
			t,
			fixture.retainedVotes(
				[]lcommon.LeiosVoteId{{SlotNo: 578, VoterId: 1}},
			),
			1,
		)
	})
}

func TestVoteManagerSizePrune(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	for voterId := range uint64(2) {
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, voterId, 577, ebHash),
			),
		)
	}
	fixture.fillLegacyVoteRecords(t, voteStoreMaxEntries)
	require.Len(t, fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
	), 1, "the oldest vote is retained at the limit")
	require.NoError(t, fixture.mgr.HandleLegacyVote(
		"conn-a", fixture.makeVote(t, 2, 577, ebHash),
	))
	assert.Empty(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
		),
		"oldest vote evicted at size bound",
	)
	assert.Len(
		t,
		fixture.retainedVotes([]lcommon.LeiosVoteId{
			{SlotNo: 577, VoterId: 1},
			{SlotNo: 577, VoterId: 2},
		}),
		2,
	)
}

func TestVoteManagerCommitteeMemoized(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	first, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	second, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	assert.Same(t, first, second)
	assert.Equal(t, 1, fixture.stake.callCount())
	// StakeSnapshotEpoch(5) = 5-1 = 4 (leader/committee stake is end-of-E-2 =
	// mark[E-1]); this shifted from 3 when the E-2 off-by-one was corrected.
	assert.Equal(t, uint64(4), first.SnapshotEpoch)

	_, err = fixture.mgr.CommitteeForEpoch(4)
	require.NoError(t, err)
	assert.Equal(t, 2, fixture.stake.callCount())
}

func TestVoteManagerParamsValidationFailureSurfaces(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			f.params.err = errors.New("invalid historical Dijkstra parameters")
		},
	)
	_, err := fixture.mgr.CommitteeForEpoch(5)
	require.Error(t, err)

	// Votes are dropped gracefully while params are invalid
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 577, ebHash),
		),
	)
	assert.Empty(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
		),
	)

	// Own-vote emission is also disabled
	member := fixture.members[3]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[3]
	require.NotNil(t, key)
	fixture.mgr.EnableVoting(poolKeyHash, key)
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	assert.Empty(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
		),
	)
}

func TestVoteManagerExpiredVoteIdCanBeReplaced(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fixture := newManagerFixture(t)

		ebHashA := lcommon.NewBlake2b256([]byte("eb-a"))
		ebHashB := lcommon.NewBlake2b256([]byte("eb-b"))
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, 0, 577, ebHashA),
			),
		)
		time.Sleep(voteStoreTTL + time.Minute)
		// The first vote has expired: a fresh vote with the same id must
		// replace it rather than being dropped by the stale dedup entry.
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, 0, 577, ebHashB),
			),
		)
		raws := fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
		)
		require.Len(t, raws, 1)
		assert.Equal(t, ebHashB, raws[0].ebHash)
	})
}

func TestVoteManagerNextVotesAbortDoesNotSkipVotes(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleVote(
			"conn-a",
			fixture.makeAnnouncedVote(t, 0, 577, ebHash),
		),
	)

	// Request more votes than available, then abort the wait
	done := make(chan struct{})
	resultCh := startNextVotes(fixture, done, "conn-b", 2)
	testutil.RequireNoReceive(
		t,
		resultCh,
		300*time.Millisecond,
		"NextVotes waits for the full count",
	)
	close(done)
	result := testutil.RequireReceive(
		t,
		resultCh,
		testutil.AsyncWait,
		"aborted NextVotes returns",
	)
	require.Error(t, result.err)

	// The undelivered vote must still be served on the next request
	done2 := make(chan struct{})
	defer close(done2)
	result = testutil.RequireReceive(
		t,
		startNextVotes(fixture, done2, "conn-b", 1),
		testutil.AsyncWait,
		"vote re-served after aborted request",
	)
	require.NoError(t, result.err)
	require.Len(t, result.votes, 1)
	assert.Equal(t, uint16(0), result.votes[0].VoterId)
}

func TestVoteManagerEvictedVoteDoesNotRecount(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)

	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	// Voters 0..3 hold 100+90+80+70 = 340 < 385 (tau = 7/10 of 550).
	for voterId := range uint64(3) {
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, voterId, 577, ebHash),
			),
		)
	}
	fixture.fillLegacyVoteRecords(t, voteStoreMaxEntries)
	// At capacity, voter 3's insert evicts voter 0's serving entry.
	require.NoError(t, fixture.mgr.HandleLegacyVote(
		"conn-a", fixture.makeVote(t, 3, 577, ebHash),
	))
	require.Empty(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
		),
		"voter 0's serving entry is evicted",
	)

	// Re-delivery of the evicted vote (e.g. a reconnecting peer
	// re-serving its log) must not re-count its stake: an unfixed
	// re-count reaches 440 >= 385 with a duplicate voter id, which
	// wedges certificate building for this EB permanently.
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-b",
			fixture.makeVote(t, 0, 577, ebHash),
		),
	)
	fixture.mgr.mu.Lock()
	stakeAfterRedelivery := fixture.mgr.tallies[tallyKey{
		slotNo: 577, ebHash: ebHash,
	}].verifiedStake
	fixture.mgr.mu.Unlock()
	require.Equal(t, uint64(340), stakeAfterRedelivery)
	testutil.RequireNoReceive(
		t,
		quorumCh,
		300*time.Millisecond,
		"re-delivered vote must not count toward quorum",
	)

	// Genuine quorum: voter 4 brings verified stake to 400 >= 385
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 4, 577, ebHash),
		),
	)
	evt := testutil.RequireReceive(
		t,
		quorumCh,
		testutil.AsyncWait,
		"quorum event after genuine quorum",
	)
	quorum, ok := evt.Data.(EbQuorumEvent)
	require.True(t, ok)
	assert.Equal(t, uint64(400), quorum.VerifiedStake)
	assert.Equal(t, uint64(400), quorum.ObservedStake)
	require.NotNil(t, quorum.Certificate)

	cert := quorum.Certificate
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature,
		VoteMessageBytes(cert.SlotNo, cert.EndorserBlockHash),
	))
}

func TestVoteManagerEvictedVoteEquivocationStillDetected(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)

	ebHashA := lcommon.NewBlake2b256([]byte("eb-a"))
	ebHashB := lcommon.NewBlake2b256([]byte("eb-b"))
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 577, ebHashA),
		),
	)
	fixture.fillLegacyVoteRecords(t, voteStoreMaxEntries)
	// Voter 1's insert evicts voter 0's serving entry.
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 1, 577, ebHashA),
		),
	)
	require.Empty(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
		),
	)

	// Voter 0 equivocates after eviction: the record must still hold
	// the first vote so the conflicting one is dropped.
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-b",
			fixture.makeVote(t, 0, 577, ebHashB),
		),
	)

	// Voters 2..6 hold 80+70+60+50+40 = 300 < 385 for hashB. A leaked
	// equivocating vote (voter 0's 100) would push it to 400 >= 385
	// and fire a quorum event.
	for voterId := uint64(2); voterId <= 6; voterId++ {
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, voterId, 577, ebHashB),
			),
		)
	}
	testutil.RequireNoReceive(
		t,
		quorumCh,
		300*time.Millisecond,
		"equivocating vote must not count after serving eviction",
	)
}

func TestVoteManagerRecordsRetainedWhileTallyLive(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fixture := newManagerFixture(t)
		base := time.Now()
		subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
		defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)

		ebHash := lcommon.NewBlake2b256([]byte("eb"))
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, 0, 577, ebHash),
			),
		)
		// A later vote keeps the tally alive past voter 0's record TTL
		time.Sleep(time.Until(base.Add(9 * time.Minute)))
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, 1, 577, ebHash),
			),
		)

		// Voter 0's record is past its TTL but its tally is live, so the
		// record must be retained and the re-delivered vote deduplicated.
		time.Sleep(time.Until(base.Add(voteStoreTTL + time.Minute)))
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-b",
				fixture.makeVote(t, 0, 577, ebHash),
			),
		)

		// Voters 2..4 bring verified stake to exactly 400 >= 385; a
		// re-counted voter 0 would have produced a duplicate voter id and
		// wedged certificate building instead.
		for voterId := uint64(2); voterId <= 4; voterId++ {
			require.NoError(
				t,
				fixture.mgr.HandleLegacyVote(
					"conn-a",
					fixture.makeVote(t, voterId, 577, ebHash),
				),
			)
		}
		evt := testutil.RequireReceive(
			t,
			quorumCh,
			testutil.AsyncWait,
			"quorum reached with deduplicated stake",
		)
		quorum, ok := evt.Data.(EbQuorumEvent)
		require.True(t, ok)
		assert.Equal(t, uint64(400), quorum.VerifiedStake)

		// Once the tally itself expires, the records go with it and the
		// same vote id is accepted fresh.
		time.Sleep(time.Until(base.Add(2*voteStoreTTL + 5*time.Minute)))
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-b",
				fixture.makeVote(t, 0, 577, ebHash),
			),
		)
		assert.Len(
			t,
			fixture.retainedVotes(
				[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
			),
			1,
			"vote accepted fresh after its tally expired",
		)
	})
}

func TestVoteManagerLocalVoteBypassesRecordCapacity(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 0, 577, ebHash),
		),
	)

	fixture.fillLegacyVoteRecords(t, voteRecordMaxEntries)

	// The node's own vote must bypass the capacity cap
	member := fixture.members[3]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[3]
	require.NotNil(t, key)
	fixture.mgr.EnableVoting(poolKeyHash, key)
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	assert.Len(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
		),
		1,
		"local vote emitted despite full record ledger",
	)
}

func TestVoteManagerSlotWindowRejects(t *testing.T) {
	t.Parallel()

	// The past bound is the vote window (offset after the EB produce slot at
	// which voting closes); the future bound is the clock-skew tolerance.
	const voteWindow = 10
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = &fakeSlotProvider{slot: 1000}
			cfg.CertifyByDeadlineSlots = voteWindow
		},
	)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	for _, tc := range []struct {
		name     string
		slot     uint64
		voterId  uint64
		accepted bool
	}{
		{"past edge accepted", 1000 - voteWindow + 1, 0, true},
		{"vote window closed", 1000 - voteWindow, 1, false},
		{"future edge accepted", 1000 + slotWindowFutureTolerance, 2, true},
		{"too far future", 1000 + slotWindowFutureTolerance + 1, 3, false},
	} {
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, tc.voterId, tc.slot, ebHash),
			),
			tc.name,
		)
		raws := fixture.retainedVotes([]lcommon.LeiosVoteId{
			{SlotNo: tc.slot, VoterId: tc.voterId},
		})
		if tc.accepted {
			assert.Len(t, raws, 1, tc.name)
		} else {
			assert.Empty(t, raws, tc.name)
		}
	}

	// Out-of-window endorser blocks must not trigger local votes
	member := fixture.members[3]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	key := fixture.keys[3]
	require.NotNil(t, key)
	fixture.mgr.EnableVoting(poolKeyHash, key)
	oldSlot := uint64(1000 - voteWindow - 100)
	rbHash := lcommon.NewBlake2b256([]byte("old-announcing-rb"))
	fixture.mgr.HandleValidatedEndorserBlock(oldSlot, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(oldSlot, rbHash, ebHash)
	assert.Empty(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: oldSlot, VoterId: 3}},
		),
		"no local vote for an out-of-window endorser block",
	)
}

func TestVoteManagerAcceptsRelayedPrototypeVoteDuringCertificationWindow(
	t *testing.T,
) {
	t.Parallel()

	const (
		voteWindow      = 10
		certifyDeadline = 20
		currentSlot     = 1013
		voteSlot        = 1000
	)
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = &fakeSlotProvider{slot: currentSlot}
			cfg.CertifyByDeadlineSlots = certifyDeadline
		},
	)
	ebHash := lcommon.NewBlake2b256([]byte("certification-window-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("certification-window-rb"))

	// Local production has closed for this announcement.
	member := fixture.members[3]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	require.NoError(t, fixture.mgr.EnableVoting(poolKeyHash, fixture.keys[3]))
	fixture.mgr.HandleValidatedEndorserBlock(voteSlot, rbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(voteSlot, rbHash, ebHash)
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo:  voteSlot,
		VoterId: 3,
	}}))

	// A vote relayed by the prototype node is still useful while the
	// certification phase remains open.
	vote := fixture.makePrototypeVote(t, 0, rbHash)

	require.NoError(t, fixture.mgr.HandlePrototypeVote("relay", vote))
	assert.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo:  voteSlot,
		VoterId: vote.VoterId,
	}}), 1)
}

func TestVoteManagerRollbackAllowsReVoteForNewChain(t *testing.T) {
	t.Parallel()

	fixture := newManagerFixture(t)
	ebHashA := lcommon.NewBlake2b256([]byte("eb-a"))
	ebHashB := lcommon.NewBlake2b256([]byte("eb-b"))
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 1, 590, ebHashA),
		),
	)

	fixture.eventBus.Publish(
		chain.ChainUpdateEventType,
		event.NewEvent(
			chain.ChainUpdateEventType,
			chain.ChainRollbackEvent{
				Point: ocommon.Point{Slot: 550},
			},
		),
	)
	testutil.WaitForCondition(t, func() bool {
		return len(fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 590, VoterId: 1}},
		)) == 0
	}, testutil.AsyncWait, "rolled-back vote is pruned")

	// The rollback also dropped the dedup record, so a vote for the
	// replacement chain's endorser block is accepted rather than being
	// mistaken for equivocation.
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 1, 590, ebHashB),
		),
	)
	raws := fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 590, VoterId: 1}},
	)
	require.Len(t, raws, 1)
	assert.Equal(t, ebHashB, raws[0].ebHash)
}

func TestVoteManagerRollbackRejectsInFlightLocalPrototypeVote(t *testing.T) {
	t.Parallel()

	params := newBlockingParamsProvider()
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)
	member := fixture.members[3]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	// EnableVoting no longer resolves the epoch's committee (see
	// resolveOnChainKeyForPool), so it no longer risks blocking on the
	// params provider here; safe to call through the real public API.
	require.NoError(t, fixture.mgr.EnableVoting(poolKeyHash, fixture.keys[3]))
	rbHash := lcommon.NewBlake2b256([]byte("rolled-back-rb"))
	ebHash := lcommon.NewBlake2b256([]byte("rolled-back-eb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	done := make(chan struct{})
	go func() {
		defer close(done)
		fixture.mgr.HandleValidatedEndorserBlock(577, rbHash, ebHash)
	}()
	testutil.RequireReceive(
		t,
		params.entered,
		testutil.AsyncWait,
		"committee lookup",
	)
	fixture.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: 550},
	})
	close(params.release)
	testutil.RequireReceive(t, done, testutil.AsyncWait, "in-flight emission exit")

	testutil.RequireNoReceive(
		t, emittedCh, 300*time.Millisecond,
		"rolled-back announcement must not publish a local vote",
	)
	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo: 577, VoterId: 3,
	}}))
	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.NotContains(t, fixture.mgr.announcements, rbHash)
	assert.NotContains(t, fixture.mgr.acquiredEbs, ebHash)
	assert.NotContains(t, fixture.mgr.votedAnnouncements, rbHash)
}

func TestVoteManagerRollbackRejectsInFlightResolvedPrototypeVote(t *testing.T) {
	t.Parallel()

	params := newBlockingParamsProvider()
	fixture := newManagerFixture(
		t,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.ParamsProvider = params
		},
	)
	rbHash := lcommon.NewBlake2b256([]byte("rolled-back-rb"))
	ebHash := lcommon.NewBlake2b256([]byte("rolled-back-eb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	vote := fixture.makePrototypeVote(t, 3, rbHash)
	done := make(chan error, 1)
	go func() {
		done <- fixture.mgr.HandlePrototypeVote("peer", vote)
	}()
	testutil.RequireReceive(
		t,
		params.entered,
		testutil.AsyncWait,
		"committee lookup",
	)
	fixture.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: 550},
	})
	close(params.release)
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "resolved vote exit",
	))

	assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo: 577, VoterId: 3,
	}}))
	fixture.mgr.mu.Lock()
	defer fixture.mgr.mu.Unlock()
	assert.Empty(t, fixture.mgr.tallies)
	assert.Empty(t, fixture.mgr.voteRecords)
}

func TestVoteManagerLateVotesAreNotPeerMisbehavior(t *testing.T) {
	t.Parallel()

	const voteWindow = 10
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.PromRegistry = prometheus.NewRegistry()
			cfg.SlotProvider = &fakeSlotProvider{slot: 1000}
			cfg.CertifyByDeadlineSlots = voteWindow
		},
	)
	ebHash := lcommon.NewBlake2b256([]byte("late-eb"))
	rejected := fixture.mgr.metrics.votesRejectedTotal.WithLabelValues(
		voteNotEmittedSlotWindow,
	)
	before := promtestutil.ToFloat64(rejected)

	// Late votes relayed honestly are dropped, never counted as strikes.
	lateCount := 3 * voteInvalidPeerLimit
	for i := range lateCount {
		slot := uint64(1000 - voteWindow - i)
		require.NoError(
			t,
			fixture.mgr.HandleLegacyVote(
				"relay",
				fixture.makeVote(t, uint64(i%4), slot, ebHash),
			),
			"late vote %d must not be peer misbehavior",
			i,
		)
		assert.Empty(t, fixture.retainedVotes([]lcommon.LeiosVoteId{
			{SlotNo: slot, VoterId: uint64(i % 4)},
		}), "late vote %d must not be stored", i)
	}
	assert.EqualValues(
		t,
		lateCount,
		promtestutil.ToFloat64(rejected)-before,
		"slot_window rejection metric must still count late votes",
	)

	// Late votes must not consume the budget for genuinely invalid ones
	// from the same connection: the limit still trips at exactly the limit.
	invalid := lcommon.LeiosLegacyVote{}
	for range voteInvalidPeerLimit - 1 {
		require.NoError(t, fixture.mgr.HandleLegacyVote("relay", invalid))
	}
	require.ErrorIs(
		t,
		fixture.mgr.HandleLegacyVote("relay", invalid),
		ErrPeerMisbehavior,
	)

	// Votes too far in the future are not exempt.
	for i := range voteInvalidPeerLimit - 1 {
		require.NoError(t, fixture.mgr.HandleLegacyVote(
			"skewed",
			fixture.makeVote(
				t,
				uint64(i%4),
				1000+slotWindowFutureTolerance+1+uint64(i),
				ebHash,
			),
		))
	}
	require.ErrorIs(
		t,
		fixture.mgr.HandleLegacyVote(
			"skewed",
			fixture.makeVote(t, 0, 1000+slotWindowFutureTolerance+100, ebHash),
		),
		ErrPeerMisbehavior,
	)
}

func TestVoteManagerLatePrototypeVotesAreNotPeerMisbehavior(t *testing.T) {
	t.Parallel()

	const voteWindow = 10
	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.PromRegistry = prometheus.NewRegistry()
			cfg.SlotProvider = &fakeSlotProvider{slot: 1000}
			cfg.CertifyByDeadlineSlots = voteWindow
		},
	)
	rejected := fixture.mgr.metrics.votesRejectedTotal.WithLabelValues(
		voteNotEmittedSlotWindow,
	)
	before := promtestutil.ToFloat64(rejected)

	// Votes for an announcement already behind the window, delivered
	// directly and after waiting in the pending queue.
	lateSlot := uint64(1000 - voteWindow)
	ebHash := lcommon.NewBlake2b256([]byte("late-prototype-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("late-prototype-rb"))
	queuedRbHash := lcommon.NewBlake2b256([]byte("late-queued-rb"))
	const queuedCount = 4
	for voterId := range uint64(queuedCount) {
		require.NoError(t, fixture.mgr.HandlePrototypeVote(
			"relay",
			fixture.makePrototypeVote(t, voterId, queuedRbHash),
		))
	}
	lateCount := 2 * voteInvalidPeerLimit
	fixture.mgr.ObserveAnnouncement(lateSlot, queuedRbHash, ebHash)
	fixture.mgr.ObserveAnnouncement(lateSlot, rbHash, ebHash)
	for i := range lateCount {
		require.NoError(
			t,
			fixture.mgr.HandlePrototypeVote(
				"relay",
				fixture.makePrototypeVote(t, uint64(i%4), rbHash),
			),
			"late prototype vote %d must not be peer misbehavior",
			i,
		)
	}
	assert.EqualValues(
		t,
		queuedCount+lateCount,
		promtestutil.ToFloat64(rejected)-before,
		"slot_window rejection metric must count every late vote",
	)
	for voterId := range uint64(4) {
		assert.Empty(t, fixture.retainedVotes([]lcommon.LeiosVoteId{
			{SlotNo: lateSlot, VoterId: voterId},
		}))
	}

	// The connection's invalid-vote budget is untouched by the late votes.
	invalid := lcommon.LeiosLegacyVote{}
	for range voteInvalidPeerLimit - 1 {
		require.NoError(t, fixture.mgr.HandleLegacyVote("relay", invalid))
	}
	require.ErrorIs(
		t,
		fixture.mgr.HandleLegacyVote("relay", invalid),
		ErrPeerMisbehavior,
	)
}

// TestVoteManagerRepeatedKeylessVotesDoNotExhaustVerificationBudget proves a
// peer resending a vote for a keyless seat cannot use up its verification
// budget: keyless votes are not stored, so without a remembered drop every
// copy would be admitted and a later valid vote would be dropped.
func TestVoteManagerRepeatedKeylessVotesDoNotExhaustVerificationBudget(
	t *testing.T,
) {
	t.Parallel()

	fixture := newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			partial := maps.Clone(f.registeredKeys)
			for _, member := range f.members {
				if member.VoterId == 0 {
					delete(partial, hex.EncodeToString(member.PoolKeyHash))
				}
			}
			cfg.KeyProvider = &fakeLeiosKeyProvider{keys: partial}
		},
	)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	keyless := fixture.makeVote(t, 0, 577, ebHash)
	for range 2 * voteVerificationMaxPerPeer {
		require.NoError(t, fixture.mgr.HandleLegacyVote("conn-a", keyless))
	}
	require.NoError(
		t,
		fixture.mgr.HandleLegacyVote(
			"conn-a",
			fixture.makeVote(t, 1, 577, ebHash),
		),
	)
	assert.Len(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 1}},
		),
		1,
		"a valid vote must still be admitted after repeated keyless votes",
	)
	assert.Empty(
		t,
		fixture.retainedVotes(
			[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
		),
	)
}

type frozenSnapshotEpochProvider struct {
	fakeEpochProvider
	snapshotEpoch uint64
}

func (f *frozenSnapshotEpochProvider) LeaderStakeSnapshotEpoch(uint64) uint64 {
	return f.snapshotEpoch
}

type recordingStakeProvider struct {
	epochs []uint64
}

func (r *recordingStakeProvider) GetStakeDistribution(
	epoch uint64,
) (map[string]uint64, uint64, error) {
	r.epochs = append(r.epochs, epoch)
	return nil, 0, errors.New("recorded")
}

// TestCommitteeFollowsElectionSnapshotAcrossEmptyEpoch pins that the committee
// is seated from the distribution that elects leaders in its epoch, which an
// empty epoch leaves frozen at the ledger epoch label, not from the epoch
// before the committee's own.
func TestCommitteeFollowsElectionSnapshotAcrossEmptyEpoch(t *testing.T) {
	t.Parallel()

	stake := &recordingStakeProvider{}
	mgr := &VoteManager{
		epochProvider: &frozenSnapshotEpochProvider{snapshotEpoch: 2},
		stakeProvider: stake,
		paramsProvider: &fakeParamsProvider{
			committeeSize: 10,
			tau:           big.NewRat(7, 10),
		},
	}

	_, snapshotEpoch, err := mgr.computeCommitteeEntry(9)

	require.Error(t, err)
	require.Equal(t, uint64(2), snapshotEpoch)
	require.Equal(t, []uint64{2}, stake.epochs)

	plain := &VoteManager{epochProvider: &fakeEpochProvider{}}
	require.Equal(t, CommitteeSnapshotEpoch(9), plain.committeeSnapshotEpoch(9))
}

// retainedVotes returns the retained votes among ids, servable or not. It
// probes retention where VotesByIds cannot: a legacy vote is retained and
// tallied but has no CIP-0164 form to serve.
func (f *managerFixture) retainedVotes(
	ids []lcommon.LeiosVoteId,
) []resolvedVote {
	f.mgr.mu.Lock()
	defer f.mgr.mu.Unlock()
	ret := make([]resolvedVote, 0, len(ids))
	for _, id := range ids {
		if sv, ok := f.mgr.votesById[id]; ok {
			ret = append(ret, sv.vote)
		}
	}
	return ret
}

func TestVoteManagerAcceptsBareHashPrototypeVotes(t *testing.T) {
	t.Parallel()
	slots := &fakeSlotProvider{slot: 501}
	fixture := newManagerFixture(
		t,
		withVoteRejectionMetrics,
		func(_ *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = slots
		},
	)
	for i := range uint64(voteInvalidPeerLimit + 1) {
		slot := uint64(501) + i
		slots.setOnset(slot, time.Now().Add(-time.Second))
		rbHash := lcommon.NewBlake2b256([]byte(fmt.Sprintf("bare-rb-%d", i)))
		ebHash := lcommon.NewBlake2b256([]byte(fmt.Sprintf("bare-eb-%d", i)))
		fixture.mgr.ObserveAnnouncement(slot, rbHash, ebHash)
		signature, err := SignVote(fixture.keys[3], rbHash.Bytes())
		require.NoError(t, err)
		require.NoError(
			t,
			fixture.mgr.HandlePrototypeVote(
				"reference-peer",
				lcommon.LeiosPrototypeVote{
					AnnouncingRbHash: rbHash, VoterId: 3, VoteSignature: signature,
				},
			),
		)
		fixture.mgr.mu.Lock()
		stored := fixture.mgr.votesById[lcommon.LeiosVoteId{SlotNo: slot, VoterId: 3}]
		fixture.mgr.mu.Unlock()
		require.NotNil(t, stored)
		require.True(t, stored.verified)
	}
	require.Zero(t, fixture.rejectedSignatures())
}

func TestVoteManagerRejectsNoncanonicalPrototypeSignatures(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"cbor_hash", "wrong_hash", "wrong_key"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			fixture := newManagerFixture(t, withVoteRejectionMetrics)
			rbHash := lcommon.NewBlake2b256([]byte("announcing block"))
			ebHash := lcommon.NewBlake2b256([]byte("announced block"))
			fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
			key := fixture.keys[3]
			msg := rbHash.Bytes()
			switch kind {
			case "cbor_hash":
				msg = append([]byte{0x58, 0x20}, msg...)
			case "wrong_hash":
				msg = lcommon.NewBlake2b256([]byte("different block")).Bytes()
			case "wrong_key":
				key = fixture.keys[4]
			}
			signature, err := SignVote(key, msg)
			require.NoError(t, err)
			require.NoError(
				t,
				fixture.mgr.HandlePrototypeVote(
					"peer",
					lcommon.LeiosPrototypeVote{
						AnnouncingRbHash: rbHash, VoterId: 3, VoteSignature: signature,
					},
				),
			)
			require.Empty(
				t,
				fixture.mgr.VotesByIds(
					[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 3}},
				),
			)
			require.Equal(t, float64(1), fixture.rejectedSignatures())
		})
	}
}
