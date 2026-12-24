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

package leader

import (
	"bytes"
	"context"
	"crypto/sha512"
	"io"
	"log/slog"
	"maps"
	"math/big"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/consensus"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/stretchr/testify/require"
)

// pqEpochProvider is mockEpochProvider on a post-quantum network, which is
// CPraos only, with a slot clock.
type pqEpochProvider struct {
	*mockEpochProvider
	slot atomic.Uint64
}

func (p *pqEpochProvider) ConsensusModeForEpoch(
	uint64,
) (consensus.ConsensusMode, error) {
	return consensus.ConsensusModeCPraos, nil
}

func (p *pqEpochProvider) CurrentSlot() (uint64, error) {
	return p.slot.Load(), nil
}

type pqElectionFixture struct {
	election *Election
	cfg      *pqcrypto.Config
	provider *pqEpochProvider
	store    *mockScheduleStore
	// seedTaken receives once per VRF seed the election takes, which is
	// just before it starts proving.
	seedTaken chan struct{}
}

// newPQElectionFixture builds an unstarted post-quantum election in epoch 10
// whose persisted schedule leads leaderSlots.
func newPQElectionFixture(
	t *testing.T,
	leaderSlots ...uint64,
) *pqElectionFixture {
	t.Helper()
	poolId := lcommon.PoolKeyHash{1}
	cfg := &pqcrypto.Config{Enabled: true}
	copy(cfg.VRFSeed[:], bytes.Repeat([]byte{0x42}, 32))

	f := &pqElectionFixture{
		cfg:       cfg,
		provider:  &pqEpochProvider{mockEpochProvider: newMockEpochProvider()},
		store:     newMockScheduleStore(),
		seedTaken: make(chan struct{}, 16),
	}
	persisted := NewSchedule(10, poolId, 1000, 10000, electionTestNonce)
	for _, slot := range leaderSlots {
		persisted.AddLeaderSlot(slot)
	}
	require.NoError(t, f.store.SaveSchedule(persisted))

	stake := newMockStakeProvider()
	stake.totalStake = 10000
	stake.poolStakes[string(poolId[:])] = 1000
	eventBus := event.NewEventBus(nil, nil)
	t.Cleanup(eventBus.Stop)

	seed := bytes.Repeat([]byte{0x33}, pqcrypto.VRFSeedSize)
	f.election = NewElection(
		poolId,
		func() []byte {
			select {
			case f.seedTaken <- struct{}{}:
			default:
			}
			return bytes.Clone(seed)
		},
		stake,
		f.provider,
		eventBus,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	f.election.SetPQConfig(cfg)
	f.election.SetScheduleStore(f.store)
	return f
}

func (f *pqElectionFixture) hasProof(t *testing.T, slot uint64) bool {
	t.Helper()
	input, err := vrfInputForMode(
		consensus.ConsensusModeCPraos, slot, electionTestNonce,
	)
	require.NoError(t, err)
	_, _, ok := f.election.PrecomputedVRF(slot, input)
	return ok
}

// provedSlots returns the epoch 10 slots the election holds proofs for. Call
// it after Stop, which waits for every proof in flight.
func (f *pqElectionFixture) provedSlots() []uint64 {
	f.election.mu.RLock()
	defer f.election.mu.RUnlock()
	return slices.Sorted(maps.Keys(f.election.vrfProofs[10]))
}

func requireStopReturns(t *testing.T, e *Election) {
	t.Helper()
	stopped := make(chan error, 1)
	go func() { stopped <- e.Stop() }()
	require.NoError(t, testutil.RequireReceive(
		t, stopped, testutil.AsyncWait, "Stop did not return",
	))
}

func TestRestartProvesUpcomingLeaderSlotsOfPersistedSchedule(t *testing.T) {
	t.Parallel()
	f := newPQElectionFixture(t, 101, 104, 107)
	f.provider.slot.Store(104)
	require.NoError(t, f.election.Start(context.Background()))
	t.Cleanup(func() { _ = f.election.Stop() })

	testutil.WaitForCondition(t, func() bool {
		return f.hasProof(t, 104) && f.hasProof(t, 107)
	}, testutil.AsyncWait, "upcoming leader slots were not proved")

	input, err := vrfInputForMode(
		consensus.ConsensusModeCPraos, 107, electionTestNonce,
	)
	require.NoError(t, err)
	proof, output, ok := f.election.PrecomputedVRF(107, input)
	require.True(t, ok)
	var seed [pqcrypto.VRFSeedSize]byte
	copy(seed[:], bytes.Repeat([]byte{0x33}, pqcrypto.VRFSeedSize))
	vkey, err := f.cfg.VRFParams().PublicKeyObject(seed)
	require.NoError(t, err)
	valid, err := f.cfg.VRFParams().Verify(vkey, input, output, proof)
	require.NoError(t, err)
	require.True(t, valid, "the adopted proof verifies")

	requireStopReturns(t, f.election)
	require.Equal(t, []uint64{104, 107}, f.provedSlots(),
		"past and non-leader slots are not proved")
}

func TestRollbackDuringRestartProvingStillProvesLeaderSlots(t *testing.T) {
	t.Parallel()
	f := newPQElectionFixture(t, 101, 104, 107)
	require.NoError(t, f.election.Start(context.Background()))
	t.Cleanup(func() { _ = f.election.Stop() })

	testutil.RequireReceive(
		t, f.seedTaken, testutil.AsyncWait, "proving never started",
	)
	f.election.ConsensusStateRestored()

	testutil.WaitForCondition(t, func() bool {
		return f.hasProof(t, 101) && f.hasProof(t, 104) && f.hasProof(t, 107)
	}, testutil.AsyncWait, "leader slots were not proved after the rollback")
}

// hugeEpoch is far more slots than can be proved within a test.
const hugeEpoch = 1_000_000

func TestStopCancelsInFlightPQScheduleComputation(t *testing.T) {
	t.Parallel()
	f := newPQElectionFixture(t)
	f.store.loadErr = io.ErrUnexpectedEOF
	f.provider.slotsPerEpoch = hugeEpoch
	require.NoError(t, f.election.Start(context.Background()))

	testutil.RequireReceive(
		t, f.seedTaken, testutil.AsyncWait, "computation never started",
	)
	requireStopReturns(t, f.election)
}

func TestStopCancelsInFlightRestartProving(t *testing.T) {
	t.Parallel()
	leaderSlots := make([]uint64, 0, hugeEpoch)
	for slot := range uint64(hugeEpoch) {
		leaderSlots = append(leaderSlots, 10*hugeEpoch+slot)
	}
	f := newPQElectionFixture(t, leaderSlots...)
	f.provider.slotsPerEpoch = hugeEpoch
	f.provider.slot.Store(10 * hugeEpoch)
	require.NoError(t, f.election.Start(context.Background()))

	// Proofs are adopted one by one, so the first is usable while the rest
	// are still being computed.
	testutil.WaitForCondition(t, func() bool {
		return f.hasProof(t, 10*hugeEpoch)
	}, testutil.AsyncWait, "no proof was adopted")
	requireStopReturns(t, f.election)
}

func TestInvalidationCancelsInFlightPQScheduleComputation(t *testing.T) {
	t.Parallel()
	f := newPQElectionFixture(t)
	f.provider.SetEpochNonceForEpoch(11, electionTestNonce)
	f.provider.epochSlotRange = func(epoch uint64) (EpochSlotRange, error) {
		return EpochSlotRange{
			StartSlot: epoch * hugeEpoch,
			SlotCount: hugeEpoch,
		}, nil
	}
	require.NoError(t, f.election.Start(context.Background()))
	t.Cleanup(func() { _ = f.election.Stop() })
	waitForSchedule(t, f.election, testutil.AsyncWait)

	done := make(chan error, 1)
	go func() {
		done <- f.election.RefreshScheduleForEpoch(context.Background(), 11)
	}()
	testutil.RequireReceive(
		t, f.seedTaken, testutil.AsyncWait, "computation never started",
	)
	f.election.ConsensusStateRestored()

	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "invalidated computation did not return",
	))
	require.Nil(t, f.election.ScheduleForEpoch(11))
}

// A proof for a slot the pool does not lead is dropped once it is checked, not
// held until the whole range has been proved.
func TestProveLeaderSlotsRetainsOnlyEligibleProofs(t *testing.T) {
	t.Parallel()
	const slots = 16
	nonce := make([]byte, 32)
	eligibility, err := consensus.NewLeaderEligibility(
		1, 1, big.NewRat(1, 2), consensus.ConsensusModeCPraos,
	)
	require.NoError(t, err)
	lastInput, err := vrfInputForMode(
		consensus.ConsensusModeCPraos, slots-1, nonce,
	)
	require.NoError(t, err)

	release := make(chan struct{})
	releaseLast := sync.OnceFunc(func() { close(release) })
	defer releaseLast()
	var (
		mu     sync.Mutex
		proofs = make(map[string]weak.Pointer[byte])
	)
	output := func(input []byte) []byte {
		sum := sha512.Sum512(input)
		return append(sum[:], sum[:]...)
	}
	prove := func(input []byte) ([]byte, []byte, error) {
		if bytes.Equal(input, lastInput) {
			<-release
		}
		proof := make([]byte, 14<<10)
		mu.Lock()
		defer mu.Unlock()
		proofs[string(input)] = weak.Make(&proof[0])
		return proof, output(input), nil
	}

	var leaders map[uint64]PrecomputedVRF
	done := make(chan error, 1)
	go func() {
		var err error
		leaders, err = proveLeaderSlots(
			context.Background(), prove, eligibility,
			consensus.ConsensusModeCPraos, slotRange(0, slots), nonce,
		)
		done <- err
	}()

	// Every slot but the last has been proved, and the last is in flight.
	var notLed []weak.Pointer[byte]
	testutil.WaitForCondition(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(proofs) == slots-1
	}, testutil.AsyncWait, "slots were not proved")
	mu.Lock()
	for input, p := range proofs {
		eligible, err := eligibility.CheckLaVOutput(output([]byte(input)))
		require.NoError(t, err)
		if !eligible {
			notLed = append(notLed, p)
		}
	}
	mu.Unlock()
	require.NotEmpty(t, notLed)
	require.Less(t, len(notLed), slots-1)
	testutil.WaitForCondition(t, func() bool {
		runtime.GC()
		return !slices.ContainsFunc(notLed, func(p weak.Pointer[byte]) bool {
			return p.Value() != nil
		})
	}, testutil.AsyncWait, "proofs of slots not led are retained")

	releaseLast()
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "proving did not finish",
	))
	for slot, p := range leaders {
		eligible, err := eligibility.CheckLaVOutput(p.Output)
		require.NoError(t, err)
		require.True(t, eligible, "slot %d", slot)
		require.NotEmpty(t, p.Proof)
	}
	require.GreaterOrEqual(t, len(leaders), slots-1-len(notLed))
}
