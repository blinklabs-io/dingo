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
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeVoteTiming supplies the CIP-164 header and vote periods.
type fakeVoteTiming struct {
	header, vote time.Duration
	err          error
}

func (f fakeVoteTiming) LeiosVotingParameters(
	uint64,
) (time.Duration, time.Duration, error) {
	return f.header, f.vote, f.err
}

// fakeSlotOnset is a slot provider on which every slot begins at onset.
type fakeSlotOnset struct {
	*fakeSlotProvider
	onset time.Time
	err   error
}

func (f fakeSlotOnset) SlotToTime(uint64) (time.Time, error) {
	return f.onset, f.err
}

type voteWindowHarness struct {
	fixture *managerFixture
	onset   time.Time
}

const (
	voteHeaderPeriod = time.Second
	// voteWindowOpens is the equivocation-detection wait, three header
	// periods after the announcing slot begins.
	voteWindowOpens  = 3 * voteHeaderPeriod
	voteWindowLength = 4 * time.Second
)

// onTimeVoteTiming is a header and vote period pair with a resolvable window.
var onTimeVoteTiming = fakeVoteTiming{
	header: voteHeaderPeriod, vote: voteWindowLength,
}

func newVoteWindowHarness(
	t *testing.T,
	timing fakeVoteTiming,
	onsetErr error,
) *voteWindowHarness {
	t.Helper()
	onset := time.Now()
	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	return &voteWindowHarness{
		onset: onset,
		fixture: newHeaderArmingFixture(
			t,
			slots,
			func(_ *managerFixture, cfg *VoteManagerConfig) {
				cfg.PromRegistry = prometheus.NewRegistry()
				cfg.VotingParamsProvider = timing
				cfg.SlotProvider = fakeSlotOnset{
					fakeSlotProvider: slots, onset: onset, err: onsetErr,
				}
			},
		),
	}
}

var (
	voteWindowRbHash = lcommon.NewBlake2b256([]byte("announcing-rb"))
	voteWindowEbHash = lcommon.NewBlake2b256([]byte("announced-eb"))
)

// validate records the EB's semantic validation at the harness clock.
func (h *voteWindowHarness) validate() {
	h.fixture.mgr.HandleValidatedEndorserBlock(
		headerArmingRbSlot, voteWindowRbHash, voteWindowEbHash,
	)
}

// observe arms the announcement from a header that arrived at the onset of
// its slot, inside the header period.
func (h *voteWindowHarness) observe() {
	h.fixture.mgr.observeAnnouncement(
		headerArmingRbSlot, voteWindowRbHash, voteWindowEbHash, 0, h.onset,
	)
}

func (h *voteWindowHarness) announce() {
	h.validate()
	h.observe()
}

func (h *voteWindowHarness) voted() bool {
	return len(h.fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
		SlotNo:  headerArmingRbSlot,
		VoterId: headerArmingSeatedVoterId,
	}})) == 1
}

func (h *voteWindowHarness) notEmitted(reason string) float64 {
	return promtestutil.ToFloat64(
		h.fixture.mgr.metrics.votesNotEmittedTotal.WithLabelValues(reason),
	)
}

// pendingVote captures the pending timer and the work its callback will run.
func (h *voteWindowHarness) pendingVote() (scheduledVote, func()) {
	mgr := h.fixture.mgr
	mgr.mu.Lock()
	defer mgr.mu.Unlock()
	vote := mgr.scheduledVotes[voteWindowRbHash]
	record := mgr.announcements[voteWindowRbHash]
	lifecycle := mgr.lifecycle
	return vote, func() {
		mgr.runScheduledVote(voteWindowRbHash, record, lifecycle, vote.id)
	}
}

func TestVoteManagerHoldsVoteUntilWindowOpens(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		time.Sleep(time.Until(h.onset.Add(time.Second)))

		h.announce()
		assert.False(t, h.voted(), "no vote before the window opens")
		scheduled, _ := h.pendingVote()
		require.NotNil(t, scheduled.timer)

		// A repeated observation of the same announcement arms nothing new.
		h.announce()
		repeated, _ := h.pendingVote()
		require.Same(t, scheduled.timer, repeated.timer, "one timer per announcement")

		time.Sleep(time.Until(h.onset.Add(voteWindowOpens - time.Nanosecond)))
		synctest.Wait()
		require.False(t, h.voted(), "the window is still closed")
		beforeOpening, _ := h.pendingVote()
		require.Same(t, scheduled.timer, beforeOpening.timer)
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		assert.True(t, h.voted(), "the timer casts the vote once the window opens")
	})
}

func TestVoteManagerVotesImmediatelyInsideWindow(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		time.Sleep(time.Until(h.onset.Add(voteWindowOpens + voteWindowLength - time.Millisecond)))

		h.announce()
		assert.True(t, h.voted(), "the instant before the deadline is inside the window")
		scheduled, _ := h.pendingVote()
		assert.Nil(t, scheduled.timer)
	})
}

func TestVoteManagerDropsVoteAfterWindowCloses(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		// The EB validated inside the window; the announcement is only seen
		// once the window has closed. CIP-164 requires the vote before the
		// deadline, so the deadline itself is already closed.
		time.Sleep(time.Until(h.onset.Add(voteWindowOpens)))
		h.validate()
		time.Sleep(time.Until(h.onset.Add(voteWindowOpens + voteWindowLength)))
		h.observe()
		assert.False(t, h.voted())
		scheduled, _ := h.pendingVote()
		assert.Nil(t, scheduled.timer, "a closed window arms no timer")
		assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedTooLate))
	})
}

// CIP-164 defines the voting window only through the protocol parameters
// and the slot onset, so an announcement whose window cannot be resolved is
// not voted on rather than voted on without one.
func TestVoteManagerDeclinesVoteWithoutWindow(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		timing   fakeVoteTiming
		onsetErr error
	}{
		"timing unavailable": {
			timing: fakeVoteTiming{err: errors.New("no pparams")},
		},
		"slot onset unavailable": {
			timing:   onTimeVoteTiming,
			onsetErr: errors.New("past the horizon"),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				h := newVoteWindowHarness(t, tc.timing, tc.onsetErr)
				h.announce()
				assert.False(t, h.voted())
				scheduled, _ := h.pendingVote()
				assert.Nil(t, scheduled.timer)
				assert.Equal(t, float64(1),
					h.notEmitted(voteNotEmittedTimingUnavailable))
			})
		})
	}
}

func TestVoteManagerStopCancelsScheduledVotes(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		h.announce()
		scheduled, fire := h.pendingVote()
		require.NotNil(t, scheduled.timer)

		require.NoError(t, h.fixture.mgr.Stop())
		require.False(t, scheduled.timer.Stop(), "the manager stopped the timer")

		// Exercise the callback race in which the timer has already fired.
		time.Sleep(time.Until(h.onset.Add(voteWindowOpens)))
		fire()
		require.False(t, h.voted(), "no vote after Stop")
	})
}

// stageSignedVote signs through the production path, then lets the fixture
// change the state before commit. The caller holds the local emission lock.
func stageSignedVote(
	t *testing.T,
	m *VoteManager,
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
) func() {
	t.Helper()
	plan, ok := m.prepareLocalVote(rbHash, record, lifecycle)
	require.True(t, ok, "the vote must be eligible before signing")
	require.Len(t, plan.candidates, 1)
	require.True(t, m.localVoteCurrent(rbHash, record, lifecycle))
	candidate := plan.candidates[0]
	sig, ok := m.signLocalVote(&plan, candidate)
	require.True(t, ok, "the eligible vote must produce a signature")
	require.NotEmpty(t, sig)
	return func() {
		m.commitLocalVote(&plan, candidate, sig)
	}
}

func stageValidatedVote(
	t *testing.T,
	m *VoteManager,
	slot uint64,
	rbHash, ebHash lcommon.Blake2b256,
) func() {
	t.Helper()
	record, lifecycle, ready := m.recordValidatedEndorserBlock(slot, rbHash, ebHash)
	require.True(t, ready, "the validated EB must match its announcement")
	return stageSignedVote(t, m, rbHash, record, lifecycle)
}

func TestVoteManagerDropsSignedVoteAtDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		time.Sleep(time.Until(h.onset.Add(voteWindowOpens + voteWindowLength - time.Millisecond)))
		h.observe()
		m := h.fixture.mgr
		m.localEmissionMu.Lock()
		defer m.localEmissionMu.Unlock()
		commit := stageValidatedVote(t, m, headerArmingRbSlot, voteWindowRbHash, voteWindowEbHash)
		time.Sleep(time.Millisecond)
		commit()

		assert.False(t, h.voted(), "a signed vote must commit before the window closes")
		assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedTooLate))
		assert.Equal(t, float64(0), h.notEmitted(voteNotEmittedNotInserted))
	})
}

func TestVoteManagerScheduledVoteAcrossStopCastsNothing(t *testing.T) {
	t.Parallel()
	cases := map[string]bool{"stop": false, "stop then start": true}
	for name, restart := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
				h.announce()
				scheduled, _ := h.pendingVote()
				require.NotNil(t, scheduled.timer)

				// Run the scheduled callback's claim and sign phases before
				// changing the manager lifecycle and trying to commit.
				require.True(t, scheduled.timer.Stop())
				time.Sleep(time.Until(h.onset.Add(voteWindowOpens)))
				mgr := h.fixture.mgr
				require.True(t, mgr.takeScheduledVote(voteWindowRbHash, scheduled.id))
				mgr.mu.Lock()
				record := mgr.announcements[voteWindowRbHash]
				lifecycle := mgr.lifecycle
				mgr.mu.Unlock()
				mgr.localEmissionMu.Lock()
				defer mgr.localEmissionMu.Unlock()
				commit := stageSignedVote(t, mgr, voteWindowRbHash, record, lifecycle)
				require.NoError(t, mgr.Stop())
				if restart {
					require.NoError(t, mgr.Start(t.Context()))
				}
				commit()
				assert.False(t, h.voted(), "a timer of a stopped lifecycle voted")
				assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedSuperseded))
			})
		})
	}
}

func TestVoteManagerRejectsCancelledTimerAfterRollback(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		h.announce()
		scheduled, fire := h.pendingVote()
		require.NotNil(t, scheduled.timer)

		h.fixture.mgr.handleRollback(chain.ChainRollbackEvent{
			Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
		})
		require.False(t, scheduled.timer.Stop(), "rollback stopped the timer")
		time.Sleep(time.Until(h.onset.Add(voteWindowOpens)))
		assert.False(t, h.fixture.mgr.takeScheduledVote(voteWindowRbHash, scheduled.id),
			"a rolled-back announcement is unavailable to the timer")
		fire()
		assert.False(t, h.voted())
		assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedSuperseded))
		assert.Equal(t, float64(0), h.notEmitted(voteNotEmittedNotInserted))
	})
}

func TestVoteManagerCancelledTimerKeepsReplacement(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		h.announce()
		cancelled, fire := h.pendingVote()
		require.NotNil(t, cancelled.timer)
		h.fixture.mgr.handleRollback(chain.ChainRollbackEvent{
			Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
		})
		h.announce()
		replacement, _ := h.pendingVote()
		require.NotNil(t, replacement.timer)
		require.NotEqual(t, cancelled.id, replacement.id)

		fire()
		current, _ := h.pendingVote()
		require.Same(t, replacement.timer, current.timer)
		assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedSuperseded))
		time.Sleep(voteWindowOpens)
		synctest.Wait()
		require.True(t, h.voted(), "the replacement still casts its vote")
	})
}

// A competing header can arrive while the vote is being signed outside the
// state lock, so the commit reapplies the CIP-164 chain-choice rules and
// counts the reason rather than a generic refusal.
func TestVoteManagerCommitRechecksChainChoice(t *testing.T) {
	t.Parallel()
	issuer := lcommon.PoolKeyHash{0x01}
	cases := map[string]struct {
		during func(*VoteManager)
		reason string
	}{
		"newer RB": {
			during: func(m *VoteManager) {
				m.handleChainHeaderObserved(chain.ChainHeaderObservedEvent{
					Slot:   headerArmingRbSlot,
					RbHash: lcommon.NewBlake2b256([]byte("same-slot-rb")),
					Issuer: lcommon.PoolKeyHash{0x02},
				})
			},
			reason: voteNotEmittedNotLatestRb,
		},
		"RB equivocation": {
			during: func(m *VoteManager) {
				for _, name := range []string{"equivocal-a", "equivocal-b"} {
					m.handleChainHeaderObserved(chain.ChainHeaderObservedEvent{
						Slot:   headerArmingRbSlot,
						RbHash: lcommon.NewBlake2b256([]byte(name)),
						Issuer: issuer,
					})
				}
			},
			reason: voteNotEmittedRbEquivocation,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
				time.Sleep(time.Until(h.onset.Add(voteWindowOpens)))
				h.observe()
				m := h.fixture.mgr
				m.localEmissionMu.Lock()
				defer m.localEmissionMu.Unlock()
				commit := stageValidatedVote(t, m, headerArmingRbSlot, voteWindowRbHash, voteWindowEbHash)
				tc.during(m)
				commit()

				assert.False(t, h.voted())
				assert.Equal(t, float64(1), h.notEmitted(tc.reason))
				assert.Equal(t, float64(0), h.notEmitted(voteNotEmittedNotInserted))
			})
		})
	}
}

// CIP-164 equivocation is two headers for one Praos election, a slot and its
// issuer. A pool that equivocates in the announcing slot taints only its own
// election, so another pool's announcement for that slot keeps its vote.
func TestVoteManagerRbEquivocationIsPerIssuer(t *testing.T) {
	t.Parallel()
	announcer := lcommon.PoolKeyHash{0x01}
	cases := map[string]struct {
		equivocator lcommon.PoolKeyHash
		voted       bool
	}{
		"another pool equivocates": {
			equivocator: lcommon.PoolKeyHash{0x02},
			voted:       true,
		},
		"announcing pool equivocates": {
			equivocator: announcer,
			voted:       false,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
				time.Sleep(time.Until(h.onset.Add(voteWindowOpens)))
				mgr := h.fixture.mgr
				for _, name := range []string{"equivocal-a", "equivocal-b"} {
					mgr.handleChainHeaderObserved(chain.ChainHeaderObservedEvent{
						Slot:   headerArmingRbSlot,
						RbHash: lcommon.NewBlake2b256([]byte(name)),
						Issuer: tc.equivocator,
					})
				}
				h.validate()
				mgr.observeIssuedAnnouncement(
					headerArmingRbSlot, voteWindowRbHash, voteWindowEbHash,
					announcer, 0, h.onset,
				)
				assert.Equal(t, tc.voted, h.voted())
				want := float64(1)
				if tc.voted {
					want = 0
				}
				assert.Equal(t, want, h.notEmitted(voteNotEmittedRbEquivocation))
			})
		})
	}
}
