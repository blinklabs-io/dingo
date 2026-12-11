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
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// voteWindowDeadline is the end of the harness announcement's vote period.
const voteWindowDeadline = voteWindowOpens + voteWindowLength

// notEmittedTotal sums the not-emitted counter over every reason.
func (h *voteWindowHarness) notEmittedTotal() float64 {
	var total float64
	for _, reason := range voteNotEmittedReasons {
		total += h.notEmitted(reason)
	}
	return total
}

// openVoteWindows reports how many vote windows the manager tracks. It
// releases mu before the caller asserts, so a failing assertion cannot leave
// the manager locked for the fixture's cleanup.
func (h *voteWindowHarness) openVoteWindows() int {
	h.fixture.mgr.mu.Lock()
	defer h.fixture.mgr.mu.Unlock()
	return len(h.fixture.mgr.voteWindows)
}

// untilWindowEnd advances the bubble's clock to the instant before the
// deadline, checks that nothing was counted yet, then crosses the deadline.
func (h *voteWindowHarness) untilWindowEnd(t *testing.T, before float64) {
	t.Helper()
	time.Sleep(time.Until(h.onset.Add(voteWindowDeadline - time.Nanosecond)))
	synctest.Wait()
	require.Equal(t, before, h.notEmittedTotal(),
		"nothing is counted while the window is open")
	time.Sleep(time.Nanosecond)
	synctest.Wait()
}

// An announcement whose endorser block has no validation result by the end
// of its window -- the block was not acquired, its validation was cancelled,
// superseded or found its parent unavailable, or it validated as invalid, so
// HandleValidatedEndorserBlock is never called -- is counted once as
// not_validated when its window ends, as the Haskell node's vote rounds count
// a reason when their window closes.
func TestVoteManagerCountsUndecidedAnnouncementAtWindowEnd(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		h.observe()
		h.untilWindowEnd(t, 0)

		assert.False(t, h.voted())
		assert.Equal(t, float64(1),
			h.notEmitted(voteNotEmittedNotValidated))
		assert.Zero(t, h.notEmitted(voteNotEmittedValidationDeadline),
			"no validation finished, late or otherwise")
		assert.Equal(t, float64(1), h.notEmittedTotal(),
			"exactly one reason for the announcement")

		// Validation that publishes after the window ended cannot vote,
		// and the announcement already has its reason.
		time.Sleep(time.Second)
		h.validate()
		assert.False(t, h.voted())
		assert.Equal(t, float64(1), h.notEmittedTotal(),
			"a late validation does not count a second reason")
	})
}

func TestVoteManagerWindowEndSkipsVotedAnnouncement(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		h.announce()
		h.untilWindowEnd(t, 0)

		assert.True(t, h.voted())
		assert.Zero(t, h.notEmittedTotal(),
			"a voted announcement has no not-emitted reason")
	})
}

func TestVoteManagerWindowEndSkipsAlreadyReasonedAnnouncement(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		// The header reached this node after L_hdr, so emission declines
		// it as late_header when the EB validates.
		late := h.onset.Add(voteHeaderPeriod + time.Millisecond)
		time.Sleep(time.Until(late))
		h.fixture.mgr.observeAnnouncement(
			headerArmingRbSlot, voteWindowRbHash, voteWindowEbHash, 0, late,
		)
		h.validate()
		require.Equal(t, float64(1), h.notEmitted(voteNotEmittedLateHeader))
		h.untilWindowEnd(t, 1)

		assert.False(t, h.voted())
		assert.Equal(t, float64(1), h.notEmittedTotal(),
			"the window's end does not count a decided announcement again")
	})
}

func TestVoteManagerWindowEndCountsLateHeaderWithoutValidation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		late := h.onset.Add(voteHeaderPeriod + time.Millisecond)
		time.Sleep(time.Until(late))
		h.fixture.mgr.observeAnnouncement(
			headerArmingRbSlot, voteWindowRbHash, voteWindowEbHash, 0, late,
		)
		h.untilWindowEnd(t, 0)

		assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedLateHeader))
		assert.Equal(t, float64(1), h.notEmittedTotal())
	})
}

func TestVoteManagerWindowEndCountsSupersededAnnouncements(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		h.observe()
		// A later announcement takes the tip before either validates.
		laterRb := lcommon.NewBlake2b256([]byte("later-announcing-rb"))
		laterEb := lcommon.NewBlake2b256([]byte("later-announced-eb"))
		h.fixture.mgr.observeAnnouncement(
			headerArmingRbSlot+1, laterRb, laterEb, 0, h.onset,
		)
		h.untilWindowEnd(t, 0)

		assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedNotLatestRb),
			"the older announcement is no longer the latest RB")
		assert.Equal(t, float64(1),
			h.notEmitted(voteNotEmittedNotValidated),
			"the latest announcement's EB never validated")
		assert.Equal(t, float64(2), h.notEmittedTotal())
	})
}

func TestVoteManagerWindowEndCountsRolledBackAnnouncement(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
		h.observe()
		h.fixture.mgr.handleChainHeaderInvalidation(
			chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.Point{Slot: headerArmingRbSlot - 1},
				RbHashes: []lcommon.Blake2b256{voteWindowRbHash},
				Reason:   "test",
			},
		)
		h.untilWindowEnd(t, 0)

		assert.Equal(t, float64(1), h.notEmitted(voteNotEmittedSuperseded))
		assert.Equal(t, float64(1), h.notEmittedTotal())
	})
}

// Window-end accounting is bounded: Stop cancels every open window, and an
// ended window is pruned with the rest of the announcement state.
func TestVoteManagerVoteWindowsAreBounded(t *testing.T) {
	t.Parallel()

	t.Run("stop cancels open windows", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
			h.observe()
			require.NoError(t, h.fixture.mgr.Stop())
			time.Sleep(time.Until(h.onset.Add(voteWindowDeadline)))
			synctest.Wait()
			assert.Zero(t, h.notEmittedTotal(), "no accounting after Stop")
			assert.Zero(t, h.openVoteWindows())
		})
	})

	t.Run("ended windows are pruned", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
			h.observe()
			h.untilWindowEnd(t, 0)
			require.Equal(t, 1, h.openVoteWindows(),
				"kept to recognize late attempts")

			time.Sleep(voteStoreTTL + time.Nanosecond)
			mgr := h.fixture.mgr
			mgr.mu.Lock()
			mgr.prunePrototypeStateLocked(time.Now())
			mgr.mu.Unlock()
			assert.Zero(t, h.openVoteWindows())
		})
	})

	t.Run("an announcement past its window opens none", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
			time.Sleep(time.Until(h.onset.Add(voteWindowDeadline)))
			h.observe()
			assert.Zero(t, h.openVoteWindows())
		})
	})
}
