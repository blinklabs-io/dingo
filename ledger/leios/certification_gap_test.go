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

	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gapPipeline builds a pipeline with the default windows (certify by 20,
// include by 40, forget at 100) whose certification gap is gap(slot).
func gapPipeline(
	t *testing.T,
	gap func(uint64) (uint64, error),
) *pipelineFixture {
	t.Helper()
	eb := event.NewEventBus(nil, nil)
	t.Cleanup(eb.Stop)
	sp := &fakeSlotProvider{}
	ep := &fakeEpochProvider{}
	mgr, err := NewPipelineManager(PipelineManagerConfig{
		EventBus:         eb,
		SlotProvider:     sp,
		EpochProvider:    ep,
		Timing:           DefaultPipelineTiming(),
		CertificationGap: gap,
	})
	require.NoError(t, err)
	return &pipelineFixture{mgr: mgr, eventBus: eb, slot: sp, epoch: ep}
}

func constantGap(gap uint64) func(uint64) (uint64, error) {
	return func(uint64) (uint64, error) { return gap, nil }
}

// certifyAt observes an endorser block announced at announcingSlot and
// reports its quorum offset slots later.
func certifyAt(
	f *pipelineFixture,
	announcingSlot, offset uint64,
) lcommon.Blake2b256 {
	hash := ebHashFor("certification-gap")
	rbHash := ebHashFor("certification-gap-rb")
	f.slot.setSlot(announcingSlot)
	f.mgr.ObserveEndorserBlock(announcingSlot, hash)
	f.slot.setSlot(announcingSlot + offset)
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            announcingSlot,
		EndorserBlockHash: hash,
		AnnouncingRbHash:  rbHash,
		Certificate:       &lcommon.LeiosEbCertificate{},
	})
	return hash
}

func TestPipelineWindowsExceedCertificationGap(t *testing.T) {
	t.Parallel()

	// The certifying block can come no earlier than 30 slots after the
	// announcement, past both default windows' reach at the deadline.
	for _, tc := range []struct {
		name     string
		gap      uint64
		quorumAt uint64
		ledAt    uint64
		eligible bool
	}{
		{"quorum at the gap", 30, 30, 30, true},
		{"quorum one past the gap", 30, 31, 31, false},
		{"certifiable past the default inclusion window", 45, 30, 45, true},
		{"gap equal to the default deadline", 20, 20, 20, true},
		{"inclusion window still closes", 30, 30, 51, false},
		{"gap under the default deadline keeps it", 12, 19, 39, true},
		{"gap under the default deadline rejects late quorum", 12, 20, 20, false},
		{"gap under the default deadline keeps inclusion", 12, 19, 40, false},
		{"no gap", 0, 20, 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := gapPipeline(t, constantGap(tc.gap))
			certifyAt(f, 10, tc.quorumAt)
			f.slot.setSlot(10 + tc.ledAt)
			want := 0
			if tc.eligible {
				want = 1
			}
			assert.Len(t, f.mgr.EligibleCertifiedEbs(), want)
		})
	}
}

// The parameters of an endorser block's own epoch decide its windows, so a
// change at an epoch boundary applies to the blocks announced after it.
func TestPipelineWindowsFollowCertificationGapAcrossEpochs(t *testing.T) {
	t.Parallel()

	f := gapPipeline(t, func(slot uint64) (uint64, error) {
		if slot < testSlotsPerEpoch {
			return 12, nil
		}
		return 30, nil
	})
	hash := certifyAt(f, 10, 25)
	_, tracked := f.mgr.StageOf(10, hash)
	require.True(t, tracked)
	assert.Empty(t, f.mgr.EligibleCertifiedEbs(), "epoch 0 deadline is 20")

	f.epoch.currentEpoch = 1
	certifyAt(f, testSlotsPerEpoch+10, 25)
	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1, "epoch 1 deadline follows its gap")
	assert.Equal(t, uint64(testSlotsPerEpoch+10), eligible[0].SlotNo)
}

// An instance outlives the default TTL while its certification gap is still
// ahead of it.
func TestPipelineRetainsInstanceForCertificationGap(t *testing.T) {
	t.Parallel()

	f := gapPipeline(t, constantGap(90))
	f.slot.setSlot(1)
	hash := ebHashFor("long-gap")
	f.mgr.ObserveEndorserBlock(1, hash)
	// Default TTL is 100 slots; the windows move out by 71.
	f.slot.setSlot(1 + 110)
	f.epoch.currentEpoch = 0
	f.mgr.EligibleCertifiedEbs()
	_, tracked := f.mgr.StageOf(1, hash)
	assert.True(t, tracked)
}

// A ledger that cannot tell the gap leaves the configured windows.
func TestPipelineKeepsTimingWithoutCertificationGap(t *testing.T) {
	t.Parallel()

	f := gapPipeline(t, func(uint64) (uint64, error) {
		return 30, errors.New("no dijkstra parameters")
	})
	certifyAt(f, 10, 20)
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())
}

// A gap is only looked up for the current epoch: an endorser block of another
// epoch cannot be certified, and its parameters need a database read.
func TestPipelineSkipsCertificationGapOutsideCurrentEpoch(t *testing.T) {
	t.Parallel()

	f := gapPipeline(t, func(slot uint64) (uint64, error) {
		assert.GreaterOrEqual(t, slot, uint64(testSlotsPerEpoch))
		return 30, nil
	})
	f.epoch.currentEpoch = 1
	certifyAt(f, 10, 25)
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())
}

// Votes stay admissible until the certification gap has passed, or no
// certificate the ledger would accept could ever form.
func TestVoteManagerAdmitsVotesUntilCertificationGap(t *testing.T) {
	t.Parallel()

	const voteSlot = 500
	for _, tc := range []struct {
		name     string
		offset   uint64
		accepted bool
	}{
		{"at the gap", 30, true},
		{"past the gap", 31, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture := newManagerFixture(
				t,
				func(_ *managerFixture, cfg *VoteManagerConfig) {
					cfg.SlotProvider = &fakeSlotProvider{
						slot: voteSlot + tc.offset,
					}
					cfg.CertificationGap = constantGap(30)
				},
			)
			ebHash := lcommon.NewBlake2b256([]byte("eb"))
			require.NoError(t, fixture.mgr.HandleLegacyVote(
				"conn-a",
				fixture.makeVote(t, 1, voteSlot, ebHash),
			))
			votes := fixture.retainedVotes([]lcommon.LeiosVoteId{
				{SlotNo: voteSlot, VoterId: 1},
			})
			assert.Equal(t, tc.accepted, len(votes) == 1)
		})
	}
}
