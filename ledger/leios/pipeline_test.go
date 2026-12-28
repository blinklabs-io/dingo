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
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPipelineQuorumPreservesOccurrenceSlot(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	defer f.eventBus.Stop()
	hash := ebHashFor("same-content")
	f.slot.slot = 100
	f.mgr.ObserveEndorserBlock(100, hash)
	f.slot.slot = 101
	f.mgr.ObserveEndorserBlock(101, hash)
	cert := &lcommon.LeiosEbCertificate{}
	f.mgr.handleEbQuorum(
		EbQuorumEvent{SlotNo: 100, EndorserBlockHash: hash, Certificate: cert},
	)
	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1)
	require.Equal(t, uint64(100), eligible[0].SlotNo)
	require.Same(t, cert, eligible[0].Certificate)
	stage, tracked := f.mgr.StageOf(101, hash)
	require.True(t, tracked)
	require.Equal(t, StageProduce, stage)
}

func TestPipelineCleanupPreservesOtherOccurrence(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"ttl", "epoch", "rollback"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			timing := DefaultPipelineTiming()
			if kind == "epoch" {
				timing.InstanceTTLSlots = 1000
			}
			f := newPipelineFixture(t, timing)
			defer f.eventBus.Stop()
			hash := ebHashFor("same-content")
			f.slot.slot = 100
			f.mgr.ObserveEndorserBlock(100, hash)
			second := uint64(150)
			if kind == "epoch" {
				second = 200
			}
			f.slot.slot = second
			f.mgr.ObserveEndorserBlock(second, hash)
			retained := second
			switch kind {
			case "ttl":
				f.slot.slot = 200
				f.mgr.EligibleCertifiedEbs()
			case "epoch":
				f.mgr.handleEpochTransition(
					event.EpochTransitionEvent{NewEpoch: 3},
				)
			case "rollback":
				retained = 100
				f.mgr.handleRollback(
					chain.ChainRollbackEvent{Point: ocommon.Point{Slot: 100}},
				)
			}
			_, tracked := f.mgr.StageOf(retained, hash)
			require.True(t, tracked, "cleanup removed another occurrence")
		})
	}
}

// pipelineFixture wires a PipelineManager against the in-package fake
// providers (reused from manager_test.go). The fake epoch provider maps a
// slot to slot/testSlotsPerEpoch (testSlotsPerEpoch == 100).
type pipelineFixture struct {
	mgr      *PipelineManager
	eventBus *event.EventBus
	slot     *fakeSlotProvider
	epoch    *fakeEpochProvider
}

func newPipelineFixture(
	t *testing.T,
	timing PipelineTiming,
) *pipelineFixture {
	t.Helper()
	eb := event.NewEventBus(nil, nil)
	sp := &fakeSlotProvider{slot: 0}
	ep := &fakeEpochProvider{currentEpoch: 0}
	mgr, err := NewPipelineManager(PipelineManagerConfig{
		EventBus:      eb,
		SlotProvider:  sp,
		EpochProvider: ep,
		Timing:        timing,
	})
	require.NoError(t, err)
	return &pipelineFixture{mgr: mgr, eventBus: eb, slot: sp, epoch: ep}
}

func ebHashFor(s string) lcommon.Blake2b256 {
	return lcommon.NewBlake2b256([]byte(s))
}

// observeCanonicalRb records rbHash as a ranking block on the pipeline's own
// chain at slot. handleEbQuorum requires this before it will create pipeline
// state for an endorser block it never observed, so a certificate whose
// announcing ranking block was orphaned by a rollback cannot resurrect it.
func observeCanonicalRb(
	t *testing.T,
	mgr *PipelineManager,
	slot uint64,
	rbHash lcommon.Blake2b256,
) {
	t.Helper()
	mgr.handleChainBlock(chain.ChainBlockEvent{
		Point: ocommon.Point{Slot: slot, Hash: rbHash.Bytes()},
	})
}

func TestStageFor(t *testing.T) {
	t.Parallel()

	// Default timing: produce<1, diffuse<5, vote<10, certify<20,
	// inclusion<40, ttl<100 (cumulative offsets from the produce slot).
	tm := DefaultPipelineTiming()
	const ps = 1000 // produce slot
	tests := []struct {
		name      string
		now       uint64
		certified bool
		want      Stage
	}{
		{"before produce slot", ps - 3, false, StageProduce},
		{"produce window", ps + 0, false, StageProduce},
		{"diffuse window low", ps + 1, false, StageDiffuse},
		{"diffuse window high", ps + 4, false, StageDiffuse},
		{"vote window low", ps + 5, false, StageVote},
		{"vote window high", ps + 9, false, StageVote},
		{"certify window low", ps + 10, false, StageCertify},
		{"certify window high", ps + 19, false, StageCertify},
		{"past certify deadline uncertified", ps + 20, false, StageExpired},
		{"far past uncertified", ps + 99, false, StageExpired},
		{"certified early is eligible", ps + 0, true, StageEligible},
		{"certified mid inclusion", ps + 39, true, StageEligible},
		{"certified past inclusion window", ps + 40, true, StageExpired},
		{"certified past ttl", ps + 100, true, StageExpired},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := stageFor(ps, tc.now, tm, tc.certified)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestPipelineTimingValidate(t *testing.T) {
	t.Parallel()

	require.NoError(t, DefaultPipelineTiming().Validate())

	zero := DefaultPipelineTiming()
	zero.VoteWindowSlots = 0
	require.Error(t, zero.Validate())

	nonMonotonic := DefaultPipelineTiming()
	// certify deadline earlier than the vote window violates ordering
	nonMonotonic.CertifyByDeadlineSlots = 1
	require.Error(t, nonMonotonic.Validate())
}

func TestMayProduceEndorserBlock(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	const slot = 500

	// Current slot equals the produce slot: allowed.
	f.slot.slot = slot
	d, err := f.mgr.MayProduceEndorserBlock(slot)
	require.NoError(t, err)
	assert.True(t, d.Allowed)
	assert.Equal(t, uint64(slot+1), d.WindowEnd)

	// Before the produce slot: window not yet open.
	f.slot.slot = slot - 1
	d, err = f.mgr.MayProduceEndorserBlock(slot)
	require.NoError(t, err)
	assert.False(t, d.Allowed)
	assert.Contains(t, d.Reason, "not yet open")

	// After the produce window: closed.
	f.slot.slot = slot + 1
	d, err = f.mgr.MayProduceEndorserBlock(slot)
	require.NoError(t, err)
	assert.False(t, d.Allowed)
	assert.Contains(t, d.Reason, "closed")

	// An EB already observed for the slot blocks production.
	f.slot.slot = slot
	f.mgr.ObserveEndorserBlock(slot, ebHashFor("eb"))
	d, err = f.mgr.MayProduceEndorserBlock(slot)
	require.NoError(t, err)
	assert.False(t, d.Allowed)
	assert.Contains(t, d.Reason, "already observed")
}

func TestObserveEndorserBlockRejectsFutureSlots(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	f.slot.slot = 1000

	// A far-future slot must be ignored so a peer cannot pre-seed it.
	future := uint64(1000 + observeFutureToleranceSlots + 5)
	f.mgr.ObserveEndorserBlock(future, ebHashFor("future-eb"))
	f.mgr.mu.Lock()
	_, exists := f.mgr.instances[future]
	f.mgr.mu.Unlock()
	assert.False(t, exists, "far-future observations must be ignored")

	// The legitimate producer can still produce for that slot when it opens.
	f.slot.slot = future
	d, err := f.mgr.MayProduceEndorserBlock(future)
	require.NoError(t, err)
	assert.True(
		t,
		d.Allowed,
		"a pre-seeded future slot must not block production",
	)

	// A near-future observation within tolerance (clock skew) is accepted.
	f.slot.slot = 2000
	near := uint64(2000 + 1)
	f.mgr.ObserveEndorserBlock(near, ebHashFor("near-eb"))
	f.mgr.mu.Lock()
	_, nearExists := f.mgr.instances[near]
	f.mgr.mu.Unlock()
	assert.True(
		t,
		nearExists,
		"near-future observations within tolerance are accepted",
	)
}

func TestObserveAndCertifySingleEb(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	const slot = 300
	hash := ebHashFor("eb-a")
	cert := &lcommon.LeiosEbCertificate{SlotNo: slot, EndorserBlockHash: hash}
	rbHash := ebHashFor("announcing-rb")

	f.slot.slot = slot
	f.mgr.ObserveEndorserBlock(slot, hash)
	// Idempotent re-observation does not create a duplicate or equivocation.
	f.mgr.ObserveEndorserBlock(slot, hash)

	// Not yet certified -> not eligible.
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())

	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            slot,
		EndorserBlockHash: hash,
		Epoch:             0,
		Certificate:       cert,
		AnnouncingRbHash:  rbHash,
	})

	// Within the inclusion window -> eligible, certificate captured verbatim.
	f.slot.slot = slot + 5
	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1)
	assert.Equal(t, uint64(slot), eligible[0].SlotNo)
	assert.Same(t, cert, eligible[0].Certificate)
	assert.Equal(t, rbHash, eligible[0].AnnouncingRbHash)

	// Past the inclusion window -> no longer eligible.
	f.slot.slot = slot + DefaultPipelineTiming().RbInclusionWindowSlots
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())
}

func TestEbEquivocationExcludesFromEligibility(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	const slot = 300
	hashA := ebHashFor("eb-a")
	hashB := ebHashFor("eb-b")
	cert := &lcommon.LeiosEbCertificate{}

	f.slot.slot = slot
	f.mgr.ObserveEndorserBlock(slot, hashA)
	f.mgr.ObserveEndorserBlock(slot, hashB) // distinct EB, same slot

	// Both are certified, but both were flagged equivocated.
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            slot,
		EndorserBlockHash: hashA,
		Certificate:       cert,
	})
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            slot,
		EndorserBlockHash: hashB,
		Certificate:       cert,
	})

	f.slot.slot = slot + 5
	assert.Empty(
		t,
		f.mgr.EligibleCertifiedEbs(),
		"equivocated endorser blocks must never be eligible for inclusion",
	)
}

func TestEbEquivocationMetricCountsOncePerSlot(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	mgr, err := NewPipelineManager(PipelineManagerConfig{
		EventBus:      event.NewEventBus(nil, nil),
		SlotProvider:  &fakeSlotProvider{slot: 300},
		EpochProvider: &fakeEpochProvider{},
		Timing:        DefaultPipelineTiming(),
		PromRegistry:  reg,
	})
	require.NoError(t, err)

	const slot = 300
	// Three distinct EBs for one slot is still a single equivocating slot.
	mgr.ObserveEndorserBlock(slot, ebHashFor("eb-a"))
	mgr.ObserveEndorserBlock(slot, ebHashFor("eb-b"))
	mgr.ObserveEndorserBlock(slot, ebHashFor("eb-c"))

	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(mgr.metrics.ebEquivocationTotal),
		"equivocation metric must count slots, not additional EBs",
	)
}

func TestEbCertifiedMetricCountsEbOnceAcrossAnnouncementContexts(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	mgr, err := NewPipelineManager(PipelineManagerConfig{
		EventBus:      event.NewEventBus(nil, nil),
		SlotProvider:  &fakeSlotProvider{slot: 300},
		EpochProvider: &fakeEpochProvider{},
		Timing:        DefaultPipelineTiming(),
		PromRegistry:  reg,
	})
	require.NoError(t, err)

	hash := ebHashFor("eb-a")
	for _, rbHash := range []lcommon.Blake2b256{
		ebHashFor("announcing-rb-a"),
		ebHashFor("announcing-rb-b"),
	} {
		observeCanonicalRb(t, mgr, 300, rbHash)
		mgr.handleEbQuorum(EbQuorumEvent{
			SlotNo:            300,
			EndorserBlockHash: hash,
			AnnouncingRbHash:  rbHash,
			Certificate:       &lcommon.LeiosEbCertificate{},
		})
	}

	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(mgr.metrics.ebCertifiedTotal),
		"certification is an EB-level transition, not a certificate count",
	)
	mgr.mu.Lock()
	eb := mgr.occurrenceLocked(300, hash)
	if eb == nil {
		mgr.mu.Unlock()
		t.Fatal("certified EB is not tracked")
	}
	certificateCount := len(eb.certificates)
	mgr.mu.Unlock()
	assert.Equal(t, 2, certificateCount)
}

func TestEbQuorumPastCertifyDeadlineRejected(t *testing.T) {
	t.Parallel()

	tm := DefaultPipelineTiming()
	const slot = 300
	hash := ebHashFor("eb-late")

	// A certificate arriving one slot before the deadline is accepted.
	inTime := newPipelineFixture(t, tm)
	inTime.slot.slot = slot
	inTime.mgr.ObserveEndorserBlock(slot, hash)
	inTime.slot.slot = slot + tm.CertifyByDeadlineSlots - 1
	inTime.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            slot,
		EndorserBlockHash: hash,
		Certificate:       &lcommon.LeiosEbCertificate{},
	})
	require.Len(t, inTime.mgr.EligibleCertifiedEbs(), 1)

	// A certificate arriving at the deadline offset is too late: the EB
	// stays tracked but is never certified, so it can never become eligible.
	late := newPipelineFixture(t, tm)
	late.slot.slot = slot
	late.mgr.ObserveEndorserBlock(slot, hash)
	late.slot.slot = slot + tm.CertifyByDeadlineSlots
	late.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            slot,
		EndorserBlockHash: hash,
		Certificate:       &lcommon.LeiosEbCertificate{},
	})
	assert.Empty(t, late.mgr.EligibleCertifiedEbs())
	late.mgr.mu.Lock()
	eb := late.mgr.occurrenceLocked(slot, hash)
	late.mgr.mu.Unlock()
	require.NotNil(t, eb, "a late-certified EB stays tracked")
	assert.False(t, eb.certified, "a late certificate must not certify the EB")
}

func TestStageGaugesReflectUncertifiedStages(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	mgr, err := NewPipelineManager(PipelineManagerConfig{
		EventBus:      event.NewEventBus(nil, nil),
		SlotProvider:  &fakeSlotProvider{slot: 1000},
		EpochProvider: &fakeEpochProvider{},
		Timing:        DefaultPipelineTiming(),
		PromRegistry:  reg,
	})
	require.NoError(t, err)
	sp := mgr.slotProvider.(*fakeSlotProvider)

	// Observed at the current slot -> offset 0 -> produce stage.
	mgr.ObserveEndorserBlock(1000, ebHashFor("eb-p"))
	stageGauge := func(s Stage) float64 {
		return promtestutil.ToFloat64(
			mgr.metrics.stagesCount.WithLabelValues(s.String()),
		)
	}
	assert.Equal(t, float64(1), stageGauge(StageProduce))
	assert.Equal(t, float64(0), stageGauge(StageVote))

	// Advance into the vote band (offset 6) and refresh via a query path:
	// this drives stageFor's uncertified branch in production.
	sp.slot = 1006
	_ = mgr.EligibleCertifiedEbs()
	assert.Equal(t, float64(1), stageGauge(StageVote))
	assert.Equal(t, float64(0), stageGauge(StageProduce))
}

func TestEbQuorumForUnobservedEb(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	const slot = 200
	hash := ebHashFor("eb-unseen")
	rbHash := ebHashFor("announcing-rb")
	cert := &lcommon.LeiosEbCertificate{}

	// A quorum arrives for an EB whose body was never observed (only its
	// votes), announced by a ranking block that is still on our chain. It is
	// still tracked so eligibility reflects every certified block.
	observeCanonicalRb(t, f.mgr, slot, rbHash)
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            slot,
		EndorserBlockHash: hash,
		Epoch:             0,
		AnnouncingRbHash:  rbHash,
		Certificate:       cert,
	})
	f.slot.slot = slot
	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1)
	assert.Equal(t, uint64(slot), eligible[0].SlotNo)
}

func TestEpochTransitionFlush(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	// slot 50 -> epoch 0, slot 120 -> epoch 1 (fake epoch provider).
	f.slot.slot = 50
	f.mgr.ObserveEndorserBlock(50, ebHashFor("eb-old"))
	f.slot.slot = 120
	f.mgr.ObserveEndorserBlock(120, ebHashFor("eb-new"))

	f.mgr.handleEpochTransition(event.EpochTransitionEvent{
		PreviousEpoch: 1,
		NewEpoch:      2,
	})

	// keepFrom = NewEpoch-1 = 1: the epoch-0 instance is dropped, epoch-1
	// retained.
	f.mgr.mu.Lock()
	_, hasOld := f.mgr.instances[50]
	_, hasNew := f.mgr.instances[120]
	f.mgr.mu.Unlock()
	assert.False(t, hasOld)
	assert.True(t, hasNew)
}

func TestRollbackFlush(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	f.slot.slot = 80
	f.mgr.ObserveEndorserBlock(50, ebHashFor("eb-kept"))
	f.mgr.ObserveEndorserBlock(80, ebHashFor("eb-dropped"))

	f.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: 60},
	})

	f.mgr.mu.Lock()
	_, hasKept := f.mgr.instances[50]
	_, hasDropped := f.mgr.instances[80]
	f.mgr.mu.Unlock()
	assert.True(t, hasKept, "instances at or before the rollback point remain")
	assert.False(t, hasDropped, "instances past the rollback point are dropped")
}

// newMetricsPipelineFixture is newPipelineFixture with a Prometheus registry
// attached, for the tests that assert on rejection counters.
func newMetricsPipelineFixture(
	t *testing.T,
	timing PipelineTiming,
) *pipelineFixture {
	t.Helper()
	eb := event.NewEventBus(nil, nil)
	sp := &fakeSlotProvider{slot: 0}
	ep := &fakeEpochProvider{currentEpoch: 0}
	mgr, err := NewPipelineManager(PipelineManagerConfig{
		EventBus:      eb,
		SlotProvider:  sp,
		EpochProvider: ep,
		Timing:        timing,
		PromRegistry:  prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	return &pipelineFixture{mgr: mgr, eventBus: eb, slot: sp, epoch: ep}
}

// TestStaleQuorumAfterRollbackRejected covers the rollback-then-quorum order:
// a quorum event built before a rollback (VoteManager builds it under its own
// lock and publishes it after releasing it) must not recreate the pipeline
// state handleRollback dropped, because the replacement chain re-produces an
// endorser block for the same produce slot.
func TestStaleQuorumAfterRollbackRejected(t *testing.T) {
	t.Parallel()

	f := newMetricsPipelineFixture(t, DefaultPipelineTiming())
	const (
		rollbackSlot = 400
		ebSlot       = 402
	)
	orphanedEb := ebHashFor("eb-orphaned")
	orphanedRb := ebHashFor("rb-orphaned")
	replacementEb := ebHashFor("eb-replacement")
	replacementRb := ebHashFor("rb-replacement")

	// The orphaned chain: an announcing ranking block and the endorser block
	// it announced, both past the eventual rollback point.
	f.slot.slot = ebSlot
	observeCanonicalRb(t, f.mgr, ebSlot, orphanedRb)
	f.mgr.ObserveEndorserBlock(ebSlot, orphanedEb)

	f.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: rollbackSlot},
	})

	// The stale quorum event arrives after the rollback has been handled.
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            ebSlot,
		EndorserBlockHash: orphanedEb,
		AnnouncingRbHash:  orphanedRb,
		Certificate:       &lcommon.LeiosEbCertificate{},
	})

	f.mgr.mu.Lock()
	_, recreatedInstance := f.mgr.instances[ebSlot]
	recreatedOccurrence := f.mgr.occurrenceLocked(ebSlot, orphanedEb) != nil
	f.mgr.mu.Unlock()
	assert.False(
		t,
		recreatedInstance,
		"a quorum event stale across rollback must not recreate the instance",
	)
	assert.False(
		t,
		recreatedOccurrence,
		"a quorum event stale across rollback must not recreate the occurrence",
	)
	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			f.mgr.metrics.certsRejectedTotal.
				WithLabelValues("non_canonical_announcement"),
		),
	)

	// The local producer for that slot on the replacement chain is not denied.
	d, err := f.mgr.MayProduceEndorserBlock(ebSlot)
	require.NoError(t, err)
	assert.True(
		t,
		d.Allowed,
		"stale quorum state must not deny local production: %s",
		d.Reason,
	)

	// The replacement chain's endorser block for the same produce slot is not
	// treated as equivocation and stays eligible for inclusion.
	observeCanonicalRb(t, f.mgr, ebSlot, replacementRb)
	f.mgr.ObserveEndorserBlock(ebSlot, replacementEb)
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            ebSlot,
		EndorserBlockHash: replacementEb,
		AnnouncingRbHash:  replacementRb,
		Certificate:       &lcommon.LeiosEbCertificate{},
	})
	assert.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(f.mgr.metrics.ebEquivocationTotal),
		"the replacement chain's EB must not be counted as equivocation",
	)
	f.slot.slot = ebSlot + 5
	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1)
	assert.Equal(t, replacementEb, eligible[0].EndorserBlockHash)
	assert.Equal(t, replacementRb, eligible[0].AnnouncingRbHash)
}

// TestQuorumThenRollbackLeavesInstancePruned covers the other event order: a
// quorum event handled before the rollback certifies the EB, and the rollback
// then prunes it like any other instance past the rollback point.
func TestQuorumThenRollbackLeavesInstancePruned(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	const (
		rollbackSlot = 400
		ebSlot       = 402
	)
	ebHash := ebHashFor("eb-orphaned")
	rbHash := ebHashFor("rb-orphaned")

	f.slot.slot = ebSlot
	observeCanonicalRb(t, f.mgr, ebSlot, rbHash)
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            ebSlot,
		EndorserBlockHash: ebHash,
		AnnouncingRbHash:  rbHash,
		Certificate:       &lcommon.LeiosEbCertificate{},
	})
	require.Len(t, f.mgr.EligibleCertifiedEbs(), 1)

	f.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: rollbackSlot},
	})

	f.mgr.mu.Lock()
	_, hasInstance := f.mgr.instances[ebSlot]
	hasOccurrence := f.mgr.occurrenceLocked(ebSlot, ebHash) != nil
	_, hasRb := f.mgr.canonicalRbs[rbHash]
	f.mgr.mu.Unlock()
	assert.False(t, hasInstance, "rollback must prune the instance")
	assert.False(t, hasOccurrence, "rollback must prune the occurrence")
	assert.False(
		t,
		hasRb,
		"rollback must drop the orphaned announcing ranking block",
	)
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())
}

// TestQuorumWithCanonicalAnnouncementSurvivesRollback is the positive case: a
// rollback that does not orphan the announcing ranking block must not stop the
// certificate that ranking block's votes signed from being honored, even when
// the endorser block itself was never observed locally.
func TestQuorumWithCanonicalAnnouncementSurvivesRollback(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	const (
		ebSlot       = 300
		rollbackSlot = 310
	)
	ebHash := ebHashFor("eb-kept")
	rbHash := ebHashFor("rb-kept")
	cert := &lcommon.LeiosEbCertificate{}

	f.slot.slot = ebSlot
	observeCanonicalRb(t, f.mgr, ebSlot, rbHash)

	// A rollback to a point above the announcing ranking block leaves it
	// canonical.
	f.slot.slot = rollbackSlot + 2
	f.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: rollbackSlot},
	})
	f.mgr.mu.Lock()
	_, stillCanonical := f.mgr.canonicalRbs[rbHash]
	f.mgr.mu.Unlock()
	require.True(
		t,
		stillCanonical,
		"a ranking block at or before the rollback point stays canonical",
	)

	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            ebSlot,
		EndorserBlockHash: ebHash,
		AnnouncingRbHash:  rbHash,
		Certificate:       cert,
	})

	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1, "certification must survive the rollback")
	assert.Equal(t, uint64(ebSlot), eligible[0].SlotNo)
	assert.Equal(t, ebHash, eligible[0].EndorserBlockHash)
	assert.Same(t, cert, eligible[0].Certificate)
	assert.Equal(t, rbHash, eligible[0].AnnouncingRbHash)
}

// TestStaleQuorumRejectedThroughEventLoop drives the same rollback-then-stale-
// quorum sequence through the running event loop, where the chain updates and
// the quorum event arrive on separate subscriptions.
func TestStaleQuorumRejectedThroughEventLoop(t *testing.T) {
	t.Parallel()

	f := newMetricsPipelineFixture(t, DefaultPipelineTiming())
	const (
		rollbackSlot = 400
		ebSlot       = 402
	)
	ebHash := ebHashFor("eb-orphaned")
	rbHash := ebHashFor("rb-orphaned")
	f.slot.slot = ebSlot
	require.NoError(t, f.mgr.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, f.mgr.Stop()) })

	f.eventBus.Publish(chain.ChainUpdateEventType, event.NewEvent(
		chain.ChainUpdateEventType,
		chain.ChainBlockEvent{
			Point: ocommon.Point{Slot: ebSlot, Hash: rbHash.Bytes()},
		},
	))
	testutil.WaitForCondition(t, func() bool {
		f.mgr.mu.Lock()
		defer f.mgr.mu.Unlock()
		_, ok := f.mgr.canonicalRbs[rbHash]
		return ok
	}, testutil.AsyncWait, "announcing ranking block recorded")

	f.eventBus.Publish(chain.ChainUpdateEventType, event.NewEvent(
		chain.ChainUpdateEventType,
		chain.ChainRollbackEvent{
			Point:            ocommon.Point{Slot: rollbackSlot},
			RolledBackBlocks: []models.Block{{Slot: ebSlot}},
		},
	))
	testutil.WaitForCondition(t, func() bool {
		f.mgr.mu.Lock()
		defer f.mgr.mu.Unlock()
		_, ok := f.mgr.canonicalRbs[rbHash]
		return !ok
	}, testutil.AsyncWait, "rollback orphans the announcing ranking block")

	f.eventBus.Publish(EbQuorumEventType, event.NewEvent(
		EbQuorumEventType,
		EbQuorumEvent{
			SlotNo:            ebSlot,
			EndorserBlockHash: ebHash,
			AnnouncingRbHash:  rbHash,
			Certificate:       &lcommon.LeiosEbCertificate{},
		},
	))
	testutil.WaitForCondition(t, func() bool {
		return promtestutil.ToFloat64(
			f.mgr.metrics.certsRejectedTotal.
				WithLabelValues("non_canonical_announcement"),
		) == 1
	}, testutil.AsyncWait, "stale quorum event rejected")

	f.mgr.mu.Lock()
	_, recreated := f.mgr.instances[ebSlot]
	f.mgr.mu.Unlock()
	assert.False(t, recreated, "stale quorum must not recreate the instance")
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())
}

// TestLateQuorumForUnobservedEbCreatesNoState covers the other half of the
// state-creation path: a certificate past the certification deadline can never
// make its endorser block eligible, so creating an instance for one the
// pipeline never observed would only flag the slot as equivocating and deny
// local production for it. An already-tracked EB still stays tracked (see
// TestEbQuorumPastCertifyDeadlineRejected).
func TestLateQuorumForUnobservedEbCreatesNoState(t *testing.T) {
	t.Parallel()

	tm := DefaultPipelineTiming()
	f := newMetricsPipelineFixture(t, tm)
	const ebSlot = 300
	ebHash := ebHashFor("eb-late-unseen")
	rbHash := ebHashFor("rb-late")

	f.slot.slot = ebSlot
	observeCanonicalRb(t, f.mgr, ebSlot, rbHash)
	f.slot.slot = ebSlot + tm.CertifyByDeadlineSlots
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            ebSlot,
		EndorserBlockHash: ebHash,
		AnnouncingRbHash:  rbHash,
		Certificate:       &lcommon.LeiosEbCertificate{},
	})

	f.mgr.mu.Lock()
	_, hasInstance := f.mgr.instances[ebSlot]
	hasOccurrence := f.mgr.occurrenceLocked(ebSlot, ebHash) != nil
	f.mgr.mu.Unlock()
	assert.False(
		t,
		hasInstance,
		"a past-deadline certificate must not create an instance",
	)
	assert.False(
		t,
		hasOccurrence,
		"a past-deadline certificate must not create an occurrence",
	)
	assert.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(
			f.mgr.metrics.certsRejectedTotal.WithLabelValues("late"),
		),
	)
	assert.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(
			f.mgr.metrics.certsRejectedTotal.
				WithLabelValues("non_canonical_announcement"),
		),
		"a canonical announcement is rejected as late, not as non-canonical",
	)
}

// TestCanonicalRbsPrunedByTtl bounds the canonical ranking-block record set:
// entries fall out once they are an instance TTL behind the current slot.
func TestCanonicalRbsPrunedByTtl(t *testing.T) {
	t.Parallel()

	tm := DefaultPipelineTiming()
	f := newPipelineFixture(t, tm)
	const rbSlot = 500
	rbHash := ebHashFor("rb-old")

	f.slot.slot = rbSlot
	observeCanonicalRb(t, f.mgr, rbSlot, rbHash)

	f.slot.slot = rbSlot + tm.InstanceTTLSlots
	_ = f.mgr.EligibleCertifiedEbs() // any query triggers lazy pruning
	f.mgr.mu.Lock()
	pruned := len(f.mgr.canonicalRbs) == 0
	f.mgr.mu.Unlock()
	assert.True(t, pruned, "canonical ranking-block records are TTL-bounded")
}

// TestChainBlockWithShortHashIgnored keeps a truncated or absent point hash
// out of the canonical set: NewBlake2b256 zero-extends, which would otherwise
// register the zero hash that legacy (non-prototype) quorum events carry as
// their announcing ranking block.
func TestChainBlockWithShortHashIgnored(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	f.slot.slot = 600
	f.mgr.handleChainBlock(chain.ChainBlockEvent{
		Point: ocommon.Point{Slot: 600, Hash: []byte{0x01, 0x02}},
	})
	f.mgr.mu.Lock()
	empty := len(f.mgr.canonicalRbs) == 0
	f.mgr.mu.Unlock()
	require.True(t, empty, "a short point hash must not be recorded")

	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            600,
		EndorserBlockHash: ebHashFor("eb-legacy"),
		Certificate:       &lcommon.LeiosEbCertificate{},
	})
	f.mgr.mu.Lock()
	_, created := f.mgr.instances[600]
	f.mgr.mu.Unlock()
	assert.False(
		t,
		created,
		"a zero announcing ranking block hash is never canonical",
	)
}

func TestPruneExpiredInstances(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	f.slot.slot = 10
	f.mgr.ObserveEndorserBlock(10, ebHashFor("eb"))

	f.mgr.mu.Lock()
	require.Len(t, f.mgr.instances, 1)
	f.mgr.mu.Unlock()

	// Advance past the instance TTL; a query triggers lazy pruning.
	f.slot.slot = 10 + DefaultPipelineTiming().InstanceTTLSlots
	_ = f.mgr.EligibleCertifiedEbs()

	f.mgr.mu.Lock()
	assert.Empty(t, f.mgr.instances)
	f.mgr.mu.Unlock()
}

func TestPipelineLifecycleAndEventDispatch(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	require.NoError(t, f.mgr.Start(context.Background()))
	// Start is idempotent.
	require.NoError(t, f.mgr.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, f.mgr.Stop()) })

	const slot = 400
	hash := ebHashFor("eb-live")
	f.slot.slot = slot
	f.mgr.ObserveEndorserBlock(slot, hash)

	// A quorum event published on the bus must drive the EB to eligibility
	// through the running event loop.
	f.eventBus.Publish(
		EbQuorumEventType,
		event.NewEvent(EbQuorumEventType, EbQuorumEvent{
			SlotNo:            slot,
			EndorserBlockHash: hash,
			Epoch:             0,
			Certificate:       &lcommon.LeiosEbCertificate{},
		}),
	)

	testutil.WaitForCondition(t, func() bool {
		return len(f.mgr.EligibleCertifiedEbs()) == 1
	}, testutil.AsyncWait, "eb becomes eligible after quorum event is dispatched")
}

func TestMarkEmbeddedPreservesOtherOccurrence(t *testing.T) {
	t.Parallel()

	f := newPipelineFixture(t, DefaultPipelineTiming())
	defer f.eventBus.Stop()
	hash := ebHashFor("same-content")
	for _, slot := range []uint64{100, 101} {
		f.slot.slot = slot
		f.mgr.ObserveEndorserBlock(slot, hash)
		f.mgr.handleEbQuorum(
			EbQuorumEvent{
				SlotNo:            slot,
				EndorserBlockHash: hash,
				Certificate:       &lcommon.LeiosEbCertificate{},
			},
		)
	}
	require.Len(t, f.mgr.EligibleCertifiedEbs(), 2)
	f.mgr.MarkEmbedded(100, hash)
	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1)
	require.Equal(t, uint64(101), eligible[0].SlotNo)
	f.mgr.MarkEmbedded(999, hash)
	require.Len(t, f.mgr.EligibleCertifiedEbs(), 1)
	f.mgr.MarkEmbedded(101, hash)
	require.Empty(t, f.mgr.EligibleCertifiedEbs())
}

// certifyAtTip observes an endorser block at slot, records its announcing
// ranking block as the chain tip at the same slot, and certifies it.
func certifyAtTip(
	t *testing.T,
	f *pipelineFixture,
	slot uint64,
	ebHash, rbHash lcommon.Blake2b256,
) *lcommon.LeiosEbCertificate {
	t.Helper()
	cert := &lcommon.LeiosEbCertificate{SlotNo: slot, EndorserBlockHash: ebHash}
	f.slot.slot = slot
	f.mgr.ObserveEndorserBlock(slot, ebHash)
	observeCanonicalRb(t, f.mgr, slot, rbHash)
	f.mgr.handleEbQuorum(EbQuorumEvent{
		SlotNo:            slot,
		EndorserBlockHash: ebHash,
		Certificate:       cert,
		AnnouncingRbHash:  rbHash,
	})
	return cert
}

// TestTipCertifiedEbEligibleUntilTipHasSuccessor covers a certified endorser
// block whose announcing ranking block is still the chain tip: only the next
// ranking block can certify it and the ledger bounds only the minimum gap, so
// it stays offered past the inclusion window and the instance TTL, and is
// dropped once another ranking block extends the chain.
func TestTipCertifiedEbEligibleUntilTipHasSuccessor(t *testing.T) {
	t.Parallel()

	tm := DefaultPipelineTiming()
	f := newPipelineFixture(t, tm)
	const slot = 300
	ebHash := ebHashFor("eb-tip")
	rbHash := ebHashFor("rb-tip")
	cert := certifyAtTip(t, f, slot, ebHash, rbHash)

	for _, offset := range []uint64{
		tm.RbInclusionWindowSlots,
		tm.RbInclusionWindowSlots + 30,
		tm.InstanceTTLSlots + 62,
	} {
		f.slot.slot = slot + offset
		eligible := f.mgr.EligibleCertifiedEbs()
		require.Len(t, eligible, 1, "offset %d", offset)
		assert.Equal(t, uint64(slot), eligible[0].SlotNo)
		assert.Equal(t, ebHash, eligible[0].EndorserBlockHash)
		assert.Equal(t, rbHash, eligible[0].AnnouncingRbHash)
		assert.Same(t, cert, eligible[0].Certificate)
	}

	// The next ranking block did not certify it; it can no longer be.
	observeCanonicalRb(
		t,
		f.mgr,
		slot+tm.InstanceTTLSlots+63,
		ebHashFor("rb-next"),
	)
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())
	f.mgr.mu.Lock()
	_, retained := f.mgr.instances[slot]
	f.mgr.mu.Unlock()
	assert.False(t, retained, "the instance is pruned once the tip moves on")
}

func TestTipCertifiedEbNotOfferedOnceEmbedded(t *testing.T) {
	t.Parallel()

	tm := DefaultPipelineTiming()
	f := newPipelineFixture(t, tm)
	const slot = 300
	ebHash := ebHashFor("eb-embedded")
	certifyAtTip(t, f, slot, ebHash, ebHashFor("rb-embedded"))
	f.mgr.MarkEmbedded(slot, ebHash)

	f.slot.slot = slot + tm.RbInclusionWindowSlots + 10
	assert.Empty(t, f.mgr.EligibleCertifiedEbs())
}

// TestTipCertifiedEbEligibleAgainAfterRollbackToAnnouncer rolls the chain
// back to the announcing ranking block, which makes it the tip again.
func TestTipCertifiedEbEligibleAgainAfterRollbackToAnnouncer(t *testing.T) {
	t.Parallel()

	tm := DefaultPipelineTiming()
	f := newPipelineFixture(t, tm)
	const slot = 300
	ebHash := ebHashFor("eb-rollback")
	rbHash := ebHashFor("rb-rollback")
	certifyAtTip(t, f, slot, ebHash, rbHash)

	f.slot.slot = slot + tm.RbInclusionWindowSlots + 5
	observeCanonicalRb(t, f.mgr, f.slot.slot, ebHashFor("rb-orphaned"))
	require.Empty(t, f.mgr.EligibleCertifiedEbs())

	f.mgr.handleRollback(chain.ChainRollbackEvent{
		Point: ocommon.Point{Slot: slot, Hash: rbHash.Bytes()},
	})
	eligible := f.mgr.EligibleCertifiedEbs()
	require.Len(t, eligible, 1)
	assert.Equal(t, rbHash, eligible[0].AnnouncingRbHash)
}
