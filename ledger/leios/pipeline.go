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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sort"
	"sync"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
)

// observeFutureToleranceSlots bounds how far ahead of the current (or tip)
// slot an endorser block observation is admitted into the pipeline. Honest
// EBs are produced in the present and diffused, so the only legitimate
// future skew is clock drift and diffusion delay; beyond this an
// observation is a peer attempting to pre-seed future slots, which would
// make MayProduceEndorserBlock deny the legitimate local producer when
// those slots open. Defined as the vote manager's slotWindowFutureTolerance
// so the two Leios components admit endorser blocks over the same future
// window and cannot drift apart. Far-past slots are bounded separately by
// InstanceTTLSlots.
const observeFutureToleranceSlots = slotWindowFutureTolerance

// Stage identifies where an endorser block sits in the CIP-0164 Linear
// Leios pipeline. The pipeline is three logical stages -- produce/diffuse,
// vote/certify, and ranking-block inclusion -- expanded here into the
// finer phases the manager tracks. Stages are derived purely from the
// distance between an EB's produce slot and the current slot (plus whether
// a certificate has been observed); see stageFor.
type Stage int

const (
	// StageProduce is the window in which the slot leader may forge the
	// endorser block for its slot.
	StageProduce Stage = iota
	// StageDiffuse is the propagation grace period after production,
	// during which the EB is fetched and cached across peers.
	StageDiffuse
	// StageVote is the provisional phase in which committee votes are
	// expected; local vote production is timed by the CIP-164 header and
	// vote periods, not by this stage. Relayed votes remain useful in
	// StageCertify and are admitted until the certification deadline.
	StageVote
	// StageCertify is the window in which collected votes must reach
	// quorum and a certificate must be built.
	StageCertify
	// StageEligible means a certificate has been observed and the EB is
	// eligible for inclusion in a ranking block.
	StageEligible
	// StageExpired means the EB is past its useful lifetime: it either
	// missed the certification deadline or its inclusion window closed.
	StageExpired
)

// stageCount is the number of distinct stages. It is not a stage itself; it
// sizes per-stage aggregations such as the stage gauge.
const stageCount = int(StageExpired) + 1

// String returns a human-readable stage name.
func (s Stage) String() string {
	switch s {
	case StageProduce:
		return "produce"
	case StageDiffuse:
		return "diffuse"
	case StageVote:
		return "vote"
	case StageCertify:
		return "certify"
	case StageEligible:
		return "eligible"
	case StageExpired:
		return "expired"
	default:
		return "unknown"
	}
}

// PipelineTiming holds the per-phase timing windows for the Leios
// pipeline, all expressed in slots relative to an endorser block's produce
// slot. CIP-0164 has not finalized these parameters, so these are
// provisional dingo-local values (mirroring the provisional vote window in
// VoteManager). They are deliberately kept in one struct, off-chain, so
// they can be revised as the spec firms up without a ledger schema change.
//
// CertifyByDeadlineSlots and the windows after it are lower bounds: they move
// out for an endorser block whose certification gap reaches the deadline (see
// forCertificationGap).
//
// The window offsets are cumulative and must be monotonically
// non-decreasing (validated by Validate): an EB at offset off (= current
// slot - produce slot) is in the produce phase while off <
// ProduceWindowSlots, the diffuse phase while off < DiffuseWindowSlots, and
// so on.
type PipelineTiming struct {
	// ProduceWindowSlots bounds how long after its produce slot an EB may
	// still be forged.
	ProduceWindowSlots uint64
	// DiffuseWindowSlots is the cumulative offset by which diffusion is
	// expected to complete.
	DiffuseWindowSlots uint64
	// VoteWindowSlots is the cumulative offset that ends StageVote in
	// stageFor. It does not gate local vote production, which follows the
	// CIP-164 wall-clock header and vote periods.
	VoteWindowSlots uint64
	// CertifyByDeadlineSlots is the cumulative offset by which a
	// certificate must be observed; past it an uncertified EB expires.
	CertifyByDeadlineSlots uint64
	// RbInclusionWindowSlots is the cumulative offset past which a
	// certified EB is no longer eligible for ranking-block inclusion,
	// except one announced by the chain tip, which stays eligible until the
	// tip has a successor (see EligibleCertifiedEbs).
	RbInclusionWindowSlots uint64
	// InstanceTTLSlots is the cumulative offset at which a pipeline
	// instance is dropped entirely.
	InstanceTTLSlots uint64
}

// DefaultPipelineTiming returns the provisional default timing. The values
// assume the Musashi testnet's 1s slots (config/cardano/musashi) and are sized
// to be comfortably larger than diffusion and voting latency while keeping
// the in-memory instance set small.
func DefaultPipelineTiming() PipelineTiming {
	return PipelineTiming{
		ProduceWindowSlots:     1,
		DiffuseWindowSlots:     5,
		VoteWindowSlots:        10,
		CertifyByDeadlineSlots: 20,
		RbInclusionWindowSlots: 40,
		InstanceTTLSlots:       100,
	}
}

// Validate checks that the timing windows are positive and monotonically
// non-decreasing, the invariant stageFor relies on.
func (t PipelineTiming) Validate() error {
	steps := []struct {
		name string
		val  uint64
	}{
		{"ProduceWindowSlots", t.ProduceWindowSlots},
		{"DiffuseWindowSlots", t.DiffuseWindowSlots},
		{"VoteWindowSlots", t.VoteWindowSlots},
		{"CertifyByDeadlineSlots", t.CertifyByDeadlineSlots},
		{"RbInclusionWindowSlots", t.RbInclusionWindowSlots},
		{"InstanceTTLSlots", t.InstanceTTLSlots},
	}
	var prev uint64
	for i, s := range steps {
		if s.val == 0 {
			return fmt.Errorf("leios pipeline timing: %s must be > 0", s.name)
		}
		if i > 0 && s.val < prev {
			return fmt.Errorf(
				"leios pipeline timing: %s (%d) must be >= the previous window (%d)",
				s.name,
				s.val,
				prev,
			)
		}
		prev = s.val
	}
	return nil
}

// forCertificationGap returns t for an endorser block that no block may
// certify until gap slots after its announcement. When gap reaches the
// certification deadline, the deadline moves to the slot after the gap and
// the later windows move with it, so a certificate the ledger would accept is
// still admitted and offered for inclusion.
func (t PipelineTiming) forCertificationGap(gap uint64) PipelineTiming {
	if gap < t.CertifyByDeadlineSlots {
		return t
	}
	shift := gap - t.CertifyByDeadlineSlots + 1
	later := func(window uint64) uint64 {
		return window + min(shift, math.MaxUint64-window)
	}
	t.CertifyByDeadlineSlots = later(t.CertifyByDeadlineSlots)
	t.RbInclusionWindowSlots = later(t.RbInclusionWindowSlots)
	t.InstanceTTLSlots = later(t.InstanceTTLSlots)
	return t
}

// timingForSlot returns the windows of the endorser block announced at slot,
// derived from its certification gap. The gap is read each time, so it follows
// the protocol parameters across epoch boundaries. It is read only once the
// configured deadline has passed, before which it changes no decision, and
// only for the current epoch: a block of another epoch cannot be certified,
// and reading its parameters costs a database lookup. A nil or failing
// certificationGap leaves timing as configured.
func timingForSlot(
	timing PipelineTiming,
	slot, cur uint64,
	epochs EpochProvider,
	certificationGap func(uint64) (uint64, error),
) PipelineTiming {
	if certificationGap == nil || cur < slot ||
		cur-slot < timing.CertifyByDeadlineSlots {
		return timing
	}
	epoch, err := epochs.EpochForSlot(slot)
	if err != nil || epoch != epochs.CurrentEpoch() {
		return timing
	}
	gap, err := certificationGap(slot)
	if err != nil {
		return timing
	}
	return timing.forCertificationGap(gap)
}

// stageFor maps an endorser block to its pipeline stage from the distance
// between its produce slot and the current slot, plus whether a
// certificate has been observed. It is a pure function -- the single source
// of truth for slot->stage mapping -- so it can be table-tested
// exhaustively. Equivocation is handled by callers, not here.
func stageFor(
	produceSlot, now uint64,
	t PipelineTiming,
	certified bool,
) Stage {
	if now < produceSlot {
		// The produce window has not opened yet.
		return StageProduce
	}
	off := now - produceSlot
	if off >= t.InstanceTTLSlots {
		return StageExpired
	}
	if certified {
		// Once certified, an EB is eligible until its inclusion window
		// closes, regardless of which earlier phase it certified in.
		if off < t.RbInclusionWindowSlots {
			return StageEligible
		}
		return StageExpired
	}
	switch {
	case off < t.ProduceWindowSlots:
		return StageProduce
	case off < t.DiffuseWindowSlots:
		return StageDiffuse
	case off < t.VoteWindowSlots:
		return StageVote
	case off < t.CertifyByDeadlineSlots:
		return StageCertify
	default:
		// Past the certification deadline without a certificate.
		return StageExpired
	}
}

// ProduceDecision is the answer to "may an endorser block be produced for
// this slot right now?", returned by MayProduceEndorserBlock. It is the
// stable seam consumed by the forge-loop integration; this package does not
// itself forge EBs.
type ProduceDecision struct {
	// Allowed reports whether production is permitted at the current slot.
	Allowed bool
	// Slot is the produce slot the decision is about.
	Slot uint64
	// WindowEnd is the exclusive slot at which the produce window closes.
	WindowEnd uint64
	// Reason describes why production was disallowed (empty when allowed).
	Reason string
}

// EligibleEb is a certified endorser block eligible for ranking-block
// inclusion, returned by EligibleCertifiedEbs. The actual RB embedding is
// out of scope (no ranking-block CDDL exists yet); this type is the interface a
// future RB builder consumes.
type EligibleEb struct {
	SlotNo            uint64
	EndorserBlockHash lcommon.Blake2b256
	Certificate       *lcommon.LeiosEbCertificate
	Epoch             uint64
	AnnouncingRbHash  lcommon.Blake2b256
}

// ebState tracks one endorser block as it moves through the pipeline.
type ebState struct {
	hash      lcommon.Blake2b256
	slot      uint64
	epoch     uint64
	certified bool
	// certificates is keyed by the vote signing context. The same EB may be
	// announced by more than one ranking block; those aggregate signatures
	// are not interchangeable.
	certificates map[lcommon.Blake2b256]*lcommon.LeiosEbCertificate
	embedded     bool
	// equivocated is set when another distinct EB was observed for the
	// same slot. Equivocated EBs are never offered for RB inclusion.
	equivocated bool
}

// pipelineInstance groups the endorser blocks observed for a single produce
// slot. More than one EB in an instance is slot-level equivocation.
type pipelineInstance struct {
	produceSlot uint64
	epoch       uint64
	ebs         map[lcommon.Blake2b256]*ebState
	// equivocated records that this slot has already been counted as
	// equivocating, so the metric and warn log fire once per slot rather
	// than once per additional EB.
	equivocated bool
}

// PipelineManagerConfig configures a PipelineManager.
type PipelineManagerConfig struct {
	Logger        *slog.Logger
	EventBus      *event.EventBus
	SlotProvider  SlotProvider
	EpochProvider EpochProvider
	Timing        PipelineTiming
	// CertificationGap returns the slots that must pass between a block
	// announcing an endorser block and one certifying it, under the protocol
	// parameters of the announcing slot's epoch. The windows of an endorser
	// block are moved out to stay past it. Nil leaves Timing as it is.
	CertificationGap func(announcingSlot uint64) (uint64, error)
	PromRegistry     prometheus.Registerer
}

// PipelineManager orchestrates the CIP-0164 Linear Leios pipeline: it tracks
// endorser blocks through produce/diffuse/vote/certify/inclusion phases
// under provisional timing windows, detects slot-level EB equivocation,
// flushes in-flight state at epoch boundaries and rollbacks, and exposes
// the producer-facing and inclusion-facing seams the forge loop will use.
//
// It is intentionally decoupled from VoteManager: both observe the same
// endorser blocks independently, and the only channel between them is the
// EbQuorumEvent the VoteManager publishes when verified votes reach quorum.
// The pipeline never re-tallies votes and never rebuilds certificates.
//
// All state is in-memory and slot-driven: window decisions are made by
// querying SlotProvider.CurrentOrTipSlot rather than a slot clock (the
// SlotClock is private to LedgerState), mirroring how VoteManager advances.
type PipelineManager struct {
	logger        *slog.Logger
	eventBus      *event.EventBus
	slotProvider  SlotProvider
	epochProvider EpochProvider
	// timing is the configured windows; timingFor gives those of one slot.
	timing           PipelineTiming
	certificationGap func(uint64) (uint64, error)
	metrics          *pipelineMetrics

	mu       sync.Mutex
	running  bool
	stopping bool
	cancel   context.CancelFunc
	loopWg   sync.WaitGroup
	subs     []managerSubscription

	// instances are keyed by produce slot, with each instance indexing
	// its EB hashes for O(1) occurrence lookups.
	instances map[uint64]*pipelineInstance
	// canonicalRbs maps the hash of every ranking block the pipeline has
	// seen added to the chain to that block's slot. It is the pipeline's
	// own answer to "is this announcing ranking block still canonical?",
	// which handleEbQuorum needs before it recreates state for an
	// endorser block it is not tracking: a quorum event is built inside
	// VoteManager's lock and published after it is released, so a
	// rollback can be processed in between and the event that arrives
	// afterwards describes a chain that no longer exists.
	// Entries are dropped past the rollback point by handleRollback and
	// past InstanceTTLSlots by pruneExpiredLocked, which bounds the map
	// to the canonical blocks of one instance-TTL window.
	canonicalRbs map[lcommon.Blake2b256]uint64
	// tipRb and tipRbSlot are the newest ranking block added to the chain,
	// valid when hasTipRb is set. Only the block that directly follows an
	// announcing ranking block can certify its endorser block, and the
	// ledger sets no upper bound on that gap, so a certified endorser block
	// announced by the tip stays offered for inclusion and is not pruned for
	// as long as the tip has no successor.
	tipRb     lcommon.Blake2b256
	tipRbSlot uint64
	hasTipRb  bool
}

// NewPipelineManager creates a pipeline manager.
func NewPipelineManager(cfg PipelineManagerConfig) (*PipelineManager, error) {
	if cfg.EventBus == nil {
		return nil, errors.New("leios pipeline manager: nil event bus")
	}
	if cfg.SlotProvider == nil {
		return nil, errors.New("leios pipeline manager: nil slot provider")
	}
	if cfg.EpochProvider == nil {
		return nil, errors.New("leios pipeline manager: nil epoch provider")
	}
	if err := cfg.Timing.Validate(); err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	m := &PipelineManager{
		logger:           logger.With("component", "leios-pipeline"),
		eventBus:         cfg.EventBus,
		slotProvider:     cfg.SlotProvider,
		epochProvider:    cfg.EpochProvider,
		timing:           cfg.Timing,
		certificationGap: cfg.CertificationGap,
		instances:        make(map[uint64]*pipelineInstance),
		canonicalRbs:     make(map[lcommon.Blake2b256]uint64),
	}
	if cfg.PromRegistry != nil {
		m.metrics = initPipelineManagerMetrics(cfg.PromRegistry)
	}
	return m, nil
}

// Start subscribes to EB quorum, epoch transition, and chain update events
// and begins processing them.
func (m *PipelineManager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running {
		return nil
	}
	if m.stopping {
		return errors.New(
			"leios pipeline manager: Stop in progress, cannot Start",
		)
	}
	if ctx == nil {
		return errors.New("leios pipeline manager: nil context")
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf(
			"leios pipeline manager: parent context already done: %w",
			err,
		)
	}
	childCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.running = true

	quorumSubId, quorumCh := m.eventBus.Subscribe(EbQuorumEventType)
	epochSubId, epochCh := m.eventBus.Subscribe(event.EpochTransitionEventType)
	chainSubId, chainCh := m.eventBus.Subscribe(chain.ChainUpdateEventType)
	m.subs = []managerSubscription{
		{eventType: EbQuorumEventType, id: quorumSubId},
		{eventType: event.EpochTransitionEventType, id: epochSubId},
		{eventType: chain.ChainUpdateEventType, id: chainSubId},
	}
	m.loopWg.Go(func() {
		m.eventLoop(childCtx, quorumCh, epochCh, chainCh)
		// If the loop exits because the parent context was cancelled
		// (not via Stop), reset running and unsubscribe so Start can be
		// called again without leaking a stale subscriber.
		m.mu.Lock()
		if !m.stopping {
			m.stopLocked()
		}
		m.mu.Unlock()
	})
	m.logger.Info("leios pipeline manager started")
	return nil
}

// stopLocked tears down running state. Callers must hold m.mu.
func (m *PipelineManager) stopLocked() {
	if !m.running {
		return
	}
	m.running = false
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}
	for _, sub := range m.subs {
		m.eventBus.Unsubscribe(sub.eventType, sub.id)
	}
	m.subs = nil
}

// Stop stops the pipeline manager.
func (m *PipelineManager) Stop() error {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return nil
	}
	m.stopping = true
	m.stopLocked()
	m.mu.Unlock()

	// Wait outside the lock so the event loop's cleanup path can
	// re-acquire it.
	m.loopWg.Wait()

	m.mu.Lock()
	m.stopping = false
	m.mu.Unlock()
	m.logger.Info("leios pipeline manager stopped")
	return nil
}

// eventLoop dispatches subscribed events until the context is cancelled or
// the subscription channels close.
func (m *PipelineManager) eventLoop(
	ctx context.Context,
	quorumCh <-chan event.Event,
	epochCh <-chan event.Event,
	chainCh <-chan event.Event,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case evt, ok := <-quorumCh:
			if !ok {
				return
			}
			if data, ok := evt.Data.(EbQuorumEvent); ok {
				m.handleEbQuorum(data)
			}
		case evt, ok := <-epochCh:
			if !ok {
				return
			}
			if data, ok := evt.Data.(event.EpochTransitionEvent); ok {
				m.handleEpochTransition(data)
			}
		case evt, ok := <-chainCh:
			if !ok {
				return
			}
			// Block and rollback updates arrive on the same subscription, so
			// they are applied to canonicalRbs in the order the chain
			// produced them.
			switch data := evt.Data.(type) {
			case chain.ChainBlockEvent:
				m.handleChainBlock(data)
			case chain.ChainRollbackEvent:
				m.handleRollback(data)
			}
		}
	}
}

// ObserveEndorserBlock registers an endorser block observed for a slot
// (received and cached by the ouroboros component) into the pipeline. A
// second distinct EB hash for the same slot is recorded as equivocation.
// Repeated observations of the same (slot, hash) are idempotent.
func (m *PipelineManager) ObserveEndorserBlock(
	slot uint64,
	ebHash lcommon.Blake2b256,
) {
	cur := m.slotProvider.CurrentOrTipSlot()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneExpiredLocked(cur)

	// Reject observations outside the acceptance window before recording
	// anything. A far-future slot would otherwise let a peer pre-seed an
	// instance and deny the local producer (see MayProduceEndorserBlock);
	// a far-past slot can never become eligible. The slot is peer-supplied
	// here, unlike the quorum path, which is fed by the locally windowed
	// vote manager.
	if !m.withinObservationWindow(slot, cur) {
		m.logger.Debug(
			"ignoring out-of-window endorser block observation",
			"slot", slot,
			"current_slot", cur,
		)
		return
	}

	inst := m.instances[slot]
	if inst == nil {
		inst = &pipelineInstance{
			produceSlot: slot,
			epoch:       m.epochForSlot(slot),
			ebs:         make(map[lcommon.Blake2b256]*ebState),
		}
		m.instances[slot] = inst
	}
	if _, exists := inst.ebs[ebHash]; exists {
		return
	}
	eb := &ebState{hash: ebHash, slot: slot, epoch: inst.epoch}
	inst.ebs[ebHash] = eb
	if m.metrics != nil {
		m.metrics.ebObservedTotal.Inc()
	}
	m.markEquivocationLocked(inst)
	m.updateGaugesLocked(cur)
}

// handleEbQuorum marks an endorser block certified when the VoteManager
// reports its verified votes reached quorum, capturing the built
// certificate verbatim. If the certified EB's body was never observed (only
// its votes), it is tracked here so eligibility reflects every certified
// block -- but only while the announcing ranking block that every one of
// those votes signed is still canonical (see canonicalRbs).
func (m *PipelineManager) handleEbQuorum(evt EbQuorumEvent) {
	cur := m.slotProvider.CurrentOrTipSlot()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneExpiredLocked(cur)

	eb := m.occurrenceLocked(evt.SlotNo, evt.EndorserBlockHash)
	if eb != nil {
		if _, exists := eb.certificates[evt.AnnouncingRbHash]; exists {
			return
		}
	}
	// A certificate at or past the certification deadline is too late: the
	// EB has already expired in stageFor's uncertified branch, so honoring it
	// would resurrect a block the rest of the pipeline treats as dead. An
	// already-tracked EB stays tracked (it still counts toward equivocation
	// and the stage gauge) but is never marked certified, so
	// EligibleCertifiedEbs and StageOf agree it is expired; an untracked one
	// is not created at all, since a block that can never become eligible
	// would otherwise only serve to flag the slot as equivocating and to deny
	// local production for it.
	deadline := m.timingFor(evt.SlotNo, cur).CertifyByDeadlineSlots
	if cur >= evt.SlotNo && cur-evt.SlotNo >= deadline {
		if m.metrics != nil {
			m.metrics.certsRejectedTotal.WithLabelValues("late").Inc()
		}
		m.logger.Warn(
			"discarding leios certificate past certification deadline",
			"slot", evt.SlotNo,
			"eb_hash", evt.EndorserBlockHash.String(),
			"offset_slots", cur-evt.SlotNo,
			"deadline_slots", deadline,
		)
		m.updateGaugesLocked(cur)
		return
	}
	if eb == nil {
		// Recreating state for an untracked EB is the one path by which a
		// quorum event that went stale across a rollback can re-enter the
		// pipeline: handleRollback has already dropped this slot's instance,
		// and re-adding it would make the replacement chain's endorser block
		// for the same produce slot look like equivocation (excluding it from
		// EligibleCertifiedEbs) and make MayProduceEndorserBlock refuse local
		// production while that slot's produce window is open. The votes
		// behind this certificate all signed evt.AnnouncingRbHash, so that
		// ranking block still being on our chain is exactly the condition
		// under which the certificate still describes our chain.
		if _, canonical := m.canonicalRbs[evt.AnnouncingRbHash]; !canonical {
			if m.metrics != nil {
				m.metrics.certsRejectedTotal.
					WithLabelValues("non_canonical_announcement").Inc()
			}
			m.logger.Warn(
				"discarding leios certificate for non-canonical announcing ranking block",
				"slot",
				evt.SlotNo,
				"eb_hash",
				evt.EndorserBlockHash.String(),
				"announcing_rb_hash",
				evt.AnnouncingRbHash.String(),
			)
			m.updateGaugesLocked(cur)
			return
		}
		inst := m.instances[evt.SlotNo]
		if inst == nil {
			inst = &pipelineInstance{
				produceSlot: evt.SlotNo,
				epoch:       evt.Epoch,
				ebs:         make(map[lcommon.Blake2b256]*ebState),
			}
			m.instances[evt.SlotNo] = inst
		}
		eb = &ebState{
			hash:  evt.EndorserBlockHash,
			slot:  evt.SlotNo,
			epoch: inst.epoch,
		}
		inst.ebs[evt.EndorserBlockHash] = eb
		m.markEquivocationLocked(inst)
	}
	firstCertification := !eb.certified
	eb.certified = true
	if eb.certificates == nil {
		eb.certificates = make(
			map[lcommon.Blake2b256]*lcommon.LeiosEbCertificate,
		)
	}
	eb.certificates[evt.AnnouncingRbHash] = evt.Certificate
	if m.metrics != nil && firstCertification {
		m.metrics.ebCertifiedTotal.Inc()
	}
	m.logger.Info(
		"leios endorser block certified",
		"slot", evt.SlotNo,
		"eb_hash", evt.EndorserBlockHash.String(),
		"eligible", !eb.equivocated,
	)
	m.updateGaugesLocked(cur)
}

// MayProduceEndorserBlock reports whether an endorser block may be forged
// for the given slot at the current slot. It is the producer-facing seam
// for the forge loop; this package does not forge.
func (m *PipelineManager) MayProduceEndorserBlock(
	slot uint64,
) (ProduceDecision, error) {
	cur := m.slotProvider.CurrentOrTipSlot()
	windowEnd := slot + m.timing.ProduceWindowSlots
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneExpiredLocked(cur)

	decision := ProduceDecision{Slot: slot, WindowEnd: windowEnd}
	if inst, ok := m.instances[slot]; ok && len(inst.ebs) > 0 {
		decision.Reason = "endorser block already observed for slot"
		return decision, nil
	}
	if cur < slot {
		decision.Reason = "produce window not yet open"
		return decision, nil
	}
	if cur >= windowEnd {
		decision.Reason = "produce window closed"
		return decision, nil
	}
	decision.Allowed = true
	return decision, nil
}

// EligibleCertifiedEbs returns the certified, non-equivocated, not-yet-
// embedded endorser blocks currently within their ranking-block inclusion
// window, sorted by slot, together with the one announced by the chain tip
// whatever its age: the block that follows the tip may certify it however
// late it comes, and the forger's ledger timing check is the authority on
// whether it may. The actual embedding is the caller's responsibility (RB
// CDDL work is out of scope here).
func (m *PipelineManager) EligibleCertifiedEbs() []EligibleEb {
	cur := m.slotProvider.CurrentOrTipSlot()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneExpiredLocked(cur)

	var out []EligibleEb
	for _, inst := range m.instances {
		for _, eb := range inst.ebs {
			if !eb.certified || eb.equivocated || eb.embedded {
				continue
			}
			if stageFor(
				inst.produceSlot,
				cur,
				m.timingFor(inst.produceSlot, cur),
				true,
			) != StageEligible {
				if cert, ok := m.tipCertificateLocked(eb); ok {
					out = append(out, EligibleEb{
						SlotNo:            inst.produceSlot,
						EndorserBlockHash: eb.hash,
						Certificate:       cert,
						Epoch:             inst.epoch,
						AnnouncingRbHash:  m.tipRb,
					})
				}
				continue
			}
			for rbHash, cert := range eb.certificates {
				out = append(out, EligibleEb{
					SlotNo:            inst.produceSlot,
					EndorserBlockHash: eb.hash,
					Certificate:       cert,
					Epoch:             inst.epoch,
					AnnouncingRbHash:  rbHash,
				})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].SlotNo < out[j].SlotNo
	})
	return out
}

// MarkEmbedded records that a certified endorser block was included in a
// ranking block, so it is not offered for inclusion again.
func (m *PipelineManager) MarkEmbedded(slot uint64, ebHash lcommon.Blake2b256) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if eb := m.occurrenceLocked(slot, ebHash); eb != nil {
		eb.embedded = true
	}
}

// StageOf reports the pipeline stage of a tracked endorser block and whether
// it is tracked. It is the read-only introspection seam for the producer and
// inclusion paths; it never mutates pipeline state (no pruning), so it is
// safe to call at high frequency. The stage is derived from the current slot
// and the EB's observed certified flag via stageFor.
func (m *PipelineManager) StageOf(
	slot uint64,
	ebHash lcommon.Blake2b256,
) (Stage, bool) {
	cur := m.slotProvider.CurrentOrTipSlot()
	m.mu.Lock()
	defer m.mu.Unlock()
	eb := m.occurrenceLocked(slot, ebHash)
	if eb == nil {
		return StageProduce, false
	}
	return stageFor(slot, cur, m.timingFor(slot, cur), eb.certified), true
}

// timingFor returns the windows of the endorser block announced at slot.
func (m *PipelineManager) timingFor(slot, cur uint64) PipelineTiming {
	return timingForSlot(
		m.timing,
		slot,
		cur,
		m.epochProvider,
		m.certificationGap,
	)
}

// expiredLocked reports whether slot is at least its instance TTL behind cur.
func (m *PipelineManager) expiredLocked(slot, cur uint64) bool {
	// The derived TTL is never shorter than the configured one.
	return cur >= slot && cur-slot >= m.timing.InstanceTTLSlots &&
		cur-slot >= m.timingFor(slot, cur).InstanceTTLSlots
}

// occurrenceLocked looks up one slot/hash identity. Callers must hold m.mu.
func (m *PipelineManager) occurrenceLocked(
	slot uint64,
	hash lcommon.Blake2b256,
) *ebState {
	if inst := m.instances[slot]; inst != nil {
		return inst.ebs[hash]
	}
	return nil
}

// markEquivocationLocked flags every EB in an instance as equivocated once
// the instance holds more than one distinct EB hash. Without an EB producer
// identity (the CIP-0164 endorser block carries none yet) we cannot pick a
// winner, so all are excluded from inclusion. The metric and warn log fire
// once per equivocating slot, not once per additional EB. Callers must hold
// m.mu.
func (m *PipelineManager) markEquivocationLocked(inst *pipelineInstance) {
	if len(inst.ebs) <= 1 {
		return
	}
	for _, eb := range inst.ebs {
		eb.equivocated = true
	}
	if inst.equivocated {
		// This slot was already counted as equivocating.
		return
	}
	inst.equivocated = true
	if m.metrics != nil {
		m.metrics.ebEquivocationTotal.Inc()
	}
	m.logger.Warn(
		"leios endorser block equivocation detected",
		"slot", inst.produceSlot,
		"eb_count", len(inst.ebs),
	)
}

// tipCertificateLocked returns the certificate of eb whose signing context is
// the chain tip, when eb is certified, unequivocated and not yet embedded.
// Callers must hold m.mu.
func (m *PipelineManager) tipCertificateLocked(
	eb *ebState,
) (*lcommon.LeiosEbCertificate, bool) {
	if !m.hasTipRb || !eb.certified || eb.equivocated || eb.embedded {
		return nil, false
	}
	cert, ok := eb.certificates[m.tipRb]
	return cert, ok && cert != nil
}

// awaitsTipInclusionLocked reports whether inst holds an endorser block the
// next ranking block may still certify. Callers must hold m.mu.
func (m *PipelineManager) awaitsTipInclusionLocked(
	inst *pipelineInstance,
) bool {
	for _, eb := range inst.ebs {
		if _, ok := m.tipCertificateLocked(eb); ok {
			return true
		}
	}
	return false
}

// pruneExpiredLocked drops pipeline instances whose produce slot is more
// than InstanceTTLSlots behind the current slot, except one whose certified
// endorser block awaits inclusion after the chain tip, along with the
// canonical ranking-block hashes that far behind. Callers must hold m.mu.
func (m *PipelineManager) pruneExpiredLocked(cur uint64) {
	for slot, inst := range m.instances {
		if !m.expiredLocked(inst.produceSlot, cur) {
			continue
		}
		if m.awaitsTipInclusionLocked(inst) {
			continue
		}
		delete(m.instances, slot)
	}
	// A quorum event can only be honored inside CertifyByDeadlineSlots of
	// its produce slot, which the validated timing keeps at or below
	// InstanceTTLSlots, so the announcement record for any event that can
	// still be accepted is never pruned here.
	for rbHash, slot := range m.canonicalRbs {
		if !m.expiredLocked(slot, cur) {
			continue
		}
		delete(m.canonicalRbs, rbHash)
	}
	m.updateGaugesLocked(cur)
}

// handleChainBlock records a block added to the chain so handleEbQuorum can
// tell whether a quorum event's announcing ranking block is still part of
// the chain. Every ranking block is recorded, not only the announcing ones:
// the announcement binding itself is VoteManager's to enforce (insertVote
// rejects a vote whose announcing ranking block does not resolve to the
// vote's slot and endorser block), and decoding each block again here to
// re-derive it would duplicate that work on every chain update for no extra
// protection. Known limitation: an ephemeral fork chain publishes the same
// event type for its own blocks, so a losing fork's ranking block is
// recorded until its rollback or TTL removes it -- the same view VoteManager
// takes of announcements, which is what keeps the two components from
// disagreeing about whether a quorum event is admissible.
func (m *PipelineManager) handleChainBlock(evt chain.ChainBlockEvent) {
	if len(evt.Point.Hash) != len(lcommon.Blake2b256{}) {
		// A short or absent hash would be zero-extended by NewBlake2b256 and
		// could then match a zero AnnouncingRbHash.
		return
	}
	rbHash := lcommon.NewBlake2b256(evt.Point.Hash)
	cur := m.slotProvider.CurrentOrTipSlot()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.canonicalRbs[rbHash] = evt.Point.Slot
	if !m.hasTipRb || evt.Point.Slot >= m.tipRbSlot {
		m.tipRb = rbHash
		m.tipRbSlot = evt.Point.Slot
		m.hasTipRb = true
	}
	m.pruneExpiredLocked(cur)
}

// handleEpochTransition flushes pipeline instances older than the previous
// epoch. The previous epoch is retained so in-flight blocks near the
// boundary survive. Committee/stake-snapshot rotation needs no work here:
// the pipeline consumes already-built certificates via EbQuorumEvent and
// inherits VoteManager's active snapshot selection transparently.
func (m *PipelineManager) handleEpochTransition(
	evt event.EpochTransitionEvent,
) {
	var keepFrom uint64
	if evt.NewEpoch >= 1 {
		keepFrom = evt.NewEpoch - 1
	}
	cur := m.slotProvider.CurrentOrTipSlot()
	m.mu.Lock()
	defer m.mu.Unlock()
	for slot, inst := range m.instances {
		if inst.epoch < keepFrom {
			delete(m.instances, slot)
		}
	}
	m.updateGaugesLocked(cur)
	m.logger.Debug(
		"flushed leios pipeline state at epoch transition",
		"new_epoch", evt.NewEpoch,
		"retained_instances", len(m.instances),
	)
}

// handleRollback drops pipeline instances and canonical ranking-block
// records past the rollback point, so a re-produced endorser block on the
// replacement chain is not mistaken for equivocation and a quorum event
// that went stale across the rollback cannot resurrect the instance.
func (m *PipelineManager) handleRollback(evt chain.ChainRollbackEvent) {
	cur := m.slotProvider.CurrentOrTipSlot()
	m.mu.Lock()
	defer m.mu.Unlock()
	for slot, inst := range m.instances {
		if inst.produceSlot > evt.Point.Slot {
			delete(m.instances, slot)
		}
	}
	// Announcing ranking blocks past the rollback point are no longer on
	// our chain, so a quorum event still in flight for one of them can no
	// longer recreate the instance dropped above.
	for rbHash, slot := range m.canonicalRbs {
		if slot > evt.Point.Slot {
			delete(m.canonicalRbs, rbHash)
		}
	}
	// The rollback point is the new tip.
	m.hasTipRb = len(evt.Point.Hash) == len(lcommon.Blake2b256{})
	if m.hasTipRb {
		m.tipRb = lcommon.NewBlake2b256(evt.Point.Hash)
		m.tipRbSlot = evt.Point.Slot
	}
	m.updateGaugesLocked(cur)
	m.logger.Debug(
		"flushed leios pipeline state after rollback",
		"rollback_slot", evt.Point.Slot,
		"retained_instances", len(m.instances),
	)
}

// withinObservationWindow reports whether an endorser block observed for
// slot should be admitted, given the current (or tip) slot. Future slots
// are bounded by a small clock-skew/diffusion tolerance so a peer cannot
// pre-seed arbitrary future slots; far-past slots already older than the
// instance TTL are rejected since they can never become eligible.
func (m *PipelineManager) withinObservationWindow(slot, cur uint64) bool {
	if slot > cur {
		return slot-cur <= observeFutureToleranceSlots
	}
	return !m.expiredLocked(slot, cur)
}

// epochForSlot resolves a slot's epoch, falling back to the current epoch
// when the slot cannot be resolved (e.g. far-future projection error). The
// epoch is used only for boundary flushing, so a best-effort value is safe.
func (m *PipelineManager) epochForSlot(slot uint64) uint64 {
	epoch, err := m.epochProvider.EpochForSlot(slot)
	if err != nil {
		m.logger.Debug(
			"could not resolve epoch for slot; using current epoch",
			"slot", slot,
			"error", err,
		)
		return m.epochProvider.CurrentEpoch()
	}
	return epoch
}

// updateGaugesLocked refreshes the instance-count and per-stage gauges.
// Iterating instances and calling stageFor with each EB's actual certified
// flag here is what exercises stageFor's uncertified branch in production;
// nothing else calls stageFor with certified=false. Every stage label is
// rewritten on each refresh (including zeros), so a stage that empties is
// set to 0 rather than left stale. Callers must hold m.mu.
func (m *PipelineManager) updateGaugesLocked(cur uint64) {
	if m.metrics == nil {
		return
	}
	m.metrics.instancesCount.Set(float64(len(m.instances)))
	var counts [stageCount]int
	for _, inst := range m.instances {
		timing := m.timingFor(inst.produceSlot, cur)
		for _, eb := range inst.ebs {
			counts[stageFor(inst.produceSlot, cur, timing, eb.certified)]++
		}
	}
	for s := range stageCount {
		m.metrics.stagesCount.WithLabelValues(Stage(s).String()).
			Set(float64(counts[s]))
	}
}
