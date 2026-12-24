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
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/gouroboros/consensus"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/prometheus/client_golang/prometheus"
)

// StakeDistributionProvider provides stake distribution data for leader election.
type StakeDistributionProvider interface {
	// GetPoolAndTotalActiveStake returns the sigma numerator (this pool's
	// stake) and the sigma denominator (total active stake) for the given
	// snapshot epoch, which callers select with praos.StakeSnapshotEpoch.
	//
	// Both values MUST be read from a single consistent view of the
	// snapshot. Reading them through two separate transactions lets a
	// snapshot re-capture land between them and yields a sigma whose
	// numerator and denominator come from different writes -- a leader
	// schedule that is not reproducible from either snapshot alone.
	// The pair is returned by one method precisely so that no implementation
	// can express the torn read.
	//
	// The denominator MUST come from the same store accessor the header
	// verification path resolves it through
	// (Metadata().GetTotalActiveStake), so that a node cannot forge against
	// one denominator and validate against another. See the reference-rule
	// commentary below this interface for what that value is and why it must
	// not be re-derived per code path.
	GetPoolAndTotalActiveStake(
		epoch uint64,
		poolKeyHash []byte,
	) (poolStake uint64, totalActiveStake uint64, err error)
}

// TachysDistributionProvider returns the full immutable distribution used by
// CIP-0177. A single-pool numerator and network denominator cannot reproduce
// the public schedule.
type TachysDistributionProvider interface {
	GetTachysDistribution(
		context.Context,
		uint64,
	) (*nodeconsensus.TachysDistribution, error)
}

// The sigma denominator, per the cardano-ledger reference implementation
// (IntersectMBO/cardano-ledger@9bac33a, master, 2026-09-03). Written down
// here because two prior investigations were sent to the wrong cause by a stale
// comment that called this "the sum of all pool stakes".
//
// The reference computes the denominator as a sum over resolved stake
// CREDENTIALS, not over the per-pool distribution:
//
//	total = sum { utxoStake(c) + accountBalance(c)
//	            | c is a REGISTERED credential
//	              and c delegates to SOME pool id }
//
//   - Cardano/Ledger/State/Stake.hs:156-160 (sumAllActiveStake; an empty
//     credential set floors at 1 lovelace, not 0)
//   - Cardano/Ledger/State/SnapShots.hs:419-426 (mkSnapShot, the sole
//     production construction: ssTotalActiveStake = sumAllActiveStake
//     ssActiveStake)
//   - Cardano/Ledger/State/SnapShots.hs:472,486 (pdTotalActiveStake is that
//     value verbatim; it is never recomputed from the pool map)
//
// The resolution predicate checks exactly two things -- the credential is in
// the accounts map, and its stake-pool delegation is Just -- and does NOT
// check that the target pool is registered; the pool map is not even in
// scope (Cardano/Ledger/State/Stake.hs:217-246,
// resolveActiveInstantStakeCredentials; Conway/State/Stake.hs:123-130,
// which Dijkstra reuses).
//
// Numerators come only from REGISTERED pools, keyed by psStakePools
// (Cardano/Ledger/State/SnapShots.hs:206-207,237,429-438,471-488,
// calculatePoolDistr').
//
// It is tempting to read that asymmetry as "stake delegated to a retired or
// unregistered pool belongs in the denominator and in no numerator". That
// state is UNREACHABLE in the reference, so the sum of the numerators does
// equal the denominator. Two rules keep it so, and neither lives in the
// stake computation:
//
//   - DELEG rejects a delegation naming an unregistered pool
//     (Conway/Rules/Deleg.hs:218-233,
//     DelegateeStakePoolNotRegisteredDELEG).
//   - POOLREAP clears the delegations of a retiring pool in the SAME state
//     update that drops it from psStakePools
//     (Shelley/Rules/PoolReap.hs:214-228,238-240,
//     removeStakePoolDelegations . delegsToClear), so those credentials
//     leave the denominator too rather than lingering in it.
//   - An assertion enforces the pair
//     (Shelley/Rules/Ledger.hs:274-279,453-468, "Reverse stake pool
//     delegations must match").
//
// Dingo relies on the same invariant, maintained at the same point: see
// ledger/epochengine/poolreap.go, which calls ClearDelegationsToRetiredPool for each
// reaped pool (failing to clear inflates the total active
// stake above the network's and makes every other pool's eligibility region too
// small). Dingo also runs its SNAP stake read before POOLREAP, matching
// EPOCH's sub-rule order (Conway/Rules/Epoch.hs:289-294; dingo
// ledger/chainsync.go epoch-rollover step list).
//
// Consequences for this package: summing the numerators is the correct
// denominator ONLY while that invariant holds. It is therefore not a safe
// thing to derive independently in a second code path -- hence the single
// accessor required below.
//
// One thing the reference does NOT do: there is no stake-credential
// inactivity gate. CIP-0163-style inactivity in the reference is DRep
// expiry, applied only to the DRep voting ratio in RATIFY
// (Conway/Rules/Ratify.hs:258-281); it never touches ActiveStake,
// ssTotalActiveStake, or PoolDistr, and accounts carry no activity field
// (Conway/State/Account.hs:60-80).

// EpochInfoProvider provides epoch-related information.
type EpochInfoProvider interface {
	// CurrentEpoch returns the current epoch number.
	CurrentEpoch() uint64

	// EpochNonce returns the nonce for the given epoch.
	EpochNonce(context.Context, uint64) []byte

	// NextEpochNonceReadyEpoch reports the next epoch number when the
	// upcoming epoch's nonce is already stable and its leader schedule can
	// be precomputed immediately. Returns false when startup should wait
	// for the normal nonce-ready event path instead.
	NextEpochNonceReadyEpoch() (uint64, bool)

	// EpochSlotRange returns the absolute slot range for an epoch, resolved
	// against the ledger hard-fork summary so Byron prefixes and variable
	// epoch lengths are respected.
	EpochSlotRange(epoch uint64) (EpochSlotRange, error)

	// EpochForSlot returns the epoch containing slot, resolved against
	// the ledger hard-fork summary so era boundaries and variable epoch
	// lengths are respected. Returns an error when slot falls outside
	// the known epoch range (the caller treats that as "schedule
	// unknown" and declines to produce).
	EpochForSlot(slot uint64) (uint64, error)

	// ActiveSlotCoeff returns the active slot coefficient (f parameter).
	ActiveSlotCoeff() float64

	// ConsensusModeForEpoch returns the consensus mode (TPraos or
	// CPraos) governing leader eligibility for the given epoch. The
	// schedule calculator threads this into VRF input construction
	// and finite E34 eligibility; passing the wrong mode produces a
	// leader-slot list that cardano-node will reject.
	//
	// It returns an error when the mode cannot be resolved for the
	// epoch, which for a future epoch means the era forecast the
	// provider needs is unavailable. Producing a schedule from a
	// guessed mode is worse than producing none, so the caller must
	// decline the schedule rather than substitute a default.
	ConsensusModeForEpoch(epoch uint64) (consensus.ConsensusMode, error)
}

// ActiveSlotCoeffRatProvider is an optional extension of EpochInfoProvider
// for providers that can supply the active slot coefficient (f) as the exact
// rational written in the Shelley genesis rather than a float64.
//
// It is a separate, optionally-implemented interface rather than a method on
// EpochInfoProvider so existing implementations keep compiling. computeSchedule
// prefers it whenever the provider satisfies it and returns a non-nil value,
// and logs the coefficient actually used so a fallback to the float64 form is
// visible in the "leader schedule calculated" record.
//
// The finite E34 predicate is prepared from the exact genesis rational.
// A binary64 round trip changes that input and can also leave the node's
// PositiveUnitInterval domain. See Calculator.ActiveSlotCoeffRat.
type ActiveSlotCoeffRatProvider interface {
	// ActiveSlotCoeffRat returns the exact active slot coefficient, or nil
	// when the genesis value is unavailable.
	ActiveSlotCoeffRat() *big.Rat
}

// EraInfoProvider resolves the ledger era governing a schedule epoch.
type EraInfoProvider interface {
	EraIDForEpoch(epoch uint64) (uint, error)
}

// LeaderStakeSnapshotProvider resolves the mark snapshot epoch whose stake
// distribution elects leaders in an epoch. Across a skipped epoch boundary
// that is the distribution frozen at the ledger epoch label rather than
// praos.StakeSnapshotEpoch of the epoch itself; a provider that does not
// implement it gets the latter.
type LeaderStakeSnapshotProvider interface {
	LeaderStakeSnapshotEpoch(epoch uint64) uint64
}

// leaderStakeSnapshotEpoch returns the snapshot epoch electing leaders in epoch.
func (e *Election) leaderStakeSnapshotEpoch(epoch uint64) uint64 {
	if p, ok := e.epochProvider.(LeaderStakeSnapshotProvider); ok {
		return p.LeaderStakeSnapshotEpoch(epoch)
	}
	return praos.StakeSnapshotEpoch(epoch)
}

// CurrentSlotProvider resolves the wall-clock slot. A provider that does not
// implement it has every leader slot of a restored schedule proved, including
// the ones already past.
type CurrentSlotProvider interface {
	CurrentSlot() (uint64, error)
}

// ScheduleStore persists computed schedules for later reuse.
type ScheduleStore interface {
	LoadSchedule(epoch uint64, poolId lcommon.PoolKeyHash) (*Schedule, error)
	SaveSchedule(schedule *Schedule) error
}

// markSnapshotType names the stake snapshot generation the Praos leader check
// reads, for the audit log only. StakeDistributionProvider is documented to
// resolve the mark snapshot selected by praos.StakeSnapshotEpoch; the string is
// duplicated here rather than imported from database/models to keep this
// package free of a database dependency.
const markSnapshotType = "mark"

// consensusModeName renders a consensus mode for logging. gouroboros'
// ConsensusMode is a bare int with no String method, and the numeric value is
// not self-describing in an operator-facing audit record.
func consensusModeName(mode consensus.ConsensusMode) string {
	switch mode {
	case consensus.ConsensusModeTPraos:
		return "tpraos"
	case consensus.ConsensusModeCPraos:
		return "cpraos"
	default:
		return fmt.Sprintf("unknown(%d)", int(mode))
	}
}

// maxCachedSchedules is the number of epoch schedules to keep in memory.
// We keep the current and previous epoch to handle slots near boundaries.
const maxCachedSchedules = 3

// Election manages leader election for a stake pool.
// It maintains schedules for recent epochs and refreshes them on epoch
// transitions (from block processing events) or on demand when the
// slot clock advances into an epoch without a cached schedule.
//
// Schedule computation (VRF for every slot in an epoch) is expensive and
// runs without holding the election lock so that ShouldProduceBlock remains
// a fast, lock-free lookup on the forger's hot path.
type Election struct {
	poolId lcommon.PoolKeyHash
	// vrfSeed hands out a fresh copy of the pool's VRF seed. The election
	// keeps no copy of its own: each schedule computation takes one, uses it
	// for that epoch's proofs, and wipes it.
	vrfSeed func() []byte

	stakeProvider StakeDistributionProvider
	epochProvider EpochInfoProvider
	eventBus      *event.EventBus
	logger        *slog.Logger
	scheduleStore ScheduleStore

	mu        sync.RWMutex
	schedules map[uint64]*Schedule // epoch -> schedule
	// vrfProofs keeps each epoch's precomputed post-quantum VRF proofs apart
	// from schedules: invalidation drops a schedule, and the stored copy that
	// replaces it carries no proofs. Lookups check the VRF input, so a proof
	// for a nonce the rollback changed is never served.
	vrfProofs          map[uint64]map[uint64]PrecomputedVRF
	running            bool
	cancel             context.CancelFunc
	lifecycleCtx       context.Context
	lifecycleDone      chan struct{} // closes after the generation has drained
	computeCh          chan uint64   // requests background schedule computation
	subscriptionId     event.EventSubscriberId
	nonceReadySub      event.EventSubscriberId
	scheduleGeneration uint64
	// generationCtx is cancelled when scheduleGeneration moves on, which
	// stops post-quantum proving whose result would be discarded.
	generationCtx    context.Context
	cancelGeneration context.CancelFunc
	// proofCh wakes proofLoop when a cached schedule may be missing
	// post-quantum VRF proofs.
	proofCh           chan struct{}
	metrics           *electionMetrics
	consensusIdentity string
	pq                *pqcrypto.Config
	tachysProvider    TachysDistributionProvider
	// computeGate, when set, is a semaphore shared with the elections of the
	// node's other pools, so an epoch boundary does not run every pool's
	// schedule computation at once.
	computeGate chan struct{}

	// obs is ObserveSlot's bookkeeping, guarded by obsMu. Lock order is obsMu
	// then mu; nothing takes obsMu while holding mu.
	obsMu sync.Mutex
	obs   slotObservation

	// gaugeMu serializes setting the schedule gauges and takes nothing but
	// gaugeVersion while held. gaugeVersion changes whenever a publisher's
	// reading of what the gauges show can have gone stale: a slot reading, a
	// cached schedule or an epoch transition.
	gaugeMu      sync.Mutex
	gaugeVersion atomic.Uint64

	// wg owns only the worker loops. The cancellation coordinator joins
	// them before closing lifecycleDone; it must never join itself. Start
	// cannot reuse this group until the previous generation has drained.
	wg sync.WaitGroup
}

// NewTachysElection creates a public-schedule election manager. Lifecycle,
// epoch refresh, persistence, and lookup behavior are shared with Praos.
func NewTachysElection(
	poolId lcommon.PoolKeyHash,
	stakeProvider StakeDistributionProvider,
	tachysProvider TachysDistributionProvider,
	epochProvider EpochInfoProvider,
	eventBus *event.EventBus,
	logger *slog.Logger,
) *Election {
	e := NewElection(
		poolId,
		nil,
		stakeProvider,
		epochProvider,
		eventBus,
		logger,
	)
	e.tachysProvider = tachysProvider
	return e
}

// NewElection creates a new leader election manager for a stake pool. vrfSeed
// returns a copy of the pool's VRF seed that the election wipes after use.
func NewElection(
	poolId lcommon.PoolKeyHash,
	vrfSeed func() []byte,
	stakeProvider StakeDistributionProvider,
	epochProvider EpochInfoProvider,
	eventBus *event.EventBus,
	logger *slog.Logger,
) *Election {
	if logger == nil {
		logger = slog.Default()
	}
	// A node forging for several pools runs one election per pool, so every
	// record names its pool.
	logger = logger.With("pool_id", hex.EncodeToString(poolId[:]))
	return &Election{
		poolId:            poolId,
		vrfSeed:           vrfSeed,
		stakeProvider:     stakeProvider,
		epochProvider:     epochProvider,
		eventBus:          eventBus,
		logger:            logger,
		consensusIdentity: nodeconsensus.PraosIdentity,
	}
}

// SetPQConfig makes the election prove slots with the LaV VRF when cfg is
// enabled. It must be called before Start.
func (e *Election) SetPQConfig(cfg *pqcrypto.Config) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pq = cfg
}

// SetConsensusIdentity binds computed and persisted schedules to the selected
// consensus provider. It must be called before Start.
func (e *Election) SetConsensusIdentity(identity string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if identity == "" {
		identity = nodeconsensus.PraosIdentity
	}
	e.consensusIdentity = identity
}

// SetScheduleStore configures an optional persistent schedule store.
func (e *Election) SetScheduleStore(store ScheduleStore) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.scheduleStore = store
}

// SetComputeGate bounds schedule computation with gate, a semaphore whose
// capacity is the number of computations that may run at once across every
// election sharing it. Nil, the default, leaves computation unbounded. It must
// be called before Start.
func (e *Election) SetComputeGate(gate chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.computeGate = gate
}

// SetPromRegistry enables leader election metrics.
func (e *Election) SetPromRegistry(reg prometheus.Registerer) {
	if reg == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.metrics == nil {
		e.metrics = initElectionMetrics(reg)
	}
}

// Start begins listening for epoch transitions and maintaining schedules.
// The provided context controls the election's lifecycle. When the context is
// canceled, the election will automatically stop and clean up resources.
//
// The initial schedule for the current epoch is computed asynchronously in
// the background so Start returns immediately and the forger can begin its
// slot-aligned loop without delay. The next epoch is queued later, once the
// ledger reports that its nonce has reached the stability cutoff.
func (e *Election) Start(ctx context.Context) error {
	e.mu.Lock()
	for e.lifecycleDone != nil {
		if e.running && e.lifecycleCtx.Err() == nil {
			e.mu.Unlock()
			return nil
		}
		done := e.lifecycleDone
		e.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
		e.mu.Lock()
		// Cancellation while waiting still applies if another caller
		// has installed a replacement generation in the meantime.
		if err := ctx.Err(); err != nil {
			e.mu.Unlock()
			return err
		}
	}
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.running = true
	e.lifecycleCtx = ctx
	e.lifecycleDone = make(chan struct{})
	e.schedules = make(map[uint64]*Schedule)
	e.vrfProofs = nil
	e.advanceGenerationLocked()
	e.computeCh = make(chan uint64, 4)
	e.proofCh = make(chan struct{}, 1)

	// Subscribe to epoch transitions using a channel so we can drain
	// stale events during rapid sync (e.g., devnet with 500ms epochs).
	var evtCh <-chan event.Event
	e.subscriptionId, evtCh = e.eventBus.Subscribe(
		event.EpochTransitionEventType,
	)

	if evtCh == nil {
		e.logger.Warn(
			"event bus not available, epoch transitions will not be tracked",
			"component", "leader",
		)
	} else {
		e.wg.Go(func() {
			e.epochTransitionLoop(ctx, evtCh)
		})
	}

	var nonceReadyCh <-chan event.Event
	e.nonceReadySub, nonceReadyCh = e.eventBus.Subscribe(
		event.EpochNonceReadyEventType,
	)
	if nonceReadyCh == nil {
		e.logger.Warn(
			"event bus not available, next-epoch precompute will not be tracked",
			"component",
			"leader",
		)
	} else {
		e.wg.Go(func() {
			e.epochNonceReadyLoop(ctx, nonceReadyCh)
		})
	}
	// Captured into a local before spawning: e.computeCh is read here while
	// Start still holds e.mu, but the goroutine below reads it again at
	// whatever time it actually gets scheduled to run, with no lock -- an
	// immediate Stop right after Start (as TestElectionStartStop does) can
	// nil the field out first, racing this goroutine's read of the live
	// field. The local copy is never touched by anything else, so passing
	// it in is race-free regardless of scheduling order.
	computeCh := e.computeCh
	e.wg.Go(func() {
		e.scheduleComputeLoop(ctx, computeCh)
	})
	proofCh := e.proofCh
	e.wg.Go(func() {
		e.proofLoop(ctx, proofCh)
	})

	// Kick off initial schedule computation for the current epoch.
	currentEpoch := e.epochProvider.CurrentEpoch()
	select {
	case e.computeCh <- currentEpoch:
	default:
	}
	if nextEpoch, ok := e.epochProvider.NextEpochNonceReadyEpoch(); ok {
		select {
		case e.computeCh <- nextEpoch:
		default:
		}
		e.logger.Info(
			"next epoch nonce already stable at startup, precomputing leader schedule",
			"component",
			"leader",
			"current_epoch",
			currentEpoch,
			"ready_epoch",
			nextEpoch,
		)
	}

	// This coordinator is deliberately outside the worker wait group. It
	// owns teardown for this generation on either parent cancellation or
	// Stop, and makes the completion barrier visible only after all workers
	// have stopped accessing their providers.
	done := e.lifecycleDone
	go func() {
		<-ctx.Done()
		e.finishStop(done)
	}()

	e.logger.Info(
		"leader election started",
		"component", "leader",
	)

	return nil
}

// advanceGenerationLocked invalidates everything computed under the current
// generation, cancelling the proving still in flight for it. e.mu must be held.
func (e *Election) advanceGenerationLocked() {
	e.scheduleGeneration++
	if e.cancelGeneration != nil {
		e.cancelGeneration()
	}
	e.generationCtx, e.cancelGeneration = context.WithCancel(
		context.Background(),
	)
}

func (e *Election) invalidateTachysSchedules() {
	if e.tachysProvider == nil {
		return
	}
	e.mu.Lock()
	e.schedules = make(map[uint64]*Schedule)
	e.advanceGenerationLocked()
	e.mu.Unlock()
}

// invalidatePraosFutureSchedules drops schedules whose nonce may have changed
// when consensus state was restored. The current epoch's nonce is already
// immutable at the rollback horizon, so its schedule remains usable.
func (e *Election) invalidatePraosFutureSchedules(currentEpoch uint64) {
	e.mu.Lock()
	for epoch := range e.schedules {
		if epoch > currentEpoch {
			delete(e.schedules, epoch)
		}
	}
	e.advanceGenerationLocked()
	e.mu.Unlock()
	// The schedules kept here may still be missing proofs the cancelled
	// proving was computing.
	e.queueProofs()
}

// invalidateTachysSchedule drops one epoch's schedule. The generation bump
// refuses any in-flight result, so callers re-queue every epoch that might
// have been computing.
func (e *Election) invalidateTachysSchedule(epoch uint64) {
	if e.tachysProvider == nil {
		return
	}
	e.mu.Lock()
	delete(e.schedules, epoch)
	e.advanceGenerationLocked()
	e.mu.Unlock()
}

// ConsensusStateRestored invalidates provider-owned schedules before a
// rollback becomes observable to block production.
func (e *Election) ConsensusStateRestored() {
	currentEpoch := e.epochProvider.CurrentEpoch()
	if e.tachysProvider != nil {
		e.invalidateTachysSchedules()
	} else {
		e.invalidatePraosFutureSchedules(currentEpoch)
	}
	e.queueScheduleCompute(currentEpoch)
	if nextEpoch, ok := e.epochProvider.NextEpochNonceReadyEpoch(); ok {
		e.queueScheduleCompute(nextEpoch)
	}
}

// epochTransitionLoop reads epoch transition events from the channel,
// draining any queued stale events so only the latest is processed.
// This prevents wasted schedule recalculations during rapid sync.
func (e *Election) epochTransitionLoop(
	ctx context.Context,
	evtCh <-chan event.Event,
) {
	for evt := range evtCh {
		// Drain any queued events, keeping only the latest.
		latest := evt
	drain:
		for {
			select {
			case newer, ok := <-evtCh:
				if !ok {
					return
				}
				latest = newer
			default:
				break drain
			}
		}

		if ctx.Err() != nil {
			return
		}

		epochEvent, ok := latest.Data.(event.EpochTransitionEvent)
		if !ok {
			e.logger.Error(
				"invalid event data for epoch transition",
				"component", "leader",
			)
			continue
		}

		e.logger.Info(
			"epoch transition, refreshing leader schedule",
			"component", "leader",
			"new_epoch", epochEvent.NewEpoch,
		)
		// The provider's epoch changed before this event arrived, so a
		// publisher still holding the old epoch must not set its gauges.
		e.gaugeVersion.Add(1)
		e.invalidateTachysSchedules()
		if err := e.RefreshScheduleForEpoch(
			ctx,
			epochEvent.NewEpoch,
		); err != nil {
			e.logger.Error(
				"failed to refresh schedule",
				"component", "leader",
				"epoch", epochEvent.NewEpoch,
				"error", err,
			)
		}
		// A schedule precomputed for the new epoch becomes the current one
		// here, whether or not the refresh above stored anything.
		e.publishScheduleGauges()
	}
}

func (e *Election) epochNonceReadyLoop(
	ctx context.Context,
	evtCh <-chan event.Event,
) {
	for evt := range evtCh {
		latest := evt
	drain:
		for {
			select {
			case newer, ok := <-evtCh:
				if !ok {
					return
				}
				latest = newer
			default:
				break drain
			}
		}

		if ctx.Err() != nil {
			return
		}

		readyEvent, ok := latest.Data.(event.EpochNonceReadyEvent)
		if !ok {
			e.logger.Error(
				"invalid event data for epoch nonce readiness",
				"component", "leader",
			)
			continue
		}

		e.logger.Info(
			"next epoch nonce is stable, precomputing leader schedule",
			"component", "leader",
			"current_epoch", readyEvent.CurrentEpoch,
			"ready_epoch", readyEvent.ReadyEpoch,
			"cutoff_slot", readyEvent.CutoffSlot,
		)
		if e.tachysProvider != nil {
			e.invalidateTachysSchedule(readyEvent.ReadyEpoch)
			e.queueScheduleCompute(readyEvent.CurrentEpoch)
		}
		e.queueScheduleCompute(readyEvent.ReadyEpoch)
	}
}

// scheduleComputeLoop processes background schedule computation requests.
// When ShouldProduceBlock detects a missing schedule for a slot's epoch,
// it sends the epoch number to computeCh. This goroutine picks it up and
// computes the schedule without blocking the forger's hot path.
func (e *Election) scheduleComputeLoop(
	ctx context.Context,
	computeCh <-chan uint64,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case epoch := <-computeCh:
			// Skip if schedule already exists
			e.mu.RLock()
			_, exists := e.schedules[epoch]
			e.mu.RUnlock()
			if exists {
				continue
			}

			e.logger.Info(
				"computing leader schedule",
				"component", "leader",
				"epoch", epoch,
			)
			if err := e.RefreshScheduleForEpoch(
				ctx,
				epoch,
			); err != nil {
				e.logger.Warn(
					"background schedule compute failed",
					"component", "leader",
					"epoch", epoch,
					"error", err,
				)
			}
		}
	}
}

// Stop cancels the current generation and waits for its workers to drain.
// Every concurrent caller joins the same completion barrier, including after
// parent cancellation has already marked the generation as stopped.
func (e *Election) Stop() error {
	e.mu.Lock()
	done := e.lifecycleDone
	if done != nil {
		e.running = false
		e.computeCh = nil
		e.proofCh = nil
		e.schedules = nil
		e.cancel()
	}
	e.mu.Unlock()
	if done != nil {
		<-done
	}
	return nil
}

// finishStop belongs exclusively to the captured generation. Start waits for
// done before replacing any lifecycle state or adding to the worker group.
func (e *Election) finishStop(done chan struct{}) {
	e.mu.Lock()
	e.running = false
	e.computeCh = nil
	e.proofCh = nil
	e.schedules = nil
	if e.cancelGeneration != nil {
		e.cancelGeneration()
	}
	subscriptionId := e.subscriptionId
	nonceReadySub := e.nonceReadySub
	e.subscriptionId = 0
	e.nonceReadySub = 0
	e.mu.Unlock()

	// Workers take e.mu while refreshing schedules, so join without it.
	if subscriptionId != 0 {
		e.eventBus.UnsubscribeAndWait(
			event.EpochTransitionEventType,
			subscriptionId,
		)
	}
	if nonceReadySub != 0 {
		e.eventBus.UnsubscribeAndWait(
			event.EpochNonceReadyEventType,
			nonceReadySub,
		)
	}
	e.wg.Wait()
	e.logger.Info("leader election stopped", "component", "leader")
	e.mu.Lock()
	e.lifecycleDone = nil
	e.lifecycleCtx = nil
	e.cancel = nil
	close(done)
	e.mu.Unlock()
}

// RefreshSchedule recalculates the leader schedule for the current epoch.
func (e *Election) RefreshSchedule(ctx context.Context) error {
	return e.RefreshScheduleForEpoch(ctx, e.epochProvider.CurrentEpoch())
}

// RefreshScheduleForEpoch computes the leader schedule for the given epoch.
// The expensive VRF computation runs WITHOUT holding the election lock so
// that ShouldProduceBlock callers are never blocked. The lock is only held
// briefly to store the result.
func (e *Election) RefreshScheduleForEpoch(
	ctx context.Context,
	epoch uint64,
) error {
	e.mu.RLock()
	running := e.running
	generation := e.scheduleGeneration
	generationCtx := e.generationCtx
	e.mu.RUnlock()
	if !running {
		return nil
	}

	if schedule, err := e.loadPersistedSchedule(epoch); err != nil {
		e.logger.Warn(
			"failed to load persisted leader schedule",
			"component", "leader",
			"epoch", epoch,
			"error", err,
		)
	} else if schedule != nil {
		valid, reason, err := e.validatePersistedSchedule(ctx, epoch, schedule)
		if err != nil {
			e.logger.Warn(
				"failed to validate persisted leader schedule",
				"component", "leader",
				"epoch", epoch,
				"error", err,
			)
		} else if valid {
			if e.storeSchedule(epoch, schedule, generation) {
				e.queueProofs()
			}
			return nil
		} else {
			e.logger.Info(
				"ignoring stale persisted leader schedule",
				"component", "leader",
				"epoch", epoch,
				"reason", reason,
			)
		}
	}

	release, gated, err := e.acquireComputeGate(ctx)
	if err != nil {
		return err
	}
	// Another caller for this epoch may have stored its schedule while this
	// one waited for the gate. Every invalidation bumps the generation, so a
	// schedule stored at this generation is current, and computing it again
	// would only hold a gate slot other pools are waiting for.
	if gated && e.hasSchedule(epoch, generation) {
		release()
		return nil
	}
	computeCtx, stopCompute := e.proofContext(ctx, generationCtx)
	schedule, err := e.computeSchedule(computeCtx, epoch)
	stopCompute()
	if err != nil {
		release()
		if errors.Is(err, context.Canceled) && ctx.Err() == nil &&
			generationCtx.Err() != nil {
			//nolint:nilerr // superseded; the result would be discarded
			return nil
		}
		return err
	}
	if schedule == nil {
		release()
		return nil // no stake or nonce not available
	}
	// The gate is released after the store, so a caller that acquires it
	// next sees this schedule.
	stored := e.storeSchedule(epoch, schedule, generation)
	release()
	if !stored {
		return nil
	}
	e.persistSchedule(schedule)
	return nil
}

// proofContext derives the context a post-quantum computation runs under,
// which is also cancelled with generationCtx. Other computations get ctx
// unchanged.
func (e *Election) proofContext(
	ctx, generationCtx context.Context,
) (context.Context, func()) {
	e.mu.RLock()
	pq := e.tachysProvider == nil && e.pq.Active()
	e.mu.RUnlock()
	if !pq || generationCtx == nil {
		return ctx, func() {}
	}
	derived, cancel := context.WithCancel(ctx)
	stopAfter := context.AfterFunc(generationCtx, cancel)
	return derived, func() { stopAfter(); cancel() }
}

func (e *Election) queueProofs() {
	e.mu.RLock()
	proofCh := e.proofCh
	e.mu.RUnlock()
	if proofCh == nil {
		return
	}
	select {
	case proofCh <- struct{}{}:
	default:
	}
}

// proofLoop proves the leader slots of cached schedules that have no
// post-quantum VRF proof, which is every slot of a schedule restored from the
// store. It runs apart from scheduleComputeLoop so that proving delays neither
// the next epoch's schedule nor an epoch transition.
func (e *Election) proofLoop(ctx context.Context, proofCh <-chan struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-proofCh:
			if err := e.proveMissingProofs(ctx); err != nil &&
				!errors.Is(err, context.Canceled) {
				e.logger.Warn(
					"failed to precompute post-quantum VRF proofs",
					"component", "leader",
					"error", err,
				)
			}
		}
	}
}

// proveMissingProofs proves, for each cached epoch in order, the leader slots
// at or after the current slot that lack a proof.
func (e *Election) proveMissingProofs(ctx context.Context) error {
	e.mu.RLock()
	calc := &Calculator{PQ: e.pq}
	generation := e.scheduleGeneration
	generationCtx := e.generationCtx
	epochs := slices.Sorted(maps.Keys(e.schedules))
	e.mu.RUnlock()
	if e.tachysProvider != nil || !calc.PQ.Active() || len(epochs) == 0 {
		return nil
	}
	ctx, stop := e.proofContext(ctx, generationCtx)
	defer stop()
	var currentSlot uint64
	if p, ok := e.epochProvider.(CurrentSlotProvider); ok {
		slot, err := p.CurrentSlot()
		if err != nil {
			e.logger.Warn(
				"current slot unavailable, proving every leader slot",
				"component", "leader",
				"error", err,
			)
		} else {
			currentSlot = slot
		}
	}

	release, _, err := e.acquireComputeGate(ctx)
	if err != nil {
		return err
	}
	defer release()

	for _, epoch := range epochs {
		if err := e.proveEpochProofs(
			ctx, calc, epoch, currentSlot, generation,
		); err != nil {
			return fmt.Errorf("epoch %d: %w", epoch, err)
		}
	}
	return nil
}

func (e *Election) proveEpochProofs(
	ctx context.Context,
	calc *Calculator,
	epoch, currentSlot, generation uint64,
) error {
	e.mu.RLock()
	schedule := e.schedules[epoch]
	e.mu.RUnlock()
	if schedule == nil {
		return nil
	}
	mode, err := e.epochProvider.ConsensusModeForEpoch(epoch)
	if err != nil {
		return fmt.Errorf("resolve consensus mode: %w", err)
	}
	var missing []uint64
	for _, slot := range schedule.LeaderSlotsSnapshot() {
		if slot < currentSlot {
			continue
		}
		input, err := vrfInputForMode(mode, slot, schedule.EpochNonce)
		if err != nil {
			return fmt.Errorf("check slot %d: %w", slot, err)
		}
		if _, _, ok := schedule.PrecomputedVRF(slot, input); !ok {
			missing = append(missing, slot)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if e.vrfSeed == nil {
		return errors.New("pool VRF seed is unavailable")
	}
	seed := e.vrfSeed()
	defer clear(seed)
	prove, err := calc.newProver(seed, mode)
	if err != nil {
		return err
	}
	e.logger.Info(
		"precomputing post-quantum VRF proofs for restored leader slots",
		"component", "leader",
		"epoch", epoch,
		"leader_slots", len(missing),
	)
	return proveSlotsParallel(
		ctx, prove, mode, slices.Values(missing), schedule.EpochNonce,
		func(slot uint64, p PrecomputedVRF) error {
			e.adoptProof(epoch, slot, p, generation)
			return nil
		},
	)
}

// adoptProof makes one proof available as soon as it is computed, unless the
// generation it was computed for has passed.
func (e *Election) adoptProof(
	epoch, slot uint64,
	p PrecomputedVRF,
	generation uint64,
) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.running || generation != e.scheduleGeneration {
		return
	}
	schedule := e.schedules[epoch]
	if schedule == nil || !schedule.IsLeaderForSlot(slot) {
		return
	}
	if e.vrfProofs == nil {
		e.vrfProofs = make(map[uint64]map[uint64]PrecomputedVRF)
	}
	if e.vrfProofs[epoch] == nil {
		e.vrfProofs[epoch] = make(map[uint64]PrecomputedVRF)
	}
	e.vrfProofs[epoch][slot] = p
	schedule.addVRFProof(slot, p)
}

// hasSchedule reports whether a schedule for epoch is cached at generation.
func (e *Election) hasSchedule(epoch, generation uint64) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.running &&
		generation == e.scheduleGeneration &&
		e.schedules[epoch] != nil
}

// acquireComputeGate waits for a slot in the shared compute gate, or returns
// at once when there is none. gated reports whether there is a gate.
func (e *Election) acquireComputeGate(
	ctx context.Context,
) (release func(), gated bool, err error) {
	e.mu.RLock()
	gate := e.computeGate
	e.mu.RUnlock()
	if gate == nil {
		return func() {}, false, nil
	}
	select {
	case gate <- struct{}{}:
		return func() { <-gate }, true, nil
	case <-ctx.Done():
		return nil, true, ctx.Err()
	}
}

func (e *Election) loadPersistedSchedule(
	epoch uint64,
) (*Schedule, error) {
	e.mu.RLock()
	store := e.scheduleStore
	e.mu.RUnlock()
	if store == nil {
		return nil, nil
	}
	schedule, err := store.LoadSchedule(epoch, e.poolId)
	if err != nil {
		return nil, err
	}
	if schedule == nil {
		return nil, nil
	}
	e.logger.Info(
		"loaded persisted leader schedule",
		"component", "leader",
		"epoch", epoch,
		"leader_slots", schedule.SlotCount(),
		"leader_slot_list", schedule.LeaderSlotsSnapshot(),
	)
	return schedule, nil
}

func (e *Election) validatePersistedSchedule(
	ctx context.Context,
	epoch uint64,
	schedule *Schedule,
) (bool, string, error) {
	if schedule == nil {
		return false, "schedule missing", nil
	}

	// Reject schedules whose compute path is no longer compatible with the
	// running build — persisted schedules from before the format version were
	// derived without the per-era consensus mode and would mis-pick leader
	// slots if reused. Pre-format-version entries decode to FormatVersion == 0.
	if schedule.FormatVersion != ScheduleFormatVersion {
		return false, fmt.Sprintf(
			"schedule format version mismatch: got %d want %d",
			schedule.FormatVersion,
			ScheduleFormatVersion,
		), nil
	}
	e.mu.RLock()
	consensusIdentity := e.consensusIdentity
	e.mu.RUnlock()
	if schedule.ConsensusIdentity != consensusIdentity {
		return false, fmt.Sprintf(
			"consensus identity mismatch: got %q want %q",
			schedule.ConsensusIdentity,
			consensusIdentity,
		), nil
	}

	expectedNonce := e.epochProvider.EpochNonce(ctx, epoch)
	if len(expectedNonce) == 0 {
		return false, "epoch nonce unavailable", nil
	}
	if !bytes.Equal(expectedNonce, schedule.EpochNonce) {
		return false, "epoch nonce changed", nil
	}

	epochRange, err := e.epochProvider.EpochSlotRange(epoch)
	if err != nil {
		return false, "", fmt.Errorf("get epoch slot range: %w", err)
	}
	if epochRange.SlotCount == 0 {
		return false, "epoch slot count is zero", nil
	}
	if epochRange.StartSlot > ^uint64(0)-epochRange.SlotCount {
		return false, "", fmt.Errorf(
			"epoch slot range overflows uint64: start=%d count=%d",
			epochRange.StartSlot,
			epochRange.SlotCount,
		)
	}
	epochEndSlot := epochRange.StartSlot + epochRange.SlotCount
	for _, slot := range schedule.LeaderSlotsSnapshot() {
		if slot < epochRange.StartSlot || slot >= epochEndSlot {
			return false, "leader slot outside epoch range", nil
		}
	}

	snapshotEpoch := e.leaderStakeSnapshotEpoch(epoch)
	if e.tachysProvider != nil {
		eraProvider, ok := e.epochProvider.(EraInfoProvider)
		if !ok {
			return false, "", errors.New("tachys era provider is unavailable")
		}
		eraID, err := eraProvider.EraIDForEpoch(epoch)
		if err != nil {
			return false, "", fmt.Errorf("resolve Tachys era: %w", err)
		}
		if schedule.EpochStartSlot != epochRange.StartSlot ||
			schedule.EpochSlotCount != epochRange.SlotCount {
			return false, "epoch slot range changed", nil
		}
		if schedule.EraID != eraID {
			return false, "ledger era changed", nil
		}
		distribution, err := e.tachysProvider.GetTachysDistribution(ctx, snapshotEpoch)
		if err != nil {
			return false, "", fmt.Errorf(
				"get Tachys distribution for epoch %d: %w",
				snapshotEpoch,
				err,
			)
		}
		commitment := distribution.Commitment()
		if !bytes.Equal(commitment[:], schedule.DistributionCommitment) {
			return false, "distribution commitment changed", nil
		}
		return true, "", nil
	}
	// One atomic read: revalidating a persisted schedule against a torn
	// (numerator, denominator) pair could accept a schedule that matches
	// neither snapshot, or discard a still-valid one.
	poolStake, totalStake, err := e.stakeProvider.GetPoolAndTotalActiveStake(
		snapshotEpoch,
		e.poolId[:],
	)
	if err != nil {
		return false, "", fmt.Errorf(
			"get pool and total active stake for epoch %d: %w",
			snapshotEpoch,
			err,
		)
	}
	if poolStake != schedule.PoolStake {
		return false, "pool stake changed", nil
	}
	if totalStake != schedule.TotalStake {
		return false, "total stake changed", nil
	}

	return true, "", nil
}

func (e *Election) persistSchedule(schedule *Schedule) {
	e.mu.RLock()
	store := e.scheduleStore
	e.mu.RUnlock()
	if store == nil || schedule == nil {
		return
	}
	if err := store.SaveSchedule(schedule); err != nil {
		e.logger.Warn(
			"failed to persist leader schedule",
			"component", "leader",
			"epoch", schedule.Epoch,
			"error", err,
		)
		return
	}
	e.logger.Info(
		"persisted leader schedule",
		"component", "leader",
		"epoch", schedule.Epoch,
		"leader_slots", schedule.SlotCount(),
		"leader_slot_list", schedule.LeaderSlotsSnapshot(),
	)
}

// computeSchedule gathers stake data, epoch nonce, and runs VRF for every
// slot in the epoch. This is the expensive operation (~70ms per slot) and
// does NOT hold any lock.
func (e *Election) computeSchedule(
	ctx context.Context,
	currentEpoch uint64,
) (*Schedule, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	// Leader election uses the mark snapshot that is active for the epoch.
	snapshotEpoch := e.leaderStakeSnapshotEpoch(currentEpoch)
	if e.tachysProvider != nil {
		return e.computeTachysSchedule(ctx, currentEpoch, snapshotEpoch)
	}

	// Read the sigma numerator and denominator together. Two separate
	// reads let a snapshot re-capture land between them, producing a
	// schedule computed from a sigma that exists in no single snapshot.
	// The zero-stake short circuit below therefore happens
	// after the pair is in hand rather than between the two reads.
	stakeLookupStart := time.Now()
	poolStake, totalStake, err := e.stakeProvider.GetPoolAndTotalActiveStake(
		snapshotEpoch,
		e.poolId[:],
	)
	if e.metrics != nil {
		e.metrics.stakeLookupDuration.Observe(
			time.Since(stakeLookupStart).Seconds(),
		)
	}
	if err != nil {
		return nil, fmt.Errorf("get pool and total active stake: %w", err)
	}

	e.logger.Info(
		"pool stake from active snapshot",
		"component", "leader",
		"epoch", currentEpoch,
		"snapshot_epoch", snapshotEpoch,
		"pool_stake", poolStake,
	)
	if poolStake == 0 {
		e.logger.Info(
			"pool has no stake in active snapshot, recording empty schedule",
			"component",
			"leader",
			"epoch",
			currentEpoch,
			"snapshot_epoch",
			snapshotEpoch,
		)
	}

	e.logger.Info(
		"total active stake from active snapshot",
		"component", "leader",
		"epoch", currentEpoch,
		"snapshot_epoch", snapshotEpoch,
		"total_stake", totalStake,
	)
	if totalStake == 0 {
		return nil, fmt.Errorf(
			"total stake is zero for epoch %d", snapshotEpoch,
		)
	}

	// Get epoch nonce. The nonce may not be available yet if the slot clock
	// fired the epoch transition before block processing computed the nonce.
	// In that case, skip this schedule — the next epoch transition will retry.
	epochNonce := e.epochProvider.EpochNonce(ctx, currentEpoch)
	if len(epochNonce) == 0 {
		e.logger.Info(
			"epoch nonce not yet available, skipping schedule",
			"component", "leader",
			"epoch", currentEpoch,
		)
		return nil, nil
	}

	epochRange, err := e.epochProvider.EpochSlotRange(currentEpoch)
	if err != nil {
		return nil, fmt.Errorf("get epoch slot range: %w", err)
	}

	calc := NewCalculator(e.epochProvider.ActiveSlotCoeff())
	e.mu.RLock()
	calc.PQ = e.pq
	e.mu.RUnlock()
	// Prefer the exact Shelley genesis rational over the float64 form; see
	// ActiveSlotCoeffRatProvider.
	if ratProvider, ok := e.epochProvider.(ActiveSlotCoeffRatProvider); ok {
		if exactCoeff := ratProvider.ActiveSlotCoeffRat(); exactCoeff != nil {
			calc.ActiveSlotCoeffRat = exactCoeff
		}
	}

	mode, err := e.epochProvider.ConsensusModeForEpoch(currentEpoch)
	if err != nil {
		return nil, fmt.Errorf("resolve consensus mode: %w", err)
	}

	// Resolve the coefficient up front so an invalid genesis value fails here
	// with a clear message instead of deep inside the VRF loop, and so the
	// audit log below can report the exact value that was used.
	activeSlotCoeff, err := calc.activeSlotCoeffRat()
	if err != nil {
		return nil, fmt.Errorf("resolve active slot coefficient: %w", err)
	}

	if e.vrfSeed == nil {
		return nil, errors.New("pool VRF seed is unavailable")
	}
	seed := e.vrfSeed()
	defer clear(seed)
	if len(seed) == 0 {
		return nil, errors.New("pool VRF seed is unavailable")
	}
	vrfEvalStart := time.Now()
	schedule, err := calc.CalculateSchedule(
		ctx,
		currentEpoch,
		epochRange,
		e.poolId,
		seed,
		poolStake,
		totalStake,
		epochNonce,
		mode,
	)
	if e.metrics != nil {
		e.metrics.vrfEvalDurationSeconds.Observe(
			time.Since(vrfEvalStart).Seconds(),
		)
	}
	if err != nil {
		return nil, fmt.Errorf("calculate schedule: %w", err)
	}
	e.mu.RLock()
	schedule.ConsensusIdentity = e.consensusIdentity
	e.mu.RUnlock()
	schedule.EpochStartSlot = epochRange.StartSlot
	schedule.EpochSlotCount = epochRange.SlotCount
	if eraProvider, ok := e.epochProvider.(EraInfoProvider); ok {
		schedule.EraID, err = eraProvider.EraIDForEpoch(currentEpoch)
		if err != nil {
			return nil, fmt.Errorf("resolve schedule era: %w", err)
		}
	}

	// One O(1)-per-epoch record carrying every input to the leader check, so a
	// schedule that disagrees with `cardano-cli query leadership-schedule` can
	// be diffed against the reference node's `query stake-snapshot` and
	// `query protocol-state` from logs alone, without re-running with extra
	// instrumentation. Never log per slot.
	e.logger.Info(
		"leader schedule calculated",
		"component", "leader",
		"epoch", currentEpoch,
		"snapshot_epoch", snapshotEpoch,
		"snapshot_type", markSnapshotType,
		"epoch_start_slot", epochRange.StartSlot,
		"epoch_slot_count", epochRange.SlotCount,
		"epoch_nonce", hex.EncodeToString(epochNonce),
		"pool_stake", poolStake,
		"total_stake", totalStake,
		"stake_ratio", schedule.StakeRatio(),
		"active_slot_coeff", activeSlotCoeff.RatString(),
		"consensus_mode", consensusModeName(mode),
		"leader_slots", schedule.SlotCount(),
		"leader_slot_list", schedule.LeaderSlotsSnapshot(),
	)
	if e.metrics != nil {
		slotsChecked := epochRange.SlotCount
		slotsWon := uint64(len(schedule.LeaderSlotsSnapshot()))
		slotsNotWon := uint64(0)
		if slotsWon <= slotsChecked {
			slotsNotWon = slotsChecked - slotsWon
		}
		e.metrics.lastEpochSlotsChecked.Set(float64(slotsChecked))
		e.metrics.lastEpochSlotsWon.Set(float64(slotsWon))
		e.metrics.lastEpochSlotsNotWon.Set(float64(slotsNotWon))
		e.metrics.lastEvaluatedEpochNumber.Set(float64(currentEpoch))
	}

	return schedule, nil
}

func (e *Election) computeTachysSchedule(
	ctx context.Context,
	epoch uint64,
	snapshotEpoch uint64,
) (*Schedule, error) {
	distribution, err := e.tachysProvider.GetTachysDistribution(ctx, snapshotEpoch)
	if err != nil {
		return nil, fmt.Errorf("get Tachys distribution: %w", err)
	}
	selector, err := distribution.Selector()
	if err != nil {
		return nil, fmt.Errorf("prepare Tachys selector: %w", err)
	}
	var poolStake uint64
	for _, pool := range distribution.Pools() {
		if pool.ID == e.poolId {
			poolStake = pool.Stake
			break
		}
	}
	if poolStake == 0 {
		return nil, nil
	}
	epochNonce := e.epochProvider.EpochNonce(ctx, epoch)
	if len(epochNonce) == 0 {
		return nil, nil
	}
	epochRange, err := e.epochProvider.EpochSlotRange(epoch)
	if err != nil {
		return nil, fmt.Errorf("get epoch slot range: %w", err)
	}
	if epochRange.SlotCount == 0 ||
		epochRange.StartSlot > ^uint64(0)-epochRange.SlotCount {
		return nil, fmt.Errorf(
			"invalid epoch slot range: start=%d count=%d",
			epochRange.StartSlot,
			epochRange.SlotCount,
		)
	}
	eraProvider, ok := e.epochProvider.(EraInfoProvider)
	if !ok {
		return nil, errors.New("tachys era provider is unavailable")
	}
	eraID, err := eraProvider.EraIDForEpoch(epoch)
	if err != nil {
		return nil, fmt.Errorf("resolve Tachys era: %w", err)
	}
	if !nodeconsensus.TachysSupportsEra(eraID) {
		return nil, fmt.Errorf("tachys does not support ledger era %d", eraID)
	}
	schedule := NewSchedule(
		epoch,
		e.poolId,
		poolStake,
		distribution.TotalStake(),
		append([]byte(nil), epochNonce...),
	)
	e.mu.RLock()
	schedule.ConsensusIdentity = e.consensusIdentity
	e.mu.RUnlock()
	commitment := distribution.Commitment()
	schedule.DistributionCommitment = append(
		[]byte(nil),
		commitment[:]...,
	)
	schedule.EpochStartSlot = epochRange.StartSlot
	schedule.EpochSlotCount = epochRange.SlotCount
	schedule.EraID = eraID
	end := epochRange.StartSlot + epochRange.SlotCount
	for slot := epochRange.StartSlot; slot < end; slot++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		isLeader, err := selector.IsLeader(epochNonce, slot, e.poolId)
		if err != nil {
			return nil, fmt.Errorf("select Tachys leader at slot %d: %w", slot, err)
		}
		if isLeader {
			schedule.AddLeaderSlot(slot)
		}
	}
	return schedule, nil
}

// storeSchedule saves a computed or persisted schedule and refreshes the
// schedule gauges from it.
func (e *Election) storeSchedule(
	epoch uint64,
	schedule *Schedule,
	generation uint64,
) bool {
	if !e.cacheSchedule(epoch, schedule, generation) {
		return false
	}
	e.publishScheduleGauges()
	return true
}

// cacheSchedule saves a schedule under a brief write lock and prunes old
// epochs from the cache.
func (e *Election) cacheSchedule(
	epoch uint64,
	schedule *Schedule,
	generation uint64,
) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.running || generation != e.scheduleGeneration {
		return false
	}
	if proofs := schedule.vrfProofsSnapshot(); len(proofs) > 0 {
		if e.vrfProofs == nil {
			e.vrfProofs = make(map[uint64]map[uint64]PrecomputedVRF)
		}
		e.vrfProofs[epoch] = proofs
	} else {
		schedule.adoptVRFProofs(e.vrfProofs[epoch])
	}
	e.schedules[epoch] = schedule
	e.gaugeVersion.Add(1)

	// Prune old schedules to bound memory usage
	for ep := range e.schedules {
		if epoch >= maxCachedSchedules &&
			ep < epoch-maxCachedSchedules+1 {
			delete(e.schedules, ep)
		}
	}
	for ep := range e.vrfProofs {
		if epoch >= maxCachedSchedules &&
			ep < epoch-maxCachedSchedules+1 {
			delete(e.vrfProofs, ep)
		}
	}
	return true
}

func (e *Election) queueScheduleCompute(epoch uint64) {
	e.mu.RLock()
	computeCh := e.computeCh
	e.mu.RUnlock()
	if computeCh == nil {
		return
	}
	select {
	case computeCh <- epoch:
	default:
	}
}

// ShouldProduceBlock returns true if this pool should produce a block for the
// slot. This is a pure lookup with no database access — it checks the cached
// schedule for the slot's epoch. If no schedule is cached, it requests a
// background computation and returns false.
func (e *Election) ShouldProduceBlock(slot uint64) bool {
	slotEpoch, err := e.epochProvider.EpochForSlot(slot)
	if err != nil {
		e.logger.Debug(
			"slot outside known epoch range; declining production",
			"component", "leader",
			"slot", slot,
			"error", err,
		)
		return false
	}

	e.mu.RLock()
	var schedule *Schedule
	if e.schedules != nil {
		schedule = e.schedules[slotEpoch]
	}
	computeCh := e.computeCh
	e.mu.RUnlock()

	if schedule == nil {
		// Schedule not yet computed for this epoch.
		// Request background computation (non-blocking).
		e.logger.Debug(
			"no leader schedule for epoch, requesting computation",
			"component", "leader",
			"slot", slot,
			"epoch", slotEpoch,
		)
		if computeCh != nil {
			e.queueScheduleCompute(slotEpoch)
		}
		return false
	}
	isLeader := schedule.IsLeaderForSlot(slot)
	if e.metrics != nil {
		e.metrics.slotChecksTotal.Inc()
		if isLeader {
			e.metrics.slotWonTotal.Inc()
		} else {
			e.metrics.slotNotWonTotal.Inc()
		}
	}
	return isLeader
}

// PrecomputedVRF returns the VRF proof and output the cached schedule for
// slot's epoch computed for exactly this VRF input, if it holds one.
func (e *Election) PrecomputedVRF(
	slot uint64,
	input []byte,
) (proof, output []byte, ok bool) {
	epoch, err := e.epochProvider.EpochForSlot(slot)
	if err != nil {
		return nil, nil, false
	}
	e.mu.RLock()
	var schedule *Schedule
	if e.schedules != nil {
		schedule = e.schedules[epoch]
	}
	e.mu.RUnlock()
	if schedule == nil {
		return nil, nil, false
	}
	return schedule.PrecomputedVRF(slot, input)
}

// CurrentSchedule returns the leader schedule for the current epoch, or nil.
func (e *Election) CurrentSchedule() *Schedule {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.schedules == nil {
		return nil
	}
	epoch := e.epochProvider.CurrentEpoch()
	return e.schedules[epoch]
}

// ScheduleForEpoch returns the cached leader schedule for a specific epoch,
// or nil if not computed.
func (e *Election) ScheduleForEpoch(epoch uint64) *Schedule {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.schedules == nil {
		return nil
	}
	return e.schedules[epoch]
}

// NextLeaderSlot returns the next slot where this pool is leader, starting from
// the given slot. Returns 0 and false if no leader slot is found.
func (e *Election) NextLeaderSlot(fromSlot uint64) (uint64, bool) {
	// The provider is outside this package, so it is asked before e.mu is
	// held, and a slow one delays no schedule reader or writer.
	epoch, err := e.epochProvider.EpochForSlot(fromSlot)
	if err != nil {
		return 0, false
	}

	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.schedules == nil {
		return 0, false
	}
	schedule := e.schedules[epoch]
	if schedule != nil {
		for _, slot := range schedule.LeaderSlots {
			if slot >= fromSlot {
				return slot, true
			}
		}
	}

	// No leader slot found in the current epoch; check the next epoch's
	// cached schedule in case we are near an epoch boundary.
	nextSchedule := e.schedules[epoch+1]
	if nextSchedule != nil {
		for _, slot := range nextSchedule.LeaderSlots {
			if slot >= fromSlot {
				return slot, true
			}
		}
	}

	return 0, false
}
