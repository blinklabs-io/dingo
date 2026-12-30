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

// Package snapshot provides stake snapshot management for Ouroboros Praos
// leader election. It captures stake distribution at epoch boundaries and
// maintains the Mark/Set/Go snapshot rotation model.
package snapshot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
)

// Manager handles stake snapshot capture and rotation at epoch boundaries.
// It subscribes to EpochTransitionEvents and orchestrates the snapshot
// lifecycle according to the Ouroboros Praos specification.
type Manager struct {
	db       ledgerdb.LedgerDB
	eventBus *event.EventBus
	logger   *slog.Logger

	// delegatorInactivityEnabled is the CIP-0163 reward-account inactivity
	// consensus gate, mirrored from LedgerStateConfig at node/load construction.
	// When true, mark-snapshot capture excludes accounts expired before the
	// snapshot epoch from leader-election stake, the reward basis, and SPO vote
	// power. It is consensus-affecting, so every node on a network must agree.
	delegatorInactivityEnabled bool
	delegatorInactivityPeriod  uint64
	configurationLocked        bool

	// deferRewardStakeInputs makes the authoritative boundary capture stage
	// the per-credential reward inputs for its caller to write after the
	// boundary commits, instead of writing them inside the boundary
	// transaction; see TakeDeferredRewardStakeInputs.
	deferRewardStakeInputs bool
	// deferredCaptures are the epochs whose mark snapshot the ledger captures
	// after the boundary commits, with the stake rows their boundary read for
	// the pools it retires; guarded by mu.
	deferredCaptures    map[uint64]*deferredCapture
	deferredStakeInputs *DeferredRewardStakeInputs

	mu             sync.RWMutex
	running        bool
	stopping       bool
	cancel         context.CancelFunc
	subscriptionId event.EventSubscriberId
	loopWg         sync.WaitGroup
	metrics        *managerMetrics

	// retentionGuard, when set, runs the pool-stake snapshot prune under the
	// deferred-header lock so the retention-floor selection and the prune are
	// atomic with respect to deferred-header admission.
	// cleanupOldSnapshots passes its default currentEpoch-3 boundary and a
	// prune closure that deletes+commits pool snapshots below the boundary the
	// guard hands back (lowered to keep snapshots a queued/deferred header
	// still needs). A nil guard (the default) preserves the original pruning
	// behaviour exactly. Guarded by mu; wired by the node to
	// LedgerState.PrunePoolSnapshotsWithRetentionFloor.
	retentionGuard PoolSnapshotRetentionGuard

	// pendingBoundary holds the stake distribution computed at the SNAP point of
	// an in-flight epoch rollover, waiting for the same rollover transaction to
	// persist it once the new epoch row (nonce, boundary slot, protocol version)
	// exists. See ComputeEpochBoundarySnapshot.
	pendingBoundary *pendingBoundarySnapshot

	// cleanedEpoch is the newest epoch whose post-boundary cleanup finished;
	// hasCleanedEpoch is false until one has. The ledger announces each
	// boundary twice (slot clock, then the committed rollover), so a
	// notification at or below it is a repeat and is skipped. A failed
	// cleanup leaves it unchanged so the next notification retries.
	// Guarded by mu.
	cleanedEpoch    uint64
	hasCleanedEpoch bool
}

// pendingBoundarySnapshot is a SNAP-point stake distribution plus the exact
// boundary identity it was computed for. Persisting it requires an exact match
// on that identity, so a distribution left behind by an aborted rollover can
// never be attached to a different boundary.
type pendingBoundarySnapshot struct {
	distribution *StakeDistribution
	// txn binds the read half to the exact rollover transaction that produced
	// it. A transaction can roll back after ComputeEpochBoundarySnapshot and
	// before CaptureEpochBoundarySnapshot; allowing a later retry with the same
	// boundary identity to consume that stale distribution would persist state
	// from the abandoned transaction instead of recomputing SNAP.
	txn            ledgerdb.Txn
	newEpoch       uint64
	boundarySlot   uint64
	snapshotSlot   uint64
	expiryEpoch    uint64
	afterEnactment bool
	// stakeEraID records explicit stake rules applied before the incoming epoch
	// row exists. Nil captures retain the slot-derived compatibility check.
	stakeEraID *uint
}

func (m *Manager) stashBoundaryDistribution(
	pending *pendingBoundarySnapshot,
) {
	m.mu.Lock()
	m.pendingBoundary = pending
	m.mu.Unlock()
}

// takeBoundaryDistribution returns the SNAP-point distribution computed for
// exactly this boundary, clearing it. Any stashed distribution is dropped even
// when it does not match, because a non-matching one can only be the residue of
// a rollover that never reached its persist phase.
func (m *Manager) takeBoundaryDistribution(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	expiryEpoch uint64,
) (*StakeDistribution, *uint) {
	m.mu.Lock()
	pending := m.pendingBoundary
	m.pendingBoundary = nil
	m.mu.Unlock()
	if pending == nil || pending.txn != txn ||
		(evt.ProtocolVersion >= lcommon.ProtocolVersionDijkstra && !pending.afterEnactment) {
		return nil, nil
	}
	if pending.newEpoch != evt.NewEpoch ||
		pending.boundarySlot != evt.BoundarySlot ||
		pending.snapshotSlot != evt.SnapshotSlot ||
		pending.expiryEpoch != expiryEpoch {
		return nil, nil
	}
	return pending.distribution, pending.stakeEraID
}

func (m *Manager) stashIncomingEraDistribution(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	expiryEpoch uint64,
	distribution *StakeDistribution,
	incomingEraID uint,
) {
	m.mu.Lock()
	pending := m.pendingBoundary
	if pending == nil || pending.txn != txn ||
		pending.newEpoch != evt.NewEpoch ||
		pending.boundarySlot != evt.BoundarySlot ||
		pending.snapshotSlot != evt.SnapshotSlot ||
		pending.expiryEpoch != expiryEpoch {
		pending = &pendingBoundarySnapshot{
			txn:            txn,
			newEpoch:       evt.NewEpoch,
			boundarySlot:   evt.BoundarySlot,
			snapshotSlot:   evt.SnapshotSlot,
			expiryEpoch:    expiryEpoch,
			afterEnactment: evt.ProtocolVersion >= lcommon.ProtocolVersionDijkstra,
		}
		m.pendingBoundary = pending
	}
	pending.distribution = distribution
	pending.stakeEraID = &incomingEraID
	m.mu.Unlock()
}

// peekBoundaryDistribution returns the SNAP-point distribution computed for
// exactly this boundary WITHOUT clearing it, so a caller earlier in the same
// rollover transaction (governance's same-boundary SPO tally) can read it and
// leave takeBoundaryDistribution's later persist-time read undisturbed. Same
// matching rule as takeBoundaryDistribution, minus the consuming clear.
func (m *Manager) peekBoundaryDistribution(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	expiryEpoch uint64,
) (*StakeDistribution, *uint) {
	m.mu.Lock()
	pending := m.pendingBoundary
	m.mu.Unlock()
	if pending == nil || pending.txn != txn ||
		(evt.ProtocolVersion >= lcommon.ProtocolVersionDijkstra && !pending.afterEnactment) {
		return nil, nil
	}
	if pending.newEpoch != evt.NewEpoch ||
		pending.boundarySlot != evt.BoundarySlot ||
		pending.snapshotSlot != evt.SnapshotSlot ||
		pending.expiryEpoch != expiryEpoch {
		return nil, nil
	}
	return pending.distribution, pending.stakeEraID
}

// boundaryChangesStakeRules reports whether an era-gated stake rule gives a
// different answer for the epoch the boundary slot opens than for the epoch
// the snapshot slot closes.
//
// Era-sensitive stake rules are resolved against the incoming epoch's era,
// because cardano-ledger's hard-fork combinator translates the ledger state
// into that era in extendToSlot before the TICK whose SNAP produces the mark
// snapshot (ouroboros-consensus HardFork/Combinator/Ledger.hs,
// applyChainTickLedgerResult). The only such rule is the pointer-address
// stake gate (models.PointerStakeCountedInEra, applied by
// database/plugin/metadata/sqlstore/pointer_stake.go): the Babbage->Conway
// translation rebuilds the instant stake as
// `ConwayInstantStake . sisCredentialStake` (Conway/Translation.hs), dropping
// sisPtrStake, so the mark snapshot at that boundary carries no pointer stake.
//
// SNAP captures carry their explicit incoming era even before the epoch row
// exists. Compare the rules actually applied to the captured distribution, not
// merely the era of its snapshot slot: a correctly normalized capture remains
// valid across Babbage-to-Conway. Untagged legacy callers retain the slot-era
// comparison and historical fallback.
//
// Without an explicit incoming era, a missing epoch row is not treated as a
// change: an era that cannot be resolved is one no era-gated rule acts on.
func (m *Manager) boundaryChangesStakeRules(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	incomingEraID *uint,
	stakeEraID *uint,
) (bool, error) {
	var snapshotEraID uint
	if stakeEraID != nil {
		snapshotEraID = *stakeEraID
	} else {
		snapshotEpoch, err := m.db.GetEpochBySlot(evt.SnapshotSlot, txn)
		if err != nil {
			return false, fmt.Errorf("resolve era at snapshot slot %d: %w", evt.SnapshotSlot, err)
		}
		if snapshotEpoch == nil {
			return false, nil
		}
		snapshotEraID = snapshotEpoch.EraId
	}
	var boundaryEraID uint
	if incomingEraID != nil {
		boundaryEraID = *incomingEraID
	} else {
		boundaryEpoch, err := m.db.GetEpochBySlot(evt.BoundarySlot, txn)
		if err != nil {
			return false, fmt.Errorf(
				"resolve era at boundary slot %d: %w", evt.BoundarySlot, err,
			)
		}
		if boundaryEpoch == nil {
			return false, nil
		}
		boundaryEraID = boundaryEpoch.EraId
	}
	return models.PointerStakeCountedInEra(snapshotEraID) !=
		models.PointerStakeCountedInEra(boundaryEraID), nil
}

// NewManager creates a new snapshot manager.
func NewManager(
	db ledgerdb.LedgerDB,
	eventBus *event.EventBus,
	logger *slog.Logger,
) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		db:       db,
		eventBus: eventBus,
		logger:   logger,
	}
}

// DeferredRewardStakeInputs is the per-credential reward basis of one mark
// snapshot that CaptureEpochBoundarySnapshot staged instead of writing. When
// the capture was an incremental read it holds only the changed credentials,
// and Write stores them as a delta.
type DeferredRewardStakeInputs struct {
	db           ledgerdb.LedgerDB
	txn          ledgerdb.Txn
	epoch        uint64
	capturedSlot uint64
	boundarySlot uint64
	inputs       []*models.RewardStakeInput
	incremental  *incrementalBundle
	// finalize is set for a capture of the live SNAP-point read, whose stored
	// inputs become the base of the next incremental capture.
	finalize *stakeCaptureBase
}

// Write stores the deferred inputs through txn, the way the boundary
// transaction would have, and makes them the base of the next capture when
// the read allows it.
func (d *DeferredRewardStakeInputs) Write(txn ledgerdb.Txn) error {
	if err := saveStakeInputRows(
		d.db, txn, d.epoch, d.capturedSlot, d.boundarySlot,
		d.inputs, d.incremental,
	); err != nil {
		return err
	}
	if d.finalize == nil {
		return nil
	}
	return finalizeStakeCapture(d.db, txn, d.epoch, d.finalize)
}

// SetDeferRewardStakeInputs makes the authoritative boundary capture stage its
// reward_stake_input rows for TakeDeferredRewardStakeInputs rather than write
// them in the boundary transaction. The caller must then write them.
func (m *Manager) SetDeferRewardStakeInputs(enabled bool) {
	m.mu.Lock()
	m.deferRewardStakeInputs = enabled
	m.mu.Unlock()
}

// TakeDeferredRewardStakeInputs returns, and clears, the reward inputs the
// capture staged in txn. ok is false when that capture staged none.
func (m *Manager) TakeDeferredRewardStakeInputs(
	txn ledgerdb.Txn,
) (*DeferredRewardStakeInputs, bool) {
	m.mu.Lock()
	deferred := m.deferredStakeInputs
	m.deferredStakeInputs = nil
	m.mu.Unlock()
	if deferred == nil || deferred.txn != txn {
		return nil, false
	}
	return deferred, true
}

// SetDelegatorInactivity mirrors the CIP-0163 reward-account inactivity gate
// and inactivity window from LedgerStateConfig into the snapshot manager. It
// must be called before snapshot capture begins (i.e. before
// CaptureGenesisSnapshot/Start), matching how node.go and load.go configure the
// ledger. Once capture can begin, the configuration is permanently locked.
// Default (unset) is gate off, which keeps snapshot capture byte-identical to
// the pre-CIP behavior.
func (m *Manager) SetDelegatorInactivity(
	enabled bool,
	inactivityPeriod uint64,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.configurationLocked {
		return errors.New(
			"snapshot manager: delegator inactivity configuration is locked",
		)
	}
	if enabled && (inactivityPeriod == 0 || inactivityPeriod > 10_000) {
		return fmt.Errorf(
			"snapshot manager: delegator inactivity period %d is outside [1, 10000]",
			inactivityPeriod,
		)
	}
	m.delegatorInactivityEnabled = enabled
	if enabled {
		m.delegatorInactivityPeriod = inactivityPeriod
	} else {
		m.delegatorInactivityPeriod = 0
	}
	return nil
}

// DelegatorInactivityConfig returns the CIP-0163 reward-account inactivity
// gate and window currently configured on this manager, as last set by
// SetDelegatorInactivity (mirrors LedgerState.DelegatorInactivityConfig's
// identical pattern) — used to verify a live restore/truncate's rebuilt
// snapshot manager actually picked up the operator's configured value.
func (m *Manager) DelegatorInactivityConfig() (enabled bool, period uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.delegatorInactivityEnabled, m.delegatorInactivityPeriod
}

// lockConfiguration freezes consensus-affecting options before snapshot
// capture can observe them. The lock is permanent for the manager's lifetime:
// stopping and restarting must not permit snapshots produced by one manager to
// use different consensus rules.
func (m *Manager) lockConfiguration() {
	m.mu.Lock()
	m.configurationLocked = true
	m.mu.Unlock()
}

// expiryEpoch returns the CIP-0163 gate argument for a snapshot being computed
// for snapshotEpoch: 0 when the gate is off (query byte-identical to pre-CIP),
// otherwise snapshotEpoch, so the aggregation excludes accounts whose
// expiration_epoch is nonzero and strictly less than the snapshot epoch.
func (m *Manager) expiryEpoch(snapshotEpoch uint64) uint64 {
	m.mu.RLock()
	enabled := m.delegatorInactivityEnabled
	m.mu.RUnlock()
	if !enabled {
		return 0
	}
	return snapshotEpoch
}

func (m *Manager) inactivityPeriod() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.delegatorInactivityEnabled {
		return 0
	}
	return m.delegatorInactivityPeriod
}

// SetPromRegistry enables snapshot manager metrics.
func (m *Manager) SetPromRegistry(reg prometheus.Registerer) {
	if reg == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.metrics == nil {
		m.metrics = initManagerMetrics(reg)
	}
}

// PoolSnapshotRetentionGuard runs the caller's pool-snapshot prune with the
// deferred-header set held stable, returning the boundary to prune below.
// defaultBefore is cleanup's default currentEpoch-3 pool boundary; the guard
// lowers it to the retention floor a queued/deferred header still requires
// (or to 0 = retain everything while any deferred slot is unmappable), then
// clamps it UP to minBefore, a hard backstop bounding how many historical
// epochs the pin can ever hold. All of this — plus eviction of deferred
// headers the apply cursor has passed — happens under one lock so admission
// cannot interleave. prune must delete AND commit before returning.
type PoolSnapshotRetentionGuard func(
	defaultBefore uint64,
	minBefore uint64,
	prune func(before uint64) error,
) error

// SetPoolSnapshotRetentionGuard installs the guard cleanupOldSnapshots uses to
// prune pool snapshots atomically with the deferred-header retention floor, so
// a snapshot a queued/deferred header still needs is retained beyond the
// default currentEpoch-3 window until the header resolves. Pass
// nil to clear it. It should be set before Start; a nil guard (the default)
// preserves the original pruning behaviour exactly.
func (m *Manager) SetPoolSnapshotRetentionGuard(g PoolSnapshotRetentionGuard) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retentionGuard = g
}

// poolSnapshotRetentionGuard returns the installed guard, if any. Read under mu
// so a guard installed via SetPoolSnapshotRetentionGuard races safely with the
// manager's epoch-transition goroutine.
func (m *Manager) poolSnapshotRetentionGuard() PoolSnapshotRetentionGuard {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.retentionGuard
}

// Start begins listening for epoch transitions and capturing
// snapshots. The provided context is used as the parent for the
// manager's internal context; cancelling it will stop all
// snapshot operations.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.running {
		return nil
	}
	if m.stopping {
		return errors.New(
			"snapshot manager: Stop in progress, cannot Start",
		)
	}

	// Guard against nil dependencies to avoid panics
	if ctx == nil {
		return errors.New(
			"snapshot manager: nil context",
		)
	}
	if m.db == nil {
		return errors.New("snapshot manager: nil database")
	}
	if m.eventBus == nil {
		return errors.New("snapshot manager: nil event bus")
	}

	// Reject an already-cancelled context so we don't mark the manager as
	// running while the event loop would exit immediately.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf(
			"snapshot manager: parent context already done: %w",
			err,
		)
	}

	m.configurationLocked = true
	childCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.running = true

	// Subscribe by channel: every transition is handled in order, and
	// handleEpochTransition skips the repeat of a finished epoch.
	var evtCh <-chan event.Event
	m.subscriptionId, evtCh = m.eventBus.Subscribe(
		event.EpochTransitionEventType,
	)

	if evtCh == nil {
		m.logger.Warn(
			"event bus not available, epoch transitions will not be tracked",
			"component", "snapshot",
		)
	} else {
		m.loopWg.Go(func() {
			m.epochTransitionLoop(childCtx, evtCh)
			// If the goroutine exits because the parent
			// context was cancelled (not via Stop), reset
			// running and unsubscribe so Start can be
			// called again without leaking a stale
			// subscriber.
			m.mu.Lock()
			if !m.stopping {
				m.running = false
				if m.cancel != nil {
					m.cancel()
					m.cancel = nil
				}
				if m.subscriptionId != 0 {
					m.eventBus.Unsubscribe(
						event.EpochTransitionEventType,
						m.subscriptionId,
					)
					m.subscriptionId = 0
				}
			}
			m.mu.Unlock()
		})
	}

	m.logger.Info("snapshot manager started", "component", "snapshot")
	return nil
}

// Stop stops the snapshot manager.
func (m *Manager) Stop() error {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return nil
	}

	m.stopping = true
	if m.cancel != nil {
		m.cancel()
	}
	if m.subscriptionId != 0 {
		m.eventBus.Unsubscribe(
			event.EpochTransitionEventType,
			m.subscriptionId,
		)
		m.subscriptionId = 0
	}
	m.running = false
	m.mu.Unlock()

	// Wait outside the lock — Stop releases m.mu before Wait so
	// the goroutine's cleanup path can re-acquire it.
	m.loopWg.Wait()

	// Clear transient state so Start can be called again.
	m.mu.Lock()
	m.stopping = false
	m.cancel = nil
	m.mu.Unlock()

	m.logger.Info(
		"snapshot manager stopped",
		"component", "snapshot",
	)
	return nil
}

// epochTransitionLoop reads epoch transition events from the channel
// and processes each one. Every epoch transition must be handled so
// that stake snapshots exist for the full Mark/Set/Go rotation window.
// Skipping intermediate events would leave gaps that break leader
// election (pool_stake=0 for the missing "Go" epoch).
func (m *Manager) epochTransitionLoop(
	ctx context.Context,
	evtCh <-chan event.Event,
) {
	for {
		var evt event.Event
		var ok bool
		select {
		case <-ctx.Done():
			return
		case evt, ok = <-evtCh:
			if !ok {
				return
			}
		}

		epochEvent, ok := evt.Data.(event.EpochTransitionEvent)
		if !ok {
			m.logger.Error(
				"invalid event data for epoch transition",
				"component", "snapshot",
			)
			continue
		}

		if err := m.handleEpochTransition(ctx, epochEvent); err != nil {
			if errors.Is(err, types.ErrNoEpochData) {
				m.logger.Debug(
					"skipping snapshot: epoch data not yet synced",
					"component", "snapshot",
					"epoch", epochEvent.NewEpoch,
				)
			} else {
				m.logger.Error(
					"failed to handle epoch transition",
					"component", "snapshot",
					"epoch", epochEvent.NewEpoch,
					"error", err,
				)
			}
		}
	}
}

// handleEpochTransition rotates and prunes the snapshots after an epoch
// boundary, once per epoch: a repeat notification for a finished epoch is a
// no-op, and one after a failure retries. The boundary's mark snapshot is
// captured by the ledger inside its rollover transaction
// (CaptureEpochBoundarySnapshot), the only capture.
func (m *Manager) handleEpochTransition(
	ctx context.Context,
	evt event.EpochTransitionEvent,
) error {
	m.logger.Info(
		"handling epoch transition",
		"component", "snapshot",
		"previous_epoch", evt.PreviousEpoch,
		"new_epoch", evt.NewEpoch,
		"boundary_slot", evt.BoundarySlot,
		"snapshot_slot", evt.SnapshotSlot,
	)

	m.mu.RLock()
	done := m.hasCleanedEpoch && evt.NewEpoch <= m.cleanedEpoch
	m.mu.RUnlock()
	if done {
		m.logger.Debug(
			"epoch transition already handled, skipping",
			"component", "snapshot",
			"epoch", evt.NewEpoch,
		)
		return nil
	}

	// Rotate snapshots (Mark→Set→Go)
	m.rotateSnapshots(ctx, evt.NewEpoch)

	// Cleanup old snapshots (keep last 3 epochs)
	if err := m.cleanupOldSnapshots(ctx, evt.NewEpoch); err != nil {
		return fmt.Errorf("cleanup old snapshots: %w", err)
	}

	m.mu.Lock()
	if !m.hasCleanedEpoch || evt.NewEpoch > m.cleanedEpoch {
		m.cleanedEpoch = evt.NewEpoch
		m.hasCleanedEpoch = true
	}
	m.mu.Unlock()

	m.logger.Info(
		"epoch transition complete",
		"component", "snapshot",
		"epoch", evt.NewEpoch,
	)

	return nil
}

// ComputeEpochBoundarySnapshot computes the Mark snapshot's stake distribution
// at the SNAP point of the caller's open epoch-boundary transaction and holds it
// for the matching CaptureEpochBoundarySnapshot call later in the same rollover.
// It writes nothing.
//
// cardano-ledger runs SNAP before POOLREAP and before governance enactment, so a
// mark snapshot must reflect stake as of the boundary with only the pre-SNAP
// boundary rules applied (applyRUpd and MIR). dingo's authoritative capture reads
// the live reward aggregate, which has no slot predicate, and used to run at the
// very end of the rollover — so the mark snapshot also absorbed every credit
// cardano-ledger applies after SNAP: POOLREAP deposit refunds, enacted treasury
// withdrawals and proposal-deposit refunds, all recorded at the boundary slot.
//
// Splitting the capture is what fixes that without subtracting those credits
// back out: the stake read happens at the reference SNAP point (after
// ApplyStakeRewards and ApplyMIRCerts, before ApplyPoolRetirements), while the
// write stays at the end where the new epoch row, its nonce and the
// post-enactment protocol version exist. Both phases run in the one rollover
// transaction, so a rollback or replay of the boundary re-executes the same
// deterministic read and reproduces the same snapshot.
func (m *Manager) ComputeEpochBoundarySnapshot(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
) error {
	m.lockConfiguration()
	expiryEpoch := m.expiryEpoch(evt.NewEpoch)
	calculator := NewCalculator(m.db, m.logger)
	distribution, err := calculator.calculateSnapPointStakeDistributionInTxn(
		ctx,
		txn,
		evt.NewEpoch,
		evt.SnapshotSlot,
		evt.BoundarySlot,
		expiryEpoch,
		evt.IncomingEraID,
	)
	if err == nil {
		m.noteStakeCaptureRead(evt.NewEpoch, distribution)
	}
	if err != nil {
		// Leave nothing stashed: the persist phase recomputes with the
		// boundary-aware historical fallback and returns any failure.
		m.stashBoundaryDistribution(nil)
		return fmt.Errorf("calculate snap-point stake distribution: %w", err)
	}
	m.stashSnapPointDistribution(txn, evt, expiryEpoch, distribution)
	return nil
}

// stashSnapPointDistribution holds the SNAP-point distribution for the
// CaptureEpochBoundarySnapshot call later in the same rollover.
func (m *Manager) stashSnapPointDistribution(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	expiryEpoch uint64,
	distribution *StakeDistribution,
) {
	var stakeEraID *uint
	if evt.IncomingEraID != nil {
		eraID := *evt.IncomingEraID
		stakeEraID = &eraID
	}
	m.stashBoundaryDistribution(&pendingBoundarySnapshot{
		stakeEraID:     stakeEraID,
		distribution:   distribution,
		txn:            txn,
		newEpoch:       evt.NewEpoch,
		boundarySlot:   evt.BoundarySlot,
		snapshotSlot:   evt.SnapshotSlot,
		expiryEpoch:    expiryEpoch,
		afterEnactment: evt.ProtocolVersion >= lcommon.ProtocolVersionDijkstra,
	})
	m.logger.Debug(
		"computed snap-point stake distribution",
		"component", "snapshot",
		"epoch", evt.NewEpoch,
		"pools", len(distribution.PoolStakes),
		"total_stake", distribution.TotalStake,
		"slot", evt.SnapshotSlot,
	)
}

// CaptureEpochBoundarySnapshot persists the Mark snapshot using the caller's
// open epoch-boundary transaction. Ledger invokes this hook last in the rollover
// ordering, after POOLREAP, governance enactment, donation accounting, and the
// new epoch row have been applied, because the row it writes needs the new
// epoch's nonce and the post-enactment protocol version.
//
// The stake distribution it persists is the SNAP-point read, normalized for
// the incoming era's stake rules before the incoming epoch row existed.
// Otherwise, when no matching SNAP-point
// distribution exists, it reconstructs the boundary with slot-aware reward
// semantics. It never falls back to the live aggregate, whose post-SNAP
// credits would corrupt the Mark snapshot.
func (m *Manager) CaptureEpochBoundarySnapshot(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
) error {
	m.lockConfiguration()
	start := time.Now()
	expiryEpoch := m.expiryEpoch(evt.NewEpoch)

	distribution, stakeEraID := m.takeBoundaryDistribution(
		txn, evt, expiryEpoch,
	)
	if distribution != nil {
		crossed, err := m.boundaryChangesStakeRules(txn, evt, nil, stakeEraID)
		if err != nil {
			if m.metrics != nil {
				m.metrics.captureFailureTotal.Inc()
				m.metrics.captureDurationSeconds.Observe(
					time.Since(start).Seconds(),
				)
			}
			return err
		}
		if crossed {
			m.logger.Info(
				"discarding snap-point stake distribution across an era "+
					"change that alters the stake rules; reconstructing at "+
					"persist time",
				"component", "snapshot",
				"epoch", evt.NewEpoch,
				"boundary_slot", evt.BoundarySlot,
			)
			distribution = nil
		}
	}
	if distribution == nil {
		m.logger.Debug(
			"no snap-point stake distribution for boundary; reading at persist time",
			"component",
			"snapshot",
			"epoch",
			evt.NewEpoch,
			"boundary_slot",
			evt.BoundarySlot,
		)
		calculator := NewCalculator(m.db, m.logger)
		var err error
		// Persist runs after POOLREAP/governance. Force historical
		// reconstruction: the normal boundary helper may use the live fast path
		// when the tip is <= SnapshotSlot, but live state already has post-SNAP
		// credits at this point.
		distribution, err = calculator.calculateHistoricalBoundaryStakeDistributionInTxn(
			ctx,
			txn,
			evt.SnapshotSlot,
			evt.BoundarySlot,
			expiryEpoch,
			m.inactivityPeriod(),
			nil,
		)
		if err != nil {
			if m.metrics != nil {
				m.metrics.captureFailureTotal.Inc()
				m.metrics.captureDurationSeconds.Observe(
					time.Since(start).Seconds(),
				)
			}
			return fmt.Errorf("calculate stake distribution: %w", err)
		}
	}

	m.mu.RLock()
	deferStakeInputs := m.deferRewardStakeInputs
	m.mu.RUnlock()
	if err := m.saveSnapshotInTxnDeferring(
		ctx,
		evt.NewEpoch,
		"mark",
		distribution,
		evt,
		true,
		true,
		deferStakeInputs,
		txn,
	); err != nil {
		if m.metrics != nil {
			m.metrics.captureFailureTotal.Inc()
			m.metrics.captureDurationSeconds.Observe(
				time.Since(start).Seconds(),
			)
		}
		return fmt.Errorf("save mark snapshot: %w", err)
	}
	if err := m.finishStakeCapture(
		txn, evt, distribution, deferStakeInputs,
	); err != nil {
		if m.metrics != nil {
			m.metrics.captureFailureTotal.Inc()
		}
		return err
	}

	// The capture is staged in the caller's still-open epoch-rollover
	// transaction, so success must be reported only once that transaction
	// commits: a rollback (including a failed commit) must not advance the
	// success counter or the "latest snapshot" gauges to describe a snapshot
	// that never persisted. Register them as an after-commit callback. The
	// duration histogram
	// measures the capture work itself, so it is observed inline like the
	// failure paths above.
	if m.metrics != nil {
		m.metrics.captureDurationSeconds.Observe(time.Since(start).Seconds())
		pools := float64(len(distribution.PoolStakes))
		totalStake := float64(distribution.TotalStake)
		epoch := float64(evt.NewEpoch)
		txn.AfterCommit(func() {
			m.metrics.captureSuccessTotal.Inc()
			m.metrics.capturePoolsTotal.Set(pools)
			m.metrics.captureTotalStakeLovelace.Set(totalStake)
			m.metrics.lastSuccessfulEpoch.Set(epoch)
		})
	}

	m.logger.Debug(
		"staged epoch-boundary mark snapshot",
		"component", "snapshot",
		"epoch", evt.NewEpoch,
		"pools", len(distribution.PoolStakes),
		"total_stake", distribution.TotalStake,
		"slot", evt.SnapshotSlot,
	)

	return nil
}

// CurrentBoundarySPOStakeRows returns the mark[evt.NewEpoch] pool-stake rows
// governance.ProcessEpoch's RATIFY phase needs for its same-boundary SPO
// tally (see dingo's governance.stakeEpochFor), with the CIP-1694
// reward-account auto-vote resolved. It writes nothing: the durable
// pool_stake_snapshot row for this same epoch is written later in this same
// rollover transaction, by CaptureEpochBoundarySnapshot, once the new
// epoch's nonce and post-enactment protocol version exist -- too late for
// RATIFY, which runs first.
//
// It prefers the SNAP-point distribution ComputeEpochBoundarySnapshot already
// stashed earlier in this same transaction. When its pointer-stake rule differs
// from incomingEraID, it reconstructs once with that explicit era and replaces
// the stash so the later persist does not repeat the mainnet-wide scan. If no
// SNAP-point read exists, it uses that same incoming-era reconstruction.
// incomingEraID is supplied by the ledger's hard-fork transition.
//
// The caller supplies incomingEraID because the target epoch row is written
// after RATIFY. Historical boundary reconstruction includes the rewards that
// precede SNAP and excludes POOLREAP and enactment credits that follow it. This
// is the value cardano-ledger's RATIFY consumes; ledger's
// TestProcessEpochRollover_SnapStakeReadOrdering locks that position.
// DeferredEpochBoundarySnapshot is a boundary's mark snapshot prepared on a
// read transaction, to be written through another.
type DeferredEpochBoundarySnapshot struct {
	m        *Manager
	prepared *preparedSnapshot
}

type deferredCapture struct {
	boundarySlot uint64
	retiring     map[string]struct{}
	retiringRows []*models.RewardStakeInput
}

// retiringPools returns the pools POOLREAP retires at the capture's boundary,
// in a fixed order.
func (c *deferredCapture) retiringPools() []lcommon.PoolKeyHash {
	pools := make([]lcommon.PoolKeyHash, 0, len(c.retiring))
	for key := range c.retiring {
		var pool lcommon.PoolKeyHash
		copy(pool[:], key)
		pools = append(pools, pool)
	}
	slices.SortFunc(pools, func(a, b lcommon.PoolKeyHash) int {
		return bytes.Compare(a[:], b[:])
	})
	return pools
}

// DeferEpochBoundaryCapture runs in the boundary transaction at the SNAP point,
// before POOLREAP, when the ledger builds evt.NewEpoch's mark snapshot after
// the boundary commits. POOLREAP clears the delegations to the pools it
// retires, so it reads their stake rows now.
func (m *Manager) DeferEpochBoundaryCapture(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
) (bool, error) {
	m.lockConfiguration()
	expiryEpoch := m.expiryEpoch(evt.NewEpoch)
	// The capture begins at the SNAP point. When it has a base its read
	// is incremental, which is cheap, so it is made here and the boundary
	// captures the snapshot itself. Otherwise the mark is read in full after
	// the boundary commits; the changes the boundary makes after SNAP belong
	// to the next capture, and the ones before it are read by this one.
	if capture, ok := m.db.(ledgerdb.RewardStakeCapture); ok {
		base, err := capture.BeginRewardStakeCapture(
			evt.NewEpoch, expiryEpoch, txn,
		)
		if err != nil {
			return false, fmt.Errorf("begin stake capture: %w", err)
		}
		if base != nil {
			dist, reason := NewCalculator(m.db, m.logger).incrementalSnapPointInTxn(
				context.Background(), txn, capture, base,
				evt.NewEpoch, evt.SnapshotSlot, evt.BoundarySlot, expiryEpoch, evt.IncomingEraID,
			)
			if dist == nil {
				m.logger.Info(
					"incremental stake capture unavailable; reading every credential after the boundary commits",
					"component", "snapshot",
					"epoch", evt.NewEpoch,
					"reason", reason,
				)
			}
			if dist != nil {
				m.stashSnapPointDistribution(txn, evt, expiryEpoch, dist)
				return false, nil
			}
		}
	}
	refunds, err := m.db.GetPoolsRetiringAtEpoch(
		context.Background(),
		evt.NewEpoch, evt.BoundarySlot, txn,
	)
	if err != nil {
		return false, fmt.Errorf("get retiring pools: %w", err)
	}
	capture := &deferredCapture{
		boundarySlot: evt.BoundarySlot,
		retiring:     make(map[string]struct{}, len(refunds)),
	}
	pools := make([][]byte, 0, len(refunds))
	for _, refund := range refunds {
		key := string(refund.PoolKeyHash)
		if _, dup := capture.retiring[key]; dup {
			continue
		}
		capture.retiring[key] = struct{}{}
		pools = append(pools, refund.PoolKeyHash)
	}
	if len(pools) > 0 {
		ldb := m.db
		rows, err := ldb.GetLiveStakeInputsForPools(
			pools, expiryEpoch, txn,
		)
		if err != nil {
			return false, fmt.Errorf("get retiring pool stake inputs: %w", err)
		}
		pointerRows, err := ldb.GetPointerStakeInputsForPools(
			pools, evt.SnapshotSlot, evt.BoundarySlot, expiryEpoch, txn,
		)
		if err != nil {
			return false, fmt.Errorf("get retiring pool pointer inputs: %w", err)
		}
		capture.retiringRows, err = mergePointerStakeInputs(rows, pointerRows)
		if err != nil {
			return false, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deferredCaptures == nil {
		m.deferredCaptures = make(map[uint64]*deferredCapture)
	}
	for epoch := range m.deferredCaptures {
		if epoch+2 < evt.NewEpoch {
			delete(m.deferredCaptures, epoch)
		}
	}
	m.deferredCaptures[evt.NewEpoch] = capture
	return true, nil
}

// DiscardEpochBoundaryCapture forgets the SNAP-point capture
// DeferEpochBoundaryCapture registered for epoch, for a boundary that captures
// its mark snapshot itself after all.
func (m *Manager) DiscardEpochBoundaryCapture(epoch uint64) {
	m.mu.Lock()
	delete(m.deferredCaptures, epoch)
	m.mu.Unlock()
}

// ResolveEpochBoundaryCapture turns the SNAP-point capture
// DeferEpochBoundaryCapture registered for evt.NewEpoch into the SNAP-point
// distribution, for a boundary that finds after POOLREAP that it must capture
// its mark snapshot itself. txn is that boundary's own transaction, so the
// stake is read as PrepareEpochBoundarySnapshot reads it from the committed
// boundary: the live rows less the credits marked PostSnapshot, with the
// retired pools' rows the capture read before POOLREAP cleared them. The
// distribution is stashed for the rest of the rollover, which tallies and
// persists it as it does a distribution read at SNAP.
func (m *Manager) ResolveEpochBoundaryCapture(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
) error {
	m.lockConfiguration()
	m.mu.Lock()
	capture := m.deferredCaptures[evt.NewEpoch]
	delete(m.deferredCaptures, evt.NewEpoch)
	m.mu.Unlock()
	if capture == nil || capture.boundarySlot != evt.BoundarySlot {
		return fmt.Errorf(
			"no SNAP-point capture for epoch %d at slot %d",
			evt.NewEpoch, evt.BoundarySlot,
		)
	}
	postSnapshot, err := m.db.GetPostSnapshotRewardCredits(
		evt.BoundarySlot, txn,
	)
	if err != nil {
		return fmt.Errorf("get post-snapshot credits: %w", err)
	}
	expiryEpoch := m.expiryEpoch(evt.NewEpoch)
	distribution, err := NewCalculator(m.db, m.logger).
		calculateAdjustedLiveStakeDistributionInTxn(
			ctx,
			txn,
			evt.SnapshotSlot,
			evt.BoundarySlot,
			expiryEpoch,
			evt.IncomingEraID,
			capture.retiringPools(),
			func(
				rows []*models.RewardStakeInput,
			) ([]*models.RewardStakeInput, error) {
				return deferredSnapPointRows(rows, capture, postSnapshot)
			},
		)
	if err != nil {
		return fmt.Errorf("calculate stake distribution: %w", err)
	}
	distribution.liveSnapPoint = true
	distribution.fullReason = "the boundary enacts a hard fork"
	m.noteStakeCaptureRead(evt.NewEpoch, distribution)
	m.stashSnapPointDistribution(txn, evt, expiryEpoch, distribution)
	return nil
}

// deferredSnapPointRows turns the live rows a committed boundary leaves into
// the rows its SNAP point read: less each stake credential's PostSnapshot
// credits, and with the delegations to the pools POOLREAP retired as the SNAP
// point had them.
func deferredSnapPointRows(
	rows []*models.RewardStakeInput,
	capture *deferredCapture,
	postSnapshot []*models.AccountRewardDelta,
) ([]*models.RewardStakeInput, error) {
	credits := make(map[string]uint64, len(postSnapshot))
	for _, credit := range postSnapshot {
		credits[string([]byte{credit.CredentialTag})+
			string(credit.StakingKey)] += uint64(credit.Amount)
	}
	ret := make(
		[]*models.RewardStakeInput, 0, len(rows)+len(capture.retiringRows),
	)
	for _, row := range rows {
		if row == nil {
			return nil, errors.New("nil reward stake input")
		}
		if _, retired := capture.retiring[string(row.PoolKeyHash)]; retired {
			continue
		}
		credit := credits[string([]byte{row.CredentialTag})+
			string(row.StakingKey)]
		if credit > 0 {
			if uint64(row.Stake) < credit {
				return nil, fmt.Errorf(
					"stake %d of %x below its post-snapshot credits %d",
					row.Stake, row.StakingKey, credit,
				)
			}
			clone := *row
			clone.Stake = types.Uint64(uint64(row.Stake) - credit)
			row = &clone
		}
		ret = append(ret, row)
	}
	for _, row := range capture.retiringRows {
		clone := *row
		ret = append(ret, &clone)
	}
	return ret, nil
}

// PrepareEpochBoundarySnapshot builds mark[evt.NewEpoch] from txn, which must
// observe the committed boundary and nothing later. The SNAP point precedes
// the boundary's POOLREAP and governance credits, so the stake is the live
// read less the credits marked PostSnapshot, with the retired pools' rows
// DeferEpochBoundaryCapture read before POOLREAP cleared them. The persist-time
// reads (reward inputs, Leios keys, reward-account auto-votes) see the whole
// committed boundary, as they do when the boundary persists its own snapshot.
func (m *Manager) PrepareEpochBoundarySnapshot(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
) (*DeferredEpochBoundarySnapshot, error) {
	m.lockConfiguration()
	m.mu.Lock()
	capture := m.deferredCaptures[evt.NewEpoch]
	m.mu.Unlock()
	if capture == nil || capture.boundarySlot != evt.BoundarySlot {
		return nil, fmt.Errorf(
			"no SNAP-point capture for epoch %d at slot %d",
			evt.NewEpoch, evt.BoundarySlot,
		)
	}
	postSnapshot, err := m.db.GetPostSnapshotRewardCredits(
		evt.BoundarySlot, txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get post-snapshot credits: %w", err)
	}
	expiryEpoch := m.expiryEpoch(evt.NewEpoch)
	calculator := NewCalculator(m.db, m.logger)
	distribution, err := calculator.calculateAdjustedLiveStakeDistributionInTxn(
		ctx,
		txn,
		evt.SnapshotSlot,
		evt.BoundarySlot,
		expiryEpoch,
		evt.IncomingEraID,
		capture.retiringPools(),
		func(
			rows []*models.RewardStakeInput,
		) ([]*models.RewardStakeInput, error) {
			return deferredSnapPointRows(rows, capture, postSnapshot)
		},
	)
	if err != nil {
		return nil, fmt.Errorf("calculate stake distribution: %w", err)
	}
	if _, err := rewardStakeDistribution(distribution); err != nil {
		return nil, fmt.Errorf("validate reward stake inputs: %w", err)
	}
	distribution.liveSnapPoint = true
	distribution.fullReason = "the mark is read after the boundary commits"
	m.noteStakeCaptureRead(evt.NewEpoch, distribution)
	prepared, err := m.prepareSnapshot(
		ctx,
		evt.NewEpoch, "mark", distribution, evt, true, true, txn,
	)
	if err != nil {
		return nil, fmt.Errorf("prepare mark snapshot: %w", err)
	}
	return &DeferredEpochBoundarySnapshot{m: m, prepared: prepared}, nil
}

// SPOStakeRows returns the prepared mark rows, with reward-account auto-votes
// resolved, as CurrentBoundarySPOStakeRows returns them.
func (d *DeferredEpochBoundarySnapshot) SPOStakeRows() []*models.PoolStakeSnapshot {
	rows := make([]*models.PoolStakeSnapshot, 0, len(d.prepared.snapshots))
	for _, row := range d.prepared.snapshots {
		clone := *row
		rows = append(rows, &clone)
	}
	return rows
}

// Write writes the prepared snapshot through txn, staging deferred reward
// stake inputs for txn as CaptureEpochBoundarySnapshot does.
func (d *DeferredEpochBoundarySnapshot) Write(txn ledgerdb.Txn) error {
	d.m.mu.RLock()
	deferStakeInputs := d.m.deferRewardStakeInputs
	d.m.mu.RUnlock()
	if err := d.m.writePreparedSnapshot(
		d.prepared, deferStakeInputs, txn,
	); err != nil {
		return fmt.Errorf("save mark snapshot: %w", err)
	}
	return d.m.finishStakeCapture(
		txn, d.prepared.evt, d.prepared.distribution, deferStakeInputs,
	)
}

func (m *Manager) CurrentBoundarySPOStakeRows(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	incomingEraID uint,
) ([]*models.PoolStakeSnapshot, error) {
	return m.currentBoundarySPOStakeRows(ctx, txn, evt, incomingEraID, false)
}

// ValidationBoundarySPOStakeRows is CurrentBoundarySPOStakeRows for a
// validation-only rollover: it always reconstructs the distribution from txn,
// and neither reads nor writes the pending boundary or locks the
// configuration, which a rolled-back validation must not disturb.
func (m *Manager) ValidationBoundarySPOStakeRows(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	incomingEraID uint,
) ([]*models.PoolStakeSnapshot, error) {
	return m.currentBoundarySPOStakeRows(ctx, txn, evt, incomingEraID, true)
}

func (m *Manager) currentBoundarySPOStakeRows(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	incomingEraID uint,
	validationOnly bool,
) ([]*models.PoolStakeSnapshot, error) {
	if !validationOnly {
		m.lockConfiguration()
	}
	expiryEpoch := m.expiryEpoch(evt.NewEpoch)

	var distribution *StakeDistribution
	var stakeEraID *uint
	if !validationOnly {
		distribution, stakeEraID = m.peekBoundaryDistribution(txn, evt, expiryEpoch)
	}
	usedHistorical := distribution == nil
	if distribution != nil {
		crossed, err := m.boundaryChangesStakeRules(
			txn, evt, &incomingEraID, stakeEraID,
		)
		if err != nil {
			return nil, err
		}
		if crossed {
			distribution = nil
			usedHistorical = true
		}
	}
	if distribution == nil {
		calculator := NewCalculator(m.db, m.logger)
		var err error
		distribution, err = calculator.calculateHistoricalBoundaryStakeDistributionInTxn(
			ctx,
			txn,
			evt.SnapshotSlot,
			evt.BoundarySlot,
			expiryEpoch,
			m.inactivityPeriod(),
			&incomingEraID,
		)
		if err != nil {
			return nil, fmt.Errorf("calculate stake distribution: %w", err)
		}
	}
	if usedHistorical && !validationOnly {
		m.stashIncomingEraDistribution(
			txn, evt, expiryEpoch, distribution, incomingEraID,
		)
	}

	rows := make(
		[]*models.PoolStakeSnapshot,
		0,
		len(distribution.PoolStakes),
	)
	for poolKeyHash, stake := range distribution.PoolStakes {
		rows = append(rows, &models.PoolStakeSnapshot{
			Epoch:              evt.NewEpoch,
			SnapshotType:       "mark",
			PoolKeyHash:        poolKeyHash[:],
			TotalStake:         types.Uint64(stake),
			DelegatorCount:     distribution.DelegatorCount[poolKeyHash],
			CapturedSlot:       distribution.Slot,
			CalculationVersion: models.RewardStakeCalculationVersion,
		})
	}
	// Reads only the live Pool/Account tables, so this needs no persisted
	// snapshot rows to exist -- see ResolvePoolRewardAccountAutoVotes's doc
	// comment. Resolved against the same live state
	// calculateStakeDistributionInTxn just read, matching CaptureEpochBoundary
	// Snapshot's own resolveAutoVote=true call for the authoritative capture.
	if err := m.db.ResolvePoolRewardAccountAutoVotes(ctx, rows, txn); err != nil {
		return nil, fmt.Errorf("resolve reward-account auto-votes: %w", err)
	}
	return rows, nil
}

// calculateSnapshotDistribution computes a snapshot distribution outside the
// rollover transaction. boundarySlot is the epoch boundary the snapshot belongs
// to (0 when the caller is not reconstructing one, e.g. genesis and
// post-Mithril seeding); see boundaryRewardSlot for how it is validated.
func (m *Manager) calculateSnapshotDistribution(
	ctx context.Context,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
) (*StakeDistribution, error) {
	calculator := NewCalculator(m.db, m.logger)
	txn := m.db.Begin(ctx, false)
	defer func() { _ = txn.Commit() }()
	return calculator.calculateBoundaryStakeDistributionInTxn(
		ctx, txn, slot, boundarySlot, expiryEpoch, m.inactivityPeriod(),
	)
}

// ErrGenesisMarkUnavailable reports a database whose ledger state as of slot 0
// could not be read to capture the epoch 0 mark snapshot and which does not
// record what stands in for it: that mark while still in epoch 0, or the
// marks of the current epoch and the two before it afterwards. A start in
// epoch 0 records the mark, so a database past its first block lacks it only
// when an earlier capture failed; one moved into the live UTxO set there has
// no journal reaching slot 0 to capture it from.
var ErrGenesisMarkUnavailable = errors.New(
	"the ledger state as of slot 0 cannot be read to capture the epoch 0 " +
		"mark snapshot, and the database does not record the mark " +
		"snapshots that stand in for it",
)

// HandleGenesisSnapshotError applies the standard policy for a failed genesis
// (epoch 0) mark-snapshot capture: it is fatal for a block producer (which
// cannot elect leaders without the snapshot) and a warning for a relay or
// replay-only node (which does not perform leader election). A nil err returns
// nil, so callers can forward the CaptureGenesisSnapshot result directly.
func HandleGenesisSnapshotError(
	blockProducer bool,
	logger *slog.Logger,
	err error,
) error {
	if err == nil {
		return nil
	}
	if blockProducer {
		return fmt.Errorf("failed to capture genesis snapshot: %w", err)
	}
	logger.Warn(
		"failed to capture genesis snapshot",
		"error", err,
	)
	return nil
}

// CaptureGenesisSnapshot captures the initial stake distribution as mark
// snapshots. For a fresh sync this seeds epoch 0. After a Mithril bootstrap
// the node starts at a much later epoch, so the method also seeds the recent
// historical window (epochs N, N-1, N-2).
func (m *Manager) CaptureGenesisSnapshot(ctx context.Context) error {
	m.lockConfiguration()
	start := time.Now()
	if ok, epoch, pools, stake, err := m.hasExistingPostMithrilSnapshotWindow(); err != nil {
		m.logger.Warn(
			"failed to check existing post-Mithril snapshot window",
			"component", "snapshot",
			"error", err,
		)
	} else if ok {
		if m.metrics != nil {
			m.metrics.capturePoolsTotal.Set(float64(pools))
			m.metrics.captureTotalStakeLovelace.Set(float64(stake))
			m.metrics.lastSuccessfulEpoch.Set(float64(epoch))
		}
		m.logger.Info(
			"post-Mithril snapshot window already present; skipping genesis snapshot capture",
			"component", "snapshot",
			"epoch", epoch,
			"total_pools", pools,
			"total_stake", stake,
		)
		return nil
	}

	successCount := uint64(0)
	lastSuccessfulEpoch := uint64(0)

	// Fresh sync seeds epoch 0, where no account can be expired, so the gate
	// argument is 0 regardless of the enabled flag.
	distribution, err := m.calculateSnapshotDistribution(
		ctx, 0, 0, m.expiryEpoch(0),
	)
	if err != nil {
		// A database past its first block answers this from the ledger state
		// as of slot 0, which one whose history starts later cannot give: a
		// released database moved into the live UTxO set inside epoch 0 has
		// no journal below the block it was moved at. The mark it captured
		// at genesis is still recorded, and the genesis state it describes
		// cannot have changed.
		recorded, recErr := m.genesisMarkRecorded()
		if recErr == nil && recorded {
			m.logger.Info(
				"epoch 0 mark snapshot already recorded; skipping genesis snapshot capture",
				"component", "snapshot",
				"reason", err,
			)
			return nil
		}
		if m.metrics != nil {
			m.metrics.captureFailureTotal.Inc()
			m.metrics.captureDurationSeconds.Observe(
				time.Since(start).Seconds(),
			)
		}
		if recErr != nil {
			return fmt.Errorf(
				"calculate genesis distribution: %w",
				errors.Join(err, recErr),
			)
		}
		return fmt.Errorf(
			"%w: calculate genesis distribution: %w",
			ErrGenesisMarkUnavailable, err,
		)
	}

	// After Mithril import, slot 0 has no pool data. Fall back to
	// the latest epoch's start slot where imported pools are visible.
	// Also remember the latest epoch so we can seed the Mark/Set/Go
	// window below.
	var currentEpochId uint64
	// latestEpochKnown records that the lookup below actually determined the
	// database's current epoch. currentEpochId's zero value is also a valid
	// answer -- a fresh sync -- so it cannot itself distinguish "epoch 0"
	// from "not determined", and the fresh-sync classification further down
	// must not read a failed lookup as a stakeless genesis.
	latestEpochKnown := false
	if distribution.TotalPools == 0 {
		lastEpoch, epErr := m.db.GetLatestEpoch(nil)
		if epErr != nil {
			// Returned rather than logged: the classification below decides
			// whether to persist an epoch-0 mark snapshot, and doing that for
			// a post-Mithril database would hand later reward calculation a
			// fabricated basis. Every caller routes this through
			// HandleGenesisSnapshotError, which is fatal for a block producer
			// and a warning otherwise.
			if m.metrics != nil {
				m.metrics.captureFailureTotal.Inc()
				m.metrics.captureDurationSeconds.Observe(
					time.Since(start).Seconds(),
				)
			}
			return fmt.Errorf(
				"load epochs for genesis stake fallback: %w",
				epErr,
			)
		} else if lastEpoch != nil {
			latestEpochKnown = true
			currentEpochId = lastEpoch.EpochId
			m.logger.Debug(
				"attempting genesis stake fallback from latest epoch",
				"component", "snapshot",
				"epoch", currentEpochId,
				"start_slot", lastEpoch.StartSlot,
				"total_pools", distribution.TotalPools,
			)
			dist2, err2 := m.calculateSnapshotDistribution(
				ctx, lastEpoch.StartSlot, 0, m.expiryEpoch(currentEpochId),
			)
			if err2 != nil {
				m.logger.Warn(
					"failed to calculate fallback genesis stake distribution",
					"component", "snapshot",
					"error", err2,
					"start_slot", lastEpoch.StartSlot,
					"total_pools", distribution.TotalPools,
				)
			} else if dist2.TotalPools > 0 {
				distribution = dist2
			}
		}
	}

	// An empty distribution means two different things depending on where the
	// chain actually is.
	//
	// Behind a later current epoch it means the pool data predates a Mithril
	// import and is simply not visible at slot 0. There is no trustworthy
	// epoch-0 basis to persist, so the capture is skipped as before.
	//
	// On a true fresh sync it means the network's Shelley genesis registers no
	// pools and the first ones register on chain during epoch 0 -- preview is
	// such a network. cardano-ledger's Go stake distribution is empty at
	// genesis there, so the epoch-0 mark snapshot is empty rather than absent,
	// and it is still persisted below: the reward rounds at the boundaries
	// into epochs 1, 2 and 3 all resolve against snapshot epoch 0, and without
	// the row every one of them skips for a missing reward snapshot and the
	// ADA pots never move.
	//
	// That branch is taken only when the lookup above positively determined
	// the current epoch to be 0. An undetermined epoch is not a fresh sync.
	freshSync := latestEpochKnown && currentEpochId == 0
	if distribution.TotalPools == 0 && !freshSync {
		if m.metrics != nil {
			m.metrics.captureDurationSeconds.Observe(
				time.Since(start).Seconds(),
			)
		}
		m.logger.Info(
			"no genesis pools; leader election disabled"+
				" until pool stake is registered",
			"component", "snapshot",
		)
		return nil
	}
	if distribution.TotalPools == 0 {
		m.logger.Info(
			"no genesis pools; seeding an empty epoch 0 mark snapshot."+
				" leader election is disabled until pool stake is registered",
			"component", "snapshot",
		)
	}

	m.logger.Info(
		"genesis stake distribution calculated",
		"component", "snapshot",
		"total_pools", distribution.TotalPools,
		"total_stake", distribution.TotalStake,
	)

	// Always save epoch 0 for normal bootstrap (leader election at
	// epochs 0 and 1 uses genesis snapshot directly).
	evt := event.EpochTransitionEvent{
		NewEpoch:     0,
		BoundarySlot: 0,
		SnapshotSlot: 0,
	}
	// Same rule as the seeding loop below: live-state-derived fields
	// are persisted only when the target epoch matches the current
	// live-state epoch. For a true fresh sync currentEpochId is 0 and
	// live Pool/Account/reward aggregate state IS the genesis boundary.
	// For post-Mithril bootstrap currentEpochId > 0 and `distribution`
	// plus the live tables reflect that later epoch — passing true here
	// would freeze today's delegation/reward map onto an epoch-0 row.
	if err := m.saveSnapshot(
		ctx, 0, "mark", distribution, evt,
		currentEpochId == 0,
		currentEpochId == 0,
	); err != nil {
		if m.metrics != nil {
			m.metrics.captureFailureTotal.Inc()
			m.metrics.captureDurationSeconds.Observe(
				time.Since(start).Seconds(),
			)
		}
		return fmt.Errorf("save genesis snapshot: %w", err)
	}
	successCount++

	// After Mithril bootstrap: seed the recent historical mark-snapshot
	// window so epoch-offset consumers have the same nearby history normal
	// syncing would have.
	if currentEpochId > 0 {
		for offset := uint64(0); offset <= 2 && offset <= currentEpochId; offset++ {
			seedEpoch := currentEpochId - offset
			if seedEpoch == 0 {
				continue // already saved above
			}
			// ExpirationEpoch is live account state, not historical state.
			// Once CIP-0163 is enabled a later witness may have renewed an
			// account that was expired at this older boundary, so the current
			// rows cannot safely reconstruct N-1/N-2. Leave those rows absent
			// instead of persisting a consensus-incorrect historical snapshot.
			if offset > 0 && m.expiryEpoch(seedEpoch) > 0 {
				m.logger.Warn(
					"skipping post-Mithril historical snapshot with delegator inactivity enabled",
					"component",
					"snapshot",
					"epoch",
					seedEpoch,
				)
				continue
			}
			seedEvt := event.EpochTransitionEvent{
				NewEpoch: seedEpoch,
			}
			// Resolve live-state-derived auto-vote and reward inputs
			// only on offset==0 (seedEpoch == currentEpochId) — that's
			// the one iteration where live Pool/Account/reward state
			// matches the target boundary. For offset 1 and 2 we are
			// seeding boundaries that predate the live state by 1–2
			// epochs, so resolving would freeze today's delegation map
			// onto a historical row and persisting reward inputs would
			// make reward calculation consume synthetic current-state
			// data as historical inputs. Those rows go in with
			// RewardAccountAutoVoteResolved=false and no reward input
			// bundle.
			if err := m.saveSnapshot(
				ctx, seedEpoch, "mark", distribution, seedEvt,
				offset == 0,
				offset == 0,
			); err != nil {
				if m.metrics != nil {
					m.metrics.captureFailureTotal.Inc()
					m.metrics.captureDurationSeconds.Observe(
						time.Since(start).Seconds(),
					)
				}
				return fmt.Errorf(
					"save bootstrap snapshot for epoch %d: %w",
					seedEpoch, err,
				)
			}
			successCount++
			if seedEpoch > lastSuccessfulEpoch {
				lastSuccessfulEpoch = seedEpoch
			}
			m.logger.Info(
				"seeded post-Mithril snapshot",
				"component", "snapshot",
				"epoch", seedEpoch,
				"total_pools", distribution.TotalPools,
				"total_stake", distribution.TotalStake,
			)
		}
	}

	m.logger.Info(
		"captured genesis snapshot",
		"component", "snapshot",
		"total_pools", distribution.TotalPools,
		"total_stake", distribution.TotalStake,
	)
	if m.metrics != nil {
		m.metrics.captureDurationSeconds.Observe(time.Since(start).Seconds())
		m.metrics.captureSuccessTotal.Add(float64(successCount))
		m.metrics.capturePoolsTotal.Set(float64(distribution.TotalPools))
		m.metrics.captureTotalStakeLovelace.Set(
			float64(distribution.TotalStake),
		)
		m.metrics.lastSuccessfulEpoch.Set(float64(lastSuccessfulEpoch))
	}
	return nil
}

// genesisMarkRecorded reports whether a database still in epoch 0 holds the
// epoch 0 mark snapshot: its ready epoch summary, with the totals of the pool
// rows recorded beside it. A summary alone is not enough, since summaries
// survive the pruning of the pool rows.
func (m *Manager) genesisMarkRecorded() (bool, error) {
	last, err := m.db.GetLatestEpoch(nil)
	if err != nil {
		return false, fmt.Errorf("load latest epoch: %w", err)
	}
	if last == nil || last.EpochId != 0 {
		return false, nil
	}
	snapshots, err := m.db.GetPoolStakeSnapshotsByEpoch(0, "mark", nil)
	if err != nil {
		return false, fmt.Errorf("load mark snapshots for epoch 0: %w", err)
	}
	var totalStake uint64
	for _, snapshot := range snapshots {
		totalStake += uint64(snapshot.TotalStake)
	}
	summary, err := m.db.GetEpochSummary(0, nil)
	if err != nil {
		return false, fmt.Errorf("load epoch summary for epoch 0: %w", err)
	}
	return summary != nil && summary.SnapshotReady &&
		uint64(summary.TotalActiveStake) == totalStake &&
		summary.TotalPoolCount == uint64(len(snapshots)), nil
}

func (m *Manager) hasExistingPostMithrilSnapshotWindow() (
	bool,
	uint64,
	uint64,
	uint64,
	error,
) {
	last, err := m.db.GetLatestEpoch(nil)
	if err != nil {
		return false, 0, 0, 0, fmt.Errorf("load latest epoch: %w", err)
	}
	if last == nil {
		return false, 0, 0, 0, nil
	}
	currentEpoch := last.EpochId
	if currentEpoch == 0 {
		return false, 0, 0, 0, nil
	}

	ldb := m.db
	var currentPools uint64
	var currentStake uint64
	for offset := uint64(0); offset <= 2 && offset <= currentEpoch; offset++ {
		epoch := currentEpoch - offset
		snapshots, err := ldb.GetPoolStakeSnapshotsByEpoch(
			epoch,
			"mark",
			nil,
		)
		if err != nil {
			return false, 0, 0, 0, fmt.Errorf(
				"load mark snapshots for epoch %d: %w",
				epoch,
				err,
			)
		}
		var totalStake uint64
		for _, snapshot := range snapshots {
			totalStake += uint64(snapshot.TotalStake)
		}
		if totalStake == 0 {
			// A mark captured at a stakeless boundary is genuinely empty --
			// on mainnet the one taken entering Shelley, before any pool
			// registered -- and its epoch summary records that capture.
			// Treating it as missing would reseed the window from current
			// stake and overwrite the recorded snapshots around it. The
			// summary must also record the same empty totals: summaries
			// survive pool-row pruning and a deep truncate, so a ready
			// summary alone does not prove the rows were never there.
			summary, err := ldb.GetEpochSummary(epoch, nil)
			if err != nil {
				return false, 0, 0, 0, fmt.Errorf(
					"load epoch summary for epoch %d: %w",
					epoch,
					err,
				)
			}
			if summary == nil || !summary.SnapshotReady ||
				uint64(summary.TotalActiveStake) != totalStake ||
				summary.TotalPoolCount != uint64(len(snapshots)) {
				return false, 0, 0, 0, nil
			}
		}
		if offset == 0 {
			currentPools = uint64(len(snapshots))
			currentStake = totalStake
		}
	}
	return true, currentEpoch, currentPools, currentStake, nil
}
