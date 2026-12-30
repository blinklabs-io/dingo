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

package ledger

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/governance"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// pendingRatificationSyncKey names the record of a boundary whose RATIFY
// decision or mark snapshot has not been written yet. The LedgerDB set keeps
// it, journaled at the boundary's slot.
const pendingRatificationSyncKey = database.PendingRatificationSyncKey

const (
	// ratificationRetryInitial is the wait after the first failed write of a
	// decided ratification. Readers of the boundary's marks wait through it,
	// so it is short.
	ratificationRetryInitial = time.Second

	// ratificationRetryMax caps the wait, which doubles with each failure, so
	// that a write that keeps failing is still tried once a minute.
	ratificationRetryMax = time.Minute
)

// errRollbackInFlight is a try that wrote nothing because a rollback is
// running, which may delete the record.
var errRollbackInFlight = errors.New("a rollback is in flight")

type pendingRatificationRecord = epochengine.PendingRatificationRecord

// DeferredBoundarySnapshot is a boundary's mark snapshot prepared on a read
// transaction pinned at the boundary's commit, written through another.
type DeferredBoundarySnapshot = epochengine.DeferredBoundarySnapshot

// retryTimers makes the timers of a ratification write's retry wait.
type retryTimers interface {
	// NewTimer returns a channel that receives once after d, and a function
	// that stops the timer. It must be safe for concurrent use and must not
	// block.
	NewTimer(d time.Duration) (<-chan time.Time, func())
}

// systemRetryTimers is the retryTimers a ledger uses unless given another.
type systemRetryTimers struct{}

func (systemRetryTimers) NewTimer(d time.Duration) (<-chan time.Time, func()) {
	timer := time.NewTimer(d)
	return timer.C, func() { timer.Stop() }
}

// ratificationJob builds one boundary's deferred mark snapshot and decides its
// RATIFY on a read transaction pinned at that boundary's commit.
type ratificationJob struct {
	record      pendingRatificationRecord
	plan        *governance.RatificationPlan
	snapshotEvt *event.EpochTransitionEvent
	decided     chan struct{}
	decision    *governance.RatificationDecision
	snapshot    DeferredBoundarySnapshot
	err         error
	// settled closes once the decision is durable or the pending boundary was
	// rolled back.
	settled     chan struct{}
	settledOnce sync.Once
	// retrying is set once a loop has taken on trying the job's failed write
	// again. ratificationMu guards it.
	retrying bool
}

func (j *ratificationJob) settle() {
	j.settledOnce.Do(func() { close(j.settled) })
}

func loadPendingRatification(
	ldb ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
) (*pendingRatificationRecord, error) {
	return epochengine.LoadPendingRatification(ldb, txn)
}

// deferBoundaryJob records the boundary's pending work in its transaction
// and, once it commits, pins a read transaction and runs the work on it in the
// background: mark[epoch] when snapshotEvt is set, then plan's RATIFY.
func (ls *LedgerState) deferBoundaryJob(ctx context.Context,
	txn ledgerdb.Txn,
	epoch uint64,
	boundarySlot uint64,
	plan *governance.RatificationPlan,
	snapshotEvt *event.EpochTransitionEvent,
) error {
	rec := pendingRatificationRecord{
		Epoch:        epoch,
		BoundarySlot: boundarySlot,
		ID:           ls.ratificationSeq.Add(1),
		Snapshot:     snapshotEvt != nil,
	}
	if err := ls.engine().SavePendingRatification(txn, rec); err != nil {
		return err
	}
	job := &ratificationJob{
		record:      rec,
		plan:        plan,
		snapshotEvt: snapshotEvt,
		decided:     make(chan struct{}),
		settled:     make(chan struct{}),
	}
	// The callback runs in the committing goroutine before it returns, so no
	// later block has committed yet; the first read below fixes the snapshot.
	txn.AfterCommit(func() {
		jobCtx, cancelJob := context.WithCancel(context.WithoutCancel(ctx))
		stopClose := context.AfterFunc(ls.closeCtx(), cancelJob) //nolint:contextcheck // Ledger shutdown independently cancels the detached after-commit job.
		snapshot := ls.ledgerDB().Begin(jobCtx, false)
		pinned, err := loadPendingRatification(ls.ledgerDB(), snapshot)
		if err == nil && (pinned == nil || *pinned != rec) {
			err = errors.New("pending ratification missing from its snapshot")
		}
		if err == nil {
			err = ls.pinSetReadsResult(snapshot, false)
		}
		ls.ratificationMu.Lock()
		// A rollback that commits between this boundary's commit and here
		// removes its record. The check runs under the lock so that a
		// rollback committing after it finds the published job and drops
		// it.
		if ls.ratificationRemoved(jobCtx) {
			ls.ratificationMu.Unlock()
			stopClose()
			cancelJob()
			snapshot.Release()
			job.settle()
			return
		}
		if previous := ls.ratificationJob; previous != nil {
			previous.settle()
		}
		ls.ratificationJob = job
		closed := ls.closed.Load()
		if !closed {
			ls.ratificationWG.Add(1)
		}
		ls.ratificationMu.Unlock()
		if closed {
			stopClose()
			cancelJob()
			snapshot.Release()
			return
		}
		go func() {
			defer ls.ratificationWG.Done()
			defer stopClose()
			defer cancelJob()
			ls.runRatificationJob(jobCtx, job, snapshot, err)
		}()
	})
	return nil
}

// ratificationRemoved reports whether the committed state holds no pending
// ratification record. At the point a boundary publishes its job that means a
// rollback removed the boundary: the next boundary and the job's own write
// both come after the job is published.
func (ls *LedgerState) ratificationRemoved(ctx context.Context) bool {
	txn := ls.ledgerDB().Begin(ctx, false)
	defer txn.Release()
	current, err := loadPendingRatification(ls.ledgerDB(), txn)
	return err == nil && current == nil
}

func (ls *LedgerState) runRatificationJob(ctx context.Context,
	job *ratificationJob,
	snapshot ledgerdb.Txn,
	pinErr error,
) {
	var (
		decision *governance.RatificationDecision
		prepared DeferredBoundarySnapshot
	)
	err := pinErr
	if err == nil && job.snapshotEvt != nil {
		prepared, err = ls.prepareDeferredBoundarySnapshot(
			snapshot, *job.snapshotEvt,
		)
	}
	if err == nil && job.plan != nil {
		decision, err = ls.engine().DecideRatification(
			ctx, snapshot, job.plan, prepared,
		)
	}
	snapshot.Release()
	ls.ratificationMu.Lock()
	job.decision = decision
	job.snapshot = prepared
	job.err = err
	close(job.decided)
	ls.ratificationMu.Unlock()
	if err != nil {
		ls.config.Logger.Error(
			"governance ratification failed; the next boundary will fail "+
				"until a restart rewinds below this one",
			"component", "ledger",
			"epoch", job.record.Epoch,
			"error", err,
		)
		return
	}
	ls.applyRatificationJob(ctx, job)
}

// applyRatificationJob writes a decided job's marks in its own transaction
// unless the next boundary or a rollback already consumed the record. A failed
// write is tried again after a growing delay, until:
//   - the job is settled or replaced;
//   - ctx ends; or
//   - the ledger closes.
//
// A restart finds the record of a decision that was never written, and refuses
// to start once it is too far back to rewind.
//
// One call per job tries again. A later one, such as a rollback's, makes its
// own try and leaves the rest to that loop, which therefore waits out a
// rollback rather than end on it.
func (ls *LedgerState) applyRatificationJob(
	ctx context.Context,
	job *ratificationJob,
) {
	delay := ratificationRetryInitial
	retrying := false
	for {
		err := ls.tryRatificationWrite(ctx, job)
		switch {
		case err == nil:
			return
		case errors.Is(err, errRollbackInFlight):
			// The rollback makes its own try once it finishes.
			if !retrying {
				return
			}
		case errors.Is(err, context.Canceled):
			// The ledger is closing, which is expected: nothing to report
			// and nothing left to try.
			return
		default:
			ls.config.Logger.Warn(
				"failed to write governance ratification; retrying",
				"component", "ledger",
				"epoch", job.record.Epoch,
				"error", err,
			)

			if !retrying && !ls.claimRatificationRetry(job) {
				return
			}

			retrying = true
		}

		if !ls.awaitRatificationRetry(ctx, job, delay) {
			return
		}

		delay = min(2*delay, ratificationRetryMax)
	}
}

// claimRatificationRetry reports whether the caller is the first to take on
// trying job's write again. The claim is not given back: its holder stops only
// when no other call could write the job either.
func (ls *LedgerState) claimRatificationRetry(job *ratificationJob) bool {
	ls.ratificationMu.Lock()
	defer ls.ratificationMu.Unlock()

	first := !job.retrying
	job.retrying = true

	return first
}

// awaitRatificationRetry waits delay before the next write of job, holding no
// lock, so that the next boundary can take the job over meanwhile. It reports
// false when there is nothing left to try.
func (ls *LedgerState) awaitRatificationRetry(
	ctx context.Context,
	job *ratificationJob,
	delay time.Duration,
) bool {
	timers := ls.ratificationTimers
	if timers == nil {
		timers = systemRetryTimers{}
	}

	fired, stop := timers.NewTimer(delay)
	defer stop()

	select {
	case <-fired:
		return true
	case <-job.settled:
	case <-ctx.Done():
	case <-ls.closeCh():
	}

	return false
}

// tryRatificationWrite makes one attempt at job's write. It returns nil both
// when the write committed and when there is nothing left to write: the job is
// settled or replaced, or ctx or the ledger ended. It returns
// errRollbackInFlight, having written nothing, while a rollback runs.
func (ls *LedgerState) tryRatificationWrite(
	ctx context.Context,
	job *ratificationJob,
) error {
	for {
		ls.rewardPrecomputeWriteMu.Lock()
		done := ls.rewardPrecomputeBoundaryDone
		if done == nil {
			break
		}
		ls.rewardPrecomputeWriteMu.Unlock()
		// The boundary can use the published decision in its own writer.
		select {
		case <-done:
		case <-job.settled:
			return nil
		case <-ctx.Done():
			return nil
		case <-ls.closeCh():
			return nil
		}
	}
	defer ls.rewardPrecomputeWriteMu.Unlock()
	if ctx.Err() != nil || ls.closed.Load() {
		return nil
	}
	// A rollback in flight may delete the record.
	if ls.rewardInputRollbackActive.Load() != 0 {
		return errRollbackInFlight
	}
	ls.ratificationMu.Lock()
	current := ls.ratificationJob == job
	ls.ratificationMu.Unlock()
	if !current {
		return nil
	}
	select {
	case <-job.settled:
		return nil
	default:
	}
	txn := ls.ledgerDB().Begin(ctx, true)
	return ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		return ls.writeRatificationDecision(ctx, txn, job)
	})
}

// writeRatificationDecision writes job's decided marks and deletes its record
// in txn, doing nothing when the record in txn is not job's.
func (ls *LedgerState) writeRatificationDecision(
	ctx context.Context,
	txn ledgerdb.Txn,
	job *ratificationJob,
) error {
	return ls.writeRatificationDecisionWithOptions(ctx, txn, job, false)
}

// writeRatificationDecisionWithOptions is writeRatificationDecision.
// validationOnly leaves the staged reward stake inputs alone: the boundary
// capture they came from is shared with the real boundary, which a
// validation tick's transaction never commits.
func (ls *LedgerState) writeRatificationDecisionWithOptions(
	ctx context.Context,
	txn ledgerdb.Txn,
	job *ratificationJob,
	validationOnly bool,
) error {
	var takeStakeInputs func(ledgerdb.Txn) error
	if !validationOnly {
		takeStakeInputs = ls.takeDeferredRewardStakeInputs
	}
	applied, err := ls.engine().ApplyDecidedRatification(
		ctx, txn,
		epochengine.DecidedRatification{
			Record:   job.record,
			Plan:     job.plan,
			Decision: job.decision,
			Snapshot: job.snapshot,
		},
		takeStakeInputs,
	)
	if err != nil || !applied {
		return err
	}
	txn.AfterCommit(job.settle)
	return nil
}

// consumePendingRatificationWithOptions writes the previous boundary's RATIFY decision
// in this boundary's transaction if the background job has not, waiting for
// the job to decide. It runs before anything else at the boundary, so ENACT
// and DROP read the same marks the boundary before would have written.
// validationOnly is passed to writeRatificationDecisionWithOptions.
func (ls *LedgerState) consumePendingRatificationWithOptions(
	ctx context.Context,
	txn ledgerdb.Txn,
	validationOnly bool,
) error {
	rec, err := loadPendingRatification(ls.ledgerDB(), txn)
	if err != nil || rec == nil {
		return err
	}
	ls.ratificationMu.Lock()
	job := ls.ratificationJob
	ls.ratificationMu.Unlock()
	if job == nil || job.record != *rec {
		return fmt.Errorf(
			"pending ratification for epoch %d at slot %d has no job; "+
				"restart to rewind below that boundary",
			rec.Epoch, rec.BoundarySlot,
		)
	}
	select {
	case <-job.decided:
	case <-ls.closeCh():
		return errors.New("ledger closing while waiting for ratification")
	}
	if job.err != nil {
		return fmt.Errorf(
			"ratification for epoch %d failed: %w", rec.Epoch, job.err,
		)
	}
	return ls.writeRatificationDecisionWithOptions(ctx, txn, job, validationOnly)
}

func (ls *LedgerState) closeCh() <-chan struct{} {
	if ls.publishCtx == nil {
		return nil
	}
	return ls.publishCtx.Done()
}

func (ls *LedgerState) closeCtx() context.Context {
	if ls.publishCtx == nil {
		return context.Background()
	}
	return ls.publishCtx
}

// WaitEpochBoundaryJob blocks until the most recent boundary's deferred work
// is durable: its RATIFY decision and, when the boundary left it, its mark
// snapshot. A reader of ratified or expired marks, or of that epoch's mark
// snapshot, sees what the boundary decided.
func (ls *LedgerState) WaitEpochBoundaryJob(ctx context.Context) error {
	ls.ratificationMu.Lock()
	job := ls.ratificationJob
	ls.ratificationMu.Unlock()
	if job == nil {
		return nil
	}
	select {
	case <-job.settled:
		return nil
	case <-job.decided:
		if job.err != nil {
			return fmt.Errorf(
				"ratification for epoch %d failed: %w",
				job.record.Epoch, job.err,
			)
		}
	case <-ctx.Done():
		return epochBoundaryJobWaitError(ctx, job.record.Epoch)
	}
	select {
	case <-job.settled:
		return nil
	case <-ctx.Done():
		return epochBoundaryJobWaitError(ctx, job.record.Epoch)
	}
}

// ErrEpochBoundaryJobPending is wrapped, with the context's own error, by a
// wait for an epoch boundary's deferred job that ended before the job settled.
var ErrEpochBoundaryJobPending = errors.New("epoch boundary job still running")

func epochBoundaryJobWaitError(ctx context.Context, epoch uint64) error {
	return fmt.Errorf(
		"wait for epoch %d boundary job: %w: %w",
		epoch, ErrEpochBoundaryJobPending, ctx.Err(),
	)
}

// EpochBoundaryJobPending reports whether the most recent boundary's deferred
// work is still running, so WaitEpochBoundaryJob would block. A boundary that
// has committed but not yet published its job is not reported.
func (ls *LedgerState) EpochBoundaryJobPending() bool {
	ls.ratificationMu.Lock()
	job := ls.ratificationJob
	ls.ratificationMu.Unlock()
	if job == nil {
		return false
	}
	select {
	case <-job.settled:
		return false
	default:
		return true
	}
}

// discardPendingRatificationAfterSlot drops, once the rollback transaction
// commits, the job of a pending record whose boundary the rollback removes.
// The record itself goes with the set's rollback, which journals it at the
// boundary's slot.
func (ls *LedgerState) discardPendingRatificationAfterSlot(
	txn ledgerdb.Txn,
	slot uint64,
) {
	// The job is read once the rollback commits: a boundary can publish its
	// job between building this transaction and committing it.
	txn.AfterCommit(func() {
		ls.ratificationMu.Lock()
		if job := ls.ratificationJob; job != nil &&
			job.record.BoundarySlot > slot {
			ls.ratificationJob = nil
			job.settle()
		}
		ls.ratificationMu.Unlock()
	})
}

// retryRatificationApply writes a decided job a rollback kept from writing.
func (ls *LedgerState) retryRatificationApply(ctx context.Context) {
	ls.ratificationMu.Lock()
	job := ls.ratificationJob
	ls.ratificationMu.Unlock()
	if job == nil {
		return
	}
	select {
	case <-job.decided:
	default:
		return
	}
	if job.err != nil {
		return
	}
	// Register before Close can mark the ledger closed and drain the jobs.
	ls.closeMu.Lock()
	if ls.closed.Load() {
		ls.closeMu.Unlock()
		return
	}
	ls.ratificationWG.Add(1)
	ls.closeMu.Unlock()
	go func() {
		defer ls.ratificationWG.Done()
		retryCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		defer cancel()
		//nolint:contextcheck // Shutdown cancels the detached rollback retry.
		stopClose := context.AfterFunc(ls.closeCtx(), cancel)
		defer stopClose()
		ls.applyRatificationJob(retryCtx, job)
	}()
}

// resumePendingRatification rewinds below a boundary whose RATIFY decision a
// previous run never wrote. The snapshot it was deciding on is gone, and
// deciding on later state would count votes and stake from after the
// boundary. It records the rewind as a rollback intent, which start-up then
// recovers; the intent's block limit bounds how far back it can reach, and
// beyond it start-up fails rather than decide on the wrong state.
func (ls *LedgerState) resumePendingRatification(ctx context.Context) error {
	if err := ls.resumePendingRatificationIntent(ctx); err != nil {
		return err
	}
	return ls.recoverRollbackIntent(ctx)
}

func (ls *LedgerState) resumePendingRatificationIntent(
	ctx context.Context,
) error {
	rec, err := loadPendingRatification(ls.ledgerDB(), nil)
	if err != nil || rec == nil {
		return err
	}
	block, err := database.BlockBeforeSlot(ctx, ls.db, rec.BoundarySlot)
	if err != nil {
		return fmt.Errorf(
			"find block before pending ratification boundary at slot %d: %w",
			rec.BoundarySlot, err,
		)
	}
	point := ocommon.NewPoint(block.Slot, block.Hash)
	var blocks []models.Block
	txn := ls.ledgerDB().Begin(ctx, false)
	if err := ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		var err error
		blocks, err = database.BlocksAfterSlotTxn(dbadapter.Unwrap(txn), point.Slot)
		return err
	}); err != nil {
		return fmt.Errorf("read blocks above rewind point: %w", err)
	}
	slices.Reverse(blocks)
	ls.config.Logger.Warn(
		"rewinding below a boundary whose ratification never completed",
		"component", "ledger",
		"epoch", rec.Epoch,
		"boundary_slot", rec.BoundarySlot,
		"rewind_slot", point.Slot,
		"blocks", len(blocks),
	)
	if err := persistRollbackIntent(
		ls.db,
		point,
		blocks,
		ls.captureEndorserUndo(ctx, blocks, nil),
	); err != nil {
		if errors.Is(err, errRollbackIntentTooLarge) {
			return fmt.Errorf(
				"pending ratification recovery for epoch %d exceeds the automatic rewind limit; resync required: %w",
				rec.Epoch, err,
			)
		}
		return fmt.Errorf(
			"rewind below pending ratification for epoch %d: %w",
			rec.Epoch, err,
		)
	}
	return nil
}

type deferredBoundarySnapshotHookHolder struct {
	capture func(ledgerdb.Txn, event.EpochTransitionEvent) (bool, error)
	discard func(uint64)
	resolve func(ledgerdb.Txn, event.EpochTransitionEvent) error
	prepare func(ledgerdb.Txn, event.EpochTransitionEvent) (
		DeferredBoundarySnapshot, error,
	)
}

// SetDeferredEpochBoundarySnapshotHooks installs what a boundary needs to
// leave mark[NewEpoch] to its background job: capture runs in the boundary
// transaction at the SNAP point and reports whether the job builds the
// snapshot, which it does not when the capture read the stake there itself;
// discard withdraws that capture for a boundary that finds after SNAP that it
// must capture the snapshot itself after enactment; resolve turns it into the
// SNAP-point stake, in the boundary's own transaction, for one that finds it
// must capture the snapshot itself from the SNAP point; and prepare builds
// the snapshot reading only the given transaction. Without them every
// boundary captures its snapshot itself.
func (ls *LedgerState) SetDeferredEpochBoundarySnapshotHooks(
	capture func(ledgerdb.Txn, event.EpochTransitionEvent) (bool, error),
	discard func(epoch uint64),
	resolve func(ledgerdb.Txn, event.EpochTransitionEvent) error,
	prepare func(ledgerdb.Txn, event.EpochTransitionEvent) (
		DeferredBoundarySnapshot, error,
	),
) {
	if capture == nil || discard == nil || resolve == nil || prepare == nil {
		ls.deferredBoundarySnapshotHook.Store(nil)
		return
	}
	ls.deferredBoundarySnapshotHook.Store(
		&deferredBoundarySnapshotHookHolder{
			capture: capture, discard: discard, resolve: resolve,
			prepare: prepare,
		},
	)
}

// captureDeferredBoundarySnapshot runs the capture hook at the SNAP point. It
// reports whether the boundary's background job builds the snapshot.
func (ls *LedgerState) captureDeferredBoundarySnapshot(
	txn ledgerdb.Txn,
	prevEpoch uint64,
	boundarySlot uint64,
) (bool, error) {
	h := ls.deferredBoundarySnapshotHook.Load()
	if h == nil {
		return false, errors.New("deferred boundary snapshot hook unset")
	}
	dropStaged := ls.markUtxoSetBatch(txn)
	deferred, err := h.capture(txn, event.EpochTransitionEvent{
		PreviousEpoch: prevEpoch,
		NewEpoch:      prevEpoch + 1,
		BoundarySlot:  boundarySlot,
		SnapshotSlot:  epochBoundarySnapshotSlot(boundarySlot),
	})
	if err != nil {
		dropStaged()
		return false, err
	}
	return deferred, nil
}

func (ls *LedgerState) discardDeferredBoundarySnapshot(epoch uint64) {
	if h := ls.deferredBoundarySnapshotHook.Load(); h != nil {
		h.discard(epoch)
	}
}

// resolveDeferredBoundarySnapshot runs the resolve hook for the boundary
// into prevEpoch+1, in the boundary's own transaction.
func (ls *LedgerState) resolveDeferredBoundarySnapshot(
	txn ledgerdb.Txn,
	prevEpoch uint64,
	boundarySlot uint64,
	incomingEraID uint,
) error {
	h := ls.deferredBoundarySnapshotHook.Load()
	if h == nil {
		return errors.New("deferred boundary snapshot hook unset")
	}
	return h.resolve(txn, event.EpochTransitionEvent{
		PreviousEpoch: prevEpoch,
		NewEpoch:      prevEpoch + 1,
		BoundarySlot:  boundarySlot,
		SnapshotSlot:  epochBoundarySnapshotSlot(boundarySlot),
		IncomingEraID: &incomingEraID,
	})
}

func (ls *LedgerState) prepareDeferredBoundarySnapshot(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
) (DeferredBoundarySnapshot, error) {
	h := ls.deferredBoundarySnapshotHook.Load()
	if h == nil {
		return nil, errors.New("deferred boundary snapshot hook unset")
	}
	prepared, err := h.prepare(txn, evt)
	if err != nil {
		return nil, fmt.Errorf("prepare mark snapshot: %w", err)
	}
	return prepared, nil
}
