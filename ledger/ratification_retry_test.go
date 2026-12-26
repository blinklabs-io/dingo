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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// failingRatificationDB fails every write transaction and records when each
// was tried.
type failingRatificationDB struct {
	ledgerdb.LedgerDB

	// start is what the recorded times are measured from.
	start time.Time

	// mu guards tries: a test reads them while the writes go on.
	mu    sync.Mutex
	tries []time.Duration
}

// tried returns when each write was tried so far.
func (db *failingRatificationDB) tried() []time.Duration {
	db.mu.Lock()
	defer db.mu.Unlock()

	return slices.Clone(db.tries)
}

func (db *failingRatificationDB) Begin(context.Context, bool) ledgerdb.Txn {
	return nil
}

func (db *failingRatificationDB) Run(
	ledgerdb.Txn,
	func(ledgerdb.Txn) error,
) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	db.tries = append(db.tries, time.Since(db.start))

	return errors.New("ratification write unavailable")
}

// heldRetryTimers makes retry timers that never fire, and reports each one
// armed.
type heldRetryTimers struct {
	// armed receives when a timer is made. A send that finds it full is
	// dropped, so making a timer never blocks.
	armed chan struct{}

	// pending counts the timers made and not yet stopped.
	pending atomic.Int32
}

func (h *heldRetryTimers) NewTimer(time.Duration) (<-chan time.Time, func()) {
	h.pending.Add(1)
	select {
	case h.armed <- struct{}{}:
	default:
	}

	return nil, func() { h.pending.Add(-1) }
}

// cancelledRatificationDB fails every write as a cancelled one.
type cancelledRatificationDB struct {
	*failingRatificationDB
}

func (db cancelledRatificationDB) Run(
	txn ledgerdb.Txn,
	fn func(ledgerdb.Txn) error,
) error {
	// The embedded Run records the try; its own error is replaced.
	_ = db.failingRatificationDB.Run(txn, fn)

	return fmt.Errorf("commit ratification: %w", context.Canceled)
}

// cancelAfterBeginDB ends the writer's context once its write transaction is
// open, as Close can.
type cancelAfterBeginDB struct {
	ledgerdb.LedgerDB

	// cancel ends the writer's context; Begin calls it for a write.
	cancel context.CancelFunc
}

func (db cancelAfterBeginDB) Begin(
	ctx context.Context,
	readWrite bool,
) ledgerdb.Txn {
	txn := db.LedgerDB.Begin(ctx, readWrite)
	if readWrite {
		db.cancel()
	}

	return txn
}

// pairedWarnHandler holds each warning until both have arrived, so that two
// failed writes go on to claim their job's retry at the same time.
type pairedWarnHandler struct {
	slog.Handler

	// arrived counts down the warnings still awaited; Handle returns once
	// none is.
	arrived *sync.WaitGroup
}

// Enabled overrides the embedded discard handler's, which would keep Handle
// from being called.
func (h pairedWarnHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h pairedWarnHandler) Handle(context.Context, slog.Record) error {
	h.arrived.Done()
	h.arrived.Wait()

	return nil
}

func newDecidedJob() *deferredJob {
	job := &deferredJob{
		record: pendingRatificationRecord{
			Epoch: 742, BoundarySlot: 74_200, ID: 1,
		},
		decided: make(chan struct{}),
		settled: make(chan struct{}),
	}
	close(job.decided)

	return job
}

// A failed write of a decided ratification is tried again, with no further
// boundary, rollback or restart.
func TestFailedRatificationWriteIsRetried(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	writer.wait(t, s.ls, 742)
	writer.finish(errors.New("ratification write unavailable"))

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, s.ls.WaitEpochBoundaryJob(ctx))

	rec, err := loadPendingRatification(s.ls.ledgerDB(), nil)
	require.NoError(t, err)
	require.Nil(t, rec, "the decision is not durable")
}

// A restart rewinds below a boundary whose ratification was never written, and
// the rewind names at most maxRollbackIntentBlocks blocks. A failed write is
// tried again, so a restart later than that finds no record to rewind for.
func TestRestartLongAfterFailedRatificationWriteStarts(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	job := writer.wait(t, s.ls, 742)
	boundary := job.record.BoundarySlot
	writer.finish(errors.New("ratification write unavailable"))

	// Give the retry its delay. With no retry this wait ends with the
	// context's error, and the start below shows what that costs.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	waitErr := s.ls.WaitEpochBoundaryJob(ctx)
	require.NoError(t, s.ls.Close())

	restarted := restartLongAfter(t, s, boundary, maxRollbackIntentBlocks+1)
	require.NoError(t, restarted.Start(t.Context()))
	t.Cleanup(func() { _ = restarted.Close() })
	require.NoError(t, waitErr)
	s.ls = restarted
	require.NotNil(t, s.proposalByMarker(t, 0x71).RatifiedEpoch)
}

// A ledger closed before any write succeeded leaves the record, and a restart
// too far past it is still refused: the limit is deliberate.
func TestRestartAfterUnwrittenRatificationIsRefused(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	job := writer.wait(t, s.ls, 742)
	boundary := job.record.BoundarySlot

	// Close before the failed write can be tried again.
	s.ls.publishCtx, s.ls.publishCancel = context.WithCancel(context.Background())
	closed := make(chan error, 1)
	go func() { closed <- s.ls.Close() }()
	require.Eventually(t, s.ls.closed.Load, 10*time.Second, time.Millisecond)
	writer.finish(errors.New("ratification write unavailable"))
	require.NoError(t, <-closed)

	restarted := restartLongAfter(t, s, boundary, maxRollbackIntentBlocks+1)
	err := restarted.Start(t.Context())
	t.Cleanup(func() { _ = restarted.Close() })
	require.ErrorIs(t, err, errRollbackIntentTooLarge)
	require.ErrorContains(t, err, "resync required")
}

// However many calls find their write failing, one of them keeps retrying.
func TestFailedRatificationWritesLeaveOneRetryLoop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &failingRatificationDB{start: time.Now()}
		publishCtx, closeLedger := context.WithCancel(t.Context())
		defer closeLedger()
		job := newDecidedJob()
		ls := newLedgerStateWithJob(db, publishCtx, job)
		ls.config.Logger = slog.New(slog.DiscardHandler)

		done := make(chan struct{}, 2)
		for range 2 {
			go func() {
				defer func() { done <- struct{}{} }()
				ls.applyRatificationJob(t.Context(), job)
			}()
			synctest.Wait()
		}

		// Two first tries, then one loop's retries at 1s and 3s.
		timer := time.NewTimer(3500 * time.Millisecond)
		<-timer.C
		synctest.Wait()
		require.Equal(t,
			[]time.Duration{0, 0, time.Second, 3 * time.Second}, db.tried())

		closeLedger()
		<-done
		<-done
	})
}

// Two calls whose writes fail together leave one retry loop. Under the race
// detector this also catches a claim that is not guarded.
func TestConcurrentFailedRatificationWritesClaimOneRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &failingRatificationDB{start: time.Now()}
		publishCtx, closeLedger := context.WithCancel(t.Context())
		defer closeLedger()
		job := newDecidedJob()
		ls := newLedgerStateWithJob(db, publishCtx, job)
		var arrived sync.WaitGroup
		arrived.Add(2)
		ls.config.Logger = slog.New(pairedWarnHandler{
			Handler: slog.DiscardHandler,
			arrived: &arrived,
		})

		done := make(chan struct{}, 2)
		for range 2 {
			go func() {
				defer func() { done <- struct{}{} }()
				ls.applyRatificationJob(t.Context(), job)
			}()
		}

		synctest.Wait()
		require.Len(t, db.tried(), 2)
		require.Len(t, done, 1, "exactly one call keeps retrying")

		closeLedger()
		<-done
		<-done
	})
}

// A write that keeps failing is tried after a doubling, capped delay until the
// job settles, the context ends or the ledger closes.
func TestRatificationWriteRetrySchedule(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		stop func(job *deferredJob, cancel, closeLedger func())
	}{
		{
			name: "job settled or replaced",
			stop: func(job *deferredJob, _, _ func()) { job.settle() },
		},
		{
			name: "context ends",
			stop: func(_ *deferredJob, cancel, _ func()) { cancel() },
		},
		{
			name: "ledger closes",
			stop: func(_ *deferredJob, _, closeLedger func()) { closeLedger() },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db := &failingRatificationDB{start: time.Now()}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				publishCtx, closeLedger := context.WithCancel(t.Context())
				defer closeLedger()
				job := newDecidedJob()
				ls := newLedgerStateWithJob(db, publishCtx, job)
				ls.config.Logger = slog.New(slog.DiscardHandler)

				done := make(chan struct{})
				go func() {
					defer close(done)
					ls.applyRatificationJob(ctx, job)
				}()

				// Delays of 1, 2, 4, 8, 16 and 32s, then 60s twice.
				timer := time.NewTimer(183*time.Second + time.Millisecond)
				<-timer.C
				synctest.Wait()
				var want []time.Duration
				for _, at := range []int{0, 1, 3, 7, 15, 31, 63, 123, 183} {
					want = append(want, time.Duration(at)*time.Second)
				}
				require.Equal(t, want, db.tried())

				tc.stop(job, cancel, closeLedger)
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Fatal("the retry did not stop")
				}
				require.Len(t, db.tried(), len(want))
			})
		})
	}
}

// The one retry loop of a job waits out a rollback: a try during it writes
// nothing, and the loop is still there when it ends.
func TestRatificationRetryWaitsOutRollback(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &failingRatificationDB{start: time.Now()}
		publishCtx, closeLedger := context.WithCancel(t.Context())
		defer closeLedger()
		job := newDecidedJob()
		ls := newLedgerStateWithJob(db, publishCtx, job)
		ls.config.Logger = slog.New(slog.DiscardHandler)

		done := make(chan struct{})
		go func() {
			defer close(done)
			ls.applyRatificationJob(t.Context(), job)
		}()
		synctest.Wait()

		// The try due at 1s falls inside the rollback.
		ls.rewardInputRollbackActive.Add(1)
		timer := time.NewTimer(2 * time.Second)
		<-timer.C
		synctest.Wait()
		require.Len(t, db.tried(), 1)

		ls.rewardInputRollbackActive.Add(-1)
		timer.Reset(2 * time.Second)
		<-timer.C
		synctest.Wait()
		require.Equal(t, []time.Duration{0, 3 * time.Second}, db.tried())

		closeLedger()
		<-done
	})
}

// A cancelled write means the ledger is closing: it is neither reported nor
// tried again.
func TestCancelledRatificationWriteIsNotRetried(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := cancelledRatificationDB{
			failingRatificationDB: &failingRatificationDB{start: time.Now()},
		}
		publishCtx, closeLedger := context.WithCancel(t.Context())
		defer closeLedger()
		job := newDecidedJob()
		ls := newLedgerStateWithJob(db, publishCtx, job)
		var logs bytes.Buffer
		ls.config.Logger = slog.New(slog.NewJSONHandler(&logs, nil))

		done := make(chan struct{})
		go func() {
			defer close(done)
			ls.applyRatificationJob(t.Context(), job)
		}()

		synctest.Wait()
		require.Empty(t, logs.String(), "a cancelled write was logged")
		select {
		case <-done:
		default:
			t.Fatal("a cancelled write is being retried")
		}
		require.Len(t, db.tried(), 1)
	})
}

// The error the real database returns for a write whose context ended is
// recognised as a cancellation.
func TestCancelledDatabaseRatificationWriteIsNotLogged(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	job := writer.wait(t, s.ls, 742)
	// The job's own loop now waits on a timer that never fires.
	writer.failAndWait(t, s.ls)

	var logs bytes.Buffer
	s.ls.config.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.ls.ldb = cancelAfterBeginDB{LedgerDB: s.ls.ledgerDB(), cancel: cancel}

	s.ls.applyRatificationJob(ctx, job)

	require.ErrorIs(t, ctx.Err(), context.Canceled, "the write never ran")
	require.NotContains(t, logs.String(), "failed to write governance ratification")
	rec, err := loadPendingRatification(s.ls.ledgerDB(), nil)
	require.NoError(t, err)
	require.Equal(t, &job.record, rec, "the cancelled write was committed")
}

// A retry wait holds no reward writer lock, so the next boundary takes the job
// over, which ends the wait with no further try.
func TestNextBoundaryTakesOverWaitingRatificationRetry(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	writer.wait(t, s.ls, 742)
	timers := writer.failAndWait(t, s.ls)

	require.True(t, s.ls.rewardPrecomputeWriteMu.TryLock(),
		"the waiting retry holds the reward writer lock")
	s.ls.rewardPrecomputeWriteMu.Unlock()

	s.run(t, 1, func(*LedgerState) {})
	require.NotNil(t, s.proposalByMarker(t, 0x71).EnactedEpoch)

	s.ls.ratificationWG.Wait()
	require.Zero(t, timers.pending.Load(), "the replaced job left its timer armed")
}

// Close ends a waiting retry without its delay running out.
func TestCloseEndsWaitingRatificationRetry(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	writer.wait(t, s.ls, 742)
	// A hand-built ledger has no shutdown signal of its own.
	s.ls.publishCtx, s.ls.publishCancel = context.WithCancel(context.Background())
	timers := writer.failAndWait(t, s.ls)

	closed := make(chan error, 1)
	go func() { closed <- s.ls.Close() }()
	require.NoError(t, testutil.RequireReceive(t, closed, testutil.AsyncWait,
		"Close waited for the retry delay"))
	require.Zero(t, timers.pending.Load())
}

// A job that is still the latest one but already settled has nothing left to
// write, so a try opens no write transaction.
func TestSettledRatificationJobOpensNoWriter(t *testing.T) {
	t.Parallel()

	db := epochWriteObserver{writes: make(chan struct{}, 1)}
	job := newDecidedJob()
	ls := newLedgerStateWithJob(db, t.Context(), job)
	job.settle()

	require.NoError(t, ls.tryRatificationWrite(t.Context(), job))
	require.Empty(t, db.writes, "a settled job opened a write transaction")
}

// A try for a closed ledger or an ended context has nothing left to write, so
// it opens no write transaction.
func TestEndedRatificationWriteOpensNoWriter(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		stop func(ls *LedgerState, cancel context.CancelFunc)
	}{
		{
			name: "ledger closed",
			stop: func(ls *LedgerState, _ context.CancelFunc) {
				ls.closed.Store(true)
			},
		},
		{
			name: "context ended",
			stop: func(_ *LedgerState, cancel context.CancelFunc) { cancel() },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			db := epochWriteObserver{writes: make(chan struct{}, 1)}
			job := newDecidedJob()
			ls := newLedgerStateWithJob(db, t.Context(), job)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tc.stop(ls, cancel)

			require.NoError(t, ls.tryRatificationWrite(ctx, job))
			require.Empty(t, db.writes, "the try opened a write transaction")
		})
	}
}

// Each failed write is reported once, with its epoch and error, whether or not
// the call that made it goes on retrying.
func TestFailedRatificationWriteIsReported(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &failingRatificationDB{start: time.Now()}
		publishCtx, closeLedger := context.WithCancel(t.Context())
		defer closeLedger()
		job := newDecidedJob()
		ls := newLedgerStateWithJob(db, publishCtx, job)
		var logs bytes.Buffer
		ls.config.Logger = slog.New(slog.NewJSONHandler(&logs, nil))

		done := make(chan struct{}, 2)
		for range 2 {
			go func() {
				defer func() { done <- struct{}{} }()
				ls.applyRatificationJob(t.Context(), job)
			}()
			synctest.Wait()
		}

		// Two first tries, then one loop's retry at 1s.
		timer := time.NewTimer(1500 * time.Millisecond)
		<-timer.C
		synctest.Wait()
		require.Len(t, db.tried(), 3)

		var warnings []string
		for line := range strings.Lines(logs.String()) {
			var entry struct {
				Level string `json:"level"`
				Msg   string `json:"msg"`
				Epoch uint64 `json:"epoch"`
				Error string `json:"error"`
			}
			require.NoError(t, json.Unmarshal([]byte(line), &entry))
			warnings = append(warnings, fmt.Sprintf(
				"%s %s epoch=%d error=%s",
				entry.Level, entry.Msg, entry.Epoch, entry.Error,
			))
		}
		want := "WARN failed to write governance ratification; retrying " +
			"epoch=742 error=ratification write unavailable"
		require.Equal(t, []string{want, want, want}, warnings)

		closeLedger()
		<-done
		<-done
	})
}

// A retried write is as complete as a first one when the boundary also left
// its mark snapshot and reward stake inputs to the job.
func TestRetriedRatificationWritesDeferredSnapshot(t *testing.T) {
	t.Parallel()

	written := func(fail bool) (int, []string) {
		s := newGovDiffScenario(t)
		wireDeferredBoundarySnapshot(s.ls, s.snapshotMgr)
		wireDeferredStakeInputs(s.ls, s.snapshotMgr)
		writer := holdRatificationWrite(t, s.ls)
		s.run(t, 1, func(*LedgerState) {})
		writer.wait(t, s.ls, 742)
		if fail {
			writer.finish(errors.New("ratification write unavailable"))
		} else {
			writer.finish(nil)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, s.ls.WaitEpochBoundaryJob(ctx))
		rows, err := seedDB(t, s.db).GetPoolStakeSnapshotsByEpoch(742, "mark", nil)
		require.NoError(t, err)

		return len(rows), s.stakeInputRows(t, 742)
	}

	wantPools, wantInputs := written(false)
	require.NotZero(t, wantPools)
	require.NotEmpty(t, wantInputs)

	gotPools, gotInputs := written(true)
	require.Equal(t, wantPools, gotPools)
	require.Equal(t, wantInputs, gotInputs)
}

// The start-up rewind is bounded by the security parameter too, below the
// intent limit: a record left that far back refuses the start, and a retried
// write leaves none.
func TestRestartPastSecurityParameterAfterFailedRatificationWrite(t *testing.T) {
	t.Parallel()

	// More than devnet's security parameter, fewer than the intent limit.
	const above = 150
	for _, tc := range []struct {
		name string
		// unwritten closes the ledger before any write succeeded.
		unwritten bool
	}{
		{name: "retried"},
		{name: "not retried", unwritten: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newGovDiffScenario(t)
			// Record the block below the boundary as a tip of the set, as
			// applying it does, so a rewind can return to it.
			hash := make([]byte, 32)
			binary.BigEndian.PutUint64(hash, 1)
			fxTip(t, s.ls, ocommon.NewPoint(
				s.epoch.StartSlot+uint64(s.epoch.LengthInSlots)-1, hash,
			))
			writer := holdRatificationWrite(t, s.ls)
			s.run(t, 1, func(*LedgerState) {})
			job := writer.wait(t, s.ls, 742)
			boundary := job.record.BoundarySlot
			if tc.unwritten {
				writer.failAndWait(t, s.ls)
				// End the held retry: this ledger has no shutdown signal.
				job.settle()
				s.ls.ratificationWG.Wait()
			} else {
				writer.finish(errors.New("ratification write unavailable"))
				// With no retry this wait ends with the context's error,
				// and the start below shows what that costs.
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				_ = s.ls.WaitEpochBoundaryJob(ctx)
			}
			require.NoError(t, s.ls.Close())

			restarted := restartLongAfter(t, s, boundary, above)
			require.Less(t, restarted.SecurityParam(), above)
			err := restarted.Start(t.Context())
			t.Cleanup(func() { _ = restarted.Close() })
			if tc.unwritten {
				require.ErrorContains(t, err,
					"rollback depth exceeds security parameter K")
				require.NotErrorIs(t, err, errRollbackIntentTooLarge)

				return
			}
			require.NoError(t, err)
		})
	}
}

// A restart soon after a failed write finds the record still stored. It rewinds
// below the boundary, which removes the record, and the replayed boundary
// decides again and writes.
func TestRestartAfterFailedRatificationWriteRewindsAndWrites(t *testing.T) {
	t.Parallel()

	// Within devnet's security parameter, so the rewind is allowed.
	const above = 4
	s := newGovDiffScenario(t)
	epoch, pparams := s.epoch, s.pparams
	// Record the block below the boundary as a tip of the set, as applying it
	// does, so a rewind can return to it.
	hash := make([]byte, 32)
	binary.BigEndian.PutUint64(hash, 1)
	fxTip(t, s.ls, ocommon.NewPoint(
		epoch.StartSlot+uint64(epoch.LengthInSlots)-1, hash,
	))
	writer := holdRatificationWrite(t, s.ls)
	s.run(t, 1, func(*LedgerState) {})
	job := writer.wait(t, s.ls, 742)

	// Close before the failed write can be tried again.
	s.ls.publishCtx, s.ls.publishCancel = context.WithCancel(context.Background())
	closed := make(chan error, 1)
	go func() { closed <- s.ls.Close() }()
	require.Eventually(t, s.ls.closed.Load, testutil.AsyncWait, time.Millisecond)
	writer.finish(errors.New("ratification write unavailable"))
	require.NoError(t, <-closed)

	restarted := restartLongAfter(t, s, job.record.BoundarySlot, above)
	require.Less(t, above, restarted.SecurityParam())
	rec, err := loadPendingRatification(restarted.ledgerDB(), nil)
	require.NoError(t, err)
	require.Equal(t, &job.record, rec, "the restart must find the record")

	require.NoError(t, restarted.Start(t.Context()))
	t.Cleanup(func() { _ = restarted.Close() })
	require.Equal(t, job.record.BoundarySlot-1, restarted.Tip().Point.Slot,
		"the restart did not rewind below the boundary")
	rec, err = loadPendingRatification(restarted.ledgerDB(), nil)
	require.NoError(t, err)
	require.Nil(t, rec, "the rewind kept the record")
	s.ls = restarted
	require.Nil(t, s.proposalByMarker(t, 0x71).RatifiedEpoch)

	// Replay the boundary the rewind removed.
	s.wireSnapshotHooks()
	s.commitRollover(t, epoch, pparams, func(ls *LedgerState) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, ls.WaitEpochBoundaryJob(ctx))
	})

	ratified := s.proposalByMarker(t, 0x71).RatifiedEpoch
	require.NotNil(t, ratified, "the replayed boundary did not ratify")
	require.Equal(t, uint64(742), *ratified)
	rec, err = loadPendingRatification(restarted.ledgerDB(), nil)
	require.NoError(t, err)
	require.Nil(t, rec, "the decision is not durable")
}

// wireDeferredStakeInputs leaves the boundary's reward stake inputs to the
// ratification job, as the node wires it.
func wireDeferredStakeInputs(ls *LedgerState, mgr *snapshot.Manager) {
	ls.SetEpochBoundaryDeferredStakeInputsHook(
		func(txn ledgerdb.Txn) (func(ledgerdb.Txn) error, bool) {
			deferred, ok := mgr.TakeDeferredRewardStakeInputs(txn)
			if !ok {
				return nil, false
			}

			return deferred.Write, true
		},
	)
	mgr.SetDeferRewardStakeInputs(true)
}

// restartLongAfter stores the block at the rewind point below boundary and
// above more blocks, then builds a new ledger state over s's closed one, ready
// to Start.
func restartLongAfter(
	t *testing.T,
	s *govDiffScenario,
	boundary uint64,
	above int,
) *LedgerState {
	t.Helper()

	blocks := above + 1
	seedResumeBlocks(t, s.db, boundary-1, blocks)
	tipHash := make([]byte, 32)
	binary.BigEndian.PutUint64(tipHash, uint64(blocks))
	require.NoError(t, s.db.SetTip(ochainsync.Tip{
		Point:       ocommon.NewPoint(boundary-1+uint64(above), tipHash),
		BlockNumber: uint64(blocks),
	}, nil))

	cm, err := chain.NewManager(context.Background(), s.db, nil)
	require.NoError(t, err)

	// Start creates the genesis block, so it needs a full node config.
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		"devnet/config.json", "devnet", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	restarted, err := NewLedgerState(LedgerStateConfig{
		Database:          s.db,
		UtxoSet:           s.ls.config.UtxoSet,
		ChainManager:      cm,
		CardanoNodeConfig: nodeCfg,
		PromRegistry:      prometheus.NewRegistry(),
		Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	require.NoError(t, cm.SetLedger(restarted))
	t.Cleanup(restarted.publishCancel)

	return restarted
}
