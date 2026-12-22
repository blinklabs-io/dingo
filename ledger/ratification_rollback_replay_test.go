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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

// rollbackAfterSlot commits the transaction a peer rollback to slot builds.
func rollbackAfterSlot(t *testing.T, s *govDiffScenario, slot uint64) {
	t.Helper()
	txn := s.db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		s.ls.stageUtxoSetRollback(txn, fxPoint(slot))
		s.ls.discardPendingRatificationAfterSlot(txn, slot)
		return nil
	}))
}

// A rollback that commits between a boundary's commit and its after-commit
// callback removes the boundary's record. The callback must not publish a job
// for it, and replaying the boundary must leave readers with a job that
// settles.
func TestRollbackBeforeBoundaryCallbackPublishesNoJob(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	fxTip(t, s.ls, fxPoint(74_199))
	epoch, pparams := s.epoch, s.pparams
	s.prepareRollover(t, epoch, pparams)

	txn := s.db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		// Callbacks run in registration order, so this one precedes the
		// boundary's own.
		txn.AfterCommit(func() { rollbackAfterSlot(t, s, 74_199) })
		_, err := s.ls.processEpochRollover(
			context.Background(), txn, epoch, eras.ConwayEraDesc, pparams,
		)
		return err
	}))
	rec, err := loadPendingRatification(s.ls.ledgerDB(), nil)
	require.NoError(t, err)
	require.Nil(t, rec, "the rollback kept the removed boundary's record")
	s.ls.ratificationMu.Lock()
	job := s.ls.ratificationJob
	s.ls.ratificationMu.Unlock()
	require.Nil(
		t,
		job,
		"a job was published for a boundary the rollback removed",
	)
	require.NoError(t, s.ls.WaitEpochBoundaryJob(t.Context()))

	s.commitRollover(t, epoch, pparams, func(*LedgerState) {})
	s.ls.ratificationWG.Wait()
	require.NoError(t, s.ls.WaitEpochBoundaryJob(t.Context()))
}

// afterCommitRecorder holds the callbacks registered on a transaction that is
// never committed.
type afterCommitRecorder struct {
	ledgerdb.Txn
	callbacks []func()
}

func (r *afterCommitRecorder) AfterCommit(fn func()) {
	r.callbacks = append(r.callbacks, fn)
}

// A rollback transaction is built before a boundary publishes its job and
// commits after: the drop must apply to the job published in between.
func TestRollbackDropsJobPublishedBeforeItsCommit(t *testing.T) {
	t.Parallel()

	s := newGovDiffScenario(t)
	fxTip(t, s.ls, fxPoint(74_199))

	built := &afterCommitRecorder{}
	s.ls.discardPendingRatificationAfterSlot(built, 74_199)
	s.run(t, 1, func(*LedgerState) {})
	s.ls.ratificationWG.Wait()
	for _, fn := range built.callbacks {
		fn()
	}
	s.ls.ratificationMu.Lock()
	job := s.ls.ratificationJob
	s.ls.ratificationMu.Unlock()
	require.Nil(t, job, "the rollback left the removed boundary's job")
}
