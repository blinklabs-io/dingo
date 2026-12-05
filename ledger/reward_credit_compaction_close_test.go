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
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

type observedRewardCreditStore struct {
	ledgerdb.LedgerDB
	beforeRead func() error
}

func (s observedRewardCreditStore) GetPendingRewardCreditRounds(txn ledgerdb.Txn) ([]models.RewardCreditRound, error) {
	if err := s.beforeRead(); err != nil {
		return nil, err
	}
	return s.LedgerDB.GetPendingRewardCreditRounds(txn)
}

// The reward credit compaction job reads the LedgerDB set from a goroutine of
// its own, and the set's store panics on a read after it is closed. The
// ledger's Close waits for the job, but a set can be closed under a ledger
// that was not: closing the set must then wait for the job's read, and a job
// that starts afterwards must not read at all.
func TestClosingTheSetWaitsForARewardCreditCompactionInFlight(t *testing.T) {
	t.Parallel()
	f := newRollbackCrashFixture(t)
	ls := f.ls

	entered := make(chan struct{})
	proceed := make(chan struct{})
	abandon := make(chan struct{})
	var reads atomic.Int32
	ls.ldb = observedRewardCreditStore{
		LedgerDB: ls.ledgerDB(),
		beforeRead: func() error {
			if reads.Add(1) != 1 {
				return errors.New("compaction attempted a second read")
			}
			close(entered)
			select {
			case <-proceed:
				return nil
			case <-abandon:
				return errors.New("compaction read abandoned")
			}
		},
	}
	// Registered after the fixture's cleanups, so a failing test ends the
	// parked job before the ledger's Close waits for it.
	t.Cleanup(func() { close(abandon) })

	ls.queueRewardCreditCompaction(context.Background())
	testutil.RequireReceive(t, entered, 5*time.Second,
		"the compaction job did not start")

	closed := make(chan error, 1)
	go func() { closed <- f.closeSet() }()
	testutil.RequireNoReceive(t, closed, 200*time.Millisecond,
		"the set closed under a compaction job that had yet to read it")

	close(proceed)
	require.NoError(t, testutil.RequireReceive(t, closed, 10*time.Second,
		"the set did not close once the compaction job had read it"))

	// The ledger is still open, so a job can be queued against the closed
	// set. It must end without reading it.
	ls.queueRewardCreditCompaction(context.Background())
	done := make(chan struct{})
	go func() {
		ls.rewardCreditCompactionWG.Wait()
		close(done)
	}()
	testutil.RequireReceive(t, done, 10*time.Second,
		"a compaction job queued after the set closed did not end")
	require.Equal(t, int32(1), reads.Load(), "the closed set must never be read")
}
