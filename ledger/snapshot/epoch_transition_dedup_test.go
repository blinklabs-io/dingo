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

package snapshot

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/event"
	"github.com/stretchr/testify/require"
)

// countingPruneDB records reward-state prunes and fails the first failures.
type countingPruneDB struct {
	ledgerdb.LedgerDB
	calls    atomic.Int64
	failures atomic.Int64
}

func (d *countingPruneDB) DeleteRewardStateBeforeEpoch(
	ctx context.Context,
	epoch uint64,
	txn ledgerdb.Txn,
) error {
	d.calls.Add(1)
	if d.failures.Add(-1) >= 0 {
		return errors.New("injected prune failure")
	}
	return d.LedgerDB.DeleteRewardStateBeforeEpoch(ctx, epoch, txn)
}

func newCountingPruneManager(t *testing.T, failures int64) (*Manager, *countingPruneDB) {
	t.Helper()
	db := &countingPruneDB{LedgerDB: dbadapter.New(setupTestDB(t))}
	db.failures.Store(failures)
	return NewManager(db, event.NewEventBus(nil, nil), nil), db
}

func TestHandleEpochTransitionDuplicateNotificationPrunesOnce(t *testing.T) {
	t.Parallel()
	mgr, db := newCountingPruneManager(t, 0)
	ctx := context.Background()
	slotEvt := event.EpochTransitionEvent{PreviousEpoch: 674, NewEpoch: 675}
	blockEvt := slotEvt
	blockEvt.EpochNonce = []byte{1}

	require.NoError(t, mgr.handleEpochTransition(ctx, slotEvt))
	require.NoError(t, mgr.handleEpochTransition(ctx, blockEvt))
	require.EqualValues(t, 1, db.calls.Load(),
		"the block-based notification repeated the prune for the same epoch")

	require.NoError(t, mgr.handleEpochTransition(ctx,
		event.EpochTransitionEvent{PreviousEpoch: 675, NewEpoch: 676}))
	require.EqualValues(t, 2, db.calls.Load(),
		"the next epoch must still be pruned")
}

func TestHandleEpochTransitionRetriesFailedCleanup(t *testing.T) {
	t.Parallel()
	mgr, db := newCountingPruneManager(t, 1)
	ctx := context.Background()
	evt := event.EpochTransitionEvent{PreviousEpoch: 674, NewEpoch: 675}

	require.Error(t, mgr.handleEpochTransition(ctx, evt))
	require.NoError(t, mgr.handleEpochTransition(ctx, evt))
	require.EqualValues(t, 2, db.calls.Load(),
		"a failed cleanup must be retried by the next notification")

	require.NoError(t, mgr.handleEpochTransition(ctx, evt))
	require.EqualValues(t, 2, db.calls.Load(),
		"a completed cleanup must not repeat")
}
