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

package utxoset

import (
	"bytes"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// TestApplyUtxoChangesSucceedsWhenPruningFails requires a journal prune
// failure after a committed batch not to fail the commit: the ledger stops
// following a set whose commit reports an error.
func TestApplyUtxoChangesSucceedsWhenPruningFails(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Put an invalid journal floor in a real store. Advancing the tip
	// does not read the floor, but pruning must decode it before deleting.
	db, err := badger.Open(badger.DefaultOptions(dir).WithLogger(nil))
	require.NoError(t, err)
	writeErr := db.Update(func(txn *badger.Txn) error {
		return txn.Set([]byte("mjfloor"), []byte{1})
	})
	closeErr := db.Close()
	require.NoError(t, writeErr)
	require.NoError(t, closeErr)

	var logs bytes.Buffer
	cfg := Config{
		Dir:          dir,
		HistorySlots: 10,
		Logger:       slog.New(slog.NewTextHandler(&logs, nil)),
	}
	set, err := Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	set.UpdateAnchor(ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32)))
	require.NoError(t, applyCommits(set, pruneEvery))
	require.NoError(t, set.Close())
	require.Contains(t, logs.String(), "pruning the UTxO rollback journal failed")
	require.Contains(t, logs.String(), "malformed journal floor")

	reopened, err := Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	tip, ok, err := reopened.Tip()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(pruneEvery+10), tip.Slot)
}

// TestPruneKeepsTheImmutableTipReachable requires the stability-window prune
// not to raise the journal floor past the recorded immutable tip, which is
// older than the window here, so the set still opens a view of it.
func TestPruneKeepsTheImmutableTipReachable(t *testing.T) {
	t.Parallel()
	set, err := Open(Config{Dir: t.TempDir(), HistorySlots: 10})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	set.UpdateAnchor(ocommon.NewPoint(15, bytes.Repeat([]byte{1}, 32)))
	require.NoError(t, applyCommits(set, pruneEvery))
	v, err := set.AnchorView()
	require.NoError(t, err)
	v.Close()
}

// TestPruneWaitsForAnAnchor requires no prune while no immutable tip has
// been recorded.
func TestPruneWaitsForAnAnchor(t *testing.T) {
	t.Parallel()
	set, err := Open(Config{Dir: t.TempDir(), HistorySlots: 10})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	require.NoError(t, applyCommits(set, pruneEvery))
	reachable, err := set.JournalReaches(
		ocommon.NewPoint(11, bytes.Repeat([]byte{1}, 32)),
	)
	require.NoError(t, err)
	require.True(t, reachable, "the first commit must still be reachable")
}

// TestCommitPathNeedsNoLedgerLock stands a write lock in for the ledger's
// own, held across every commit as the ledger holds it while it runs a write
// transaction, and requires the commits, including a prune, to finish while
// a goroutine that needs the read lock, as the anchor updater does, is
// blocked behind it.
func TestCommitPathNeedsNoLedgerLock(t *testing.T) {
	t.Parallel()
	set, err := Open(Config{Dir: t.TempDir(), HistorySlots: 10})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	set.UpdateAnchor(ocommon.NewPoint(15, bytes.Repeat([]byte{1}, 32)))
	var ledgerMu sync.RWMutex
	updaterDone := make(chan struct{})
	func() {
		ledgerMu.Lock()
		defer ledgerMu.Unlock()
		go func() {
			defer close(updaterDone)
			ledgerMu.RLock()
			defer ledgerMu.RUnlock()
			set.UpdateAnchor(ocommon.NewPoint(20, bytes.Repeat([]byte{1}, 32)))
		}()
		committed := make(chan error, 1)
		go func() { committed <- applyCommits(set, pruneEvery) }()
		require.NoError(t, testutil.RequireReceive(
			t, committed, 20*time.Second, "commits blocked",
		))
		reachable, err := set.JournalReaches(
			ocommon.NewPoint(11, bytes.Repeat([]byte{1}, 32)),
		)
		require.NoError(t, err)
		require.False(t, reachable, "the prune must run while the updater waits")
	}()
	testutil.RequireReceive(t, updaterDone, 5*time.Second, "updater stuck")
}

// TestPruneKeepsWhatTheRetainerHolds requires the commit path to prune only to
// the floor the retainer returns, so a reader holding an older point can still
// open a view of it.
func TestPruneKeepsWhatTheRetainerHolds(t *testing.T) {
	t.Parallel()
	set, err := Open(Config{Dir: t.TempDir(), HistorySlots: 10})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	set.UpdateAnchor(
		ocommon.NewPoint(pruneEvery+10, bytes.Repeat([]byte{1}, 32)),
	)
	var offered uint64
	set.RetainJournalFrom(func(floor uint64) uint64 {
		offered = floor
		return 11
	})
	require.NoError(t, applyCommits(set, pruneEvery))
	require.Equal(t, uint64(pruneEvery), offered)
	reachable, err := set.JournalReaches(
		ocommon.NewPoint(11, bytes.Repeat([]byte{1}, 32)),
	)
	require.NoError(t, err)
	require.True(t, reachable, "the retained point must stay reachable")
}

func applyCommits(set *Set, n uint64) error {
	for slot := uint64(1); slot <= n; slot++ {
		tip := ocommon.NewPoint(slot+10, bytes.Repeat([]byte{1}, 32))
		if err := set.ApplyUtxoChanges(&tip, nil); err != nil {
			return err
		}
	}
	return nil
}
