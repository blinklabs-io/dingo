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

package badgerutxo_test

import (
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// TestSnapshotReadsTheStoreAsOfTheCall requires a snapshot to answer from the
// state at its creation: a later apply is invisible to it, visible to the
// store, and a second snapshot sees it.
func TestSnapshotReadsTheStoreAsOfTheCall(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	bootstrap(t, s, point(10, 1), out(1, 0), out(2, 0))

	snap, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { _ = snap.Close() })

	_, err = s.Apply(
		point(11, 2),
		[]badgerutxo.Output{out(3, 0)},
		[]badgerutxo.Ref{ref(1, 0)},
	)
	require.NoError(t, err)

	requireLive(t, snap, true, ref(1, 0))
	requireLive(t, snap, false, ref(3, 0))
	requireLive(t, s, false, ref(1, 0))
	requireLive(t, s, true, ref(3, 0))
	n, err := snap.Count()
	require.NoError(t, err)
	require.Equal(t, uint64(2), n, "the snapshot's count is as of the call")
	tip, _, err := snap.Tip()
	require.NoError(t, err)
	require.Equal(t, uint64(10), tip.Slot)

	later, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { _ = later.Close() })
	requireLive(t, later, true, ref(3, 0))
}

// TestSnapshotRefusesWrites requires a write through a snapshot to fail and
// leave the store untouched.
func TestSnapshotRefusesWrites(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	bootstrap(t, s, point(10, 1), out(1, 0))
	snap, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { _ = snap.Close() })

	_, err = snap.Apply(point(11, 2), []badgerutxo.Output{out(3, 0)}, nil)
	require.ErrorIs(t, err, badgerutxo.ErrSnapshotReadOnly)
	err = snap.LoadNonces(nil)
	require.ErrorIs(t, err, badgerutxo.ErrSnapshotReadOnly)
	_, err = snap.Snapshot()
	require.ErrorIs(t, err, badgerutxo.ErrSnapshotReadOnly)
	requireLive(t, s, false, ref(3, 0))
	tip, _, err := s.Tip()
	require.NoError(t, err)
	require.Equal(t, uint64(10), tip.Slot)
}

// TestSnapshotReleaseKeepsTheStoreOpen requires closing a snapshot to end its
// reads with ErrSnapshotReleased and leave the database serving, and a second
// close to do nothing.
func TestSnapshotReleaseKeepsTheStoreOpen(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	bootstrap(t, s, point(10, 1), out(1, 0))
	snap, err := s.Snapshot()
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.NoError(t, snap.Close())

	_, _, err = snap.Get(ref(1, 0))
	require.ErrorIs(t, err, badgerutxo.ErrSnapshotReleased)
	requireLive(t, s, true, ref(1, 0))
}

// TestSnapshotReleaseWaitsForReadsInFlight requires Close to wait for a read
// iterating the snapshot, so a concurrent release cannot discard the
// transaction under it.
func TestSnapshotReleaseWaitsForReadsInFlight(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	bootstrap(t, s, point(10, 1), out(1, 0), out(2, 0), out(3, 0))
	snap, err := s.Snapshot()
	require.NoError(t, err)

	inRead := make(chan struct{})
	finish := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	var readErr error
	var seen int
	go func() {
		defer wg.Done()
		readErr = snap.Each(func(badgerutxo.Output) error {
			if seen == 0 {
				close(inRead)
				<-finish
			}
			seen++
			return nil
		})
	}()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(finish) }) }
	defer release()
	waiting := make(chan struct{})
	var waitOnce sync.Once
	snap.OnReleaseWaitForTest(func() { waitOnce.Do(func() { close(waiting) }) })
	<-inRead
	// Badger panics when a transaction is discarded under an open iterator;
	// the panic is carried back so it fails the assertion below.
	closed := make(chan any, 1)
	go func() {
		defer func() { closed <- recover() }()
		_ = snap.Close()
	}()
	// Close either reaches its wait for the read, or returns without one.
	select {
	case <-waiting:
	case p := <-closed:
		t.Fatalf(
			"Close returned while a read was iterating the snapshot: %v",
			p,
		)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("Close neither waited for the read nor returned")
	}
	release()
	require.Nil(
		t,
		testutil.RequireReceive(
			t,
			closed,
			testutil.AsyncWait,
			"Close after the read ended",
		),
	)
	wg.Wait()
	require.NoError(t, readErr)
	require.Equal(t, 3, seen)
}

func TestSnapshotHistoricalViewPreservesItsParent(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	bootstrap(t, s, point(10, 1), out(1, 0))
	_, err := s.Apply(point(11, 2), []badgerutxo.Output{out(2, 0)}, nil)
	require.NoError(t, err)
	snap, err := s.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { _ = snap.Close() })
	_, err = s.Apply(point(12, 3), nil, []badgerutxo.Ref{ref(1, 0)})
	require.NoError(t, err)

	view, err := snap.AsOf(point(10, 1))
	require.NoError(t, err)
	t.Cleanup(view.Close)
	_, live, err := view.Get(ref(1, 0))
	require.NoError(t, err)
	require.True(t, live)
	_, live, err = view.Get(ref(2, 0))
	require.NoError(t, err)
	require.False(t, live)
	view.Close()
	view.Close()
	requireLive(t, snap, true, ref(1, 0))
	requireLive(t, snap, true, ref(2, 0))
	requireLive(t, s, false, ref(1, 0))

	_, err = snap.AsOf(point(11, 99))
	require.ErrorIs(t, err, badgerutxo.ErrPointNotInJournal)
	held, err := snap.AsOf(point(10, 1))
	require.NoError(t, err)
	t.Cleanup(held.Close)
	waiting := make(chan struct{})
	var waitOnce sync.Once
	snap.OnReleaseWaitForTest(func() { waitOnce.Do(func() { close(waiting) }) })
	closed := make(chan error, 1)
	go func() { closed <- snap.Close() }()
	select {
	case <-waiting:
	case <-closed:
		t.Fatal(
			"parent closed while a historical view still held its transaction",
		)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("parent neither waited for the historical view nor closed")
	}
	_, _, err = snap.Get(ref(1, 0))
	require.ErrorIs(t, err, badgerutxo.ErrSnapshotReleased)
	_, live, err = held.Get(ref(1, 0))
	require.NoError(t, err)
	require.True(t, live)
	held.Close()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("historical view retained its parent after release or failure")
	}
	_, err = snap.AsOf(point(10, 1))
	require.ErrorIs(t, err, badgerutxo.ErrSnapshotReleased)
}

// TestCheckpointableSnapshotRefusesAnUnrestorableSet requires a snapshot for
// export to refuse a set carrying a failure mark or an interrupted
// ledger-state import, and to serve a clean one.
func TestCheckpointableSnapshotRefusesAnUnrestorableSet(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	bootstrap(t, s, point(10, 1), out(1, 0))

	clean, err := s.CheckpointableSnapshot()
	require.NoError(t, err)
	requireLive(t, clean, true, ref(1, 0))
	require.NoError(t, clean.Close())

	require.NoError(t, s.BootstrapImportCatchUp(
		point(12, 2),
		func(put func(badgerutxo.Output) error) error {
			return put(out(2, 0))
		},
	))
	_, err = s.CheckpointableSnapshot()
	require.ErrorIs(t, err, badgerutxo.ErrNotCheckpointable)
	require.ErrorContains(t, err, "import")
	require.NoError(t, s.EndImport())

	require.NoError(t, s.MarkFailed(11))
	_, err = s.CheckpointableSnapshot()
	require.ErrorIs(t, err, badgerutxo.ErrNotCheckpointable)
	// Snapshot keeps serving a set with a failure mark.
	plain, err := s.Snapshot()
	require.NoError(t, err)
	require.NoError(t, plain.Close())
}

func TestSnapshotVersion(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	id, _ := s.SnapshotVersion()
	require.Nil(t, id)
	bootstrap(t, s, point(10, 1), out(1, 0))
	version := func() (*byte, uint64) {
		v, err := s.Snapshot()
		require.NoError(t, err)
		id, ts := v.SnapshotVersion()
		require.NotNil(t, id)
		require.NoError(t, v.Close())
		released, _ := v.SnapshotVersion()
		require.Nil(t, released)
		return id, ts
	}
	first, ts := version()
	again, at := version()
	require.Same(t, first, again)
	require.Equal(t, ts, at)
	_, err := s.Apply(point(11, 2), []badgerutxo.Output{out(2, 0)}, nil)
	require.NoError(t, err)
	same, later := version()
	require.Same(t, first, same)
	require.Greater(t, later, at)
	require.NoError(t, s.Reset())
	bootstrap(t, s, point(10, 1), out(3, 0))
	other, _ := version()
	require.NotSame(t, first, other)
}
