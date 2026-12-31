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

package badger

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/diskspace"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	badgerdb "github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// newDiskTestStore opens a small on-disk store whose free space is read from
// free. Reports of a full disk arrive on the returned channel.
func newDiskTestStore(
	t *testing.T,
	free *atomic.Uint64,
) (*BlobStoreBadger, chan error) {
	t.Helper()
	reports := make(chan error, 8)
	store, err := New(
		WithDataDir(t.TempDir()),
		WithGc(false),
		WithMemTableSize(8<<20),
		WithValueLogFileSize(16<<20),
		WithBlockCacheSize(1<<20),
		WithOnDiskFull(func(err error) { reports <- err }),
		WithDeferOpen(),
	)
	require.NoError(t, err)
	store.availableBytes = func(string) (uint64, error) {
		return free.Load(), nil
	}
	require.NoError(t, store.Start())
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store, reports
}

func TestCommitRefusedBelowDiskReserve(t *testing.T) {
	t.Parallel()
	var free atomic.Uint64
	free.Store(math.MaxUint64)
	store, reports := newDiskTestStore(t, &free)

	set := func(key string) (types.Txn, error) {
		txn := store.NewTransaction(true)
		require.NoError(t, store.Set(txn, []byte(key), []byte("v")))
		return txn, txn.Commit()
	}
	_, err := set("before")
	require.NoError(t, err)

	free.Store(diskspace.Reserve(8<<20) - 1)
	txn, err := set("refused")
	require.ErrorIs(t, err, diskspace.ErrFull)
	require.NoError(t, txn.Rollback())
	require.ErrorIs(
		t,
		testutil.RequireReceive(t, reports, testutil.AsyncWait, "report"),
		diskspace.ErrFull,
	)

	// Freed space does not let writes resume during the shutdown.
	free.Store(math.MaxUint64)
	_, err = set("after")
	require.ErrorIs(t, err, diskspace.ErrFull)

	read := store.NewTransaction(false)
	defer read.Rollback() //nolint:errcheck
	for _, key := range []string{"refused", "after"} {
		_, err = store.Get(read, []byte(key))
		require.ErrorIs(t, err, types.ErrBlobKeyNotFound, key)
	}
	_, err = store.Get(read, []byte("before"))
	require.NoError(t, err)
	require.NoError(t, read.Commit(), "a transaction with no writes commits")
	require.Empty(t, reports, "the store reports a full disk once")
}

// A disk another writer fills, such as the metadata store's, stops the node
// even when the blob store has nothing to commit.
func TestIdleStoreReportsFullDisk(t *testing.T) {
	t.Parallel()
	var free atomic.Uint64
	_, reports := newDiskTestStore(t, &free)
	require.ErrorIs(
		t,
		testutil.RequireReceive(t, reports, testutil.AsyncWait, "report"),
		diskspace.ErrFull,
	)
}

func TestProviderForwardsDiskFullReport(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	host := hostplugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	t.Cleanup(func() { require.NoError(t, host.Stop(context.Background())) })
	var reported atomic.Bool
	store, err := hostplugin.Resolve[blob.BlobStore](
		t.Context(),
		host,
		hostplugin.CapabilityStorageBlob,
		"badger",
		map[string]any{"memTableSize": 8 << 20, "valueLogFileSize": 16 << 20},
		blob.ProviderDependencies{
			DataDir:    dir,
			OnDiskFull: func(error) { reported.Store(true) },
		},
	)
	require.NoError(t, err)
	badgerStore, ok := store.(*BlobStoreBadger)
	require.True(t, ok)
	require.NotNil(t, badgerStore.onDiskFull)
	badgerStore.onDiskFull(diskspace.ErrFull)
	require.True(t, reported.Load())
}

// A commit that waits on a reclaim checks the free space once the reclaim
// has finished writing, not before it waited.
func TestCommitChecksDiskAfterReclaimGate(t *testing.T) {
	t.Parallel()
	var free atomic.Uint64
	free.Store(math.MaxUint64)
	store, _ := newDiskTestStore(t, &free)

	txn := store.NewTransaction(true)
	require.NoError(t, store.Set(txn, []byte("waits"), []byte("v")))
	store.commitGate.Lock()
	done := make(chan error, 1)
	go func() { done <- txn.Commit() }()
	testutil.RequireNoReceive(t, done, 50*time.Millisecond, "commit")
	free.Store(0)
	store.commitGate.Unlock()
	require.ErrorIs(
		t,
		testutil.RequireReceive(t, done, testutil.AsyncWait, "commit"),
		diskspace.ErrFull,
	)
	require.NoError(t, txn.Rollback())
}

// newGcDiskTestStore opens a store whose value-log GC is driven by the test
// and whose free space is read from free.
func newGcDiskTestStore(
	t *testing.T,
	free *atomic.Uint64,
) *BlobStoreBadger {
	t.Helper()
	store, err := New(
		WithDataDir(t.TempDir()),
		WithGc(false),
		WithMemTableSize(8<<20),
		WithValueLogFileSize(16<<20),
		WithBlockCacheSize(1<<20),
	)
	require.NoError(t, err)
	store.availableBytes = func(string) (uint64, error) {
		return free.Load(), nil
	}
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

// runGcTicks delivers ticks to blobGc one at a time and returns once the
// loop has handled them all. The tick channel is unbuffered, so each send
// after the first completes only when the previous tick has been handled.
func runGcTicks(t *testing.T, store *BlobStoreBadger, ticks int) {
	t.Helper()
	tickCh := make(chan time.Time)
	stop := make(chan struct{})
	store.gcWg.Add(1)
	go store.blobGc(tickCh, stop)
	for range ticks + 1 {
		tickCh <- time.Time{}
	}
	close(stop)
	store.gcWg.Wait()
}

func TestValueLogGcSkippedBelowDiskReserve(t *testing.T) {
	t.Parallel()
	var free atomic.Uint64
	free.Store(diskspace.Reserve(8<<20) - 1)
	store := newGcDiskTestStore(t, &free)
	var runs atomic.Int32
	store.runValueLogGC = func(float64) error {
		runs.Add(1)
		return badgerdb.ErrNoRewrite
	}
	runGcTicks(t, store, 1)
	require.Zero(t, runs.Load(), "a value-log rewrite ran below the reserve")
}

// A rewrite that leaves the disk below the reserve ends the cycle instead of
// starting another rewrite.
func TestValueLogGcStopsRewritingBelowDiskReserve(t *testing.T) {
	t.Parallel()
	var free atomic.Uint64
	free.Store(math.MaxUint64)
	store := newGcDiskTestStore(t, &free)
	var runs atomic.Int32
	store.runValueLogGC = func(float64) error {
		// Two more rewrites would succeed; the cycle must not start them.
		if runs.Add(1) > 2 {
			return badgerdb.ErrNoRewrite
		}
		free.Store(0)
		return nil
	}
	runGcTicks(t, store, 1)
	require.Equal(t, int32(1), runs.Load())
}

func TestReclaimSpaceRefusedBelowDiskReserve(t *testing.T) {
	t.Parallel()
	store := newReclaimStore(t)
	replaceBodies(t, store)
	store.availableBytes = func(string) (uint64, error) { return 0, nil }

	require.ErrorIs(t, store.ReclaimSpace(), diskspace.ErrFull)
	require.Equal(
		t, reclaimBodies*reclaimBodySize, supersededBytes(t, store),
		"a refused reclaim must not compact the store",
	)
}

// A rewrite of the whole tree needs room for the copy on top of the reserve.
// Without it the rewrite is skipped and retried later, and the store keeps
// writing.
func TestReclaimSpaceSkipsRewriteWithoutRoomForIt(t *testing.T) {
	t.Parallel()
	store := newReclaimStore(t)
	bottomBodies(t, store)
	for start := 0; start < reclaimBodies; start += 100 {
		txn := store.NewTransaction(true)
		for i := start; i < start+100; i++ {
			require.NoError(t, store.Set(txn, reclaimKey(i), []byte("marker")))
		}
		require.NoError(t, txn.Commit())
	}
	var free atomic.Uint64
	free.Store(diskspace.Reserve(store.memTableSize) + 1)
	store.availableBytes = func(string) (uint64, error) {
		return free.Load(), nil
	}

	err := store.ReclaimSpace()
	require.Error(t, err)
	require.NotErrorIs(t, err, diskspace.ErrFull)
	require.Equal(
		t, reclaimBodies*reclaimBodySize, staleBytes(t, store),
		"the rewrite ran without room for it",
	)
	require.NoError(t, store.checkDiskSpace(), "the store stopped writing")

	free.Store(math.MaxUint64)
	require.NoError(t, store.ReclaimSpace())
	require.Zero(t, staleBytes(t, store), "the skipped rewrite was not retried")
}
