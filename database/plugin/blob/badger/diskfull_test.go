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

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/diskspace"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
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
