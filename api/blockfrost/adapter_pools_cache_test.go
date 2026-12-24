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

package blockfrost

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestActivePoolCacheLoadsOncePerTip(t *testing.T) {
	t.Parallel()
	var cache activePoolCache
	var loads atomic.Int32
	load := func() ([][]byte, error) {
		loads.Add(1)
		return [][]byte{{1}, {2}}, nil
	}
	tipA := tipCacheKey{slot: 10, hash: "a"}

	first, err := cache.get(context.Background(), tipA, load)
	require.NoError(t, err)
	// A caller reorders its copy; the cached list must not follow.
	first[0], first[1] = first[1], first[0]
	second, err := cache.get(context.Background(), tipA, load)
	require.NoError(t, err)
	require.Equal(t, [][]byte{{1}, {2}}, second)
	require.Equal(t, int32(1), loads.Load())

	// A rollback to the same slot on another block is another tip.
	_, err = cache.get(
		context.Background(), tipCacheKey{slot: 10, hash: "b"}, load,
	)
	require.NoError(t, err)
	require.Equal(t, int32(2), loads.Load())
}

func TestActivePoolCacheDoesNotCacheFailure(t *testing.T) {
	t.Parallel()
	var cache activePoolCache
	key := tipCacheKey{slot: 1, hash: "a"}
	boom := errors.New("boom")
	_, err := cache.get(context.Background(), key, func() ([][]byte, error) {
		return nil, boom
	})
	require.ErrorIs(t, err, boom)
	got, err := cache.get(context.Background(), key, func() ([][]byte, error) {
		return [][]byte{{9}}, nil
	})
	require.NoError(t, err)
	require.Equal(t, [][]byte{{9}}, got)
}

// TestActivePoolCacheSharesConcurrentLoad covers requests arriving at one tip
// while the list is being computed: they wait for that computation rather
// than start their own, and a waiter whose context ends stops waiting.
func TestActivePoolCacheSharesConcurrentLoad(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var cache activePoolCache
		key := tipCacheKey{slot: 1, hash: "a"}
		var loads atomic.Int32
		release := make(chan struct{})
		releaseLoad := sync.OnceFunc(func() { close(release) })
		defer releaseLoad()
		load := func() ([][]byte, error) {
			loads.Add(1)
			<-release
			return [][]byte{{1}}, nil
		}

		type result struct {
			hashes [][]byte
			err    error
		}
		results := make(chan result, 3)
		fetch := func(ctx context.Context) {
			hashes, err := cache.get(ctx, key, load)
			results <- result{hashes, err}
		}
		go fetch(t.Context())
		synctest.Wait()
		require.Equal(t, int32(1), loads.Load(), "load started")

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go fetch(ctx)
		go fetch(t.Context())
		synctest.Wait()
		require.Empty(t, results, "both callers wait on the in-flight load")
		require.Equal(t, int32(1), loads.Load(), "callers share the load")

		cancel()
		synctest.Wait()
		require.Len(t, results, 1, "cancellation releases one waiter")
		require.ErrorIs(t, (<-results).err, context.Canceled)

		releaseLoad()
		synctest.Wait()
		require.Equal(t, int32(1), loads.Load())
		require.Len(t, results, 2)
		for range 2 {
			got := <-results
			require.NoError(t, got.err)
			require.Equal(t, [][]byte{{1}}, got.hashes)
		}
	})
}

func TestActivePoolCachePanicReleasesWaiters(t *testing.T) {
	t.Parallel()
	var cache activePoolCache
	key := tipCacheKey{slot: 1, hash: "a"}
	require.Panics(t, func() {
		_, _ = cache.get(context.Background(), key,
			func() ([][]byte, error) { panic("boom") })
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := cache.get(ctx, key, func() ([][]byte, error) {
		return [][]byte{{3}}, nil
	})
	require.NoError(t, err)
	require.Equal(t, [][]byte{{3}}, got)
}

// TestPoolsListCachesUnderSnapshotTip covers the cache key: it is the tip
// stored in the snapshot the list was read from, not the in-memory ledger
// tip. A tip that moved and returned to its old slot and hash while a list
// was being read would otherwise file the discarded fork's list under the
// restored tip.
func TestPoolsListCachesUnderSnapshotTip(t *testing.T) {
	t.Parallel()
	adapter, _, db := newDBBackedAdapter(t)
	require.NoError(t, db.Metadata().SetEpoch(
		0, 0, nil, nil, nil, nil, 6, 1, 1000, nil,
	))
	stored := ochainsync.Tip{
		Point:       ocommon.NewPoint(50, []byte("snapshot-tip-hash-0000000000")),
		BlockNumber: 5,
	}
	setIndexerTip(t, adapter, stored)
	require.NotEqual(t, stored.Point, adapter.ledgerState.Tip().Point)

	_, _, err := adapter.PoolsList(t.Context(), PaginationParams{Count: 1, Page: 1})
	require.NoError(t, err)

	adapter.activePools.mu.Lock()
	defer adapter.activePools.mu.Unlock()
	require.True(t, adapter.activePools.valid)
	require.Equal(
		t,
		tipCacheKey{slot: 50, hash: string(stored.Point.Hash)},
		adapter.activePools.key,
	)
}
