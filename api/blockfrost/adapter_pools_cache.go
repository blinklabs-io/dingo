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
	"slices"
	"sync"
)

// tipCacheKey identifies the chain state a cached value was computed at. A
// block applied or rolled back moves the IndexerDB's tip in the same
// transaction as its row changes, so a value read from one snapshot stays
// valid until the tip moves. The hash tells a block on another fork at the
// same slot apart.
//
// Writers outside block application change rows without moving the tip:
// historical backfill, which replays certificates over imported accounts,
// restores them at the snapshot anchor and rebuilds the live stake aggregates,
// and the catch-up import's reconciliation, which deactivates stale accounts
// and retires stale pools. A value cached while one of them runs can lag its
// writes until the next block moves the tip.
type tipCacheKey struct {
	slot uint64
	hash string
}

// tipCache holds a value derived from the chain state for the latest tip it
// served. Concurrent requests at one tip share a single computation and later
// ones reuse its result; a request at any other tip recomputes, so a value is
// never served for a state it was not read from. The zero value is ready to
// use.
type tipCache[T any] struct {
	mu      sync.Mutex
	valid   bool
	key     tipCacheKey
	value   T
	loading chan struct{}
	// onWait is a test hook, nil in production. It is called, without mu
	// held, just before a caller parks on an in-flight load, so a test can
	// observe the parked waiter instead of inferring it from goroutine
	// stacks.
	onWait func()
}

// get returns the value for key, calling load when no value for key is
// cached. load must compute the value from the snapshot whose stored tip is
// key. A caller that finds a load in flight waits for it, or for ctx, and then
// rechecks the cache; a failed or panicking load is not cached and releases
// the waiters. The cache keeps the value load returns, so a caller must not
// modify what get returns.
func (c *tipCache[T]) get(
	ctx context.Context,
	key tipCacheKey,
	load func() (T, error),
) (T, error) {
	for {
		c.mu.Lock()
		if c.valid && c.key == key {
			value := c.value
			c.mu.Unlock()
			return value, nil
		}
		if wait := c.loading; wait != nil {
			onWait := c.onWait
			c.mu.Unlock()
			if onWait != nil {
				onWait()
			}
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				var zero T
				return zero, ctx.Err()
			}
		}
		done := make(chan struct{})
		c.loading = done
		c.mu.Unlock()

		return c.run(key, done, load)
	}
}

// run executes load and releases the in-flight slot in a defer, so a panic in
// load cannot leave later callers waiting on a channel nothing will close.
func (c *tipCache[T]) run(
	key tipCacheKey,
	done chan struct{},
	load func() (T, error),
) (T, error) {
	var (
		value    T
		err      error
		returned bool
	)
	defer func() {
		c.mu.Lock()
		if returned && err == nil {
			c.valid, c.key, c.value = true, key, value
		}
		c.loading = nil
		c.mu.Unlock()
		close(done)
	}()
	value, err = load()
	returned = true
	return value, err
}

// activePoolCache holds the ordered active pool key hashes for the latest tip
// it served. Computing them ranks every pool registration and retirement
// certificate ever recorded.
type activePoolCache struct {
	tipCache[[][]byte]
}

// get is tipCache.get returning a copy of the list, which the caller may
// reorder.
func (c *activePoolCache) get(
	ctx context.Context,
	key tipCacheKey,
	load func() ([][]byte, error),
) ([][]byte, error) {
	hashes, err := c.tipCache.get(ctx, key, load)
	return slices.Clone(hashes), err
}
