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

package ouroboros

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosfetch "github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	"github.com/stretchr/testify/require"
)

// guardWaitContext calls onWait when its Done channel is read. lockUntil reads
// it only after finding the guard held, so the call marks the point where the
// fetch is waiting.
type guardWaitContext struct {
	context.Context
	onWait func()
}

func (c guardWaitContext) Done() <-chan struct{} {
	c.onWait()
	return c.Context.Done()
}

// cacheCompleteLeiosEndorserBlock seeds point as a complete, slot-verified
// endorser block with no transactions, so a fetch that obtains the guard
// finishes from the cache without touching the network.
func cacheCompleteLeiosEndorserBlock(o *Ouroboros, point ocommon.Point) {
	o.leiosEndorserBlocks[leiosBlockKey(point.Slot, point.Hash)] = &leiosEndorserBlockData{
		point:        point,
		blockRaw:     []byte{0x80},
		txCount:      0,
		slotVerified: true,
		insertedAt:   time.Now(),
	}
}

// TestFetchEndorserBlockRequiredWaitsForBusyConnection is the single
// leios-fetch connection case. Another fetch holds the connection's guard; a
// required fetch (the certified closure block application is blocked on) must
// wait for it and complete, instead of failing busy at once.
func TestFetchEndorserBlockRequiredWaitsForBusyConnection(t *testing.T) {
	t.Parallel()
	cm, peers := newLeiosBackfillSelectorPeers(t, "only")
	o := newOuroboros(OuroborosConfig{ConnManager: cm})
	point := ocommon.NewPoint(300, []byte{3, 0})
	cacheCompleteLeiosEndorserBlock(o, point)
	offerLeiosClosureForTest(t, o, point, peers[0].Id())
	g := o.leiosFetchGuardFor(peers[0].Id())
	g.mu.Lock()
	// The holder releases the guard only once the fetch is waiting for it.
	waited := false
	release := sync.OnceFunc(func() {
		waited = true
		g.mu.Unlock()
	})
	fetch := func(
		ctx context.Context,
		connId ouroboros.ConnectionId,
		client *oleiosfetch.Client,
		point ocommon.Point,
		deadline time.Time,
	) error {
		if leiosFetchWaitsForGuard(ctx) {
			ctx = guardWaitContext{Context: ctx, onWait: release}
		}
		return o.fetchEndorserBlockOnConn(ctx, connId, client, point, deadline)
	}

	ctx, cancel := context.WithTimeout(
		ledger.WithRequiredEndorserBlockFetch(t.Context()),
		30*time.Second,
	)
	defer cancel()
	err := o.fetchEndorserBlockWithCandidates(
		ctx,
		point.Slot,
		point.Hash,
		[]ouroboros.ConnectionId{peers[0].Id()},
		cm.GetConnectionById,
		fetch,
	)
	require.NoError(t, err)
	require.True(t, waited,
		"the required fetch must have waited for the guard")
	require.True(t, g.mu.TryLock(), "the waiter must release the guard")
	g.mu.Unlock()
	require.Zero(t, g.consecutiveFailures.Load(),
		"waiting for a busy connection is not a peer failure")
}

// TestFetchEndorserBlockBackgroundSkipsBusyConnection keeps the background
// prefetch behaviour: without the required marker a busy connection is
// skipped at once so the prefetch does not queue ahead of a required fetch.
func TestFetchEndorserBlockBackgroundSkipsBusyConnection(t *testing.T) {
	t.Parallel()
	cm, peers := newLeiosBackfillSelectorPeers(t, "only")
	o := newOuroboros(OuroborosConfig{ConnManager: cm})
	point := ocommon.NewPoint(301, []byte{3, 1})
	cacheCompleteLeiosEndorserBlock(o, point)
	offerLeiosClosureForTest(t, o, point, peers[0].Id())
	g := o.leiosFetchGuardFor(peers[0].Id())
	g.mu.Lock()
	defer g.mu.Unlock()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// A fetch that waits for the guard reads Done; ending the wait there makes
	// that mistake fail at once instead of at the attempt deadline.
	var waited atomic.Bool
	fetch := func(
		ctx context.Context,
		connId ouroboros.ConnectionId,
		client *oleiosfetch.Client,
		point ocommon.Point,
		deadline time.Time,
	) error {
		ctx = guardWaitContext{Context: ctx, onWait: func() {
			waited.Store(true)
			cancel()
		}}
		return o.fetchEndorserBlockOnConn(ctx, connId, client, point, deadline)
	}
	err := o.fetchEndorserBlockWithCandidates(
		ctx,
		point.Slot,
		point.Hash,
		[]ouroboros.ConnectionId{peers[0].Id()},
		cm.GetConnectionById,
		fetch,
	)
	require.ErrorIs(t, err, errLeiosBackfillConnBusy)
	require.False(t, waited.Load(),
		"a background fetch must not wait for a busy connection")
}

// TestFetchEndorserBlockRequiredWaitCancels verifies that a required fetch
// waiting for a busy connection returns when its context is cancelled, does
// not cool the connection down, and does not leave the guard held once the
// holder releases it.
func TestFetchEndorserBlockRequiredWaitCancels(t *testing.T) {
	t.Parallel()
	cm, peers := newLeiosBackfillSelectorPeers(t, "only")
	o := newOuroboros(OuroborosConfig{ConnManager: cm})
	point := ocommon.NewPoint(302, []byte{3, 2})
	cacheCompleteLeiosEndorserBlock(o, point)
	offerLeiosClosureForTest(t, o, point, peers[0].Id())
	g := o.leiosFetchGuardFor(peers[0].Id())
	released := make(chan struct{})
	g.abandonedWaitReleased = func() { close(released) }
	g.mu.Lock()
	held := true
	defer func() {
		if held {
			g.mu.Unlock()
		}
	}()

	waiting := make(chan struct{})
	markWaiting := sync.OnceFunc(func() { close(waiting) })
	fetch := func(
		ctx context.Context,
		connId ouroboros.ConnectionId,
		client *oleiosfetch.Client,
		point ocommon.Point,
		deadline time.Time,
	) error {
		if leiosFetchWaitsForGuard(ctx) {
			ctx = guardWaitContext{Context: ctx, onWait: markWaiting}
		}
		return o.fetchEndorserBlockOnConn(ctx, connId, client, point, deadline)
	}
	ctx, cancel := context.WithCancel(
		ledger.WithRequiredEndorserBlockFetch(t.Context()),
	)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- o.fetchEndorserBlockWithCandidates(
			ctx,
			point.Slot,
			point.Hash,
			[]ouroboros.ConnectionId{peers[0].Id()},
			cm.GetConnectionById,
			fetch,
		)
	}()
	select {
	case <-waiting:
	case err := <-errCh:
		t.Fatalf("the required fetch returned without waiting: %v", err)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("the required fetch did not wait for the guard")
	}
	cancel()
	err := testutil.RequireReceive(
		t,
		errCh,
		testutil.AsyncWait,
		"a cancelled wait must return",
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, g.consecutiveFailures.Load())
	require.False(t, g.inCooldown(time.Now()))

	held = false
	g.mu.Unlock()
	testutil.RequireReceive(
		t, released, testutil.AsyncWait,
		"the abandoned wait did not take and release the guard",
	)
	require.True(t, g.mu.TryLock(),
		"an abandoned wait must not leave the guard held")
	g.mu.Unlock()
}

// TestLeiosFetchGuardLockUntilDeadline verifies the wait is bounded by the
// attempt deadline as well as ctx: a guard still held when the deadline
// passes yields a busy error without the guard being taken.
func TestLeiosFetchGuardLockUntilDeadline(t *testing.T) {
	t.Parallel()
	g := &leiosFetchGuard{}
	released := make(chan struct{})
	g.abandonedWaitReleased = func() { close(released) }
	g.mu.Lock()
	// The guard stays held, so only the already-passed deadline can end the
	// wait.
	errCh := make(chan error, 1)
	go func() { errCh <- g.lockUntil(t.Context(), time.Now()) }()
	err := testutil.RequireReceive(
		t, errCh, testutil.AsyncWait, "the expired wait did not return",
	)
	require.ErrorIs(t, err, errLeiosBackfillConnBusy)
	g.mu.Unlock()
	testutil.RequireReceive(
		t, released, testutil.AsyncWait,
		"the expired wait did not take and release the guard",
	)
	require.True(t, g.mu.TryLock(),
		"an expired wait must not leave the guard held")
	g.mu.Unlock()
}
