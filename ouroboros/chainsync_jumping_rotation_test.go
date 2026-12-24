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

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func (h *csjHarness) closeConn(connId ouroboros.ConnectionId) {
	h.o.HandleConnClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType,
		connmanager.ConnectionClosedEvent{ConnectionId: connId},
	))
}

// An objector refused every jump, so it is on another chain or behind the
// dynamo, and it holds no ingress slot. Its opening rollback can nevertheless
// make it the selector's best peer while jumpers have no streamed frontier. An
// agreed jumper vouched for the dynamo's fragment, so it replaces a departed
// dynamo ahead of the objector.
func TestChainsyncJumpingRotationPrefersAgreedJumperOverObjector(t *testing.T) {
	t.Parallel()
	h := newCsjHarness(t, true)
	dynamo := h.addPeer("dynamo", 100)
	h.promote(dynamo)
	dynamo.requireStreams(t, "dynamo")
	h.fragment.Store(10)
	agreed := h.addPeer("agreed", 100)
	h.promote(agreed)
	agreed.requireJump(t, "agreed jumper jump")
	h.requireAgreement(agreed.connId, dynamo.connId, csjPoint(10))
	objector := h.addPeer("objector", 0)
	h.promote(objector)
	objector.requireJump(t, "refused jump")
	require.Equal(
		t,
		objector.connId,
		testutil.RequireReceive(t, h.rejections, 5*time.Second, "rejection"),
	)
	objector.requireStreams(t, "objector")
	h.o.csj.cfg.BestPeer = func() *ouroboros.ConnectionId {
		return &objector.connId
	}

	h.closeConn(dynamo.connId)

	require.True(
		t,
		h.o.csjIsDynamo(agreed.connId),
		"the agreed jumper must replace the dynamo, not the objector",
	)
	require.False(t, h.o.csjIsDynamo(objector.connId))
	agreed.requireStreams(t, "new dynamo")
	observer, tracked := h.o.chainsyncState.ClientObservabilityOnly(
		agreed.connId,
	)
	require.True(t, tracked)
	require.False(t, observer, "the new dynamo holds an ingress slot")
}

// With nothing better, an objector is elected, and it claims an ingress slot
// as it is elected: its header stream is the dynamo's, and a dynamo that is
// an observer extends no candidate fragment.
func TestChainsyncJumpingRotationObjectorIsLastResortAndClaimsIngress(
	t *testing.T,
) {
	t.Parallel()
	h := newCsjHarness(t, true)
	dynamo, jumpers := h.startDynamoAndJumpers(100)
	objector := jumpers[0]
	objector.tipBlock.Store(0)
	h.fragment.Store(20)
	h.deliver(dynamo.connId, 20)
	objector.requireJump(t, "refused jump")
	testutil.RequireReceive(t, h.rejections, 5*time.Second, "rejection")
	objector.requireStreams(t, "objector")
	h.awaitRound()
	observer, _ := h.o.chainsyncState.ClientObservabilityOnly(objector.connId)
	require.True(t, observer, "the objector streams without an ingress slot")

	h.closeConn(dynamo.connId)

	require.True(t, h.o.csjIsDynamo(objector.connId))
	observer, tracked := h.o.chainsyncState.ClientObservabilityOnly(
		objector.connId,
	)
	require.True(t, tracked)
	require.False(t, observer, "an elected dynamo holds an ingress slot")
}

// A promotion takes an observer's callback out of its wait: the header was
// held as an observer's, and the connection is no longer one. The wake does
// not depend on a ledger snapshot being published, which is the wait's only
// other exit besides its bound.
func TestChainsyncPromotionWakesObserverHorizonWait(t *testing.T) {
	t.Parallel()
	f := newPatienceRollForwardFixture(t, false)
	f.o.catchUpBandWaitTimeout = time.Minute
	var promoted atomic.Bool
	f.o.config.ChainsyncIngressEligible = func(ouroboros.ConnectionId) bool {
		return promoted.Load()
	}
	entered := make(chan struct{})
	var enterOnce sync.Once
	f.o.chainsyncObserverHorizonWait = func(
		ctx context.Context, _ ledger.ChainsyncEvent,
	) error {
		enterOnce.Do(func() { close(entered) })
		<-ctx.Done()
		return ctx.Err()
	}
	testHeaderCrypto(f.o).shouldVerify = func(ocommon.Point) bool { return true }
	var verifyCalls atomic.Int32
	testHeaderCrypto(f.o).verify = func(
		ouroboros.ConnectionId, gledger.BlockHeader,
	) (uint64, error) {
		verifyCalls.Add(1)
		return 42, nil
	}
	f.o.config.ChainsyncRecordDeliveredPeerTip = func(
		chainselection.PeerTipUpdateEvent,
	) {
	}
	done := make(chan error, 1)
	go func() { done <- f.rollForwardError(newTestBlockHeader(100, 1, 0xaa)) }()
	testutil.RequireReceive(t, entered, testutil.AsyncWait,
		"observer header did not reach the horizon wait")
	testutil.RequireNoReceive(t, done, 50*time.Millisecond,
		"observer callback must stay parked until promoted")

	promoted.Store(true)
	require.True(t, f.o.reconcileChainsyncIngressAdmission(f.conn, true))

	require.NoError(t, testutil.RequireReceive(t, done, 10*time.Second,
		"a promoted connection's callback stayed parked in the observer wait"))
	require.Zero(t, verifyCalls.Load(),
		"a header held as an observer's must not be verified after promotion")
}

func newCsjStallHarness(
	t *testing.T,
	timeout time.Duration,
) (*csjHarness, <-chan event.Event) {
	t.Helper()
	h := newCsjHarness(t, true)
	h.o.csj.cfg.DynamoStallTimeout = timeout
	_, recycles := h.o.eventBus.Subscribe(
		ledger.ConnectionRecycleRequestedEventType,
	)
	return h, recycles
}

func requireStallRecycle(
	t *testing.T,
	recycles <-chan event.Event,
	connId ouroboros.ConnectionId,
) {
	t.Helper()
	evt := testutil.RequireReceive(t, recycles, 30*time.Second,
		"a dynamo that delivers no header was not recycled")
	data, ok := evt.Data.(ledger.ConnectionRecycleRequestedEvent)
	require.True(t, ok)
	require.Equal(t, connId, data.ConnectionId)
	require.Equal(t, csjDynamoStallReason, data.Reason)
}

// A dynamo that delivers no header is replaced whatever the reason, as the
// stall recycler cannot: it skips an observer, and waits out a grace period
// and cooldown meant for a node that is making progress.
func TestChainsyncJumpingStalledDynamoIsRecycled(t *testing.T) {
	t.Parallel()
	h, recycles := newCsjStallHarness(t, 50*time.Millisecond)
	dynamo := h.addPeer("dynamo", 100)
	h.promote(dynamo)
	dynamo.requireStreams(t, "dynamo")

	requireStallRecycle(t, recycles, dynamo.connId)
}

func TestChainsyncJumpingDynamoStallCheck(t *testing.T) {
	t.Parallel()
	const timeout = time.Minute
	start := time.Unix(1_700_000_000, 0)
	setup := func(
		t *testing.T,
		configure func(*ChainsyncJumpingConfig),
	) (*csjHarness, *csjPeer, *atomic.Pointer[time.Time], <-chan event.Event) {
		h, recycles := newCsjStallHarness(t, timeout)
		var clock atomic.Pointer[time.Time]
		clock.Store(&start)
		h.o.csj.now = func() time.Time { return *clock.Load() }
		if configure != nil {
			configure(&h.o.csj.cfg)
		}
		dynamo := h.addPeer("dynamo", 100)
		h.promote(dynamo)
		dynamo.requireStreams(t, "dynamo")
		return h, dynamo, &clock, recycles
	}
	at := func(clock *atomic.Pointer[time.Time], d time.Duration) time.Time {
		now := start.Add(d)
		clock.Store(&now)
		return now
	}
	t.Run("a delivery restarts the clock", func(t *testing.T) {
		t.Parallel()
		h, dynamo, clock, recycles := setup(t, nil)
		h.o.csjCheckDynamoStall(at(clock, timeout-time.Second))
		h.deliver(dynamo.connId, 1)
		h.o.csjCheckDynamoStall(at(clock, 2*timeout-2*time.Second))
		testutil.RequireNoReceive(t, recycles, 50*time.Millisecond,
			"a dynamo that delivered within the timeout was recycled")
		h.o.csjCheckDynamoStall(at(clock, 2*timeout))
		requireStallRecycle(t, recycles, dynamo.connId)
	})
	t.Run("local progress restarts the clock", func(t *testing.T) {
		t.Parallel()
		var progress atomic.Uint64
		h, dynamo, clock, recycles := setup(t, func(c *ChainsyncJumpingConfig) {
			c.LocalProgress = progress.Load
		})
		h.o.csjCheckDynamoStall(at(clock, timeout-time.Second))
		progress.Add(1)
		h.o.csjCheckDynamoStall(at(clock, timeout+time.Second))
		testutil.RequireNoReceive(t, recycles, 50*time.Millisecond,
			"a dynamo was recycled while the ledger applied blocks")
		h.o.csjCheckDynamoStall(at(clock, 2*timeout+2*time.Second))
		requireStallRecycle(t, recycles, dynamo.connId)
	})
	t.Run("a held dynamo that delivered nothing is recycled", func(t *testing.T) {
		t.Parallel()
		h, dynamo, clock, recycles := setup(t, func(c *ChainsyncJumpingConfig) {
			c.Held = func(ouroboros.ConnectionId) bool { return true }
		})
		h.o.csjCheckDynamoStall(at(clock, timeout-time.Second))
		h.o.csjCheckDynamoStall(at(clock, timeout+time.Second))
		requireStallRecycle(t, recycles, dynamo.connId)
	})
	t.Run("a held dynamo whose first header is parked is kept", func(t *testing.T) {
		t.Parallel()
		h, dynamo, clock, recycles := setup(t, func(c *ChainsyncJumpingConfig) {
			c.Held = func(ouroboros.ConnectionId) bool { return true }
		})
		// The catch-up band parks the dynamo's first header on its callback
		// before the header is verified, so no delivery is reported while
		// the node itself waits on it.
		parked := make(chan struct{})
		release := make(chan struct{})
		h.o.config.ChainsyncIngressEligible = func(ouroboros.ConnectionId) bool {
			return true
		}
		h.o.config.ChainsyncAwaitCatchUpBand = func(
			ctx context.Context,
			_ ouroboros.ConnectionId,
			_ ochainsync.Tip,
		) error {
			close(parked)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		done := make(chan error, 1)
		go func() {
			done <- h.o.chainsyncClientRollForward(
				ochainsync.CallbackContext{ConnectionId: dynamo.connId},
				0,
				newTestBlockHeader(200, 10, 0xd1),
				ochainsync.Tip{
					Point:       ocommon.NewPoint(400, []byte("peer-tip")),
					BlockNumber: 20,
				},
			)
		}()
		testutil.RequireReceive(t, parked, testutil.AsyncWait,
			"the dynamo's header did not reach the catch-up band wait")
		h.o.csjCheckDynamoStall(at(clock, timeout-time.Second))
		h.o.csjCheckDynamoStall(at(clock, timeout+time.Second))
		testutil.RequireNoReceive(t, recycles, 50*time.Millisecond,
			"a dynamo was recycled while the node waited on its parked header")
		close(release)
		testutil.RequireReceive(t, done, testutil.AsyncWait,
			"the parked callback did not return")
	})
	t.Run("a streamer elected while its header is parked is kept", func(t *testing.T) {
		t.Parallel()
		h, dynamo, clock, recycles := setup(t, func(c *ChainsyncJumpingConfig) {
			c.Held = func(ouroboros.ConnectionId) bool { return true }
		})
		streamer := h.addPeer("streamer", 100)
		h.promote(streamer)
		h.o.csjNoteStreaming(streamer.connId)
		require.True(t, h.o.reconcileChainsyncIngressAdmission(
			streamer.connId, true,
		))
		// The catch-up band parks the streamer's header on its callback
		// before the dynamo leaves, so the header was sent before the
		// streamer's election and is still unverified after it.
		parked := make(chan struct{})
		release := make(chan struct{})
		h.o.config.ChainsyncIngressEligible = func(ouroboros.ConnectionId) bool {
			return true
		}
		h.o.config.ChainsyncAwaitCatchUpBand = func(
			ctx context.Context,
			_ ouroboros.ConnectionId,
			_ ochainsync.Tip,
		) error {
			close(parked)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		done := make(chan error, 1)
		go func() {
			done <- h.o.chainsyncClientRollForward(
				ochainsync.CallbackContext{ConnectionId: streamer.connId},
				0,
				newTestBlockHeader(200, 10, 0xd2),
				ochainsync.Tip{
					Point:       ocommon.NewPoint(400, []byte("peer-tip")),
					BlockNumber: 20,
				},
			)
		}()
		testutil.RequireReceive(t, parked, testutil.AsyncWait,
			"the streamer's header did not reach the catch-up band wait")
		h.closeConn(dynamo.connId)
		require.Eventually(t, func() bool {
			return h.o.csjIsDynamo(streamer.connId)
		}, testutil.AsyncWait, time.Millisecond,
			"the streamer was not elected dynamo")
		h.o.csjCheckDynamoStall(at(clock, timeout-time.Second))
		h.o.csjCheckDynamoStall(at(clock, timeout+time.Second))
		testutil.RequireNoReceive(t, recycles, 50*time.Millisecond,
			"a dynamo was recycled while the node waited on the header it sent as a streamer")
		close(release)
		testutil.RequireReceive(t, done, testutil.AsyncWait,
			"the parked callback did not return")
	})
	t.Run("a delivery by a replaced dynamo does not excuse its successor", func(t *testing.T) {
		t.Parallel()
		h, dynamo, clock, recycles := setup(t, func(c *ChainsyncJumpingConfig) {
			c.Held = func(ouroboros.ConnectionId) bool { return true }
		})
		h.deliver(dynamo.connId, 1)
		h.closeConn(dynamo.connId)
		next := h.addPeer("next", 100)
		h.promote(next)
		next.requireStreams(t, "new dynamo")
		require.True(t, h.o.csjIsDynamo(next.connId))
		h.o.csjCheckDynamoStall(at(clock, timeout-time.Second))
		h.o.csjCheckDynamoStall(at(clock, timeout+time.Second))
		requireStallRecycle(t, recycles, next.connId)
	})
	t.Run("a held dynamo is left alone", func(t *testing.T) {
		t.Parallel()
		var held atomic.Bool
		held.Store(true)
		h, dynamo, clock, recycles := setup(t, func(c *ChainsyncJumpingConfig) {
			c.Held = func(ouroboros.ConnectionId) bool { return held.Load() }
		})
		h.deliver(dynamo.connId, 1)
		h.o.csjCheckDynamoStall(at(clock, 3*timeout))
		testutil.RequireNoReceive(t, recycles, 50*time.Millisecond,
			"a dynamo held at the Limit on Eagerness was recycled")
		held.Store(false)
		h.o.csjCheckDynamoStall(at(clock, 4*timeout+time.Second))
		requireStallRecycle(t, recycles, dynamo.connId)
	})
}
