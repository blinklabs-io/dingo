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
	"sync/atomic"
	"testing"
	"time"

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

const testRecoveryCooldown = 50 * time.Millisecond

func forkTestHeader(hash, prev byte, block, slot uint64) gledger.BlockHeader {
	return nonByronTestHeader{&testBlockHeader{
		hash:        gledger.Blake2b256{hash},
		prevHash:    gledger.Blake2b256{prev},
		blockNumber: block,
		slotNumber:  slot,
	}}
}

func requireRecoveryResync(
	t *testing.T,
	ch <-chan event.Event,
	conn ouroboros.ConnectionId,
) {
	t.Helper()
	evt := testutil.RequireReceive(
		t,
		ch,
		testutil.AsyncWait,
		"a recovery refused by the cooldown must run once the cooldown ends",
	)
	data, ok := evt.Data.(event.ChainsyncResyncEvent)
	require.True(t, ok)
	require.Equal(t, conn, data.ConnectionId)
	require.Equal(
		t,
		event.ChainsyncResyncReasonHeaderValidationRecovery,
		data.Reason,
	)
}

// An idle ledger publishes no chain update, so a re-intersection the cooldown
// refused when the header was parked has to run when the cooldown ends.
func TestRefusedIdleHeaderRecoveryRunsAfterCooldown(t *testing.T) {
	t.Parallel()
	f := newDeferredHeaderFixture(t, gledger.Blake2b256{0x01})
	f.o.deferredRecoveryCooldown = testRecoveryCooldown
	t.Cleanup(f.o.stopFutureHeaderResyncs)
	require.True(t, f.o.claimDeferredRecoveryRecycle(f.conn, time.Now()))

	f.rollForward(t, forkTestHeader(0x04, 0x03, 10, 86400))

	requireRecoveryResync(t, f.resyncCh, f.conn)
}

// The same holds for a recovery refused after the applied tip advanced.
func TestRefusedAdvancedHeaderRecoveryRunsAfterCooldown(t *testing.T) {
	t.Parallel()
	f := newDeferredHeaderRecoveryFixture(t, "127.0.0.1:6081")
	f.o.deferredRecoveryCooldown = testRecoveryCooldown
	t.Cleanup(f.o.stopFutureHeaderResyncs)
	f.deferHeader(t, 0xef, 0x01, 200, 1)
	require.True(t, f.o.claimDeferredRecoveryRecycle(f.conn, time.Now()))

	f.applyElsewhere(ocommon.NewPoint(300, []byte("applied-1")))

	requireRecoveryResync(t, f.resyncCh, f.conn)
}

func TestRefusedWithheldAncestryRecoveryRunsAfterCooldown(t *testing.T) {
	t.Parallel()
	f := newWithheldAncestryFixture(t)
	f.o.deferredRecoveryCooldown = testRecoveryCooldown
	t.Cleanup(f.o.stopFutureHeaderResyncs)
	require.True(t, f.o.claimDeferredRecoveryRecycle(f.conn, time.Now()))
	f.setWithheld(true)

	f.deliver(t, withheldTipBlock+2)

	testutil.WaitForCondition(
		t,
		func() bool {
			reason, ok := f.scheduledReason()
			return ok &&
				reason == event.ChainsyncResyncReasonWithheldCandidateAncestry
		},
		testutil.AsyncWait,
		"a refused ancestry recovery must run once the cooldown ends",
	)
}

// forkDeliveryFixture delivers a two-header fork, strictly longer than the
// local chain, while the verifier defers every header. Setting verifiable lets
// it pass from then on; the peer sends nothing further.
func forkDeliveryFixture(
	t *testing.T,
) (deferredHeaderFixture, *atomic.Bool, gledger.BlockHeader) {
	t.Helper()
	f := newDeferredHeaderFixture(t, gledger.Blake2b256{0x01})
	f.o.deferredRecoveryCooldown = testRecoveryCooldown
	t.Cleanup(f.o.stopFutureHeaderResyncs)
	verifiable := &atomic.Bool{}
	deferred := testHeaderCrypto(f.o).verify
	testHeaderCrypto(f.o).verify = func(
		conn ouroboros.ConnectionId,
		header gledger.BlockHeader,
	) (uint64, error) {
		if verifiable.Load() {
			return 42, nil
		}
		return deferred(conn, header)
	}
	f.rollForward(t, forkTestHeader(0x04, 0x03, 10, 86400))
	forkTip := forkTestHeader(0x05, 0x04, 11, 86401)
	f.rollForward(t, forkTip)
	testutil.RequireNoReceive(
		t, f.ledgerCh, 0, "a deferred fork header must not reach the ledger",
	)
	return f, verifiable, forkTip
}

// A parked fork tip is verified again and handed to the ledger once the local
// state can verify it, without the peer sending another block.
func TestParkedForkHeaderReachesLedgerWithoutFurtherPeerBlocks(t *testing.T) {
	t.Parallel()
	f, verifiable, forkTip := forkDeliveryFixture(t)

	verifiable.Store(true)

	evt := testutil.RequireReceive(
		t,
		f.ledgerCh,
		testutil.AsyncWait,
		"the parked fork tip never reached the ledger",
	)
	data, ok := evt.Data.(ledger.ChainsyncEvent)
	require.True(t, ok)
	require.Equal(t, forkTip.Hash().Bytes(), data.Point.Hash)
	require.Equal(t, f.conn, data.ConnectionId)
	require.EqualValues(t, 42, data.HeaderCryptoVerificationGeneration)
	_, _, retained := f.state.LookupObservedHeader(
		f.conn, forkTip.PrevHash().Bytes(),
	)
	require.True(t, retained, "the fork's first header must stay resolvable")
}

// A peer that rolled back no longer stands on the parked header, so it must
// not be handed to the ledger.
func TestParkedForkHeaderIsDroppedAfterPeerRollback(t *testing.T) {
	t.Parallel()
	f, verifiable, _ := forkDeliveryFixture(t)
	require.NoError(t, f.o.chainsyncClientRollBackward(
		ochainsync.CallbackContext{ConnectionId: f.conn},
		ocommon.NewPoint(86380, []byte{0x01}),
		ochainsync.Tip{Point: ocommon.NewPoint(86380, []byte{0x01})},
	))
	select {
	case <-f.ledgerCh: // the rollback itself
	default:
	}

	verifiable.Store(true)

	testutil.RequireNoReceive(
		t,
		f.ledgerCh,
		5*testRecoveryCooldown,
		"a rolled-back header must not be delivered",
	)
}

// A header that never verifies is redelivered a bounded number of times and
// does not re-intersect the peer again.
func TestParkedHeaderRedeliveryIsBounded(t *testing.T) {
	t.Parallel()
	f := newDeferredHeaderFixture(t, gledger.Blake2b256{0x01})
	f.o.deferredRecoveryCooldown = testRecoveryCooldown
	t.Cleanup(f.o.stopFutureHeaderResyncs)
	var verified atomic.Int32
	deferred := testHeaderCrypto(f.o).verify
	testHeaderCrypto(f.o).verify = func(
		conn ouroboros.ConnectionId,
		header gledger.BlockHeader,
	) (uint64, error) {
		verified.Add(1)
		return deferred(conn, header)
	}

	f.rollForward(t, forkTestHeader(0x04, 0x03, 10, 86400))

	requireRecoveryResync(t, f.resyncCh, f.conn)
	const want = int32(1 + maxWithheldHeaderRedeliveries)
	testutil.WaitForCondition(
		t,
		func() bool { return verified.Load() == want },
		testutil.AsyncWait,
		"the parked header was not redelivered",
	)
	testutil.RequireNever(
		t,
		func() bool { return verified.Load() > want },
		5*testRecoveryCooldown,
		testRecoveryCooldown/5,
		"redelivery must stop",
	)
	testutil.RequireNoReceive(
		t, f.resyncCh, 0, "one applied tip allows one re-intersection",
	)
}

// A withheld-ancestry recovery is parked at a healthy peer's tip until its
// next block, which can be longer than the watchdog.
func TestChainsyncWithheldAncestryOutboundReintersectOutlastsWatchdog(
	t *testing.T,
) {
	t.Parallel()
	requireOutboundRecoveryReintersectOutlastsWatchdog(
		t, event.ChainsyncResyncReasonWithheldCandidateAncestry,
	)
}

// A redelivery admits a parked header outside the protocol goroutine, holding
// the connection's callback lock exclusively. Every chainsync client callback
// must wait for it: an intersection settled meanwhile would reopen the session
// before the redelivered header of the old cursor reaches the ledger.
func TestChainsyncCallbacksWaitForRedelivery(t *testing.T) {
	t.Parallel()
	for name, callback := range map[string]func(
		*Ouroboros, ochainsync.CallbackContext,
	) error{
		"intersect found": func(
			o *Ouroboros, ctx ochainsync.CallbackContext,
		) error {
			point := ocommon.NewPoint(86380, []byte{0x01})
			return o.chainsyncClientIntersectFound(
				ctx, point, ochainsync.Tip{Point: point},
			)
		},
		"await reply": func(
			o *Ouroboros, ctx ochainsync.CallbackContext,
		) error {
			return o.chainsyncClientAwaitReply(ctx)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newDeferredHeaderFixture(t, gledger.Blake2b256{0x01})
			lock := f.o.chainsyncCallbackLock(f.conn)
			lock.Lock()
			done := make(chan error, 1)
			go func() {
				done <- callback(
					f.o, ochainsync.CallbackContext{ConnectionId: f.conn},
				)
			}()
			testutil.RequireNoReceive(
				t, done, testRecoveryCooldown,
				"the callback ran during a redelivery",
			)
			lock.Unlock()
			err := testutil.RequireReceive(
				t, done, testutil.AsyncWait, "the callback never ran",
			)
			require.NoError(t, err)
		})
	}
}

// A callback still running when its connection's close event is handled must
// not leave a callback lock behind for the closed connection.
func TestChainsyncCallbackAfterCloseLeavesNoLock(t *testing.T) {
	t.Parallel()
	f := newDeferredHeaderFixture(t, gledger.Blake2b256{0x01})
	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{EventBus: f.o.eventBus},
	)
	t.Cleanup(func() { _ = cm.Stop(context.Background()) })
	f.o.connManager = cm

	require.NoError(t, f.o.chainsyncClientAwaitReply(
		ochainsync.CallbackContext{ConnectionId: f.conn},
	))

	_, retained := f.o.chainsyncCallbackLocks.Load(f.conn)
	require.False(t, retained, "a closed connection kept its callback lock")
}

// A pending re-intersection withholds an admitted header, since delivering it
// would advance the peer's cursor across the gap being recovered. A
// header-validation recovery is the exception: the replies already requested
// are still validated while it waits for the peer's next block.
func TestPendingResyncWithholdsAdmittedHeader(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		reason   string
		withheld bool
	}{
		{event.ChainsyncResyncReasonDisconnectedHeaderAdmission, true},
		{event.ChainsyncResyncReasonForecastHorizonNoWork, true},
		{event.ChainsyncResyncReasonIngressPromotion, true},
		{event.ChainsyncResyncReasonHeaderValidationRecovery, false},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			t.Parallel()

			f := newForecastHorizonFixture(t, "10.0.0.40:3001")
			t.Cleanup(f.o.stopFutureHeaderResyncs)
			f.o.chainsyncHeaderAdmission = func(
				context.Context,
				ledger.ChainsyncEvent,
			) (bool, error) {
				return true, nil
			}
			require.True(t, f.o.scheduleHeaderResync(
				f.conn, time.Now().Add(time.Hour), tc.reason,
			))

			header := newTestBlockHeader(400, 1, 0xb1)
			point := ocommon.NewPoint(header.SlotNumber(), header.Hash().Bytes())
			accepted, err := f.o.admitChainsyncHeader(
				ochainsync.CallbackContext{ConnectionId: f.conn},
				ledger.ChainsyncEvent{
					ConnectionId: f.conn,
					BlockHeader:  header,
					Point:        point,
					Tip: ochainsync.Tip{
						Point:       point,
						BlockNumber: header.BlockNumber(),
					},
				},
			)
			require.NoError(t, err)
			require.Equal(t, !tc.withheld, accepted)
		})
	}
}
