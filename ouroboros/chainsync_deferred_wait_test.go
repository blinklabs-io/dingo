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
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestChainsyncMissingAncestryRecoversWithoutPublicationWait(t *testing.T) {
	t.Parallel()
	f := newDeferredHeaderRecoveryFixture(t, "127.0.0.1:6049")
	testHeaderCrypto(f.o).verify = func(
		ouroboros.ConnectionId, gledger.BlockHeader,
	) (uint64, error) {
		return 0, ledger.ErrHeaderAncestryUnavailable
	}
	requirePromptDeferredRecovery(t, f)
}

func TestChainsyncIdleDeferralRecoversWithoutPublicationWait(t *testing.T) {
	t.Parallel()
	f := newDeferredHeaderRecoveryFixture(t, "127.0.0.1:6050")
	_, err := testHeaderCrypto(f.o).verify(f.conn, nil)
	require.True(t, ledger.IsHeaderVerificationDeferred(err))
	require.False(t, ledger.IsHeaderVerificationContextTransient(err))
	setTestLedgerTip(t, f.o, ochainsync.Tip{
		Point:       ocommon.NewPoint(100, gledger.Blake2b256{0xa0}.Bytes()),
		BlockNumber: 1,
	})
	requirePromptDeferredRecovery(t, f)
}

func requirePromptDeferredRecovery(
	t *testing.T,
	f deferredHeaderRecoveryFixture,
) {
	t.Helper()
	t.Cleanup(f.o.stopFutureHeaderResyncs)
	_, ledgerCh := f.o.eventBus.Subscribe(ledger.ChainsyncEventType)
	_, tipCh := f.o.eventBus.Subscribe(chainselection.PeerTipUpdateEventType)
	_, recycleCh := f.o.eventBus.Subscribe(
		ledger.ConnectionRecycleRequestedEventType,
	)
	f.o.catchUpBandWaitTimeout = time.Minute
	f.o.config.ChainsyncHeaderVerificationSettled = newSettleSignal().current
	appendTestChainTip(t, f.o.ledgerState.Chain(),
		testChainTip(100, 1, gledger.Blake2b256{0xa0}),
	)
	var attempts atomic.Int32
	verify := testHeaderCrypto(f.o).verify
	testHeaderCrypto(f.o).verify = func(
		conn ouroboros.ConnectionId, header gledger.BlockHeader,
	) (uint64, error) {
		attempts.Add(1)
		return verify(conn, header)
	}
	header := nonByronTestHeader{&testBlockHeader{
		hash: gledger.Blake2b256{0xb9}, prevHash: gledger.Blake2b256{0xb8},
		slotNumber: 400, blockNumber: 10,
	}}
	connDone := make(chan any)
	finished := make(chan struct{})
	result := make(chan error, 1)
	t.Cleanup(func() {
		close(connDone)
		testutil.RequireReceive(t, finished, testutil.AsyncWait,
			"the roll-forward callback must exit on connection close")
	})
	go func() {
		defer close(finished)
		result <- f.o.chainsyncClientRollForward(ochainsync.CallbackContext{
			ConnectionId: f.conn, ConnectionDoneChan: connDone,
		}, 0, header, ochainsync.Tip{
			Point:       ocommon.NewPoint(400, header.Hash().Bytes()),
			BlockNumber: 10,
		})
	}()
	require.NoError(t, testutil.RequireReceive(t, result, 5*time.Second,
		"an idle deferred header must not wait for a publication"))
	require.EqualValues(t, 1, attempts.Load())
	recovery := testutil.RequireReceive(t, f.resyncCh, testutil.AsyncWait,
		"an idle peer must re-intersect to recover discarded predecessors")
	require.Equal(t, event.ChainsyncResyncReasonHeaderValidationRecovery,
		recovery.Data.(event.ChainsyncResyncEvent).Reason)
	for _, ch := range []<-chan event.Event{ledgerCh, tipCh, recycleCh} {
		testutil.RequireNoReceive(
			t,
			ch,
			100*time.Millisecond,
			"unverified ancestry must neither admit the header nor penalize its peer",
		)
	}
}

func TestChainsyncDeferredPublicationWaitPreservesPendingWork(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"queued-header", "unapplied-block", "unknown-tips", "transient-idle"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newForecastHorizonFixture(t, "10.0.0.50:3001")
			installTestLedger(f.o, newTestLedgerState(t))
			applied := gledger.Blake2b256{0xa0}
			pending := gledger.Blake2b256{0xb0}
			appliedTip := testChainTip(100, 1, applied)
			setTestLedgerTip(t, f.o, appliedTip)
			c := f.o.ledgerState.Chain()
			if name != "unknown-tips" {
				appendTestChainTip(t, c, appliedTip)
			}
			switch name {
			case "queued-header":
				require.NoError(
					t,
					c.AddBlockHeader(t.Context(), &testBlockHeader{
						hash: pending, prevHash: applied, slotNumber: 200, blockNumber: 2,
					}),
				)
			case "unapplied-block":
				appendTestChainTip(t, c, testChainTip(200, 2, pending))
			}
			deferred := deferredVerificationErr(t)
			if name == "transient-idle" {
				deferred = transientContextErr(t)
			}
			settle := newSettleSignal()
			f.o.config.ChainsyncHeaderVerificationSettled = settle.current
			f.o.catchUpBandWaitTimeout = time.Minute
			attempted := make(chan struct{}, 1)
			var attempts atomic.Int32
			testHeaderCrypto(f.o).verify = func(
				ouroboros.ConnectionId, gledger.BlockHeader,
			) (uint64, error) {
				if attempts.Add(1) == 1 {
					attempted <- struct{}{}
					return 0, deferred
				}
				return 42, nil
			}
			connDone := make(chan any)
			finished := make(chan struct{})
			t.Cleanup(func() {
				close(connDone)
				testutil.RequireReceive(t, finished, testutil.AsyncWait,
					"the verification waiter must exit on connection close")
			})
			type verdict struct {
				generation uint64
				err        error
			}
			result := make(chan verdict, 1)
			go func() {
				defer close(finished)
				var baseline ochainsync.Tip
				var wait deferredVerificationWait
				defer wait.close()
				generation, err := f.o.verifyHeaderAwaitingLedger(
					ochainsync.CallbackContext{
						ConnectionId: f.conn, ConnectionDoneChan: connDone,
					},
					newTestBlockHeader(400, 10, 0xb9),
					&baseline,
					&wait,
				)
				result <- verdict{generation, err}
			}()
			testutil.RequireReceive(t, attempted, testutil.AsyncWait,
				"verification must reach the deferral before testing the wait")
			testutil.RequireNoReceive(t, result, 100*time.Millisecond,
				"pending work or a transient publication must retain the wait")
			settle.publish()
			got := testutil.RequireReceive(t, result, testutil.AsyncWait,
				"the next publication must retry verification")
			require.NoError(t, got.err)
			require.EqualValues(t, 42, got.generation)
			require.EqualValues(t, 2, attempts.Load())
		})
	}
}

// deferredVerificationErr returns a real deferred verification result by
// verifying a header against a ledger with no published state for its slot.
func deferredVerificationErr(t *testing.T) error {
	t.Helper()
	err := newTestLedgerState(t).ValidateChainSelectionHeaderCrypto(
		nonByronTestHeader{&testBlockHeader{slotNumber: 200}},
	)
	require.True(t, ledger.IsHeaderVerificationDeferred(err))
	return err
}

// settleSignal models the ledger's settle notification: every call hands out
// the channel the next publish closes.
type settleSignal struct {
	mu sync.Mutex
	ch chan struct{}
}

func newSettleSignal() *settleSignal {
	return &settleSignal{ch: make(chan struct{})}
}

func (s *settleSignal) current() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ch
}

func (s *settleSignal) publish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.ch)
	s.ch = make(chan struct{})
}

// A header deferred because local state was not ready is verified again after
// the ledger's next publication and admitted on the same connection, without
// parking it for a re-intersection.
func TestChainsyncClientRollForwardWaitsOutDeferredVerification(t *testing.T) {
	t.Parallel()

	f := newForecastHorizonFixture(t, "10.0.0.40:3001")
	deferredErr := deferredVerificationErr(t)
	settle := newSettleSignal()
	f.o.config.ChainsyncHeaderVerificationSettled = settle.current
	var attempts atomic.Int32
	attempted := make(chan struct{}, 4)
	testHeaderCrypto(f.o).verify = func(
		ouroboros.ConnectionId,
		gledger.BlockHeader,
	) (uint64, error) {
		n := attempts.Add(1)
		attempted <- struct{}{}
		if n == 1 {
			return 0, deferredErr
		}
		return 42, nil
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		f.rollForward(t, newTestBlockHeader(400, 1, 0xb1))
	}()
	testutil.RequireReceive(t, attempted, testutil.AsyncWait, "first attempt")
	// The callback is parked on the settle signal: no second attempt yet.
	testutil.RequireNoReceive(
		t, attempted, 100*time.Millisecond,
		"a deferred header must wait for the ledger to settle",
	)
	settle.publish()
	testutil.RequireReceive(t, done, testutil.AsyncWait, "callback returns")

	require.EqualValues(t, 2, attempts.Load())
	testutil.RequireReceive(
		t, f.tipCh, testutil.AsyncWait,
		"a header verified after the wait must be observed",
	)
	testutil.RequireReceive(
		t, f.ledgerCh, testutil.AsyncWait,
		"a header verified after the wait must reach the ledger",
	)
	testutil.RequireNoReceive(
		t, f.recycle, 100*time.Millisecond,
		"a deferred header is not a peer fault",
	)
}

// A competing branch must remain on the same ChainSync session while local
// ledger state settles. Once verification succeeds, the ordinary production
// ingress path must expose the branch to chain selection so a longer fork can
// replace the incumbent.
func TestChainsyncDeferredCompetingForkReachesSelection(t *testing.T) {
	t.Parallel()

	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	_, ledgerCh := bus.Subscribe(ledger.ChainsyncEventType)
	_, recycleCh := bus.Subscribe(ledger.ConnectionRecycleRequestedEventType)
	_, resyncCh := bus.Subscribe(event.ChainsyncResyncEventType)

	selector := chainselection.NewChainSelector(
		chainselection.ChainSelectorConfig{
			EventBus:                  bus,
			SecurityParam:             10,
			DisableEventSubscriptions: true,
		},
	)
	ls := newTestLedgerState(t)
	settled := newSettleSignal()
	o := newOuroboros(OuroborosConfig{
		EventBus:    bus,
		LedgerState: ls,
		ChainLedger: newTestChainLedgerRole(t, ls),
		ChainsyncIngressEligible: func(ouroboros.ConnectionId) bool {
			return true
		},
		ChainsyncApplyEligible: func(ouroboros.ConnectionId) bool {
			return true
		},
		ChainsyncHeaderVerificationSettled: settled.current,
		ChainsyncObservePeerTip: func(
			update chainselection.PeerTipUpdateEvent,
		) chainselection.PeerTipUpdateDisposition {
			selector.PreparePeerTipAdmission(update)
			return chainselection.PeerTipUpdateAccepted
		},
		ChainsyncResolvePeerTip: func(
			update chainselection.PeerTipUpdateEvent,
			admitted bool,
		) {
			if admitted {
				selector.CommitPeerTipAdmission(update)
				return
			}
			selector.RejectPeerTipAdmission(update)
		},
	})
	t.Cleanup(o.stopFutureHeaderResyncs)

	ancestorHash := gledger.Blake2b256{0xa0}
	producerHash := gledger.Blake2b256{0xb0}
	competitorHash := gledger.Blake2b256{0xc0}
	competitorChildHashes := []gledger.Blake2b256{
		{0xc1},
		{0xc2},
		{0xc3},
	}
	producerConn := newTestConnId("127.0.0.1:6091", "10.0.0.1:3001")
	competitorConn := newTestConnId("127.0.0.1:6092", "10.0.0.2:3001")

	ancestorTip := testChainTip(990, 99, ancestorHash)
	appendTestChainTip(t, ls.Chain(), ancestorTip)
	testHeaderCrypto(o).shouldVerify = func(ocommon.Point) bool {
		return true
	}
	transientErr := transientContextErr(t)
	var competitorAttempts atomic.Int32
	competitorAttempted := make(chan struct{}, 1)
	testHeaderCrypto(o).verify = func(
		conn ouroboros.ConnectionId,
		header gledger.BlockHeader,
	) (uint64, error) {
		if conn.String() == competitorConn.String() &&
			header.Hash() == competitorHash &&
			competitorAttempts.Add(1) == 1 {
			competitorAttempted <- struct{}{}
			return 0, transientErr
		}
		return 1, nil
	}

	deliver := func(
		conn ouroboros.ConnectionId,
		header gledger.BlockHeader,
		peerTip ochainsync.Tip,
	) {
		t.Helper()
		require.NoError(t, o.chainsyncClientRollForward(
			ochainsync.CallbackContext{ConnectionId: conn},
			0,
			header,
			peerTip,
		))
		evt := testutil.RequireReceive(
			t,
			ledgerCh,
			testutil.AsyncWait,
			"verified header admission",
		)
		data, ok := evt.Data.(ledger.ChainsyncEvent)
		require.True(t, ok)
		require.NotNil(t, data.PeerTipAdmission)
		data.PeerTipAdmission(true)
		selector.EvaluateAndSwitch()
	}

	producer := nonByronTestHeader{&testBlockHeader{
		hash:        producerHash,
		prevHash:    ancestorHash,
		blockNumber: 100,
		slotNumber:  1_000,
	}}
	producerTip := ochainsync.Tip{
		Point: ocommon.NewPoint(
			producer.SlotNumber(),
			producerHash.Bytes(),
		),
		BlockNumber: producer.BlockNumber(),
	}
	selector.SetLocalTip(ancestorTip)
	deliver(producerConn, producer, producerTip)
	best := selector.GetBestPeer()
	require.NotNil(t, best)
	require.Equal(t, producerConn.String(), best.String())

	appendTestChainTip(t, ls.Chain(), producerTip)
	publishTestAppliedTip(t, ls, producerTip)
	selector.SetLocalTip(producerTip)

	competitor := nonByronTestHeader{&testBlockHeader{
		hash:        competitorHash,
		prevHash:    ancestorHash,
		blockNumber: 100,
		slotNumber:  1_004,
	}}
	competitorTip := ochainsync.Tip{
		Point: ocommon.NewPoint(
			1_012,
			competitorChildHashes[len(competitorChildHashes)-1].Bytes(),
		),
		BlockNumber: 103,
	}
	callbackDone := make(chan error, 1)
	go func() {
		callbackDone <- o.chainsyncClientRollForward(
			ochainsync.CallbackContext{ConnectionId: competitorConn},
			0,
			competitor,
			competitorTip,
		)
	}()
	testutil.RequireReceive(
		t,
		competitorAttempted,
		testutil.AsyncWait,
		"competing header verification deferral",
	)
	testutil.RequireNoReceive(
		t,
		callbackDone,
		100*time.Millisecond,
		"the competing header must retain its ChainSync cursor while state settles",
	)
	testutil.RequireNoReceive(
		t,
		ledgerCh,
		100*time.Millisecond,
		"an unverified competing header must not reach the ledger",
	)

	settled.publish()
	require.NoError(t, testutil.RequireReceive(
		t,
		callbackDone,
		testutil.AsyncWait,
		"competing header verification retry",
	))
	evt := testutil.RequireReceive(
		t,
		ledgerCh,
		testutil.AsyncWait,
		"verified competing header admission",
	)
	competingEvent, ok := evt.Data.(ledger.ChainsyncEvent)
	require.True(t, ok)
	require.NotNil(t, competingEvent.PeerTipAdmission)
	competingEvent.PeerTipAdmission(true)
	selector.EvaluateAndSwitch()

	prevHash := competitorHash
	for i, hash := range competitorChildHashes {
		child := nonByronTestHeader{&testBlockHeader{
			hash:        hash,
			prevHash:    prevHash,
			blockNumber: uint64(101 + i),
			slotNumber:  uint64(1_010 + i),
		}}
		deliver(competitorConn, child, competitorTip)
		prevHash = hash
	}

	require.EqualValues(t, 2, competitorAttempts.Load())
	best = selector.GetBestPeer()
	require.NotNil(t, best)
	require.Equal(
		t,
		competitorConn.String(),
		best.String(),
		"the verified longer fork must replace the incumbent producer branch",
	)
	testutil.RequireNoReceive(
		t,
		recycleCh,
		100*time.Millisecond,
		"a local-state deferral is not a peer fault",
	)
	testutil.RequireNoReceive(
		t,
		resyncCh,
		100*time.Millisecond,
		"a deferral resolved in place must not re-intersect the peer",
	)
}

// A header that stays deferred past the bound falls back to parking it for
// recovery, with no peer penalty.
func TestChainsyncClientRollForwardParksHeaderDeferredPastWaitBound(
	t *testing.T,
) {
	t.Parallel()

	f := newForecastHorizonFixture(t, "10.0.0.41:3001")
	deferredErr := deferredVerificationErr(t)
	installTestLedger(f.o, newTestLedgerState(t))
	f.o.catchUpBandWaitTimeout = 50 * time.Millisecond
	f.o.config.ChainsyncHeaderVerificationSettled = newSettleSignal().current
	var attempts atomic.Int32
	testHeaderCrypto(f.o).verify = func(
		ouroboros.ConnectionId,
		gledger.BlockHeader,
	) (uint64, error) {
		attempts.Add(1)
		return 0, deferredErr
	}

	f.rollForward(t, newTestBlockHeader(400, 1, 0xb2))

	require.EqualValues(t, 1, attempts.Load(),
		"no settle signal arrived, so the header is not verified again")
	f.o.deferredHeaderRecoveryMu.Lock()
	_, parked := f.o.deferredHeaderRecovery[f.conn]
	f.o.deferredHeaderRecoveryMu.Unlock()
	require.True(t, parked, "an expired wait must park the header for recovery")
	testutil.RequireNoReceive(
		t, f.ledgerCh, 100*time.Millisecond,
		"a still-deferred header must not reach the ledger",
	)
	testutil.RequireNoReceive(
		t, f.recycle, 100*time.Millisecond,
		"a deferred header is not a peer fault",
	)
}

// A header that fails verification outright is rejected at once: the wait
// applies only to deferred results.
func TestChainsyncClientRollForwardRejectsInvalidHeaderWithoutWaiting(
	t *testing.T,
) {
	t.Parallel()

	f := newForecastHorizonFixture(t, "10.0.0.42:3001")
	settle := newSettleSignal()
	f.o.config.ChainsyncHeaderVerificationSettled = settle.current
	var attempts atomic.Int32
	testHeaderCrypto(f.o).verify = func(
		ouroboros.ConnectionId,
		gledger.BlockHeader,
	) (uint64, error) {
		attempts.Add(1)
		return 0, errors.New("invalid VRF proof")
	}

	f.rollForward(t, newTestBlockHeader(400, 1, 0xb3))

	require.EqualValues(t, 1, attempts.Load())
	testutil.RequireReceive(
		t, f.recycle, testutil.AsyncWait,
		"an invalid header must recycle the connection",
	)
	testutil.RequireNoReceive(
		t, f.ledgerCh, 100*time.Millisecond,
		"an invalid header must not reach the ledger",
	)
}

// A deferred header that extends the local chain is forwarded unverified at
// once, as before: its deferral may clear only by applying its own block, so
// holding it for a settle signal would stall the node for the whole bound.
func TestChainsyncClientRollForwardForwardsDeferredLocalExtensionWithoutWaiting(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		parent      gledger.Blake2b256
		blockNumber uint64
	}{
		{"queued parent", gledger.Blake2b256{0xb0}, 2},
		{"stored parent behind the queued tip", gledger.Blake2b256{0xa0}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newForecastHorizonFixture(t, "10.0.0.43:3001")
			deferredErr := deferredVerificationErr(t)
			f.o.catchUpBandWaitTimeout = time.Minute
			f.o.config.ChainsyncHeaderVerificationSettled = newSettleSignal().current
			header := newTestBlockHeader(400, tc.blockNumber, 0xb4)
			header.(*testBlockHeader).prevHash = tc.parent
			installTestQueuedChainParent(t, f.o, gledger.Blake2b256{0xb0})
			var attempts atomic.Int32
			testHeaderCrypto(f.o).verify = func(
				ouroboros.ConnectionId,
				gledger.BlockHeader,
			) (uint64, error) {
				attempts.Add(1)
				return 0, deferredErr
			}

			connDone := make(chan any)
			finished := make(chan struct{})
			result := make(chan error, 1)
			t.Cleanup(func() {
				close(connDone)
				testutil.RequireReceive(t, finished, testutil.AsyncWait,
					"the callback must exit after connection close")
			})
			go func() {
				defer close(finished)
				result <- f.o.chainsyncClientRollForward(
					ochainsync.CallbackContext{
						ConnectionId: f.conn, ConnectionDoneChan: connDone,
					},
					0, header,
					testChainTip(
						header.SlotNumber(), header.BlockNumber(), header.Hash(),
					),
				)
			}()
			require.NoError(t, testutil.RequireReceive(t, result, 5*time.Second,
				"a deferred local extension must not wait for a settle signal"))
			require.EqualValues(t, 1, attempts.Load())
			evt := testutil.RequireReceive(t, f.ledgerCh, testutil.AsyncWait,
				"a deferred local extension must reach the ledger queue")
			data, ok := evt.Data.(ledger.ChainsyncEvent)
			require.True(t, ok)
			require.Equal(t, header.Hash().Bytes(), data.Point.Hash)
		})
	}
}

// The wait budget covers the whole roll-forward: a header re-admitted past
// the forecast horizon continues the waits it already spent rather than
// starting a second budget.
func TestChainsyncClientRollForwardSharesDeferredWaitBudgetAcrossReadmission(
	t *testing.T,
) {
	t.Parallel()

	f := newForecastHorizonFixture(t, "10.0.0.44:3001")
	deferredErr := deferredVerificationErr(t)
	settle := newSettleSignal()
	f.o.config.ChainsyncHeaderVerificationSettled = settle.current
	f.o.chainsyncHeaderAdmission = func(
		context.Context,
		ledger.ChainsyncEvent,
	) (bool, error) {
		return true, nil
	}
	var attempts atomic.Int32
	testHeaderCrypto(f.o).verify = func(
		ouroboros.ConnectionId,
		gledger.BlockHeader,
	) (uint64, error) {
		n := attempts.Add(1)
		// Every attempt lands a publication, so no wait blocks and only the
		// wait count ends the retries.
		settle.publish()
		if n == 2 {
			return 0, beyondForecastHorizonErr()
		}
		return 0, deferredErr
	}

	f.rollForward(t, newTestBlockHeader(400, 1, 0xb5))

	require.EqualValues(t, maxDeferredVerificationWaits+2, attempts.Load(),
		"one wait before re-admission leaves the rest of the budget after it")
}

// A roll-forward that waited out a deferral and then returns from re-admission
// releases its wait, so no goroutine watching the connection outlives the
// callback. Not t.Parallel: goleak needs no concurrent tests starting
// goroutines.
func TestChainsyncClientRollForwardReleasesDeferredWaitOnReadmissionReturn(
	t *testing.T,
) {
	f := newForecastHorizonFixture(t, "10.0.0.45:3001")
	deferredErr := deferredVerificationErr(t)
	settle := newSettleSignal()
	f.o.config.ChainsyncHeaderVerificationSettled = settle.current
	// The first admission precedes verification; the second, after the
	// header falls past the horizon, refuses it and ends the callback.
	var admissions atomic.Int32
	f.o.chainsyncHeaderAdmission = func(
		context.Context,
		ledger.ChainsyncEvent,
	) (bool, error) {
		return admissions.Add(1) == 1, nil
	}
	var attempts atomic.Int32
	testHeaderCrypto(f.o).verify = func(
		ouroboros.ConnectionId,
		gledger.BlockHeader,
	) (uint64, error) {
		if attempts.Add(1) == 1 {
			settle.publish()
			return 0, deferredErr
		}
		return 0, beyondForecastHorizonErr()
	}
	connDone := make(chan any)
	t.Cleanup(func() { close(connDone) })
	ignore := goleak.IgnoreCurrent()

	header := newTestBlockHeader(400, 1, 0xb6)
	require.NoError(t, f.o.chainsyncClientRollForward(
		ochainsync.CallbackContext{
			ConnectionId:       f.conn,
			ConnectionDoneChan: connDone,
		},
		0,
		header,
		ochainsync.Tip{
			Point: ocommon.NewPoint(
				header.SlotNumber(),
				header.Hash().Bytes(),
			),
			BlockNumber: header.BlockNumber(),
		},
	))

	require.EqualValues(t, 2, attempts.Load())
	require.EqualValues(t, 2, admissions.Load())
	goleak.VerifyNone(t, ignore)
}

func TestChainsyncDeferredVerificationEndsOnRealTransportClose(t *testing.T) {
	t.Parallel()
	f := newPatienceRollForwardFixture(t, true)
	testHeaderCrypto(f.o).shouldVerify = func(ocommon.Point) bool { return true }
	settle := newSettleSignal()
	f.o.config.ChainsyncHeaderVerificationSettled = settle.current
	f.o.catchUpBandWaitTimeout = time.Minute
	deferred := transientContextErr(t)
	var cleanupRelease atomic.Bool
	entered := make(chan struct{}, 1)
	returned := make(chan struct{})
	var signalReturned sync.Once
	testHeaderCrypto(f.o).verify = func(ouroboros.ConnectionId, gledger.BlockHeader) (uint64, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		if cleanupRelease.Load() {
			return 42, nil
		}
		return 0, deferred
	}
	_, ledgerCh := f.o.eventBus.Subscribe(ledger.ChainsyncEventType)
	t.Cleanup(f.o.stopFutureHeaderResyncs)
	blocks, err := fixtures.GenerateBabbageChainAt(10, 400, 1)
	require.NoError(t, err)
	block := blocks[0]
	require.NotEmpty(t, block.Cbor())
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes()),
		BlockNumber: block.BlockNumber(),
	}
	serverPipe, clientPipe := net.Pipe()
	t.Cleanup(func() { _ = serverPipe.Close(); _ = clientPipe.Close() })
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	serverConfig := chainsyncConfig(
		ochainsync.WithFindIntersectFunc(
			func(ochainsync.CallbackContext, []ocommon.Point) (ocommon.Point, ochainsync.Tip, error) {
				return ocommon.NewPointOrigin(), tip, nil
			},
		),
		ochainsync.WithRequestNextFunc(
			func(cb ochainsync.CallbackContext) error {
				return cb.Server.RollForward(
					gledger.BlockTypeBabbage,
					block.Cbor(),
					tip,
				)
			},
		),
	)
	type serverResult struct {
		conn *ouroboros.Connection
		err  error
	}
	serverReady := make(chan serverResult, 1)
	go func() {
		c, err := ouroboros.New(
			ouroboros.WithConnection(serverPipe),
			ouroboros.WithServer(true),
			ouroboros.WithNodeToNode(true),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithDelayProtocolStart(true),
			ouroboros.WithLogger(logger),
			ouroboros.WithChainSyncConfig(serverConfig),
		)
		serverReady <- serverResult{c, err}
	}()
	clientConfig := chainsyncConfig(
		ochainsync.WithPipelineLimit(1),
		ochainsync.WithRollForwardFunc(
			func(cb ochainsync.CallbackContext, typ uint, v any, tip ochainsync.Tip) error {
				err := f.o.chainsyncClientRollForward(cb, typ, v, tip)
				// Observe the first callback without blocking any subsequent delivery.
				signalReturned.Do(func() { close(returned) })
				return err
			},
		),
	)
	client, err := ouroboros.New(
		ouroboros.WithConnection(clientPipe),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithDelayProtocolStart(true),
		ouroboros.WithLogger(logger),
		ouroboros.WithChainSyncConfig(clientConfig),
	)
	require.NoError(t, err)
	server := testutil.RequireReceive(
		t,
		serverReady,
		5*time.Second,
		"server handshake",
	)
	require.NoError(t, server.err)
	// Close joins the protocol callbacks, so bound it: a callback that never
	// returns fails the test instead of stalling the package.
	closeBounded := func(c *ouroboros.Connection) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return c.Close(ctx)
	}
	t.Cleanup(func() {
		cleanupRelease.Store(true)
		settle.publish()
		for _, c := range []*ouroboros.Connection{client, server.conn} {
			if err := closeBounded(c); errors.Is(
				err,
				context.DeadlineExceeded,
			) {
				t.Errorf("connection close did not finish: %v", err)
			}
		}
	})
	require.True(t, f.state.AddClientConnId(client.Id()))
	f.state.SetClientConnId(client.Id())
	server.conn.ChainSync().Server.Start()
	client.ChainSync().Client.Start()
	require.NoError(t, client.ChainSync().Client.Sync(nil))
	select {
	case <-entered:
	case err := <-client.ErrorChan():
		t.Fatalf("client failed before deferred verification: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("wire-delivered header never entered deferred verification")
	}
	testutil.RequireNoReceive(
		t,
		returned,
		100*time.Millisecond,
		"callback must really be parked before disconnect",
	)
	closed := make(chan error, 1)
	go func() { closed <- closeBounded(client) }()
	testutil.RequireReceive(
		t,
		returned,
		5*time.Second,
		"connection shutdown must release verification before protocol completion",
	)
	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			closed,
			10*time.Second,
			"connection close must join the protocol callback",
		),
		"connection close must join the protocol callback",
	)
	testutil.RequireNoReceive(
		t,
		ledgerCh,
		100*time.Millisecond,
		"a disconnected unverified header must not reach the ledger",
	)
}
