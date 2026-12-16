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
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	oleiosnotify "github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
	ouroboros_mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/stretchr/testify/require"
)

// dispatchLeiosFetch composes the production admission and worker helpers for
// tests that need queued work without a notification claim.
func (o *Ouroboros) dispatchLeiosFetch(
	connId gouroboros.ConnectionId,
	fn func(),
) bool {
	guard, admitted := o.reserveLeiosFetch(connId)
	if !admitted {
		return false
	}
	o.dispatchLeiosFetchReserved(guard, fn)
	return true
}

func newHeldManifestOfferPeers(
	t *testing.T,
) (*Ouroboros, *gouroboros.Connection, *gouroboros.Connection) {
	t.Helper()
	first, firstDone := newLeiosFetchConversation(t, leiosFetchHandshake())
	t.Cleanup(func() { _ = first.Close(context.Background()) })
	second, secondDone := newLeiosFetchConversation(t, leiosFetchHandshake())
	t.Cleanup(func() { _ = second.Close(context.Background()) })
	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	require.True(t, cm.AddConnection(first, false, "first"))
	require.True(t, cm.AddConnection(second, false, "second"))
	o := newOuroboros(
		OuroborosConfig{
			ConnManager:        cm,
			EnableLeios:        true,
			EnableLeiosTxFetch: true,
		},
	)
	firstGuard := o.leiosFetchGuardFor(first.Id())
	secondGuard := o.leiosFetchGuardFor(second.Id())
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	firstGuard.mu.Lock()
	secondGuard.mu.Lock()
	// Both dispatch queues are held before notification admission. This tests
	// claim-before-dispatch, not how quickly a request reaches the wire.
	// Stop the protocols before unlocking so teardown cannot start a request
	// for which the handshake-only conversations have no response.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		err := cm.Stop(ctx)
		firstGuard.mu.Unlock()
		secondGuard.mu.Unlock()
		require.NoError(t, err)
		testutil.WaitForCondition(t, func() bool {
			return firstGuard.inflight.Load() == 0 &&
				secondGuard.inflight.Load() == 0
		}, testutil.AsyncWait, "all admitted manifest work must finish during cleanup")
		claims := 0
		o.leiosManifestFetchInProgress.Range(func(_, _ any) bool {
			claims++
			return true
		})
		require.Zero(
			t,
			claims,
			"failed requests must release their manifest claims",
		)
	})
	requireLeiosFetchConversationDone(t, firstDone)
	requireLeiosFetchConversationDone(t, secondDone)
	return o, first, second
}

func TestLeiosManifestOfferClaimsBeforeCrossConnectionDispatch(t *testing.T) {
	t.Parallel()
	o, first, second := newHeldManifestOfferPeers(t)
	firstGuard := o.leiosFetchGuardFor(first.Id())
	secondGuard := o.leiosFetchGuardFor(second.Id())
	point, raw := testLeiosEndorserBlockRaw(t, 200)
	o.observeLeiosElectionForTest(point)
	o.leiosPeerAnnouncedForTest(first.Id(), nil, point)
	o.leiosPeerAnnouncedForTest(second.Id(), nil, point)
	for _, conn := range []struct {
		ctx oleiosnotify.CallbackContext
	}{
		{oleiosnotify.CallbackContext{ConnectionId: first.Id()}},
		{oleiosnotify.CallbackContext{ConnectionId: second.Id()}},
	} {
		require.NoError(t, o.leiosnotifyClientNotification(
			conn.ctx, oleiosnotify.NewMsgBlockOffer(point, uint64(len(raw))),
		))
	}
	// dispatchLeiosFetch increments synchronously, so no scheduler polling is
	// needed: a duplicate admitted fetch is already observable on return.
	require.Equal(
		t,
		int32(1),
		firstGuard.inflight.Load()+secondGuard.inflight.Load(),
		"the same manifest occurrence must admit only one cross-connection fetch",
	)
	otherOccurrence := ocommon.NewPoint(point.Slot+1, point.Hash)
	o.observeLeiosElectionForTest(otherOccurrence)
	o.leiosPeerAnnouncedForTest(second.Id(), nil, otherOccurrence)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: second.Id()},
		oleiosnotify.NewMsgBlockOffer(otherOccurrence, uint64(len(raw))),
	))
	require.Equal(t, int32(1), secondGuard.inflight.Load(),
		"a manifest claim must not suppress the same hash at another slot")
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: first.Id()},
		oleiosnotify.NewMsgBlockTxsOffer(point),
	))
	require.Equal(
		t,
		int32(2),
		firstGuard.inflight.Load(),
		"a pending manifest must not suppress the transaction offer needed to complete it",
	)
}

func TestLeiosManifestOfferReleasesClaimWhenDispatchIsFull(t *testing.T) {
	t.Parallel()
	o, first, second := newHeldManifestOfferPeers(t)
	for range leiosFetchMaxInflightPerConn {
		require.True(t, o.dispatchLeiosFetch(first.Id(), func() {}))
	}
	point, raw := testLeiosEndorserBlockRaw(t, 200)
	o.observeLeiosElectionForTest(point)
	offer := oleiosnotify.NewMsgBlockOffer(point, uint64(len(raw)))
	o.leiosPeerAnnouncedForTest(first.Id(), nil, point)
	o.leiosPeerAnnouncedForTest(second.Id(), nil, point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: first.Id()}, offer,
	))
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: second.Id()}, offer,
	))
	require.Equal(
		t,
		int32(1),
		o.leiosFetchGuardFor(second.Id()).inflight.Load(),
		"dispatch rejection must release the claim so another connection can retry",
	)
}

// holdLeiosOfferBeforeAdmission keeps the first handler at the real
// per-connection reservation, while a healthy connection can continue.
func holdLeiosOfferBeforeAdmission(
	t *testing.T,
	guard *leiosFetchGuard,
	notify func() error,
) func() {
	t.Helper()
	guard.pendingMu.Lock()
	var once sync.Once
	unlock := func() { once.Do(guard.pendingMu.Unlock) }
	t.Cleanup(unlock)
	result := make(chan error, 1)
	go func() { result <- notify() }()
	testutil.WaitForCondition(t, func() bool {
		return testutil.GoroutineParkedIn(
			"[sync.Mutex.Lock]", ".reserveLeiosFetch", t.Name(),
		)
	}, testutil.AsyncWait, "offer did not reach the blocked reservation")
	return func() {
		t.Helper()
		unlock()
		require.NoError(t, testutil.RequireReceive(
			t, result, testutil.AsyncWait, "full-peer offer did not finish",
		))
	}
}

func TestLeiosManifestOfferDoesNotClaimBeforeAdmission(t *testing.T) {
	t.Parallel()
	o, first, second := newHeldManifestOfferPeers(t)
	for range leiosFetchMaxInflightPerConn {
		require.True(t, o.dispatchLeiosFetch(first.Id(), func() {}))
	}
	point, raw := testLeiosEndorserBlockRaw(t, 200)
	o.observeLeiosElectionForTest(point)
	offer := oleiosnotify.NewMsgBlockOffer(point, uint64(len(raw)))
	o.leiosPeerAnnouncedForTest(first.Id(), nil, point)
	o.leiosPeerAnnouncedForTest(second.Id(), nil, point)
	finish := holdLeiosOfferBeforeAdmission(
		t, o.leiosFetchGuardFor(first.Id()), func() error {
			return o.leiosnotifyClientNotification(
				oleiosnotify.CallbackContext{ConnectionId: first.Id()}, offer,
			)
		},
	)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: second.Id()}, offer,
	))
	require.Equal(t, int32(1), o.leiosFetchGuardFor(second.Id()).inflight.Load(),
		"a full peer's transient claim must not suppress a healthy peer")
	finish()
}

func TestLeiosTxsOfferDoesNotClaimBeforeAdmission(t *testing.T) {
	t.Parallel()
	o, first, second := newHeldManifestOfferPeers(t)
	for range leiosFetchMaxInflightPerConn {
		require.True(t, o.dispatchLeiosFetch(first.Id(), func() {}))
	}
	point, _ := testLeiosEndorserBlockRaw(t, 200)
	o.observeLeiosElectionForTest(point)
	offer := oleiosnotify.NewMsgBlockTxsOffer(point)
	o.leiosPeerAnnouncedForTest(first.Id(), nil, point)
	o.leiosPeerAnnouncedForTest(second.Id(), nil, point)
	firstGuard := o.leiosFetchGuardFor(first.Id())
	finish := holdLeiosOfferBeforeAdmission(
		t, firstGuard, func() error {
			return o.leiosnotifyClientNotification(
				oleiosnotify.CallbackContext{ConnectionId: first.Id()}, offer,
			)
		},
	)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: second.Id()}, offer,
	))
	require.Equal(t, int32(1), o.leiosFetchGuardFor(second.Id()).inflight.Load(),
		"a full peer's transient claim must not suppress a healthy peer")
	requireLeiosTxFetchClaim(t, o, point, second.Id())
	finish()
	requireLeiosTxFetchClaim(t, o, point, second.Id())
	firstGuard.pendingMu.Lock()
	_, deferred := firstGuard.pending[leiosBlockKey(point.Slot, point.Hash)]
	firstGuard.pendingMu.Unlock()
	require.True(t, deferred, "a full peer's offer must wait for admission")
}

func TestLeiosTxsOfferRetriesAfterAdmissionReleases(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x45)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		450,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	bitmap := map[uint16]uint64{0: 1 << 63}
	var requests atomic.Int32
	conn, done := newLeiosFetchConversation(t, append(
		leiosFetchHandshake(),
		ouroboros_mock.ConversationEntryInput{
			ProtocolId: leiosfetch.ProtocolId,
			Message:    leiosfetch.NewMsgBlockTxsRequest(point, bitmap),
			MsgFromCborFunc: func(kind uint, data []byte) (protocol.Message, error) {
				requests.Add(1)
				return leiosfetch.NewMsgFromCbor(kind, data)
			},
		},
		ouroboros_mock.ConversationEntryOutput{
			ProtocolId: leiosfetch.ProtocolId,
			IsResponse: true,
			Messages: []protocol.Message{
				leiosfetch.NewMsgBlockTxs([]cbor.RawMessage{tx}),
			},
		},
	))
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	require.True(t, cm.AddConnection(conn, false, "peer"))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	o := newOuroboros(OuroborosConfig{
		ConnManager:        cm,
		EnableLeios:        true,
		EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	announceTestEndorserBlock(
		t, o, point.Slot, lcommon.Blake2b256Hash(manifestRaw), len(manifestRaw),
	)
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, manifestRaw, nil, leiosStoreAuthoritative,
	))

	guard := o.leiosFetchGuardFor(conn.Id())
	guard.mu.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(guard.mu.Unlock) }
	t.Cleanup(unlock)
	for range leiosFetchMaxInflightPerConn {
		require.True(t, o.dispatchLeiosFetch(conn.Id(), func() {}))
	}
	doneChan := make(chan any)
	t.Cleanup(func() { close(doneChan) })
	offer := oleiosnotify.NewMsgBlockTxsOffer(point)
	callback := oleiosnotify.CallbackContext{
		ConnectionId:       conn.Id(),
		ConnectionDoneChan: doneChan,
	}
	o.leiosPeerAnnouncedForTest(conn.Id(), doneChan, point)
	require.NoError(t, o.leiosnotifyClientNotification(callback, offer))
	require.NoError(t, o.handleLeiosNotifyMessage(callback, offer, true),
		"a replayed offer must coalesce with the pending one while admission is full")
	require.Zero(t, requests.Load(), "a full guard must not dispatch early")

	unlock()
	requireLeiosFetchConversationDone(t, done)
	testutil.WaitForCondition(t, func() bool {
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		return ok && data.completeTxCache() && data.relayTransactionsOffered
	}, testutil.AsyncWait, "deferred transaction offer was not fetched and announced")
	require.Equal(t, int32(1), requests.Load(),
		"coalesced offers must issue exactly one body fetch")
}

func TestLeiosTxsOfferCancellationClearsPendingRetry(t *testing.T) {
	t.Parallel()
	o, first, _ := newHeldManifestOfferPeers(t)
	guard := o.leiosFetchGuardFor(first.Id())
	t.Cleanup(guard.cancelPendingLeiosFetches)
	for range leiosFetchMaxInflightPerConn {
		require.True(t, o.dispatchLeiosFetch(first.Id(), func() {}))
	}
	point, _ := testLeiosEndorserBlockRaw(t, 451)
	doneChan := make(chan any)
	o.leiosPeerAnnouncedForTest(first.Id(), doneChan, point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{
			ConnectionId:       first.Id(),
			ConnectionDoneChan: doneChan,
		},
		oleiosnotify.NewMsgBlockTxsOffer(point),
	))
	close(doneChan)
	testutil.WaitForCondition(t, func() bool {
		guard.pendingMu.Lock()
		defer guard.pendingMu.Unlock()
		return len(guard.pending) == 0
	}, testutil.AsyncWait, "connection cancellation must clear pending fetch work")
}

func fillLeiosPendingFetches(
	t *testing.T,
	guard *leiosFetchGuard,
	done <-chan any,
) {
	t.Helper()
	guard.inflight.Store(leiosFetchMaxInflightPerConn)
	for idx := range leiosFetchMaxPendingPerConn {
		require.NoError(t, guard.deferLeiosFetch(
			fmt.Sprintf("%d", idx), done, func() {},
		))
	}
}

func TestLeiosTxsOfferPendingRetryUsesAdmissionOpenedBeforeQueue(t *testing.T) {
	t.Parallel()
	guard := &leiosFetchGuard{}
	guard.inflight.Store(leiosFetchMaxInflightPerConn - 1)
	dispatched := make(chan struct{})
	require.NoError(t, guard.deferLeiosFetch("point", nil, func() {
		close(dispatched)
	}))
	select {
	case <-dispatched:
	case <-time.After(testutil.AsyncWait):
		t.Fatal("offer was stranded after admission opened")
	}
	require.Equal(t, int32(leiosFetchMaxInflightPerConn), guard.inflight.Load())
}

func TestLeiosTxsOfferPendingBoundBlocksUntilSpace(t *testing.T) {
	t.Parallel()
	guard := &leiosFetchGuard{}
	done := make(chan any)
	fillLeiosPendingFetches(t, guard, done)
	result := make(chan error, 1)
	go func() {
		result <- guard.deferLeiosFetch("overflow", done, func() {})
	}()
	testutil.WaitForCondition(t, func() bool {
		guard.pendingMu.Lock()
		defer guard.pendingMu.Unlock()
		return guard.pendingChanged != nil
	}, testutil.AsyncWait, "full pending queue did not apply backpressure")
	select {
	case <-result:
		t.Fatal("full pending queue returned before space opened")
	default:
	}

	(&Ouroboros{}).releaseLeiosFetch(guard)
	require.NoError(t, <-result)
	guard.pendingMu.Lock()
	require.Len(t, guard.pending, leiosFetchMaxPendingPerConn)
	guard.pendingMu.Unlock()
	close(done)
}

func TestLeiosTxsOfferPendingBoundUnblocksOnCancellation(t *testing.T) {
	t.Parallel()
	guard := &leiosFetchGuard{}
	done := make(chan any)
	fillLeiosPendingFetches(t, guard, done)
	result := make(chan error, 1)
	go func() {
		result <- guard.deferLeiosFetch("overflow", done, func() {})
	}()
	testutil.WaitForCondition(t, func() bool {
		guard.pendingMu.Lock()
		defer guard.pendingMu.Unlock()
		return guard.pendingChanged != nil
	}, testutil.AsyncWait, "full pending queue did not apply backpressure")
	close(done)
	require.NoError(t, <-result)
	testutil.WaitForCondition(t, func() bool {
		guard.pendingMu.Lock()
		defer guard.pendingMu.Unlock()
		return len(guard.pending) == 0
	}, testutil.AsyncWait, "connection cancellation did not clear pending work")
}

func TestLeiosTxsOfferHealthyPeerIsNotSuppressedByFailingPeer(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x46)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		460,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	first, firstDone := newLeiosFetchConversation(t, append(
		leiosFetchHandshake(),
		ouroboros_mock.ConversationEntryInput{
			ProtocolId:  leiosfetch.ProtocolId,
			MessageType: leiosfetch.MessageTypeBlockTxsRequest,
		},
		ouroboros_mock.ConversationEntryOutput{
			ProtocolId: leiosfetch.ProtocolId,
			IsResponse: true,
			Messages: []protocol.Message{
				leiosfetch.NewMsgBlockTxs(nil),
			},
		},
	))
	healthy, healthyDone := newLeiosFetchConversation(t, append(
		leiosFetchHandshake(),
		ouroboros_mock.ConversationEntryInput{
			ProtocolId:  leiosfetch.ProtocolId,
			MessageType: leiosfetch.MessageTypeBlockTxsRequest,
		},
		ouroboros_mock.ConversationEntryOutput{
			ProtocolId: leiosfetch.ProtocolId,
			IsResponse: true,
			Messages: []protocol.Message{
				leiosfetch.NewMsgBlockTxs([]cbor.RawMessage{tx}),
			},
		},
	))
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	require.True(t, cm.AddConnection(first, false, "first"))
	require.True(t, cm.AddConnection(healthy, false, "healthy"))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	o := newOuroboros(OuroborosConfig{
		ConnManager:        cm,
		EnableLeios:        true,
		EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, manifestRaw, nil, leiosStoreAuthoritative,
	))
	firstGuard := o.leiosFetchGuardFor(first.Id())
	healthyGuard := o.leiosFetchGuardFor(healthy.Id())
	firstGuard.mu.Lock()
	healthyGuard.mu.Lock()
	var firstUnlockOnce sync.Once
	var healthyUnlockOnce sync.Once
	unlockFirst := func() { firstUnlockOnce.Do(firstGuard.mu.Unlock) }
	unlockHealthy := func() { healthyUnlockOnce.Do(healthyGuard.mu.Unlock) }
	t.Cleanup(unlockFirst)
	t.Cleanup(unlockHealthy)
	offer := oleiosnotify.NewMsgBlockTxsOffer(point)
	o.leiosPeerAnnouncedForTest(first.Id(), nil, point)
	o.leiosPeerAnnouncedForTest(healthy.Id(), nil, point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: first.Id()}, offer,
	))
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: healthy.Id()}, offer,
	))
	require.Equal(t, int32(1), healthyGuard.inflight.Load(),
		"a first peer's claim must not suppress a healthy peer")
	requireLeiosTxFetchClaim(t, o, point, first.Id(), healthy.Id())

	unlockFirst()
	requireLeiosFetchConversationDone(t, firstDone)
	testutil.WaitForCondition(t, func() bool {
		return firstGuard.inflight.Load() == 0
	}, testutil.AsyncWait, "failing peer fetch did not release admission")
	unlockHealthy()
	requireLeiosFetchConversationDone(t, healthyDone)
	testutil.WaitForCondition(t, func() bool {
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		return ok && data.completeTxCache()
	}, testutil.AsyncWait, "healthy peer did not complete the transaction cache")
}

func requireLeiosTxFetchClaim(
	t *testing.T,
	o *Ouroboros,
	point ocommon.Point,
	owner gouroboros.ConnectionId,
	waiters ...gouroboros.ConnectionId,
) {
	t.Helper()
	o.leiosTxFetchClaimsMu.Lock()
	defer o.leiosTxFetchClaimsMu.Unlock()
	claim := o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)]
	require.NotNil(t, claim)
	require.Equal(t, owner, claim.owner.connId)
	require.Len(t, claim.waiters, len(waiters))
	for idx, waiter := range waiters {
		require.Equal(t, waiter, claim.waiters[idx].connId)
	}
}

type leiosTxOfferTestRequester struct {
	txs            []cbor.RawMessage
	perRound       time.Duration
	immediateFirst bool
	requests       int
	lastNeed       int
}

func (r *leiosTxOfferTestRequester) BlockRequest(
	context.Context,
	ocommon.Point,
) (protocol.Message, error) {
	return nil, fmt.Errorf("unexpected manifest request")
}

func (r *leiosTxOfferTestRequester) BlockTxsRequest(
	ctx context.Context,
	point ocommon.Point,
	bitmaps map[uint16]uint64,
) (protocol.Message, error) {
	if r.perRound > 0 && !(r.immediateFirst && r.requests == 0) {
		timer := time.NewTimer(r.perRound)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	requested := leiosBitmapTxIndices(bitmaps)
	slices.Sort(requested)
	r.requests++
	r.lastNeed = len(requested)
	txs := make([]cbor.RawMessage, 0, len(requested))
	for _, idx := range requested {
		txs = append(txs, r.txs[idx])
	}
	return leiosfetch.NewMsgBlockTxs(txs), nil
}

func testLeiosTxOfferDeadlineFixture(
	t *testing.T,
	slot uint64,
) (*Ouroboros, ocommon.Point, []cbor.RawMessage) {
	t.Helper()
	// One request batch plus a short tail, so a relay that answers the first
	// batch and then stalls leaves a resumable partial cache.
	const txCount = leiosTxFetchWindowsPerRequest*leiosTxFetchWindowSize + 12
	txs := make([]cbor.RawMessage, 0, txCount)
	refs := make([]lcommon.LeiosTransactionReference, 0, txCount)
	for idx := range txCount {
		tx, ref := testLeiosManifestTxIndex(t, 0x50+idx)
		txs = append(txs, tx)
		refs = append(refs, ref)
	}
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: refs,
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		slot,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	o := newOuroboros(OuroborosConfig{
		EnableLeios: true, EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, manifestRaw, nil, leiosStoreAuthoritative,
	))
	return o, point, txs
}

func TestLeiosTxsOfferDeadlineHandsDribblingOwnerToHealthyWaiter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		o, point, txs := testLeiosTxOfferDeadlineFixture(t, 465)
		owner := &leiosTxOfferTestRequester{
			txs: txs, perRound: time.Hour, immediateFirst: true,
		}
		healthy := &leiosTxOfferTestRequester{txs: txs}
		ownerGuard, waiterGuard := &leiosFetchGuard{}, &leiosFetchGuard{}
		ownerGuard.inflight.Store(1)
		waiterGuard.inflight.Store(1)
		o.dispatchLeiosTxOfferFetch(
			ownerGuard, owner, namedConnId("dribble-owner"),
			"dribble-owner", point, nil,
		)
		o.dispatchLeiosTxOfferFetch(
			waiterGuard, healthy, namedConnId("healthy-waiter"),
			"healthy-waiter", point, nil,
		)
		time.Sleep(leiosBackfillPerAttemptTimeout - time.Nanosecond)
		synctest.Wait()
		require.Equal(t, int32(1), ownerGuard.inflight.Load(),
			"the owner must retain its reservation until the deadline")
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		require.True(t, ok && data.completeTxCache(),
			"deadline did not hand off to the healthy waiter")
		require.Zero(t, ownerGuard.inflight.Load())
		require.Zero(t, waiterGuard.inflight.Load())
		require.Positive(t, owner.requests)
		require.Less(t, owner.requests, len(txs))
		require.Equal(t, 1, healthy.requests)
		require.Less(t, healthy.lastNeed, len(txs),
			"the waiter must resume the partial cache instead of starting over")
	})
}

func TestLeiosTxsOfferDeadlineWithoutWaiterReleasesClaim(t *testing.T) {
	t.Parallel()
	// The attempt budget is wall-clock time: on a starved runner it can elapse
	// before the first answer is processed. A synctest bubble advances the
	// clock only once every goroutine is blocked.
	synctest.Test(t, func(t *testing.T) {
		o, point, txs := testLeiosTxOfferDeadlineFixture(t, 466)
		owner := &leiosTxOfferTestRequester{
			txs: txs, perRound: time.Hour, immediateFirst: true,
		}
		guard := &leiosFetchGuard{}
		guard.inflight.Store(1)
		o.dispatchLeiosTxOfferFetch(
			guard, owner, namedConnId("lone-dribble-owner"),
			"lone-dribble-owner", point, nil,
		)
		key := leiosBlockKey(point.Slot, point.Hash)
		time.Sleep(leiosBackfillPerAttemptTimeout)
		synctest.Wait()
		o.leiosTxFetchClaimsMu.Lock()
		claim := o.leiosTxFetchClaims[key]
		o.leiosTxFetchClaimsMu.Unlock()
		require.Nil(t, claim, "deadline without a waiter retained the global claim")
		require.Zero(t, guard.inflight.Load())
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		require.True(t, ok)
		require.False(t, data.completeTxCache())
		require.Positive(t, data.partialTxCount(),
			"progress before the deadline must remain cached")
	})
}

func TestLeiosTxsOfferHandsOffAcrossMultipleFailingPeers(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x47)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		461,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	newPeer := func(txs []cbor.RawMessage) (*gouroboros.Connection, <-chan error) {
		return newLeiosFetchConversation(t, append(
			leiosFetchHandshake(),
			ouroboros_mock.ConversationEntryInput{
				ProtocolId:  leiosfetch.ProtocolId,
				MessageType: leiosfetch.MessageTypeBlockTxsRequest,
			},
			ouroboros_mock.ConversationEntryOutput{
				ProtocolId: leiosfetch.ProtocolId,
				IsResponse: true,
				Messages: []protocol.Message{
					leiosfetch.NewMsgBlockTxs(txs),
				},
			},
		))
	}
	first, firstDone := newPeer(nil)
	second, secondDone := newPeer(nil)
	healthy, healthyDone := newPeer([]cbor.RawMessage{tx})
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	for idx, conn := range []*gouroboros.Connection{first, second, healthy} {
		require.True(t, cm.AddConnection(conn, false, fmt.Sprintf("peer-%d", idx)))
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	o := newOuroboros(OuroborosConfig{
		ConnManager: cm, EnableLeios: true, EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, manifestRaw, nil, leiosStoreAuthoritative,
	))
	guards := []*leiosFetchGuard{
		o.leiosFetchGuardFor(first.Id()),
		o.leiosFetchGuardFor(second.Id()),
		o.leiosFetchGuardFor(healthy.Id()),
	}
	for _, guard := range guards {
		guard.mu.Lock()
	}
	var unlock [3]sync.Once
	for idx, guard := range guards {
		t.Cleanup(func() { unlock[idx].Do(guard.mu.Unlock) })
	}
	offer := oleiosnotify.NewMsgBlockTxsOffer(point)
	for _, conn := range []*gouroboros.Connection{first, second, healthy} {
		o.leiosPeerAnnouncedForTest(conn.Id(), nil, point)
		require.NoError(t, o.leiosnotifyClientNotification(
			oleiosnotify.CallbackContext{ConnectionId: conn.Id()}, offer,
		))
	}
	requireLeiosTxFetchClaim(
		t, o, point, first.Id(), second.Id(), healthy.Id(),
	)

	unlock[0].Do(guards[0].mu.Unlock)
	requireLeiosFetchConversationDone(t, firstDone)
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		claim := o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)]
		return claim != nil && claim.owner.connId == second.Id()
	}, testutil.AsyncWait, "first failure did not hand off to the second peer")
	unlock[1].Do(guards[1].mu.Unlock)
	requireLeiosFetchConversationDone(t, secondDone)
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		claim := o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)]
		return claim != nil && claim.owner.connId == healthy.Id()
	}, testutil.AsyncWait, "second failure did not hand off to the healthy peer")
	unlock[2].Do(guards[2].mu.Unlock)
	requireLeiosFetchConversationDone(t, healthyDone)
	testutil.WaitForCondition(t, func() bool {
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		return ok && data.completeTxCache()
	}, testutil.AsyncWait, "healthy third peer did not complete the transaction cache")
}

func holdLeiosFetchWorker(t *testing.T, guard *leiosFetchGuard) func() {
	t.Helper()
	guard.mu.Lock()
	var once sync.Once
	unlock := func() { once.Do(guard.mu.Unlock) }
	t.Cleanup(unlock)
	return unlock
}

func TestLeiosTxsOfferCancellationBeforeWorkerRuns(t *testing.T) {
	t.Parallel()
	conn, _ := newLeiosFetchConversation(t, leiosFetchHandshake())
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	require.True(t, cm.AddConnection(conn, false, "peer"))
	o := newOuroboros(OuroborosConfig{
		ConnManager: cm, EnableLeios: true, EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	guard := o.leiosFetchGuardFor(conn.Id())
	unlock := holdLeiosFetchWorker(t, guard)
	point := ocommon.NewPoint(462, bytes.Repeat([]byte{0x46}, 32))
	o.observeLeiosElectionForTest(point)
	done := make(chan any)
	o.leiosPeerAnnouncedForTest(conn.Id(), done, point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{
			ConnectionId: conn.Id(), ConnectionDoneChan: done,
		},
		oleiosnotify.NewMsgBlockTxsOffer(point),
	))
	requireLeiosTxFetchClaim(t, o, point, conn.Id())
	close(done)
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		return o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)] == nil
	}, testutil.AsyncWait, "canceled owner retained its claim behind the guard")
	require.Equal(t, int32(1), guard.inflight.Load(),
		"the admitted worker still owns its reservation until it drains")
	unlock()
	testutil.WaitForCondition(t, func() bool {
		return guard.inflight.Load() == 0
	}, testutil.AsyncWait, "canceled owner did not return its reservation")
}

func TestLeiosTxFetchLaunchChecksConnectionBeforeDispatch(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	o.leiosTxFetchClaims = make(map[string]*leiosTxFetchClaim)
	done := make(chan any)
	guard := &leiosFetchGuard{}
	guard.inflight.Store(1)
	guard.mu.Lock()
	point := ocommon.NewPoint(463, bytes.Repeat([]byte{0x47}, 32))
	candidate := newLeiosTxFetchCandidate(
		gouroboros.ConnectionId{}, "", guard, nil, point, done,
	)
	candidate.ctx = context.Background()
	candidate.cancel = func() {}
	candidate.attemptCtx = context.Background()
	candidate.attemptDone = func() {}
	close(done)
	defer func() {
		candidate.state.Store(leiosTxFetchCanceled)
		guard.mu.Unlock()
	}()
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosTxFetchClaims[key] = &leiosTxFetchClaim{owner: candidate}

	o.launchLeiosTxFetchOwner(key, candidate)

	require.Zero(t, guard.inflight.Load())
	require.NotContains(t, o.leiosTxFetchClaims, key)
}

func TestLeiosTxsOfferOwnerDisconnectHandsOffToWaiter(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x48)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		464,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	owner, _ := newLeiosFetchConversation(t, leiosFetchHandshake())
	healthy, healthyDone := newLeiosFetchConversation(t, append(
		leiosFetchHandshake(),
		ouroboros_mock.ConversationEntryInput{
			ProtocolId:  leiosfetch.ProtocolId,
			MessageType: leiosfetch.MessageTypeBlockTxsRequest,
		},
		ouroboros_mock.ConversationEntryOutput{
			ProtocolId: leiosfetch.ProtocolId,
			IsResponse: true,
			Messages: []protocol.Message{
				leiosfetch.NewMsgBlockTxs([]cbor.RawMessage{tx}),
			},
		},
	))
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	require.True(t, cm.AddConnection(owner, false, "owner"))
	require.True(t, cm.AddConnection(healthy, false, "healthy"))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	o := newOuroboros(OuroborosConfig{
		ConnManager: cm, EnableLeios: true, EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, manifestRaw, nil, leiosStoreAuthoritative,
	))
	ownerGuard := o.leiosFetchGuardFor(owner.Id())
	unlockOwner := holdLeiosFetchWorker(t, ownerGuard)
	unlockHealthy := holdLeiosFetchWorker(t, o.leiosFetchGuardFor(healthy.Id()))
	ownerDone := make(chan any)
	o.leiosPeerAnnouncedForTest(owner.Id(), ownerDone, point)
	o.leiosPeerAnnouncedForTest(healthy.Id(), nil, point)
	offer := oleiosnotify.NewMsgBlockTxsOffer(point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{
			ConnectionId: owner.Id(), ConnectionDoneChan: ownerDone,
		},
		offer,
	))
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: healthy.Id()}, offer,
	))
	requireLeiosTxFetchClaim(t, o, point, owner.Id(), healthy.Id())
	close(ownerDone)
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		claim := o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)]
		return claim != nil && claim.owner.connId == healthy.Id()
	}, testutil.AsyncWait, "disconnected owner did not promote the waiter")
	unlockHealthy()
	testutil.WaitForCondition(t, func() bool {
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		return ok && data.completeTxCache()
	}, testutil.AsyncWait, "owner disconnect did not hand off to the healthy waiter")
	requireLeiosFetchConversationDone(t, healthyDone)
	unlockOwner()
	testutil.WaitForCondition(t, func() bool {
		return ownerGuard.inflight.Load() == 0
	}, testutil.AsyncWait, "disconnected owner did not return its reservation")
}

func TestLeiosTxsOfferQueuedOwnerDisconnectPromotesWaiterImmediately(t *testing.T) {
	t.Parallel()
	o, point, txs := testLeiosTxOfferDeadlineFixture(t, 467)
	ownerGuard := &leiosFetchGuard{}
	waiterGuard := &leiosFetchGuard{}
	ownerGuard.inflight.Store(1)
	waiterGuard.inflight.Store(1)
	ownerGuard.mu.Lock()
	defer ownerGuard.mu.Unlock()
	waiterGuard.mu.Lock()
	defer waiterGuard.mu.Unlock()
	ownerDone := make(chan any)
	o.dispatchLeiosTxOfferFetch(
		ownerGuard, &leiosTxOfferTestRequester{txs: txs},
		namedConnId("queued-owner"), "queued-owner", point, ownerDone,
	)
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosTxFetchClaimsMu.Lock()
	ownerAttempt := o.leiosTxFetchClaims[key].owner.attemptCtx
	o.leiosTxFetchClaimsMu.Unlock()
	o.dispatchLeiosTxOfferFetch(
		waiterGuard, &leiosTxOfferTestRequester{txs: txs},
		namedConnId("queued-waiter"), "queued-waiter", point, nil,
	)
	close(ownerDone)
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		claim := o.leiosTxFetchClaims[key]
		return claim != nil && claim.owner.connKey == "queued-waiter"
	}, testutil.AsyncWait, "canceled queued owner did not relinquish the claim")
	// The owner's attempt also ends at its own deadline and would promote the
	// waiter then. Cancelled rather than expired shows the promotion came
	// from the owner's connection closing.
	require.ErrorIs(t, ownerAttempt.Err(), context.Canceled,
		"canceled queued owner did not immediately relinquish the claim")
}

func TestLeiosTxsOfferQueuedOwnerDeadlinePromotesWaiter(t *testing.T) {
	t.Parallel()
	o, point, txs := testLeiosTxOfferDeadlineFixture(t, 468)
	// A goroutine blocked on a real sync.Mutex cannot advance synctest time.
	// Let the production deadline expire while both connection locks are held.
	ownerGuard, waiterGuard := &leiosFetchGuard{}, &leiosFetchGuard{}
	ownerGuard.inflight.Store(1)
	waiterGuard.inflight.Store(1)
	unlockOwner := holdLeiosFetchWorker(t, ownerGuard)
	unlockWaiter := holdLeiosFetchWorker(t, waiterGuard)
	ownerDispatched := time.Now()
	o.dispatchLeiosTxOfferFetch(
		ownerGuard,
		&leiosTxOfferTestRequester{txs: txs},
		namedConnId("deadline-owner"),
		"deadline-owner",
		point,
		nil,
	)
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosTxFetchClaimsMu.Lock()
	claim := o.leiosTxFetchClaims[key]
	var originalCtx context.Context
	if claim != nil {
		originalCtx = claim.owner.attemptCtx
	}
	o.leiosTxFetchClaimsMu.Unlock()
	require.NotNil(t, originalCtx, "the queued owner must have an attempt context")
	deadline, hasDeadline := originalCtx.Deadline()
	require.True(t, hasDeadline, "the budget must start before activation")
	// The budget is one fixed attempt starting at dispatch, so its deadline
	// is bounded by the clock reads on either side of that call.
	require.False(t, deadline.Before(ownerDispatched.Add(leiosBackfillPerAttemptTimeout)),
		"the owner's budget started before its dispatch")
	require.False(t, deadline.After(time.Now().Add(leiosBackfillPerAttemptTimeout)),
		"the owner's budget exceeds one attempt from its dispatch")
	o.dispatchLeiosTxOfferFetch(
		waiterGuard,
		&leiosTxOfferTestRequester{txs: txs},
		namedConnId("deadline-waiter"),
		"deadline-waiter",
		point,
		nil,
	)
	o.leiosTxFetchClaimsMu.Lock()
	var waiter *leiosTxFetchCandidate
	if len(claim.waiters) == 1 {
		waiter = claim.waiters[0]
	}
	o.leiosTxFetchClaimsMu.Unlock()
	require.NotNil(t, waiter, "the second offer must queue behind the owner")
	testutil.RequireReceive(
		t, originalCtx.Done(), leiosBackfillPerAttemptTimeout+testutil.AsyncWait,
		"queued time did not consume the owner's fixed attempt budget",
	)
	require.ErrorIs(t, originalCtx.Err(), context.DeadlineExceeded)
	var waiterCtx context.Context
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		if claim.owner != waiter {
			return false
		}
		waiterCtx = waiter.attemptCtx
		return waiterCtx != nil
	}, testutil.AsyncWait, "expired queued owner did not promote its waiter")
	nextDeadline, hasDeadline := waiterCtx.Deadline()
	require.True(t, hasDeadline)
	require.True(t, nextDeadline.After(deadline),
		"the waiter must receive its own fresh attempt budget")
	// The waiter is promoted no earlier than the owner's deadline and no
	// later than the read above observed it.
	require.False(t, nextDeadline.Before(deadline.Add(leiosBackfillPerAttemptTimeout)),
		"the waiter's budget started before its promotion")
	require.False(t, nextDeadline.After(time.Now().Add(leiosBackfillPerAttemptTimeout)),
		"the waiter's budget exceeds one attempt from its promotion")
	testutil.RequireReceive(
		t, waiterCtx.Done(), leiosBackfillPerAttemptTimeout+testutil.AsyncWait,
		"queued waiter never expired",
	)
	require.ErrorIs(t, waiterCtx.Err(), context.DeadlineExceeded)
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		return o.leiosTxFetchClaims[key] == nil
	}, testutil.AsyncWait, "both expired attempts must release the claim")
	unlockOwner()
	unlockWaiter()
	testutil.WaitForCondition(t, func() bool {
		return ownerGuard.inflight.Load() == 0 && waiterGuard.inflight.Load() == 0
	}, testutil.AsyncWait, "both expired attempts must return their reservations")
}

func TestLeiosTxsOfferTransferredOwnerCannotFetchWhenDequeued(t *testing.T) {
	t.Parallel()
	o, point, txs := testLeiosTxOfferDeadlineFixture(t, 469)
	stale := &leiosTxOfferTestRequester{txs: txs}
	healthy := &leiosTxOfferTestRequester{txs: txs}
	ownerGuard := &leiosFetchGuard{}
	waiterGuard := &leiosFetchGuard{}
	ownerGuard.inflight.Store(1)
	waiterGuard.inflight.Store(1)
	ownerGuard.mu.Lock()
	ownerDone := make(chan any)
	o.dispatchLeiosTxOfferFetch(
		ownerGuard, stale, namedConnId("stale-owner"),
		"stale-owner", point, ownerDone,
	)
	o.dispatchLeiosTxOfferFetch(
		waiterGuard, healthy, namedConnId("stale-waiter"),
		"stale-waiter", point, nil,
	)
	close(ownerDone)
	require.Eventually(t, func() bool {
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		return ok && data.completeTxCache()
	}, testutil.AsyncWait, 10*time.Millisecond)
	ownerGuard.mu.Unlock()
	require.Eventually(t, func() bool {
		return ownerGuard.inflight.Load() == 0
	}, testutil.AsyncWait, 10*time.Millisecond)
	require.Zero(t, stale.requests,
		"a callback dequeued after ownership transfer must not fetch")
	require.Equal(t, 2, healthy.requests, "one request per batch")
}

func TestLeiosTxsOfferOtherPathCompletionRelaysTransactionsOnce(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x61)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(470, lcommon.Blake2b256Hash(manifestRaw).Bytes())
	o := newOuroboros(OuroborosConfig{
		EnableLeios: true, EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	o.leiosEBLog.registerConn("observer", nil, nil)
	announceTestEndorserBlock(
		t, o, point.Slot, lcommon.Blake2b256Hash(manifestRaw), len(manifestRaw),
	)
	guard := &leiosFetchGuard{}
	guard.inflight.Store(1)
	guard.mu.Lock()
	o.dispatchLeiosTxOfferFetch(
		guard, &leiosTxOfferTestRequester{txs: []cbor.RawMessage{tx}},
		namedConnId("alternate-completion"), "alternate-completion", point, nil,
	)
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, manifestRaw, []cbor.RawMessage{tx}, leiosStoreAuthoritative,
	))
	guard.mu.Unlock()
	require.Eventually(t, func() bool {
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		return ok && data.relayTransactionsOffered && guard.inflight.Load() == 0
	}, testutil.AsyncWait, 10*time.Millisecond)
	o.leiosEBLog.mu.Lock()
	defer o.leiosEBLog.mu.Unlock()
	txOffers := 0
	for _, entry := range o.leiosEBLog.items {
		if entry.entry.txOffer != nil && entry.entry.txOffer.Slot == point.Slot &&
			bytes.Equal(entry.entry.txOffer.Hash, point.Hash) {
			txOffers++
		}
	}
	require.Equal(t, 1, txOffers)
}

func TestLeiosTxsOfferCacheMissIntentSurvivesOwnerCancellation(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x62)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(471, lcommon.Blake2b256Hash(manifestRaw).Bytes())
	conn, _ := newLeiosFetchConversation(t, leiosFetchHandshake())
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	require.True(t, cm.AddConnection(conn, false, "cache-miss-owner"))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	o := newOuroboros(OuroborosConfig{
		ConnManager: cm, EnableLeios: true, EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	o.leiosEBLog.registerConn("observer", nil, nil)
	announceTestEndorserBlock(
		t, o, point.Slot, lcommon.Blake2b256Hash(manifestRaw), len(manifestRaw),
	)
	guard := o.leiosFetchGuardFor(conn.Id())
	guard.mu.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(guard.mu.Unlock) }
	t.Cleanup(unlock)
	ownerDone := make(chan any)
	o.leiosPeerAnnouncedForTest(conn.Id(), ownerDone, point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{
			ConnectionId: conn.Id(), ConnectionDoneChan: ownerDone,
		},
		oleiosnotify.NewMsgBlockTxsOffer(point),
	))
	close(ownerDone)
	require.Eventually(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		return o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)] == nil
	}, testutil.AsyncWait, 10*time.Millisecond,
		"canceled owner must release the exact-point claim")
	_, found := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.False(t, found, "relay intent alone must not appear as a manifest")
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, manifestRaw, []cbor.RawMessage{tx}, leiosStoreAuthoritative,
	))
	unlock()
	require.Eventually(t, func() bool {
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		return ok && data.relayTransactionsOffered && guard.inflight.Load() == 0
	}, testutil.AsyncWait, 10*time.Millisecond)
	o.leiosEBLog.mu.Lock()
	defer o.leiosEBLog.mu.Unlock()
	txOffers := 0
	for _, entry := range o.leiosEBLog.items {
		if entry.entry.txOffer != nil && entry.entry.txOffer.Slot == point.Slot &&
			bytes.Equal(entry.entry.txOffer.Hash, point.Hash) {
			txOffers++
		}
	}
	require.Equal(t, 1, txOffers,
		"alternate completion must publish the retained transaction offer once")
}

func TestLeiosRelayOfferIntentCacheIsBounded(t *testing.T) {
	t.Parallel()
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	invalid := ocommon.NewPoint(1, make([]byte, lcommon.Blake2b256Size+1))
	o.markLeiosEndorserBlockRelayOffer(invalid)
	require.Nil(t, o.leiosEndorserBlocks[leiosBlockKey(invalid.Slot, invalid.Hash)], "an invalid hash length must not retain relay intent")
	points := make([]ocommon.Point, leiosEndorserBlockCacheMaxEntries+1)
	for idx := range points {
		points[idx] = ocommon.NewPoint(
			uint64(idx+1),
			[]byte(fmt.Sprintf("%032d", idx+1)),
		)
		o.markLeiosEndorserBlockRelayOffer(points[idx])
	}
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	unique := make(map[*leiosEndorserBlockData]struct{})
	for _, data := range o.leiosEndorserBlocks {
		unique[data] = struct{}{}
	}
	require.LessOrEqual(t, len(unique), leiosEndorserBlockCacheMaxEntries)
	require.Nil(t, o.leiosEndorserBlocks[leiosBlockKey(points[0].Slot, points[0].Hash)], "the oldest distinct relay intent must be evicted at the cache cap")
	latest := o.leiosEndorserBlocks[leiosBlockKey(points[len(points)-1].Slot, points[len(points)-1].Hash)]
	require.NotNil(t, latest)
	require.True(t, latest.relayOfferRequested)
	require.False(t, latest.hasManifest())
}

func TestLeiosRelayOfferIntentCannotEvictManifest(t *testing.T) {
	t.Parallel()
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	manifestPoint, manifestRaw := testLeiosEndorserBlockRaw(t, 1)
	require.NoError(t, o.storeLeiosEndorserBlock(
		manifestPoint,
		manifestRaw,
		nil,
		leiosStoreAuthoritative,
	))

	points := make([]ocommon.Point, leiosEndorserBlockCacheMaxEntries)
	for idx := range points {
		points[idx] = ocommon.NewPoint(
			uint64(idx+2),
			[]byte(fmt.Sprintf("%032d", idx+1)),
		)
		o.markLeiosEndorserBlockRelayOffer(points[idx])
	}

	data, ok := o.lookupLeiosEndorserBlock(
		manifestPoint.Slot,
		manifestPoint.Hash,
	)
	require.True(t, ok, "relay intents must not evict a cached manifest")
	require.True(t, data.hasManifest())
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	require.Nil(t,
		o.leiosEndorserBlocks[leiosBlockKey(points[0].Slot, points[0].Hash)],
		"the oldest intent must be evicted before a cached manifest",
	)
}

func TestLeiosUnverifiedManifestCannotEvictVerifiedManifest(t *testing.T) {
	t.Parallel()
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	verifiedPoint, verifiedRaw := testLeiosEndorserBlockRaw(t, 1)
	require.NoError(t, o.storeLeiosEndorserBlock(
		verifiedPoint,
		verifiedRaw,
		nil,
		leiosStoreAuthoritative,
	))

	var oldestUnverified ocommon.Point
	for idx := 2; idx < leiosEndorserBlockCacheMaxEntries+2; idx++ {
		point, raw := testLeiosEndorserBlockRaw(t, idx)
		if idx == 2 {
			oldestUnverified = point
		}
		require.NoError(t, o.storeLeiosEndorserBlock(
			point,
			raw,
			nil,
			leiosStorePeerOffered,
		))
	}

	data, ok := o.lookupLeiosEndorserBlock(
		verifiedPoint.Slot,
		verifiedPoint.Hash,
	)
	require.True(t, ok, "unverified manifests must not evict verified content")
	require.True(t, data.slotVerified)
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	require.Nil(t,
		o.leiosEndorserBlocks[leiosBlockKey(
			oldestUnverified.Slot,
			oldestUnverified.Hash,
		)],
		"the oldest unverified manifest must be evicted before verified content",
	)
}

func TestLeiosRelayOfferIntentMergesWithPersistedCacheReload(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x63)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(472, lcommon.Blake2b256Hash(manifestRaw).Bytes())
	o := newTestOuroborosWithLeiosDB(t)
	o.leiosAnnouncementLedger = &fakeLeiosAnnouncementLedger{
		slotTime: time.Now(),
	}
	o.leiosEBLog.registerConn("observer", nil, nil)
	announceTestEndorserBlock(
		t, o, point.Slot, lcommon.Blake2b256Hash(manifestRaw), len(manifestRaw),
	)
	require.NoError(t, o.leiosDatabase().SetLeiosEB(
		point.Slot, point.Hash, manifestRaw, []cbor.RawMessage{tx},
	))
	const offerSource = "offer-source"
	o.markLeiosEndorserBlockRelayOfferFrom(point, offerSource)
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.True(t, data.hasManifest())
	require.True(t, data.completeTxCache())
	require.Equal(t, offerSource, data.relayOfferSource)
	data, ok = o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.True(t, data.relayTransactionsOffered)
	o.leiosEBLog.mu.Lock()
	defer o.leiosEBLog.mu.Unlock()
	txOffers := 0
	for _, entry := range o.leiosEBLog.items {
		if entry.entry.txOffer != nil && entry.entry.txOffer.Slot == point.Slot &&
			bytes.Equal(entry.entry.txOffer.Hash, point.Hash) {
			txOffers++
		}
	}
	require.Equal(t, 1, txOffers,
		"a persisted completion must publish retained transaction intent once")
}

func expireLeiosRelayIntent(
	t *testing.T,
	o *Ouroboros,
	point ocommon.Point,
) {
	t.Helper()
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosMu.Lock()
	defer o.leiosMu.Unlock()
	current := o.leiosEndorserBlocks[key]
	require.NotNil(t, current)
	require.False(t, current.hasManifest())
	expired := *current
	expired.insertedAt = time.Now().Add(-leiosEndorserBlockCacheTTL - time.Second)
	for _, cacheKey := range current.cacheKeys {
		if o.leiosEndorserBlocks[cacheKey] == current {
			o.leiosEndorserBlocks[cacheKey] = &expired
		}
	}
}

func TestLeiosExpiredRelayIntentIsRemovedOnDatabaseMiss(t *testing.T) {
	t.Parallel()
	o := newTestOuroborosWithLeiosDB(t)
	point := ocommon.NewPoint(
		473,
		lcommon.Blake2b256Hash([]byte("expired-missing-intent")).Bytes(),
	)
	o.markLeiosEndorserBlockRelayOffer(point)
	expireLeiosRelayIntent(t, o, point)
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.False(t, ok)
	require.Nil(t, data)
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	require.Nil(t,
		o.leiosEndorserBlocks[leiosBlockKey(point.Slot, point.Hash)],
		"an expired intent must be removed before a database miss returns",
	)
}

func TestLeiosExpiredRelayIntentDoesNotRelayDatabaseReload(t *testing.T) {
	t.Parallel()
	tx, ref := testLeiosManifestTx(t, 0x64)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(474, lcommon.Blake2b256Hash(manifestRaw).Bytes())
	o := newTestOuroborosWithLeiosDB(t)
	o.leiosEBLog.registerConn("observer", nil, nil)
	require.NoError(t, o.leiosDatabase().SetLeiosEB(
		point.Slot, point.Hash, manifestRaw, []cbor.RawMessage{tx},
	))
	o.markLeiosEndorserBlockRelayOffer(point)
	expireLeiosRelayIntent(t, o, point)
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.True(t, data.hasManifest())
	require.True(t, data.completeTxCache())
	require.False(t, data.relayOfferRequested)
	require.False(t, data.relayTransactionsOffered)
	o.leiosEBLog.mu.Lock()
	defer o.leiosEBLog.mu.Unlock()
	require.Empty(t, o.leiosEBLog.items,
		"an expired intent must not relay reloaded content")
}

func TestLeiosTxsOfferDisconnectedWaiterIsRemoved(t *testing.T) {
	t.Parallel()
	first, _ := newLeiosFetchConversation(t, leiosFetchHandshake())
	second, _ := newLeiosFetchConversation(t, leiosFetchHandshake())
	t.Cleanup(func() { _ = first.Close(context.Background()) })
	t.Cleanup(func() { _ = second.Close(context.Background()) })
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	require.True(t, cm.AddConnection(first, false, "first"))
	require.True(t, cm.AddConnection(second, false, "second"))
	o := newOuroboros(OuroborosConfig{
		ConnManager: cm, EnableLeios: true, EnableLeiosTxFetch: true,
	})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	firstGuard := o.leiosFetchGuardFor(first.Id())
	unlockFirst := holdLeiosFetchWorker(t, firstGuard)
	point := ocommon.NewPoint(463, bytes.Repeat([]byte{0x47}, 32))
	o.observeLeiosElectionForTest(point)
	firstDone := make(chan any)
	secondDone := make(chan any)
	o.leiosPeerAnnouncedForTest(first.Id(), firstDone, point)
	o.leiosPeerAnnouncedForTest(second.Id(), secondDone, point)
	offer := oleiosnotify.NewMsgBlockTxsOffer(point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{
			ConnectionId: first.Id(), ConnectionDoneChan: firstDone,
		},
		offer,
	))
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{
			ConnectionId: second.Id(), ConnectionDoneChan: secondDone,
		},
		offer,
	))
	requireLeiosTxFetchClaim(t, o, point, first.Id(), second.Id())
	close(secondDone)
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		claim := o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)]
		return claim != nil && len(claim.waiters) == 0 &&
			o.leiosFetchGuardFor(second.Id()).inflight.Load() == 0
	}, testutil.AsyncWait, "disconnected waiter remained eligible for handoff")
	close(firstDone)
	unlockFirst()
	testutil.WaitForCondition(t, func() bool {
		o.leiosTxFetchClaimsMu.Lock()
		defer o.leiosTxFetchClaimsMu.Unlock()
		return firstGuard.inflight.Load() == 0 &&
			o.leiosTxFetchClaims[leiosBlockKey(point.Slot, point.Hash)] == nil
	}, testutil.AsyncWait, "disconnected owner did not release the remaining claim")
}

func TestLeiosManifestOfferClaimContentionReleasesAdmission(t *testing.T) {
	t.Parallel()
	o, first, _ := newHeldManifestOfferPeers(t)
	point, raw := testLeiosEndorserBlockRaw(t, 200)
	offer := oleiosnotify.NewMsgBlockOffer(point, uint64(len(raw)))
	o.leiosPeerAnnouncedForTest(first.Id(), nil, point)
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosManifestFetchInProgress.Store(key, struct{}{})
	t.Cleanup(func() { o.leiosManifestFetchInProgress.Delete(key) })
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: first.Id()}, offer,
	))
	require.Zero(t, o.leiosFetchGuardFor(first.Id()).inflight.Load(),
		"losing a shared claim must return its admission slot")
	_, present := o.leiosManifestFetchInProgress.Load(key)
	require.True(t, present, "the other worker's claim must survive")
	for range leiosFetchMaxInflightPerConn {
		require.True(t, o.dispatchLeiosFetch(first.Id(), func() {}))
	}
	require.False(t, o.dispatchLeiosFetch(first.Id(), func() {}))
}

func TestLeiosManifestOfferRechecksCacheAfterDispatch(t *testing.T) {
	t.Parallel()
	point, raw := testLeiosEndorserBlockRaw(t, 200)
	var requests atomic.Int32
	conn, done := newLeiosFetchConversation(t, append(
		leiosFetchHandshake(),
		ouroboros_mock.ConversationEntryInput{
			ProtocolId: leiosfetch.ProtocolId,
			Message:    leiosfetch.NewMsgBlockRequest(point),
			MsgFromCborFunc: func(kind uint, data []byte) (protocol.Message, error) {
				requests.Add(1)
				return leiosfetch.NewMsgFromCbor(kind, data)
			},
		},
		ouroboros_mock.ConversationEntryOutput{
			ProtocolId: leiosfetch.ProtocolId, IsResponse: true,
			Messages: []protocol.Message{leiosfetch.NewMsgBlock(raw)},
		},
	))
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	require.True(t, cm.AddConnection(conn, false, "peer"))
	o := newOuroboros(OuroborosConfig{ConnManager: cm, EnableLeios: true})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	guard := o.leiosFetchGuardFor(conn.Id())
	guard.mu.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(guard.mu.Unlock) }
	t.Cleanup(unlock)
	o.observeLeiosElectionForTest(point)
	o.leiosPeerAnnouncedForTest(conn.Id(), nil, point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
		oleiosnotify.NewMsgBlockOffer(point, uint64(len(raw))),
	))
	require.Equal(t, int32(1), guard.inflight.Load())
	// Model another fetch completing after admission but before this worker
	// acquires its guard. The entry-point cache check has already missed.
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(point, raw, nil, leiosStorePeerOffered),
	)
	unlock()
	testutil.WaitForCondition(t, func() bool {
		return guard.inflight.Load() == 0
	}, testutil.AsyncWait, "queued manifest worker must finish")
	require.Zero(
		t,
		requests.Load(),
		"a cache-filled queued offer must not fetch the manifest again",
	)
	_, claimed := o.leiosManifestFetchInProgress.Load(
		leiosBlockKey(point.Slot, point.Hash),
	)
	require.False(t, claimed, "cache-hit worker must release its claim")
	// Positive control: the still-live mock must observe an actual request.
	ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
	defer cancel()
	_, err := conn.LeiosFetch().Client.BlockRequest(ctx, point)
	require.NoError(t, err)
	requireLeiosFetchConversationDone(t, done)
	require.Equal(t, int32(1), requests.Load())
}

func TestLeiosManifestOfferReleasesClaimAfterSuccessfulFetch(t *testing.T) {
	t.Parallel()
	point, raw := testLeiosEndorserBlockRaw(t, 200)
	conn, done := newLeiosFetchConversation(t, append(
		leiosFetchHandshake(),
		ouroboros_mock.ConversationEntryInput{
			ProtocolId: leiosfetch.ProtocolId, MessageType: leiosfetch.MessageTypeBlockRequest,
		},
		ouroboros_mock.ConversationEntryOutput{
			ProtocolId: leiosfetch.ProtocolId, IsResponse: true,
			Messages: []protocol.Message{leiosfetch.NewMsgBlock(raw)},
		},
	))
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	require.True(t, cm.AddConnection(conn, false, "peer"))
	o := newOuroboros(OuroborosConfig{ConnManager: cm, EnableLeios: true})
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	o.observeLeiosElectionForTest(point)
	o.leiosPeerAnnouncedForTest(conn.Id(), nil, point)
	require.NoError(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
		oleiosnotify.NewMsgBlockOffer(point, uint64(len(raw))),
	))
	requireLeiosFetchConversationDone(t, done)
	guard := o.leiosFetchGuardFor(conn.Id())
	testutil.WaitForCondition(t, func() bool {
		return guard.inflight.Load() == 0
	}, testutil.AsyncWait, "successful manifest worker must finish")
	cached, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(
		t,
		ok,
		"successful manifest fetch must populate the occurrence cache",
	)
	require.Equal(t, []byte(raw), cached.blockRaw)
	_, claimed := o.leiosManifestFetchInProgress.Load(
		leiosBlockKey(point.Slot, point.Hash),
	)
	require.False(
		t,
		claimed,
		"successful manifest fetch must release its claim",
	)
}
