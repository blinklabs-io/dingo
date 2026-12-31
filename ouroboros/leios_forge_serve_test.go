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
	"testing"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosfetch "github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	"github.com/stretchr/testify/require"
)

func TestEnqueueLeiosPrototypeVote(t *testing.T) {
	t.Parallel()

	o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}
	const connA = "peer-a"
	const connB = "peer-b"
	o.leiosEBLog.registerConn(connA, nil, nil)
	o.leiosEBLog.registerConn(connB, nil, nil)
	vote := lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: lcommon.NewBlake2b256([]byte("announcing-rb")),
		VoterId:          7,
		VoteSignature:    make([]byte, lcommon.LeiosBlsSignatureSize),
	}

	for _, connKey := range []string{connA, connB} {
		markLeiosRbAnnounced(o.leiosEBLog, connKey, vote.AnnouncingRbHash)
	}

	o.EnqueueLeiosPrototypeVote(vote, time.Time{})
	for _, connKey := range []string{connA, connB} {
		entry, _ := o.leiosEBLog.next(connKey)
		require.NotNil(t, entry)
		require.NotNil(t, entry.vote)
		require.Equal(t, vote, *entry.vote)
		require.Nil(t, entry.point)
	}
}

func TestEnqueueLeiosPrototypeVoteFromPeerExcludesOrigin(t *testing.T) {
	t.Parallel()

	o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}
	const originConn = "peer-origin"
	const otherConn = "peer-other"
	o.leiosEBLog.registerConn(originConn, nil, nil)
	o.leiosEBLog.registerConn(otherConn, nil, nil)
	vote := lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: lcommon.NewBlake2b256([]byte("announcing-rb")),
		VoterId:          7,
		VoteSignature:    make([]byte, lcommon.LeiosBlsSignatureSize),
	}

	markLeiosRbAnnounced(o.leiosEBLog, otherConn, vote.AnnouncingRbHash)

	o.EnqueueLeiosPrototypeVoteFromPeer(vote, originConn, time.Time{})

	// The caught-up origin advances during append. It neither pins the entry
	// while idle nor creates a delivery reservation or retry claim.
	require.Equal(t, 1, o.leiosEBLog.cursors[originConn])
	require.NotContains(t, o.leiosEBLog.reservations, originConn)
	require.NotContains(t, o.leiosEBLog.retryCursors, originConn)
	require.Empty(t, o.leiosEBLog.retries)
	entry, _ := o.leiosEBLog.next(originConn)
	require.Nil(t, entry)

	entry, _ = o.leiosEBLog.next(otherConn)
	require.NotNil(t, entry)
	require.NotNil(t, entry.vote)
	require.Equal(t, vote, *entry.vote)
	o.leiosEBLog.complete(otherConn, nil, true)

	// Once the other peer receives the vote, the skipped origin cursor no
	// longer prevents normal head pruning.
	require.Empty(t, o.leiosEBLog.items)
	require.Equal(t, 1, o.leiosEBLog.base)
}

func TestLeiosForgedEBLogSkipsOriginAfterPriorDelivery(t *testing.T) {
	t.Parallel()

	o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}
	const originConn = "peer-origin"
	const otherConn = "peer-other"
	o.leiosEBLog.registerConn(originConn, nil, nil)
	o.leiosEBLog.registerConn(otherConn, nil, nil)
	localBefore := lcommon.LeiosPrototypeVote{VoterId: 1}
	fromOriginA := lcommon.LeiosPrototypeVote{VoterId: 2}
	fromOriginB := lcommon.LeiosPrototypeVote{VoterId: 4}
	localAfter := lcommon.LeiosPrototypeVote{VoterId: 3}
	for _, connKey := range []string{originConn, otherConn} {
		markLeiosRbAnnounced(o.leiosEBLog, connKey, localBefore.AnnouncingRbHash)
	}

	o.EnqueueLeiosPrototypeVote(localBefore, time.Time{})
	originEntry, _ := o.leiosEBLog.next(originConn)
	require.NotNil(t, originEntry)
	require.Equal(t, localBefore, *originEntry.vote)

	// The origin is still reserved on the preceding local vote, so append
	// cannot advance it across the excluded entries yet.
	o.EnqueueLeiosPrototypeVoteFromPeer(fromOriginA, originConn, time.Time{})
	o.EnqueueLeiosPrototypeVoteFromPeer(fromOriginB, originConn, time.Time{})
	require.Equal(t, 0, o.leiosEBLog.cursors[originConn])
	o.leiosEBLog.complete(originConn, nil, true)

	// Completing the preceding delivery advances across both excluded votes
	// without creating a reservation. The following local vote is still sent.
	require.Equal(t, 3, o.leiosEBLog.cursors[originConn])
	require.NotContains(t, o.leiosEBLog.reservations, originConn)
	require.NotContains(t, o.leiosEBLog.retryCursors, originConn)
	require.Empty(t, o.leiosEBLog.retries)
	o.EnqueueLeiosPrototypeVote(localAfter, time.Time{})
	originEntry, _ = o.leiosEBLog.next(originConn)
	require.NotNil(t, originEntry)
	require.Equal(t, localAfter, *originEntry.vote)

	for _, want := range []lcommon.LeiosPrototypeVote{
		localBefore,
		fromOriginA,
		fromOriginB,
		localAfter,
	} {
		otherEntry, _ := o.leiosEBLog.next(otherConn)
		require.NotNil(t, otherEntry)
		require.Equal(t, want, *otherEntry.vote)
		o.leiosEBLog.complete(otherConn, nil, true)
	}
	o.leiosEBLog.complete(originConn, nil, true)
	require.Empty(t, o.leiosEBLog.items)
}

func TestLeiosForgedEBLogOriginReconnectSkipsExcludedRetry(t *testing.T) {
	t.Parallel()

	log := newLeiosForgedEBLog()
	const originConn = "peer-origin"
	const failedConnA = "peer-failed-a"
	const failedConnB = "peer-failed-b"
	log.registerConn(originConn, nil, nil)
	log.registerConn(failedConnA, nil, nil)
	log.registerConn(failedConnB, nil, nil)
	excludedVote := lcommon.LeiosPrototypeVote{VoterId: 1}
	eligibleVote := lcommon.LeiosPrototypeVote{VoterId: 2}
	for _, connKey := range []string{failedConnA, failedConnB} {
		markLeiosRbAnnounced(log, connKey, excludedVote.AnnouncingRbHash)
	}
	log.append(leiosForgedEBEntry{
		vote:           &excludedVote,
		excludeConnKey: originConn,
	})
	log.append(leiosForgedEBEntry{vote: &eligibleVote})

	entry, _ := log.next(failedConnA)
	require.NotNil(t, entry)
	require.Equal(t, excludedVote, *entry.vote)
	log.complete(failedConnA, nil, false)
	log.removeConn(failedConnA)

	entry, _ = log.next(failedConnB)
	require.NotNil(t, entry)
	require.Equal(t, excludedVote, *entry.vote)
	log.complete(failedConnB, nil, true)
	entry, _ = log.next(failedConnB)
	require.NotNil(t, entry)
	require.Equal(t, eligibleVote, *entry.vote)
	log.complete(failedConnB, nil, false)
	log.removeConn(failedConnB)

	// Re-registering the source must leave the excluded retry owed and claim
	// only the eligible retry. Delivering the latter must decrement its own
	// count rather than being misclassified as a normal delivery.
	log.removeConn(originConn)
	log.registerConn(originConn, nil, nil)
	markLeiosRbAnnounced(log, originConn, eligibleVote.AnnouncingRbHash)
	require.Equal(t, 1, log.cursors[originConn])
	require.Equal(t, 1, log.retryCursors[originConn])
	require.Equal(t, 1, log.retries[0])
	require.Equal(t, 1, log.retries[1])
	entry, _ = log.next(originConn)
	require.NotNil(t, entry)
	require.Equal(t, eligibleVote, *entry.vote)
	require.True(t, log.reservations[originConn].retry)
	log.complete(originConn, nil, true)
	require.Equal(t, 1, log.retries[0])
	require.NotContains(t, log.retries, 1)

	const eligibleRetryConn = "peer-eligible-retry"
	log.registerConn(eligibleRetryConn, nil, nil)
	markLeiosRbAnnounced(log, eligibleRetryConn, excludedVote.AnnouncingRbHash)
	entry, _ = log.next(eligibleRetryConn)
	require.NotNil(t, entry)
	require.Equal(t, excludedVote, *entry.vote)
	require.True(t, log.reservations[eligibleRetryConn].retry)
	log.complete(eligibleRetryConn, nil, true)
	log.removeConn(eligibleRetryConn)
	log.removeConn(originConn)
	require.Empty(t, log.items)
	require.Empty(t, log.retries)
}

func TestLeiosForgedEBLogCommitsOnlyAfterDelivery(t *testing.T) {
	t.Parallel()

	log := newLeiosForgedEBLog()
	const connKey = "peer-a"
	log.registerConn(connKey, nil, nil)
	first := ocommon.Point{Slot: 1, Hash: []byte{1}}
	second := ocommon.Point{Slot: 2, Hash: []byte{2}}
	log.append(leiosForgedEBEntry{point: &first})
	log.append(leiosForgedEBEntry{point: &second})

	entry, _ := log.next(connKey)
	require.NotNil(t, entry)
	require.Equal(t, first, *entry.point)
	// Merely selecting a response must not advance the cursor, and a request
	// arriving before that send is reported must not offer it again.
	require.Equal(t, 0, log.cursors[connKey])
	entry, _ = log.next(connKey)
	require.Nil(t, entry)
	require.Equal(t, 0, log.cursors[connKey])

	log.complete(connKey, nil, true)
	entry, _ = log.next(connKey)
	require.NotNil(t, entry)
	require.Equal(t, second, *entry.point)
}

func TestLeiosForgedEBLogRetriesFailedDeliveryAfterReconnect(t *testing.T) {
	t.Parallel()

	log := newLeiosForgedEBLog()
	const failedConn = "peer-a"
	log.registerConn(failedConn, nil, nil)
	vote := lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: lcommon.NewBlake2b256([]byte("announcing-rb")),
		VoterId:          7,
		VoteSignature:    make([]byte, lcommon.LeiosBlsSignatureSize),
	}
	markLeiosRbAnnounced(log, failedConn, vote.AnnouncingRbHash)
	log.append(leiosForgedEBEntry{vote: &vote})

	entry, _ := log.next(failedConn)
	require.NotNil(t, entry)
	require.Equal(t, vote, *entry.vote)
	log.complete(failedConn, nil, false)
	// A failed send is immediately retryable while the connection remains up.
	retry, _ := log.next(failedConn)
	require.NotNil(t, retry)
	require.Equal(t, vote, *retry.vote)
	log.removeConn(failedConn)

	const reconnected = "peer-b"
	log.registerConn(reconnected, nil, nil)
	markLeiosRbAnnounced(log, reconnected, vote.AnnouncingRbHash)
	retry, _ = log.next(reconnected)
	require.NotNil(t, retry)
	require.Equal(t, vote, *retry.vote)
	log.complete(reconnected, nil, true)
	log.removeConn(reconnected)

	// Successful retry releases the pinned entry; a later peer starts at tail.
	const laterConn = "peer-c"
	log.registerConn(laterConn, nil, nil)
	entry, _ = log.next(laterConn)
	require.Nil(t, entry)
}

func TestLeiosForgedEBLogOtherPeerDoesNotConsumeFailedRetry(t *testing.T) {
	t.Parallel()

	log := newLeiosForgedEBLog()
	const failedConn = "peer-a"
	const healthyConn = "peer-b"
	log.registerConn(failedConn, nil, nil)
	log.registerConn(healthyConn, nil, nil)
	point := ocommon.Point{Slot: 1, Hash: []byte{1}}
	log.append(leiosForgedEBEntry{point: &point})

	entry, _ := log.next(failedConn)
	require.NotNil(t, entry)
	require.Equal(t, point, *entry.point)
	log.complete(failedConn, nil, false)

	entry, _ = log.next(healthyConn)
	require.NotNil(t, entry)
	require.Equal(t, point, *entry.point)
	log.complete(healthyConn, nil, true)
	log.removeConn(failedConn)
	log.removeConn(healthyConn)

	const reconnected = "peer-a-reconnected"
	log.registerConn(reconnected, nil, nil)
	retry, _ := log.next(reconnected)
	require.NotNil(t, retry)
	require.Equal(t, point, *retry.point)
	log.complete(reconnected, nil, true)
}

func TestLeiosForgedEBLogReconnectClearsConsecutiveRetries(t *testing.T) {
	t.Parallel()

	log := newLeiosForgedEBLog()
	const firstFailedConn = "peer-a"
	const secondFailedConn = "peer-b"
	log.registerConn(firstFailedConn, nil, nil)
	log.registerConn(secondFailedConn, nil, nil)
	first := ocommon.Point{Slot: 1, Hash: []byte{1}}
	second := ocommon.Point{Slot: 2, Hash: []byte{2}}
	log.append(leiosForgedEBEntry{point: &first})
	log.append(leiosForgedEBEntry{point: &second})

	entry, _ := log.next(firstFailedConn)
	require.NotNil(t, entry)
	require.Equal(t, first, *entry.point)
	log.complete(firstFailedConn, nil, false)
	log.removeConn(firstFailedConn)

	entry, _ = log.next(secondFailedConn)
	require.NotNil(t, entry)
	require.Equal(t, first, *entry.point)
	log.complete(secondFailedConn, nil, true)
	entry, _ = log.next(secondFailedConn)
	require.NotNil(t, entry)
	require.Equal(t, second, *entry.point)
	log.complete(secondFailedConn, nil, false)
	log.removeConn(secondFailedConn)

	const reconnected = "peer-reconnected"
	log.registerConn(reconnected, nil, nil)
	entry, _ = log.next(reconnected)
	require.NotNil(t, entry)
	require.Equal(t, first, *entry.point)
	log.complete(reconnected, nil, true)
	entry, _ = log.next(reconnected)
	require.NotNil(t, entry)
	require.Equal(t, second, *entry.point)
	log.complete(reconnected, nil, true)
	log.removeConn(reconnected)

	require.Empty(t, log.retries)
	const laterConn = "peer-later"
	log.registerConn(laterConn, nil, nil)
	entry, _ = log.next(laterConn)
	require.Nil(t, entry)
}

// TestServeForgedEndorserBlockTxs verifies that a locally-forged endorser
// block's transaction bodies are stored alongside its manifest so the
// leios-fetch server can serve them, in manifest order, honoring the requested
// bitmap. Each served transaction is the forged block_transaction itself; the
// protocol layer adds the tag-24 wrapping on the wire.
func TestServeForgedEndorserBlockTxs(t *testing.T) {
	t.Parallel()

	o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}

	// Three forged standalone transaction bodies.
	bodies := [][]byte{
		testDijkstraTx(t, 1),
		testDijkstraTx(t, 2),
		testDijkstraTx(t, 3),
	}
	// Build the manifest in the same order as the bodies.
	refs := make([]lcommon.LeiosTransactionReference, len(bodies))
	for i, b := range bodies {
		refs[i] = lcommon.LeiosTransactionReference{
			TransactionHash: lcommon.Blake2b256Hash(b),
			TransactionSize: uint32(len(b)), //nolint:gosec // small test bodies
		}
	}
	ebCbor, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: refs,
	}.MarshalCBOR()
	require.NoError(t, err)
	ebHash := lcommon.Blake2b256Hash(ebCbor).Bytes()
	const slot = uint64(42)

	// Forge + broadcast: this stores the EB with its transaction bodies.
	require.NoError(t, o.BroadcastEndorserBlock(slot, ebHash, ebCbor, bodies))
	point := ocommon.Point{Slot: slot, Hash: ebHash}

	// Full request: all three transactions. MSB-first, so offsets 0..2 are the
	// top three bits 63,62,61 (see leiosWindowNeededMask).
	resp, err := o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: uint64(0b111) << 61},
	)
	require.NoError(t, err)
	msg, ok := resp.(*oleiosfetch.MsgBlockTxs)
	require.True(t, ok)
	require.Len(t, msg.TxsRaw, len(bodies))
	for i, raw := range msg.TxsRaw {
		require.Equalf(
			t,
			bodies[i],
			[]byte(raw),
			"served tx %d should be the forged body",
			i,
		)
	}

	// Partial request: only transaction index 1 (MSB-first: bit 62).
	resp2, err := o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: 1 << 62},
	)
	require.NoError(t, err)
	msg2, ok := resp2.(*oleiosfetch.MsgBlockTxs)
	require.True(t, ok)
	require.Len(t, msg2.TxsRaw, 1)
	require.Equal(t, bodies[1], []byte(msg2.TxsRaw[0]))
}
