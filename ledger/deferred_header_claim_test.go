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

package ledger

import (
	"bytes"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestDeferredHeaderClaimsKeepMarkerUntilLastCopyIsDiscarded(t *testing.T) {
	t.Parallel()

	ls, db := newEligibilityTestLedger(t, nil)
	point := ocommon.NewPoint(42, testHashBytes("retained-deferred-header"))
	key := headerValidationPointKey(point)
	source := ouroboros.ConnectionId{
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
	}
	stale := ls.markDeferredHeaderValidationFrom(point, source)
	require.NoError(t, ls.persistDeferredHeaderValidation(point))
	live := ls.markDeferredHeaderValidationFrom(point, source)
	require.NoError(t, ls.persistDeferredHeaderValidation(point))

	// Identical points and sources still own distinct claims. A batch
	// discard, its retry, and a fully verified copy cannot release live's.
	require.NoError(t, ls.discardStaleBlockfetchBatch([]pendingBlockfetchEvent{{
		BlockfetchEvent: BlockfetchEvent{Point: point, ConnectionId: source},
		deferredClaim:   stale,
	}}))
	require.NoError(t, ls.discardBlockfetchCopy(point, stale))
	require.NoError(t, ls.discardBlockfetchCopy(point, nil))
	require.Equal(t, source, ls.deferredHeaderSource(point))
	found, err := db.HasDeferredHeaderMarker(key)
	require.NoError(t, err)
	require.True(t, found, "a surviving copy still needs a durable marker")

	abandoned := ls.markDeferredHeaderValidationFrom(point, source)
	require.NoError(t, ls.persistDeferredHeaderValidation(point))
	ls.pendingBlockfetchEvents = []pendingBlockfetchEvent{{
		BlockfetchEvent: BlockfetchEvent{Point: point, ConnectionId: source},
		deferredClaim:   abandoned,
	}}
	ls.blockfetchRequestRangeCleanup()
	require.Empty(t, ls.pendingBlockfetchEvents)

	require.NoError(t, ls.discardBlockfetchCopy(point, live))
	required, _, err := ls.deferredHeaderValidationRequiredWithMode(point, false)
	require.NoError(t, err)
	require.False(t, required, "discarding the last claim removes the marker")
}

func TestDeferredHeaderClaimReleaseKeepsSurvivingSource(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{}
	point := ocommon.NewPoint(43, testHashBytes("surviving-header-source"))
	source := ouroboros.ConnectionId{
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
	}
	otherSource := ouroboros.ConnectionId{
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3002},
	}
	ls.markDeferredHeaderValidationFrom(point, source)
	persistFailed := ls.markDeferredHeaderValidationFrom(point, otherSource)

	require.False(t, ls.releaseDeferredHeaderClaim(point, persistFailed))
	require.Equal(t, source, ls.deferredHeaderSource(point))
}

func TestDeferredHeaderClaimDoesNotDisplaceRestoredMarker(t *testing.T) {
	t.Parallel()

	ls, db := newEligibilityTestLedger(t, nil)
	point := ocommon.NewPoint(44, testHashBytes("restored-deferred-header"))
	key := headerValidationPointKey(point)
	require.NoError(t, db.SetDeferredHeaderMarker(key))
	require.NoError(t, ls.repopulateDeferredHeaderValidation())

	fetched := ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(point))
	require.NoError(t, ls.discardBlockfetchCopy(point, fetched))

	_, pending := ls.takeDeferredHeaderValidation(point)
	require.True(t, pending, "only apply or retention may resolve a restored marker")
	found, err := db.HasDeferredHeaderMarker(key)
	require.NoError(t, err)
	require.True(t, found, "taking the in-memory marker does not commit removal")
	require.NoError(t, ls.clearPersistentDeferredHeaderValidation(point, nil))
	found, err = db.HasDeferredHeaderMarker(key)
	require.NoError(t, err)
	require.False(t, found)
}

func TestDeferredHeaderClaimAdoptionRetainsOnePointPin(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{}
	point := ocommon.NewPoint(48, testHashBytes("adopted-deferred-header"))
	source := testRecycleConnId()
	for range 2 {
		fetched := ls.markDeferredHeaderValidationFrom(point, source)
		require.False(t, ls.finishDeferredHeaderClaim(point, fetched, true))
		require.Empty(t, ls.deferredHeaderValidation[headerValidationPointKey(point)].claims,
			"the accepted copy passed ownership to the point")
	}
	discarded := ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	require.NoError(t, ls.discardBlockfetchCopy(point, discarded))

	got, retained := ls.takeDeferredHeaderValidation(point)
	require.True(t, retained, "late cleanup did not release the accepted point")
	require.Equal(t, source, got)
}

func TestDeferredHeaderCleanupKeepsReclaimedMarker(t *testing.T) {
	t.Parallel()

	ls, db := newEligibilityTestLedger(t, nil)
	point := ocommon.NewPoint(45, testHashBytes("reclaimed-deferred-header"))
	key := headerValidationPointKey(point)
	old := ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(point))
	require.True(t, ls.releaseDeferredHeaderClaim(point, old))

	fresh := ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(point))
	require.NoError(t, ls.clearPersistentDeferredHeaderValidation(point, nil))
	found, err := db.HasDeferredHeaderMarker(key)
	require.NoError(t, err)
	require.True(t, found, "cleanup must preserve a new claim's marker")

	require.NoError(t, ls.discardBlockfetchCopy(point, fresh))
}

type deferredHeaderMarkerDeleteGate struct {
	blob.BlobStore
	key           []byte
	deleteStarted chan struct{}
	releaseDelete <-chan struct{}
	setStarted    chan struct{}
}

func (s *deferredHeaderMarkerDeleteGate) Delete(txn dbtypes.Txn, key []byte) error {
	if bytes.Equal(key, s.key) {
		close(s.deleteStarted)
		<-s.releaseDelete
	}
	return s.BlobStore.Delete(txn, key)
}

func (s *deferredHeaderMarkerDeleteGate) Set(txn dbtypes.Txn, key, value []byte) error {
	if bytes.Equal(key, s.key) {
		close(s.setStarted)
	}
	return s.BlobStore.Set(txn, key, value)
}

func TestDeferredHeaderClaimPersistsAfterInFlightCleanup(t *testing.T) {
	t.Parallel()

	ls, db := newEligibilityTestLedger(t, nil)
	point := ocommon.NewPoint(46, testHashBytes("deferred-marker-write-order"))
	key := headerValidationPointKey(point)
	old := ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(point))

	releaseDelete := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseDelete) })
	gate := &deferredHeaderMarkerDeleteGate{
		BlobStore:     db.Blob(),
		key:           []byte(dbtypes.DeferredHeaderMarkerKeyPrefix + key),
		deleteStarted: make(chan struct{}),
		releaseDelete: releaseDelete,
		setStarted:    make(chan struct{}),
	}
	db.SetBlobStore(gate)

	var workers sync.WaitGroup
	defer workers.Wait()
	defer release()
	deleted := make(chan error, 1)
	workers.Go(func() { deleted <- ls.discardBlockfetchCopy(point, old) })
	testutil.RequireReceive(t, gate.deleteStarted, testutil.AsyncWait, "marker deletion started")

	ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	persistStarted := make(chan struct{})
	persisted := make(chan error, 1)
	workers.Go(func() {
		close(persistStarted)
		persisted <- ls.persistDeferredHeaderValidation(point)
	})
	testutil.RequireReceive(t, persistStarted, testutil.AsyncWait, "marker writer started")
	testutil.RequireNoReceive(t, gate.setStarted, 100*time.Millisecond,
		"the new claim's write must wait for cleanup")

	release()
	require.NoError(t, testutil.RequireReceive(t, deleted, testutil.AsyncWait, "marker deletion"))
	require.NoError(t, testutil.RequireReceive(t, persisted, testutil.AsyncWait, "fresh marker persistence"))
	found, err := db.HasDeferredHeaderMarker(key)
	require.NoError(t, err)
	require.True(t, found, "cleanup must not erase a fresh durable claim")
}
