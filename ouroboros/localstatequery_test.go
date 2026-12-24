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
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	"github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// hasLocalStateQueryAcquisition reports whether a connection still owns a
// pinned point or a session, including a session acquired at the live tip.
func (o *Ouroboros) hasLocalStateQueryAcquisition(connID ouroboros.ConnectionId) bool {
	o.localstatequeryAcquireMutex.Lock()
	defer o.localstatequeryAcquireMutex.Unlock()
	_, hasPoint := o.localstatequeryAcquiredPoints[connID]
	_, hasSession := o.localstatequerySessions[connID]
	return hasPoint || hasSession
}

func TestReleaseLocalStateQueryAcquiredPointOwnerKeepsReplacement(
	t *testing.T,
) {
	t.Parallel()

	connID := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3002},
	)
	oldOwner := olocalstatequery.NewServer(protocol.ProtocolOptions{}, nil)
	replacement := olocalstatequery.NewServer(protocol.ProtocolOptions{}, nil)
	o := &Ouroboros{
		localstatequeryAcquiredPoints: map[ouroboros.ConnectionId]ledger.QueryPoint{
			connID: {Slot: 100, Hash: []byte{0xAB}},
		},
		localstatequeryOwners: map[ouroboros.ConnectionId]*olocalstatequery.Server{
			connID: replacement,
		},
	}

	o.ReleaseLocalStateQueryAcquiredPointOwner(connID, oldOwner)
	require.True(t, o.hasLocalStateQueryAcquisition(connID))

	o.ReleaseLocalStateQueryAcquiredPointOwner(connID, replacement)
	require.False(t, o.hasLocalStateQueryAcquisition(connID))
}

// TestLocalstatequeryServerAcquire_PointAheadOfTip_GracefulFailure is the
// ahead-of-tip Acquire regression. Before the fix, localstatequeryServerAcquire
// unconditionally accepted any AcquireSpecificPoint, deferring the actual
// tip-validity check to the first Query -- and a rejection surfacing there
// has no graceful wire-level reply (unlike a rejection at Acquire time), so
// it propagated as a fatal protocol error and gouroboros tore the whole
// LocalStateQuery connection down instead of just failing one Acquire.
//
// Acquiring a point ahead of this node's own current tip is not a client
// bug: it is the ordinary result of two independently-syncing nodes (this
// node and whatever reference the caller derived the point from) not
// advancing in perfect lockstep, which happens on close to every block at
// real cadence. It must fail gracefully -- an error errors.Is-matching
// gouroboros' own olocalstatequery.ErrAcquireFailurePointNotOnChain, which
// its server (handleAcquire/handleReAcquire) translates into a wire-level
// AcquireFailure reply -- not with an arbitrary error gouroboros has no
// graceful handling for.
func TestLocalstatequeryServerAcquire_PointAheadOfTip_GracefulFailure(
	t *testing.T,
) {
	t.Parallel()

	ls, db := newTestLedgerStateWithChain(t, 2)
	o := newDirectLocalStateQueryTestOuroboros(t, ls)

	tipHash := bytes.Repeat([]byte{1}, 32)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1, tipHash),
	}, nil))

	aheadHash := bytes.Repeat([]byte{2}, 32)
	connID := ouroboros.ConnectionId{}
	err := o.localstatequeryServerAcquire(
		olocalstatequery.CallbackContext{ConnectionId: connID},
		olocalstatequery.AcquireSpecificPoint{
			Point: ocommon.NewPoint(2, aheadHash),
		},
		false,
	)
	require.Error(t, err)
	require.True(
		t,
		errors.Is(err, olocalstatequery.ErrAcquireFailurePointNotOnChain),
		"expected a gracefully-mapped AcquireFailurePointNotOnChain, got: %v",
		err,
	)

	o.localstatequeryAcquireMutex.Lock()
	_, recorded := o.localstatequeryAcquiredPoints[connID]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(
		t, recorded,
		"a rejected Acquire must not record the unvalidated point",
	)
}

// TestLocalstatequeryServerAcquire_PointOnChain_Succeeds is the companion
// positive case: a specific point genuinely matching this node's chain at
// that slot must still be accepted and recorded, unchanged from before the
// fix.
func TestLocalstatequeryServerAcquire_PointOnChain_Succeeds(t *testing.T) {
	t.Parallel()

	ls, db := newTestLedgerStateWithChain(t, 2)
	o := newDirectLocalStateQueryTestOuroboros(t, ls)

	tipHash := bytes.Repeat([]byte{2}, 32)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(2, tipHash),
	}, nil))
	// VerifyPointQueryable now also exercises queryHardFork's
	// HardForkCurrentEraQuery case, which needs an epoch record covering
	// the acquired slot to resolve an era from --
	// newTestLedgerStateWithChain seeds blocks only.
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetEpoch(
		0, 0, nil, nil, nil, nil, 0, 1, 100, nil,
	),
	)
	// GetAccountState needs a network_state row at or before the acquired
	// slot; genesis sync writes this slot-0 baseline on a real node.
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetNetworkState(0, 0, 0, nil))

	connID := ouroboros.ConnectionId{}
	err := o.localstatequeryServerAcquire(
		olocalstatequery.CallbackContext{ConnectionId: connID},
		olocalstatequery.AcquireSpecificPoint{
			Point: ocommon.NewPoint(2, tipHash),
		},
		false,
	)
	require.NoError(t, err)

	o.localstatequeryAcquireMutex.Lock()
	recorded, ok := o.localstatequeryAcquiredPoints[connID]
	o.localstatequeryAcquireMutex.Unlock()
	require.True(t, ok)
	require.Equal(t, uint64(2), recorded.Slot)
}

// TestLocalstatequeryServerAcquire_UnexpectedError_MappedToPointTooOld
// covers a regression: an error VerifyPointQueryable returns matching neither
// ledger.ErrPointNotOnChain nor ledger.ErrHistoricalStateUnavailable --
// e.g. a real database error inside one of its own reads, not the point
// genuinely being unqueryable -- was previously returned bare. gouroboros'
// handleAcquire treats any non-sentinel error as fatal and tears the whole
// connection down, reintroducing the exact connection-killing failure mode
// this whole mechanism exists to avoid, just triggered a different way.
// Closing the database out from under a genuinely on-chain point forces
// VerifyPointQueryable's own reads to fail with a raw "database closed"
// style error, matching neither sentinel -- exactly the shape this handler
// must map to a graceful AcquireFailurePointTooOld instead of propagating
// bare.
func TestLocalstatequeryServerAcquire_UnexpectedError_MappedToPointTooOld(
	t *testing.T,
) {
	t.Parallel()

	ls, db := newTestLedgerStateWithChain(t, 2)
	o := newDirectLocalStateQueryTestOuroboros(t, ls)

	tipHash := bytes.Repeat([]byte{2}, 32)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(2, tipHash),
	}, nil))
	require.NoError(t, dbtest.CloseDatabase(db))

	connID := ouroboros.ConnectionId{}
	err := o.localstatequeryServerAcquire(
		olocalstatequery.CallbackContext{ConnectionId: connID},
		olocalstatequery.AcquireSpecificPoint{
			Point: ocommon.NewPoint(2, tipHash),
		},
		false,
	)
	require.Error(t, err)
	require.False(
		t,
		errors.Is(err, olocalstatequery.ErrAcquireFailurePointNotOnChain),
		"a closed-database error must not be misclassified as "+
			"point-not-on-chain: got %v",
		err,
	)
	require.True(
		t,
		errors.Is(err, olocalstatequery.ErrAcquireFailurePointTooOld),
		"expected an unexpected internal error to map to the graceful "+
			"AcquireFailurePointTooOld a well-behaved client already knows "+
			"how to handle, got: %v",
		err,
	)

	o.localstatequeryAcquireMutex.Lock()
	_, recorded := o.localstatequeryAcquiredPoints[connID]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(
		t, recorded,
		"a rejected Acquire must not record the unvalidated point",
	)
}

// TestLocalstatequeryServerAcquire_PastRetentionFloor_MappedToPointTooOld
// covers a gap the other tests in this file leave open: reverting
// localstatequeryServerAcquire's call from VerifyPointQueryable back to the
// narrower VerifyPointOnChain leaves every other test in this file green --
// UnexpectedError_MappedToPointTooOld still passes because a closed database
// fails VerifyPointOnChain too, and no other test Acquires a point that is
// genuinely still on-chain but past a query-type-specific retention floor.
// This Acquires slot 1 of a real two-block chain (on-chain, so
// VerifyPointOnChain alone would accept it) that the ledger holds no history
// for -- VerifyPointQueryable refuses it with ErrHistoricalStateUnavailable,
// which this handler maps to the graceful AcquireFailurePointTooOld. Calling
// VerifyPointOnChain instead of VerifyPointQueryable at this call site makes
// this test fail with a nil error.
func TestLocalstatequeryServerAcquire_PastRetentionFloor_MappedToPointTooOld(
	t *testing.T,
) {
	t.Parallel()

	ls, db := newTestLedgerStateWithChain(t, 2)
	o := newDirectLocalStateQueryTestOuroboros(t, ls)

	tipHash := bytes.Repeat([]byte{2}, 32)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(2, tipHash),
	}, nil))

	pointHash := bytes.Repeat([]byte{1}, 32)
	connID := ouroboros.ConnectionId{}
	err := o.localstatequeryServerAcquire(
		olocalstatequery.CallbackContext{ConnectionId: connID},
		olocalstatequery.AcquireSpecificPoint{
			Point: ocommon.NewPoint(1, pointHash),
		},
		false,
	)
	require.Error(t, err)
	require.False(
		t,
		errors.Is(err, olocalstatequery.ErrAcquireFailurePointNotOnChain),
		"a point past a retention floor is still genuinely on-chain, not "+
			"absent from it: got %v",
		err,
	)
	require.True(
		t,
		errors.Is(err, olocalstatequery.ErrAcquireFailurePointTooOld),
		"expected a retention-floor rejection to map to the graceful "+
			"AcquireFailurePointTooOld, got: %v",
		err,
	)

	o.localstatequeryAcquireMutex.Lock()
	_, recorded := o.localstatequeryAcquiredPoints[connID]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(
		t, recorded,
		"a rejected Acquire must not record the unvalidated point",
	)
}

func TestLocalstatequeryProtocol_LiveSetHistoryTooOld(t *testing.T) {
	t.Parallel()

	// The set keeps no change before its tip at slot 3, so it cannot undo
	// slot 2 to answer at slot 1, a block the block store still holds.
	ls, db := newTestLedgerStateWithChainAtAndConfigAndSet(
		t, 3, "", nil, func(set *utxoset.Set) {
			require.NoError(t, set.PruneHistory(3))
		},
	)
	o := newOuroboros(OuroborosConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	o.ledgerState = ls
	t.Cleanup(func() { require.NoError(t, o.Close()) })

	tipHash := bytes.Repeat([]byte{3}, 32)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(3, tipHash),
	}, nil))
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetEpoch(
		0, 0, nil, nil, nil, nil, 0, 1, 100, nil,
	),
	)
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetNetworkState(0, 0, 0, nil))

	client := newLocalStateQueryTestClient(t, o)
	oldPoint := ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32))
	err := client.Acquire(&oldPoint)
	require.ErrorIs(t, err, olocalstatequery.ErrAcquireFailurePointTooOld)

	require.NoError(t, client.AcquireVolatileTip())
	require.NoError(t, client.Release())
}

// TestLocalstatequeryServerAcquire_VolatileTip_ClearsPoint covers the
// AcquireVolatileTip branch, unchanged by the ahead-of-tip fix: it must clear
// any previously-recorded pinned point rather than being validated as a
// specific point.
func TestLocalstatequeryServerAcquire_VolatileTip_ClearsPoint(t *testing.T) {
	t.Parallel()

	ls, _ := newTestLedgerStateWithChain(t, 1)
	o := newDirectLocalStateQueryTestOuroboros(t, ls)

	connID := ouroboros.ConnectionId{}
	o.localstatequeryAcquiredPoints[connID] = ledger.QueryPoint{Slot: 1}

	err := o.localstatequeryServerAcquire(
		olocalstatequery.CallbackContext{ConnectionId: connID},
		olocalstatequery.AcquireVolatileTip{},
		false,
	)
	require.NoError(t, err)

	o.localstatequeryAcquireMutex.Lock()
	_, recorded := o.localstatequeryAcquiredPoints[connID]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(t, recorded)
}

// TestLocalstatequeryProtocol_PointAheadOfTip_ConnectionSurvivesAndStaysUsable
// is the ahead-of-tip regression at the actual protocol level a
// the three tests above drive
// localstatequeryServerAcquire's callback directly, which proves the
// callback's return value is right, but not that gouroboros' server
// actually turns that into a graceful wire reply rather than tearing the
// connection down -- that translation lives entirely in gouroboros'
// server.go, outside this callback. This test wires a real dingo
// *Ouroboros server (the same localstatequeryServerConnOpts production
// code every real NtC connection uses) to a real gouroboros client over an
// actual connection (net.Pipe -- an in-memory net.Conn pair, no sockets
// needed), the same way connmanager/listener.go wires a live NtC listener.
//
// It Acquires a point ahead of this node's tip (reproducing the exact race
// the fix addresses) and asserts two things a direct
// callback test cannot: the client's Acquire call itself returns
// ErrAcquireFailurePointNotOnChain (not a connection-closed/EOF error), and
// -- the part that actually matters, since the bug was the whole
// connection dying -- a second, valid Acquire on the very same connection
// immediately afterward still succeeds.
func TestLocalstatequeryProtocol_PointAheadOfTip_ConnectionSurvivesAndStaysUsable(
	t *testing.T,
) {
	t.Parallel()

	ls, db := newTestLedgerStateWithChain(t, 2)
	o := newDirectLocalStateQueryTestOuroboros(t, ls)

	tipHash := bytes.Repeat([]byte{1}, 32)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1, tipHash),
	}, nil))

	rawServer, rawClient := net.Pipe()

	type serverResult struct {
		conn *ouroboros.Connection
		err  error
	}
	serverDone := make(chan serverResult, 1)
	go func() {
		conn, err := ouroboros.New(
			ouroboros.WithConnection(rawServer),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(false),
			ouroboros.WithServer(true),
			ouroboros.WithLocalStateQueryConfig(
				olocalstatequery.NewConfig(
					o.localstatequeryServerConnOpts(false)...,
				),
			),
		)
		serverDone <- serverResult{conn: conn, err: err}
	}()

	cliConn, err := ouroboros.New(
		ouroboros.WithConnection(rawClient),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithNodeToNode(false),
	)
	require.NoError(t, err)
	defer cliConn.Close(context.Background()) //nolint:errcheck

	var srvRes serverResult
	select {
	case srvRes = <-serverDone:
	case <-time.After(10 * time.Second):
		t.Fatal("server side of ouroboros.New never completed the handshake")
	}
	require.NoError(t, srvRes.err)
	defer srvRes.conn.Close(context.Background()) //nolint:errcheck

	client := cliConn.LocalStateQuery().Client
	require.NotNil(t, client)

	origin := ocommon.NewPointOrigin()
	originErr := client.Acquire(&origin)
	require.Error(t, originErr, "an origin Acquire must fail")
	require.ErrorIs(
		t,
		originErr,
		olocalstatequery.ErrAcquireFailurePointTooOld,
	)

	aheadHash := bytes.Repeat([]byte{2}, 32)
	aheadPoint := ocommon.NewPoint(2, aheadHash)
	acquireErr := client.Acquire(&aheadPoint)
	require.Error(
		t,
		acquireErr,
		"an ahead-of-tip Acquire must fail",
	)
	require.True(
		t,
		errors.Is(
			acquireErr,
			olocalstatequery.ErrAcquireFailurePointNotOnChain,
		),
		"expected a graceful AcquireFailurePointNotOnChain reply over the "+
			"wire, got: %v",
		acquireErr,
	)

	// The actual bug: before the fix, the ahead-of-tip Acquire above
	// didn't just fail -- it took the whole connection down with it, so any
	// subsequent call would see a connection-closed error instead of a
	// normal protocol response. Prove the connection is still alive and
	// usable by Acquiring a genuinely valid point right after.
	require.NoError(
		t,
		client.AcquireVolatileTip(),
		"the connection must remain usable after a graceful AcquireFailure",
	)
	require.NoError(t, client.Release())
}

// newDirectLocalStateQueryTestOuroboros returns a bare Ouroboros over ls for
// tests that call the LocalStateQuery callbacks directly. A successful
// Acquire arms the view-lifetime timer (5 minutes by default), and the
// timer's callback logs through config.Logger. A session the test leaves open
// keeps that timer running after the test, so in a package run longer than
// the lifetime it fires and, with no logger, panics the whole test binary. The
// fixture therefore carries a logger and closes every session at cleanup,
// registered after the ledger's cleanup so it runs first, before the database
// closes.
func newDirectLocalStateQueryTestOuroboros(
	t *testing.T,
	ls *ledger.LedgerState,
) *Ouroboros {
	t.Helper()
	o := &Ouroboros{
		config: OuroborosConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
		localstatequeryAcquiredPoints: make(
			map[ouroboros.ConnectionId]ledger.QueryPoint,
		),
		ledgerState: ls,
	}
	t.Cleanup(o.closeLocalStateQuerySessions)
	return o
}

// TestLocalstatequeryDirectTestOuroborosSurvivesViewExpiry checks the fixture
// above against the expiry timer a successful Acquire arms: the timer's
// callback must be able to log, and no timer may outlive the test. A bare
// &Ouroboros{} failed both, and a package run past the 5 minute lifetime
// panicked in expireLocalStateQuerySession on a nil logger.
func TestLocalstatequeryDirectTestOuroborosSurvivesViewExpiry(t *testing.T) {
	t.Parallel()
	connID := ouroboros.ConnectionId{}
	var o *Ouroboros
	var session *localstatequerySession
	if !t.Run("acquire", func(t *testing.T) {
		ls, _ := newTestLedgerStateWithChain(t, 1)
		o = newDirectLocalStateQueryTestOuroboros(t, ls)
		require.NoError(t, o.localstatequeryServerAcquire(
			olocalstatequery.CallbackContext{ConnectionId: connID},
			olocalstatequery.AcquireVolatileTip{},
			false,
		))
		o.localstatequeryAcquireMutex.Lock()
		session = o.localstatequerySessions[connID]
		o.localstatequeryAcquireMutex.Unlock()
		require.NotNil(t, session, "Acquire must record a session")
		require.NotNil(t, session.expiry, "Acquire must arm the expiry timer")
		// What the timer runs when the lifetime passes.
		require.NotPanics(t, func() {
			o.expireLocalStateQuerySession(connID, session)
		}, "the expiry callback must be able to log")
	}) {
		return
	}
	o.localstatequeryAcquireMutex.Lock()
	remaining := len(o.localstatequerySessions)
	o.localstatequeryAcquireMutex.Unlock()
	require.Zero(t, remaining, "the fixture must close its sessions at cleanup")
	require.False(t, session.expiry.Stop(),
		"the expiry timer must be stopped before the test ends, not left to "+
			"fire later in the package run",
	)
}

// newPinTestOuroboros returns an Ouroboros whose ledger accepts a specific
// point at slot 2, the same fixture as
// TestLocalstatequeryServerAcquire_PointOnChain_Succeeds.
// queryViewTrackingLedger observes the lease returned by PinAcquiredPoint and
// lets tests intervene at the existing provider's snapshot boundary.
type queryViewTrackingLedger struct {
	ProtocolLedger
	pins          atomic.Int32
	beforeAcquire func()
	afterAcquire  func()
}

func trackLocalStateQueryView(o *Ouroboros) *queryViewTrackingLedger {
	tracked := &queryViewTrackingLedger{ProtocolLedger: o.ledgerState}
	o.ledgerState = tracked
	return tracked
}

func (l *queryViewTrackingLedger) PinAcquiredPoint(slot uint64) func() {
	release := l.ProtocolLedger.PinAcquiredPoint(slot)
	l.pins.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			release()
			l.pins.Add(-1)
		})
	}
}

func (l *queryViewTrackingLedger) AcquireQueryView(
	ctx context.Context,
	at ledger.QueryPoint,
) (*ledger.QueryView, error) {
	if l.beforeAcquire != nil {
		l.beforeAcquire()
	}
	view, err := l.ProtocolLedger.AcquireQueryView(ctx, at)
	if err == nil && l.afterAcquire != nil {
		l.afterAcquire()
	}
	return view, err
}

func newPinTestOuroboros(
	t *testing.T,
) (*Ouroboros, ocommon.Point, *queryViewTrackingLedger) {
	t.Helper()
	ls, db := newTestLedgerStateWithChain(t, 2)
	o := newDirectLocalStateQueryTestOuroboros(t, ls)
	tipHash := bytes.Repeat([]byte{2}, 32)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(2, tipHash),
	}, nil))
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetEpoch(
		0, 0, nil, nil, nil, nil, 0, 1, 100, nil,
	),
	)
	// GetAccountState needs a network_state row at or before the acquired
	// slot; genesis sync writes this slot-0 baseline on a real node.
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetNetworkState(0, 0, 0, nil))
	return o, ocommon.NewPoint(2, tipHash), trackLocalStateQueryView(o)
}

func acquireSpecific(
	t *testing.T, o *Ouroboros, connID ouroboros.ConnectionId,
	point ocommon.Point, reAcquire bool,
) error {
	t.Helper()
	return o.localstatequeryServerAcquire(
		olocalstatequery.CallbackContext{ConnectionId: connID},
		olocalstatequery.AcquireSpecificPoint{Point: point},
		reAcquire,
	)
}

// TestLocalstatequeryAcquire_PinLifecycle is the pin leak check. Acquire now
// pins the point in the ledger so pruning keeps its state, and every path
// that clears the point must release that pin: a leaked one silently holds
// spent-UTxO and pool-snapshot pruning back until the backstop. Each exit is
// checked separately, because each is a separate code path.
func TestLocalstatequeryAcquire_PinLifecycle(t *testing.T) {
	t.Parallel()
	connID := ouroboros.ConnectionId{}

	t.Run("successful acquire holds exactly one pin", func(t *testing.T) {
		t.Parallel()
		o, point, tracked := newPinTestOuroboros(t)
		require.NoError(t, acquireSpecific(t, o, connID, point, false))
		require.EqualValues(t, 1, tracked.pins.Load())
	})

	t.Run("Release drops the pin", func(t *testing.T) {
		t.Parallel()
		o, point, tracked := newPinTestOuroboros(t)
		require.NoError(t, acquireSpecific(t, o, connID, point, false))
		require.NoError(t, o.localstatequeryServerRelease(
			olocalstatequery.CallbackContext{ConnectionId: connID},
		))
		require.EqualValues(t, 0, tracked.pins.Load())
	})

	t.Run("connection close drops the pin", func(t *testing.T) {
		t.Parallel()
		o, point, tracked := newPinTestOuroboros(t)
		require.NoError(t, acquireSpecific(t, o, connID, point, false))
		o.ReleaseLocalStateQueryAcquiredPointOwner(connID, nil)
		require.EqualValues(t, 0, tracked.pins.Load())
	})

	t.Run("acquiring the volatile tip drops the pin", func(t *testing.T) {
		t.Parallel()
		o, point, tracked := newPinTestOuroboros(t)
		require.NoError(t, acquireSpecific(t, o, connID, point, false))
		require.NoError(t, o.localstatequeryServerAcquire(
			olocalstatequery.CallbackContext{ConnectionId: connID},
			olocalstatequery.AcquireVolatileTip{},
			true,
		))
		require.EqualValues(t, 0, tracked.pins.Load())
	})

	t.Run("re-acquire replaces rather than accumulates", func(t *testing.T) {
		t.Parallel()
		o, point, tracked := newPinTestOuroboros(t)
		require.NoError(t, acquireSpecific(t, o, connID, point, false))
		require.NoError(t, acquireSpecific(t, o, connID, point, true))
		require.EqualValues(t, 1, tracked.pins.Load(),
			"a re-acquire must release the previous pin, not stack a second",
		)
	})

	t.Run("a rejected acquire leaves no pin", func(t *testing.T) {
		t.Parallel()
		o, _, tracked := newPinTestOuroboros(t)
		ahead := ocommon.NewPoint(99, bytes.Repeat([]byte{9}, 32))
		require.Error(t, acquireSpecific(t, o, connID, ahead, false))
		require.EqualValues(t, 0, tracked.pins.Load(),
			"a point that failed verification must hold nothing",
		)
	})

	t.Run("a rejected re-acquire releases the previous pin", func(t *testing.T) {
		t.Parallel()
		o, point, tracked := newPinTestOuroboros(t)
		require.NoError(t, acquireSpecific(t, o, connID, point, false))
		ahead := ocommon.NewPoint(99, bytes.Repeat([]byte{9}, 32))
		require.Error(t, acquireSpecific(t, o, connID, ahead, true))
		require.EqualValues(t, 0, tracked.pins.Load(),
			"a re-acquire closes the previous session, and its pin with it",
		)
		require.False(t, o.hasLocalStateQueryAcquisition(connID))
	},
	)
}

// TestLocalstatequeryAcquire_PinHeldWhileVerifying is the ordering half of the
// acquire-versus-prune fix, checked at the caller. VerifyPointQueryable is only
// race-free if the point is already pinned when it runs; the ledger tests call
// PinAcquiredPoint themselves, so on their own they would still pass if the
// Acquire handler pinned after verifying. The provider observes the held pins
// when it starts opening the query view.
func TestLocalstatequeryAcquire_PinHeldWhileVerifying(t *testing.T) {
	t.Parallel()
	o, point, tracked := newPinTestOuroboros(t)
	pinsAtVerify := int32(-1)
	tracked.beforeAcquire = func() {
		pinsAtVerify = tracked.pins.Load()
	}
	require.NoError(t, acquireSpecific(
		t, o, ouroboros.ConnectionId{}, point, false,
	))
	require.EqualValues(t, 1, pinsAtVerify,
		"the point must be pinned before it is verified, or a prune can "+
			"run between verify approving it and the point being recorded")
}

// TestLocalstatequeryAcquire_CloseAfterVerifyLeavesNoPin covers a close that
// lands after the view opened but before Acquire installs the session: the
// Acquire must close that view and release its pin.
func TestLocalstatequeryAcquire_CloseAfterVerifyLeavesNoPin(t *testing.T) {
	t.Parallel()
	o, point, tracked := newPinTestOuroboros(t)
	connID := ouroboros.ConnectionId{}
	tracked.afterAcquire = func() {
		o.ReleaseLocalStateQueryAcquiredPointOwner(connID, nil)
	}
	err := acquireSpecific(t, o, connID, point, false)
	require.ErrorIs(t, err, errLocalStateQueryConnectionClosed)
	require.EqualValues(t, 0, tracked.pins.Load(),
		"a connection closed after verify must not leave a pin behind",
	)
	require.False(t, o.hasLocalStateQueryAcquisition(connID))
}

// TestLocalstatequeryAcquire_CloseDuringVerifyLeavesNoPin covers a client that
// disconnects while its Acquire is still verifying. Close cleanup cancels the
// in-progress acquisition, so the Acquire fails, and it must release its pin
// rather than leave it holding pruning back.
func TestLocalstatequeryAcquire_CloseDuringVerifyLeavesNoPin(t *testing.T) {
	t.Parallel()
	o, point, tracked := newPinTestOuroboros(t)
	connID := ouroboros.ConnectionId{}
	tracked.beforeAcquire = func() {
		o.ReleaseLocalStateQueryAcquiredPointOwner(connID, nil)
	}
	require.Error(t, acquireSpecific(t, o, connID, point, false))
	require.EqualValues(t, 0, tracked.pins.Load(),
		"a connection closed mid-verify must not leave a pin behind",
	)
	require.False(t, o.hasLocalStateQueryAcquisition(connID),
		"nor a recorded point for the dead connection")
}

// newSnapshotTestOuroboros builds an Ouroboros over an on-disk ledger, which
// is what lets a test commit a write while a session still holds its
// snapshot. The tip starts at slot 1.
func newSnapshotTestOuroboros(
	t *testing.T,
	cfg OuroborosConfig,
) (*Ouroboros, *database.Database, ocommon.Point) {
	t.Helper()
	ls, db := newTestLedgerStateWithChainAt(t, 2, t.TempDir())
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	o := newOuroboros(cfg)
	o.ledgerState = ls
	// Registered after the ledger's own cleanup, so it runs first and the
	// snapshots are released before the database closes.
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	tip := ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32))
	require.NoError(t, db.SetTip(ochainsync.Tip{Point: tip, BlockNumber: 1}, nil))
	return o, db, tip
}

func moveTestTip(
	t *testing.T,
	db *database.Database,
	slot uint64,
) ocommon.Point {
	t.Helper()
	tip := ocommon.NewPoint(slot, bytes.Repeat([]byte{byte(slot)}, 32))
	require.NoError(t, db.SetTip(
		ochainsync.Tip{Point: tip, BlockNumber: slot}, nil,
	))
	return tip
}

func queryChainPoint(
	t *testing.T,
	o *Ouroboros,
	ctx olocalstatequery.CallbackContext,
) (any, error) {
	t.Helper()
	return o.localstatequeryServerQuery(
		ctx,
		olocalstatequery.QueryWrapper{Query: &olocalstatequery.ChainPointQuery{}},
	)
}

func acquireSnapshotTestSession(
	t *testing.T,
	o *Ouroboros,
	ctx olocalstatequery.CallbackContext,
) *localstatequerySession {
	t.Helper()
	require.NoError(t, o.localstatequeryServerAcquire(
		ctx, olocalstatequery.AcquireVolatileTip{}, false,
	))
	o.localstatequeryAcquireMutex.Lock()
	defer o.localstatequeryAcquireMutex.Unlock()
	session := o.localstatequerySessions[ctx.ConnectionId]
	require.NotNil(t, session, "Acquire must record a session")
	return session
}

// TestLocalstatequeryQueryAnswersFromAcquiredSnapshot proves a session keeps
// answering from the state it acquired while the chain advances, and that a
// re-Acquire moves it to the new state and closes the old snapshot.
func TestLocalstatequeryQueryAnswersFromAcquiredSnapshot(t *testing.T) {
	t.Parallel()

	o, db, acquiredTip := newSnapshotTestOuroboros(t, OuroborosConfig{})
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	first := acquireSnapshotTestSession(t, o, ctx)

	newTip := moveTestTip(t, db, 2)

	got, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err)
	require.Equal(t, acquiredTip, got, "a session must not see the new tip")

	require.NoError(t, o.localstatequeryServerAcquire(
		ctx, olocalstatequery.AcquireVolatileTip{}, true,
	))
	got, err = queryChainPoint(t, o, ctx)
	require.NoError(t, err)
	require.Equal(t, newTip, got, "a re-Acquire must observe the new tip")

	_, err = first.view.Query(context.Background(), &olocalstatequery.ChainPointQuery{}, 0)
	require.ErrorIs(
		t, err, ledger.ErrQueryViewClosed,
		"a re-Acquire must close the snapshot it replaces",
	)
}

func TestLocalstatequerySpecificPointReportsAcquiredPoint(t *testing.T) {
	t.Parallel()

	o, db, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	moveTestTip(t, db, 2)
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetEpoch(
		0, 0, nil, nil, nil, nil, 0, 1, 100, nil,
	),
	)
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetNetworkState(0, 0, 0, nil))
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	point := ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32))
	require.NoError(t, o.localstatequeryServerAcquire(
		ctx,
		olocalstatequery.AcquireSpecificPoint{Point: point},
		false,
	))

	got, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err)
	require.Equal(t, point, got)
	blockNo, err := o.localstatequeryServerQuery(
		ctx,
		olocalstatequery.QueryWrapper{
			Query: &olocalstatequery.ChainBlockNoQuery{},
		},
	)
	require.NoError(t, err)
	require.Equal(t, []any{1, uint64(1)}, blockNo)
}

func TestLocalstatequeryImmutableTipReportsDepthKPoint(t *testing.T) {
	t.Parallel()

	ls, db := newTestLedgerStateWithChainAtAndConfig(
		t,
		5,
		t.TempDir(),
		smallSecurityParamCardanoConfig(t, 2),
	)
	o := newOuroboros(OuroborosConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	o.ledgerState = ls
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(4, bytes.Repeat([]byte{4}, 32)),
		BlockNumber: 4,
	}
	require.NoError(t, db.SetTip(tip, nil))
	publishTestAppliedTip(t, ls, tip)
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetEpoch(
		0, 0, nil, nil, nil, nil, 0, 1, 100, nil,
	),
	)
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetNetworkState(0, 0, 0, nil))

	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	require.NoError(t, o.localstatequeryServerAcquire(
		ctx,
		olocalstatequery.AcquireImmutableTip{},
		false,
	))
	got, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err)
	require.Equal(
		t,
		ocommon.NewPoint(2, bytes.Repeat([]byte{2}, 32)),
		got,
	)
}

func TestLocalstatequeryAcquireRejectsClosedConnection(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	owner := olocalstatequery.NewServer(protocol.ProtocolOptions{}, nil)
	owner.Stop(context.Background())
	ctx := olocalstatequery.CallbackContext{
		ConnectionId: ouroboros.ConnectionId{},
		Server:       owner,
	}

	err := o.localstatequeryServerAcquire(
		ctx,
		olocalstatequery.AcquireVolatileTip{},
		false,
	)
	require.ErrorIs(t, err, errLocalStateQueryConnectionClosed)
	o.localstatequeryAcquireMutex.Lock()
	_, acquiring := o.localstatequeryAcquisitions[ctx.ConnectionId]
	_, session := o.localstatequerySessions[ctx.ConnectionId]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(t, acquiring)
	require.False(t, session)
}

// TestLocalstatequeryFailedReAcquireForgetsPreviousSnapshot proves a rejected
// re-Acquire closes and removes the prior session.
func TestLocalstatequeryFailedReAcquireForgetsPreviousSnapshot(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	session := acquireSnapshotTestSession(t, o, ctx)

	err := o.localstatequeryServerAcquire(
		ctx,
		olocalstatequery.AcquireSpecificPoint{
			Point: ocommon.NewPoint(2, bytes.Repeat([]byte{9}, 32)),
		},
		true,
	)
	require.ErrorIs(t, err, olocalstatequery.ErrAcquireFailurePointNotOnChain)

	_, err = session.view.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
	require.ErrorIs(t, err, ledger.ErrQueryViewClosed)
	require.False(t, o.hasLocalStateQueryAcquisition(ctx.ConnectionId))
}

// TestLocalstatequeryReleaseClosesSnapshot proves Release closes the session's
// snapshot and forgets the connection.
func TestLocalstatequeryReleaseClosesSnapshot(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	server := olocalstatequery.NewServer(protocol.ProtocolOptions{}, nil)
	ctx := olocalstatequery.CallbackContext{
		ConnectionId: ouroboros.ConnectionId{},
		Server:       server,
	}
	session := acquireSnapshotTestSession(t, o, ctx)

	require.NoError(t, o.localstatequeryServerRelease(ctx))

	require.False(t, o.hasLocalStateQueryAcquisition(ctx.ConnectionId))
	_, err := session.view.Query(context.Background(), &olocalstatequery.ChainPointQuery{}, 0)
	require.ErrorIs(t, err, ledger.ErrQueryViewClosed)
}

// TestLocalstatequeryDisconnectClosesSnapshot proves a client that vanishes
// without releasing does not leak its snapshot, and that a stale close from a
// replaced connection owner leaves the live session alone.
func TestLocalstatequeryDisconnectClosesSnapshot(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	owner := olocalstatequery.NewServer(protocol.ProtocolOptions{}, nil)
	stale := olocalstatequery.NewServer(protocol.ProtocolOptions{}, nil)
	ctx := olocalstatequery.CallbackContext{
		ConnectionId: ouroboros.ConnectionId{},
		Server:       owner,
	}
	session := acquireSnapshotTestSession(t, o, ctx)

	o.ReleaseLocalStateQueryAcquiredPointOwner(ctx.ConnectionId, stale)
	_, err := session.view.Query(context.Background(), &olocalstatequery.ChainPointQuery{}, 0)
	require.NoError(t, err, "a stale owner must not close the live session")

	o.ReleaseLocalStateQueryAcquiredPointOwner(ctx.ConnectionId, owner)
	require.False(t, o.hasLocalStateQueryAcquisition(ctx.ConnectionId))
	_, err = session.view.Query(context.Background(), &olocalstatequery.ChainPointQuery{}, 0)
	require.ErrorIs(t, err, ledger.ErrQueryViewClosed)
}

// prepareReopenableChain gives the snapshot fixture the epoch and network
// state rows a pinned point needs to pass Acquire's checks, which a view
// reopened at that point runs again.
func prepareReopenableChain(t *testing.T, o *Ouroboros) {
	t.Helper()
	ldb := testLedgerState(t, o).LedgerDB()
	require.NoError(t, ldb.SetEpoch(
		0, 0, nil, nil, nil, nil, testQueryEra, 1, 100, nil,
	))
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetNetworkState(0, 0, 0, nil))
}

// TestLocalstatequerySnapshotExpires proves a snapshot held past the
// configured lifetime is closed and logged, and that the session's next query
// reopens one at the same block (#4234): it keeps answering for the block it
// acquired, not the newer tip, and its connection is not ended.
func TestLocalstatequerySnapshotExpires(t *testing.T) {
	t.Parallel()

	logs := &lockedBuffer{}
	o, db, acquiredTip := newSnapshotTestOuroboros(t, OuroborosConfig{
		Logger:                         slog.New(slog.NewJSONHandler(logs, nil)),
		LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
	})
	prepareReopenableChain(t, o)
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	session := acquireSnapshotTestSession(t, o, ctx)
	expired := session.view
	moveTestTip(t, db, 2)

	testutil.WaitForCondition(t, func() bool {
		_, err := expired.Query(context.Background(), &olocalstatequery.ChainPointQuery{}, 0)
		return errors.Is(err, ledger.ErrQueryViewClosed)
	}, testutil.AsyncWait, "the snapshot was never closed")
	testutil.WaitForCondition(t, func() bool {
		return strings.Contains(logs.String(), "ledger snapshot expired")
	}, testutil.AsyncWait, "the expiry was never logged")

	got, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err, "a query after expiry must not end the connection")
	require.Equal(t, acquiredTip, got,
		"the reopened snapshot must answer for the block acquired, not the new tip",
	)
	require.Contains(t, logs.String(), "reopened an expired ledger snapshot")
}

// TestLocalstatequeryTipReopenChainDepStateAnswersAtAcquiredTip covers the
// consensus state after a tip session reopens: DebugChainDepState must report
// the block the session acquired, as GetChainPoint does, not the newer tip
// the reopened snapshot holds.
func TestLocalstatequeryTipReopenChainDepStateAnswersAtAcquiredTip(
	t *testing.T,
) {
	t.Parallel()

	o, db, _ := newSnapshotTestOuroboros(t, OuroborosConfig{
		LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
	})
	prepareReopenableChain(t, o)
	// The session acquires block 2, whose metadata names its parent, so the
	// lab nonce needs no body decode; block 3 is the newer tip.
	require.NoError(t, db.BlockCreate(models.Block{
		ID:       3,
		Slot:     3,
		Number:   3,
		Hash:     bytes.Repeat([]byte{3}, 32),
		PrevHash: bytes.Repeat([]byte{2}, 32),
		Type:     1,
		Cbor:     []byte{0x80},
	}, nil))
	acquiredTip := moveTestTip(t, db, 2)
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	expired := acquireSnapshotTestSession(t, o, ctx).view
	moveTestTip(t, db, 3)
	testutil.WaitForCondition(t, func() bool {
		_, err := expired.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
		return errors.Is(err, ledger.ErrQueryViewClosed)
	}, testutil.AsyncWait, "the snapshot was never closed")

	result, err := o.localstatequeryServerQuery(ctx, olocalstatequery.QueryWrapper{
		Query: &olocalstatequery.BlockQuery{
			Query: &olocalstatequery.ShelleyQuery{
				Era:   testQueryEra,
				Query: &olocalstatequery.ShelleyDebugChainDepStateQuery{},
			},
		},
	},
	)
	require.NoError(t, err)
	arr, ok := result.([]any)
	require.True(t, ok)
	require.Len(t, arr, 1)
	encoded, err := cbor.Encode(arr[0])
	require.NoError(t, err)
	var state olocalstatequery.DebugChainDepStateResult
	require.NoError(t, state.UnmarshalCBOR(encoded))
	require.Equal(t,
		olocalstatequery.WithOriginSlot{HasSlot: true, Slot: acquiredTip.Slot},
		state.LastSlot,
		"the reopened session must report the consensus state it acquired")

	got, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err)
	require.Equal(t, acquiredTip, got)
}

// TestLocalstatequerySpecificPointReopensAfterExpiry is the same for a
// specific-point acquire: the reopened view answers for that point.
func TestLocalstatequerySpecificPointReopensAfterExpiry(t *testing.T) {
	t.Parallel()

	o, db, _ := newSnapshotTestOuroboros(t, OuroborosConfig{
		LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
	})
	moveTestTip(t, db, 2)
	prepareReopenableChain(t, o)
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	point := ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32))
	require.NoError(t, o.localstatequeryServerAcquire(
		ctx,
		olocalstatequery.AcquireSpecificPoint{Point: point},
		false,
	))
	o.localstatequeryAcquireMutex.Lock()
	expired := o.localstatequerySessions[ctx.ConnectionId].view
	o.localstatequeryAcquireMutex.Unlock()
	testutil.WaitForCondition(t, func() bool {
		_, err := expired.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
		return errors.Is(err, ledger.ErrQueryViewClosed)
	}, testutil.AsyncWait, "the snapshot was never closed")

	got, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err)
	require.Equal(t, point, got)
}

// TestLocalstatequeryExpiredSnapshotCannotReopenRolledBackPoint covers the one
// case a reopen cannot serve: the block was rolled back while the view was
// closed. The query fails, which ends the connection, since the protocol has
// no reply for a failed query and answering for another block would be wrong.
func TestLocalstatequeryExpiredSnapshotCannotReopenRolledBackPoint(
	t *testing.T,
) {
	t.Parallel()

	o, db, _ := newSnapshotTestOuroboros(t, OuroborosConfig{
		LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
	})
	moveTestTip(t, db, 2)
	prepareReopenableChain(t, o)
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	require.NoError(t, o.localstatequeryServerAcquire(
		ctx,
		olocalstatequery.AcquireSpecificPoint{
			Point: ocommon.NewPoint(2, bytes.Repeat([]byte{2}, 32)),
		},
		false,
	))
	o.localstatequeryAcquireMutex.Lock()
	expired := o.localstatequerySessions[ctx.ConnectionId].view
	o.localstatequeryAcquireMutex.Unlock()
	testutil.WaitForCondition(t, func() bool {
		_, err := expired.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
		return errors.Is(err, ledger.ErrQueryViewClosed)
	}, testutil.AsyncWait, "the snapshot was never closed")
	_, _, err := db.TruncateAfterSlot(
		t.Context(),
		ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32)), 0, nil,
	)
	require.NoError(t, err)

	_, err = queryChainPoint(t, o, ctx)
	require.ErrorIs(t, err, ledger.ErrPointNotOnChain)
}

// TestLocalstatequeryReleaseCancelsExpiry proves a released session is not
// expired afterwards: the lifetime timer must die with the session.
func TestLocalstatequeryReleaseCancelsExpiry(t *testing.T) {
	t.Parallel()

	logs := &lockedBuffer{}
	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{
		Logger:                         slog.New(slog.NewJSONHandler(logs, nil)),
		LocalStateQueryViewMaxLifetime: 20 * time.Millisecond,
	})
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	session := acquireSnapshotTestSession(t, o, ctx)
	require.NoError(t, o.localstatequeryServerRelease(ctx))

	// Stop reports false when the timer already fired; it must not have.
	require.False(t, session.expiry.Stop(), "Release must have stopped the timer")
	require.NotContains(t, logs.String(), "expired")
}

// TestLocalstatequeryQueryRejectsUnsupportedQuery proves a query the node does
// not implement is an error on the session, not a panic, and leaves the
// session usable.
func TestLocalstatequeryQueryRejectsUnsupportedQuery(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	acquireSnapshotTestSession(t, o, ctx)

	for name, query := range map[string]any{
		"nil":     nil,
		"foreign": struct{}{},
	} {
		t.Run(name, func(t *testing.T) {
			require.NotPanics(t, func() {
				_, err := o.localstatequeryServerQuery(
					ctx, olocalstatequery.QueryWrapper{Query: query},
				)
				require.ErrorContains(t, err, "unsupported query type")
			})
		})
	}
	_, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err)
}

// TestOuroborosCloseClosesLocalStateQuerySnapshots proves shutting the
// Ouroboros down releases every connection's snapshot.
func TestOuroborosCloseClosesLocalStateQuerySnapshots(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	session := acquireSnapshotTestSession(t, o, ctx)

	require.NoError(t, o.Close())

	require.False(t, o.hasLocalStateQueryAcquisition(ctx.ConnectionId))
	_, err := session.view.Query(context.Background(), &olocalstatequery.ChainPointQuery{}, 0)
	require.ErrorIs(t, err, ledger.ErrQueryViewClosed)
}

// TestLocalstatequeryWithoutLedgerStateFailsWithoutPanic covers the
// unavailable-dependency case for every callback.
func TestLocalstatequeryWithoutLedgerStateFailsWithoutPanic(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{})
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}

	require.NotPanics(t, func() {
		err := o.localstatequeryServerAcquire(
			ctx, olocalstatequery.AcquireVolatileTip{}, false,
		)
		require.ErrorIs(t, err, errLocalStateQueryLedgerUnavailable)

		_, err = queryChainPoint(t, o, ctx)
		require.ErrorIs(t, err, errLocalStateQueryLedgerUnavailable)

		require.NoError(t, o.localstatequeryServerRelease(ctx))
	})
}

// TestLocalstatequeryProtocol_AcquireQueryRelease drives the whole session
// over a real connection: acquire, query while the chain advances, release,
// and a second acquire that sees the advance.
func TestLocalstatequeryProtocol_AcquireQueryRelease(t *testing.T) {
	t.Parallel()

	o, db, acquiredTip := newSnapshotTestOuroboros(t, OuroborosConfig{})
	client := newLocalStateQueryTestClient(t, o)

	require.NoError(t, client.AcquireVolatileTip())
	newTip := moveTestTip(t, db, 2)

	point, err := client.GetChainPoint()
	require.NoError(t, err)
	require.Equal(t, acquiredTip.Slot, point.Slot)
	require.Equal(t, acquiredTip.Hash, point.Hash)
	blockNo, err := client.GetChainBlockNo()
	require.NoError(t, err)
	require.Equal(t, int64(1), blockNo)
	require.NoError(t, client.Release())

	require.NoError(t, client.AcquireVolatileTip())
	point, err = client.GetChainPoint()
	require.NoError(t, err)
	require.Equal(t, newTip.Slot, point.Slot)
	require.NoError(t, client.Release())
}

// newLocalStateQueryTestClient wires o's LocalStateQuery server to a real
// gouroboros client over an in-memory connection and returns the client.
func newLocalStateQueryTestClient(
	t *testing.T,
	o *Ouroboros,
) *olocalstatequery.Client {
	t.Helper()
	conn := newNtCTestClientConn(
		t,
		ouroboros.WithLocalStateQueryConfig(
			olocalstatequery.NewConfig(
				o.localstatequeryServerConnOpts(false)...,
			),
		),
	)
	client := conn.LocalStateQuery().Client
	require.NotNil(t, client)
	return client
}

// newNtCTestClientConn runs a node-to-client server configured by serverOpts
// against a real gouroboros client over an in-memory connection, the way a
// live NtC listener does, and returns the client side.
func newNtCTestClientConn(
	t *testing.T,
	serverOpts ...ouroboros.ConnectionOptionFunc,
) *ouroboros.Connection {
	t.Helper()
	rawServer, rawClient := net.Pipe()
	type serverResult struct {
		conn *ouroboros.Connection
		err  error
	}
	serverDone := make(chan serverResult, 1)
	go func() {
		conn, err := ouroboros.New(append([]ouroboros.ConnectionOptionFunc{
			ouroboros.WithConnection(rawServer),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(false),
			ouroboros.WithServer(true),
		}, serverOpts...)...)
		serverDone <- serverResult{conn: conn, err: err}
	}()
	cliConn, err := ouroboros.New(
		ouroboros.WithConnection(rawClient),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithNodeToNode(false),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cliConn.Close(context.Background()) })
	srv := testutil.RequireReceive(
		t, serverDone, testutil.AsyncWait, "server handshake",
	)
	require.NoError(t, srv.err)
	t.Cleanup(func() { _ = srv.conn.Close(context.Background()) })
	return cliConn
}

// TestLocalstatequeryProtocol_QueryAfterExpiryKeepsConnection is the #4234
// regression at the protocol level. The wire protocol has no reply for a
// failed query, so a query error after a successful Acquire ends the
// connection; a view expiring must not produce one. The query is followed by a
// fresh Acquire on the same connection, which fails if it was torn down.
func TestLocalstatequeryProtocol_QueryAfterExpiryKeepsConnection(
	t *testing.T,
) {
	t.Parallel()

	o, db, acquiredTip := newSnapshotTestOuroboros(t, OuroborosConfig{
		LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
	})
	prepareReopenableChain(t, o)
	client := newLocalStateQueryTestClient(t, o)

	require.NoError(t, client.AcquireVolatileTip())
	moveTestTip(t, db, 2)
	// The expiry flag is set before the view is closed, so wait on the view
	// itself: a query that slipped in between would be answered by the old
	// view and never reach the reopen.
	var expiredView *ledger.QueryView
	o.localstatequeryAcquireMutex.Lock()
	for _, session := range o.localstatequerySessions {
		expiredView = session.view
	}
	o.localstatequeryAcquireMutex.Unlock()
	require.NotNil(t, expiredView)
	testutil.WaitForCondition(t, func() bool {
		_, err := expiredView.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
		return errors.Is(err, ledger.ErrQueryViewClosed)
	}, testutil.AsyncWait, "the view never expired")
	got, err := client.GetChainPoint()
	require.NoError(t, err, "a query after expiry must not end the connection")
	require.Equal(t, acquiredTip, *got,
		"the reopened view answers for the block acquired")
	require.NoError(t, client.Release())

	require.NoError(t, client.AcquireVolatileTip(),
		"the connection must still be usable")
	require.NoError(t, client.Release())
}

// TestLocalstatequeryProtocol_QueryAfterRollbackKeepsConnection is the
// rollback half of #4234 at the protocol level: a rollback committed after
// Acquire removes the acquired block, and the session's query still answers
// from its snapshot. The view lifetime is the default, so this exercises the
// snapshot and not a reopen.
func TestLocalstatequeryProtocol_QueryAfterRollbackKeepsConnection(
	t *testing.T,
) {
	t.Parallel()

	o, db, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	moveTestTip(t, db, 2)
	prepareReopenableChain(t, o)
	client := newLocalStateQueryTestClient(t, o)

	point := ocommon.NewPoint(2, bytes.Repeat([]byte{2}, 32))
	require.NoError(t, client.Acquire(&point))
	_, _, err := db.TruncateAfterSlot(
		t.Context(),
		ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32)), 0, nil,
	)
	require.NoError(t, err)
	got, err := client.GetChainPoint()
	require.NoError(t, err,
		"a rollback after Acquire must not end the connection")
	require.Equal(t, point, *got)
	require.NoError(t, client.Release())

	require.NoError(t, client.AcquireVolatileTip(),
		"the connection must still be usable")
	require.NoError(t, client.Release())
}

// TestLocalstatequeryAcquireBeforeConnectionRegistered covers a client whose
// Acquire is handled before the connection manager has registered its
// connection. The manager registers an inbound connection only after the
// connection's protocols are running, so a client that dials and acquires at
// once can reach the callback in that gap. The request must not be cancelled
// for it: the manager's lookup by ID is not evidence the connection is gone.
func TestLocalstatequeryAcquireBeforeConnectionRegistered(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	bus := event.NewEventBus(nil, logger)
	t.Cleanup(bus.Close)
	o.connManager = connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{EventBus: bus, Logger: logger},
	)
	t.Cleanup(func() {
		// Not t.Context(): it is cancelled before cleanups run.
		stopCtx, cancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cancel()
		require.NoError(t, o.connManager.Stop(stopCtx))
	})
	ctx := olocalstatequery.CallbackContext{
		ConnectionId: ouroboros.ConnectionId{},
		Server:       olocalstatequery.NewServer(protocol.ProtocolOptions{}, nil),
	}
	require.Nil(t, o.connManager.GetConnectionById(ctx.ConnectionId),
		"the connection must not be registered yet")

	require.NoError(t, o.localstatequeryServerAcquire(
		ctx, olocalstatequery.AcquireVolatileTip{}, false,
	), "an Acquire from a connection that is not registered yet must succeed")
}

// TestLocalstatequeryReopen_PinsReopenedView proves a reopened view holds a
// pruning pin, as a specific-point Acquire's does, and that Release drops it.
// A tip session holds no pin before it expires, so its reopen is where the pin
// first appears.
func TestLocalstatequeryReopen_PinsReopenedView(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		acquire olocalstatequery.AcquireTarget
	}{
		{"tip", olocalstatequery.AcquireVolatileTip{}},
		{"specific point", olocalstatequery.AcquireSpecificPoint{
			Point: ocommon.NewPoint(1, bytes.Repeat([]byte{1}, 32)),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{
				LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
			})
			prepareReopenableChain(t, o)
			tracked := trackLocalStateQueryView(o)
			ctx := olocalstatequery.CallbackContext{
				ConnectionId: ouroboros.ConnectionId{},
			}
			require.NoError(t, o.localstatequeryServerAcquire(ctx, tc.acquire, false))
			o.localstatequeryAcquireMutex.Lock()
			expired := o.localstatequerySessions[ctx.ConnectionId].view
			o.localstatequeryAcquireMutex.Unlock()
			testutil.WaitForCondition(t, func() bool {
				_, err := expired.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
				return errors.Is(err, ledger.ErrQueryViewClosed) &&
					tracked.pins.Load() == 0
			}, testutil.AsyncWait, "expiry did not close the snapshot and release its pin")

			_, err := queryChainPoint(t, o, ctx)
			require.NoError(t, err)
			require.EqualValues(t, 1, tracked.pins.Load(),
				"the reopened view must be pinned",
			)

			require.NoError(t, o.localstatequeryServerRelease(ctx))
			require.EqualValues(t, 0, tracked.pins.Load(),
				"Release must drop the reopened view's pin",
			)
		})
	}
}

// TestLocalstatequeryReopen_CloseAfterOpenReleasesPin covers a disconnect that
// lands after the reopened view has opened but before it is installed: the
// view is closed and its pin released rather than left on a dead session.
func TestLocalstatequeryReopen_CloseAfterOpenReleasesPin(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{
		LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
	})
	prepareReopenableChain(t, o)
	tracked := trackLocalStateQueryView(o)
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	expired := acquireSnapshotTestSession(t, o, ctx).view
	testutil.WaitForCondition(t, func() bool {
		_, err := expired.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
		return errors.Is(err, ledger.ErrQueryViewClosed)
	}, testutil.AsyncWait, "the snapshot was never closed")
	opened := false
	tracked.afterAcquire = func() {
		opened = true
		o.ReleaseLocalStateQueryAcquiredPointOwner(ctx.ConnectionId, nil)
	}

	_, err := queryChainPoint(t, o, ctx)
	require.True(t, opened, "the disconnect must land after the view opened")
	require.True(t,
		errors.Is(err, errLocalStateQueryConnectionClosed) ||
			errors.Is(err, context.Canceled),
		"the disconnect must fail the reopen, got: %v", err)
	require.EqualValues(t, 0, tracked.pins.Load(),
		"a view opened for a dead connection must release its pin",
	)
	o.localstatequeryAcquireMutex.Lock()
	_, hasSession := o.localstatequerySessions[ctx.ConnectionId]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(t, hasSession, "nor leave a session for the dead connection")
}

// TestLocalstatequeryReopen_CloseDuringReopenLeavesNoView covers a client that
// disconnects while its expired session is being reopened. The reopen runs
// under the query's request context, which the disconnect cancels, and it must
// neither install a view nor leave its pin behind.
func TestLocalstatequeryReopen_CloseDuringReopenLeavesNoView(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{
		LocalStateQueryViewMaxLifetime: 200 * time.Millisecond,
	})
	prepareReopenableChain(t, o)
	tracked := trackLocalStateQueryView(o)
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	session := acquireSnapshotTestSession(t, o, ctx)
	expired := session.view
	testutil.WaitForCondition(t, func() bool {
		_, err := expired.Query(t.Context(), &olocalstatequery.ChainPointQuery{}, 0)
		return errors.Is(err, ledger.ErrQueryViewClosed)
	}, testutil.AsyncWait, "the snapshot was never closed")
	tracked.beforeAcquire = func() {
		o.ReleaseLocalStateQueryAcquiredPointOwner(ctx.ConnectionId, nil)
	}

	_, err := queryChainPoint(t, o, ctx)
	require.True(t,
		errors.Is(err, errLocalStateQueryConnectionClosed) ||
			errors.Is(err, context.Canceled),
		"the disconnect must cancel the reopen, got: %v", err)
	require.EqualValues(t, 0, tracked.pins.Load(),
		"a reopen cancelled by a disconnect must not leave a pin behind",
	)
	o.localstatequeryAcquireMutex.Lock()
	_, hasSession := o.localstatequerySessions[ctx.ConnectionId]
	_, hasAcquisition := o.localstatequeryAcquisitions[ctx.ConnectionId]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(t, hasSession, "nor a session for the dead connection")
	require.False(t, hasAcquisition, "nor its in-flight acquisition")
}

// TestLocalStateQueryAcquireWaitBelowClientTimeout pins the server's Acquire
// wait below a gouroboros client's Acquire timeout. With the two equal, a
// client always timed out in Acquiring before the AcquireFailure reached it,
// and closed the connection. gouroboros clients now set no timeout unless
// configured, so the margin is held against the 5s the default used to be,
// which clients configured with WithAcquireTimeout may still use.
func TestLocalStateQueryAcquireWaitBelowClientTimeout(t *testing.T) {
	t.Parallel()

	require.Zero(t, olocalstatequery.NewConfig().AcquireTimeout,
		"gouroboros clients have no default Acquire timeout")
	const clientTimeout = 5 * time.Second
	require.Less(
		t,
		localStateQueryAcquireWait,
		clientTimeout,
		"an AcquireFailure must reach a default client before it gives up",
	)
	require.GreaterOrEqual(
		t,
		clientTimeout-localStateQueryAcquireWait,
		time.Second,
		"the margin must cover the request's transit and the reply's",
	)
}

// pendingBoundaryQueryLedger holds the ProtocolLedger's snapshot-open
// boundary until the fixture settles the job.
type pendingBoundaryQueryLedger struct {
	ProtocolLedger
	opening  chan struct{}
	settled  chan struct{}
	settling sync.Once
}

func holdLocalStateQueryBoundary(t *testing.T, o *Ouroboros) *pendingBoundaryQueryLedger {
	t.Helper()
	boundary := &pendingBoundaryQueryLedger{
		ProtocolLedger: o.ledgerState,
		opening:        make(chan struct{}, 1),
		settled:        make(chan struct{}),
	}
	o.ledgerState = boundary
	t.Cleanup(boundary.settle)
	return boundary
}

func (l *pendingBoundaryQueryLedger) settle() {
	l.settling.Do(func() { close(l.settled) })
}

func (l *pendingBoundaryQueryLedger) EpochBoundaryJobPending() bool {
	select {
	case <-l.settled:
		return l.ProtocolLedger.EpochBoundaryJobPending()
	default:
		return true
	}
}

func (l *pendingBoundaryQueryLedger) AcquireQueryView(
	ctx context.Context,
	point ledger.QueryPoint,
) (*ledger.QueryView, error) {
	select {
	case <-l.settled:
		return l.ProtocolLedger.AcquireQueryView(ctx, point)
	default:
	}
	select {
	case l.opening <- struct{}{}:
	default:
	}
	select {
	case <-l.settled:
		return l.ProtocolLedger.AcquireQueryView(ctx, point)
	case <-ctx.Done():
		return nil, errors.Join(ledger.ErrEpochBoundaryJobPending, ctx.Err())
	}
}

// A tip Acquire during an epoch boundary's job must not wait for it: the job
// can outlast the Acquire budget, and a failed tip Acquire closes the
// connection. The session's first Query opens the snapshot once the job
// settles, at the tip current then, and later queries keep answering from it.
func TestLocalstatequeryTipAcquireDuringBoundaryJobDefersSnapshot(
	t *testing.T,
) {
	t.Parallel()

	o, db, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	boundary := holdLocalStateQueryBoundary(t, o)
	ctx := olocalstatequery.CallbackContext{
		ConnectionId: ouroboros.ConnectionId{},
	}

	session := acquireSnapshotTestSession(t, o, ctx)
	o.localstatequeryAcquireMutex.Lock()
	view := session.view
	o.localstatequeryAcquireMutex.Unlock()
	require.Nil(t, view, "the snapshot must wait for the first Query")
	require.Empty(t, boundary.opening, "tip Acquire must not open a view")

	settledTip := moveTestTip(t, db, 2)
	type queryResult struct {
		point any
		err   error
	}
	done := make(chan queryResult, 1)
	go func() {
		point, err := queryChainPoint(t, o, ctx)
		done <- queryResult{point: point, err: err}
	}()
	testutil.RequireReceive(
		t, boundary.opening, testutil.AsyncWait, "first Query opens the deferred view",
	)
	select {
	case got := <-done:
		t.Fatalf("first Query returned while the boundary was pending: %+v", got)
	default:
	}
	boundary.settle()
	got := testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the first Query did not finish",
	)
	require.NoError(t, got.err)
	require.Equal(t, settledTip, got.point)

	moveTestTip(t, db, 3)
	point, err := queryChainPoint(t, o, ctx)
	require.NoError(t, err)
	require.Equal(t, settledTip, point, "the opened snapshot must stay fixed")
}

// A deferred session the client releases before querying holds no snapshot.
func TestLocalstatequeryReleaseDeferredSession(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	boundary := holdLocalStateQueryBoundary(t, o)
	ctx := olocalstatequery.CallbackContext{
		ConnectionId: ouroboros.ConnectionId{},
	}
	acquireSnapshotTestSession(t, o, ctx)
	require.NoError(t, o.localstatequeryServerRelease(ctx))
	require.Empty(t, boundary.opening, "release must leave the deferred view unopened")
	o.localstatequeryAcquireMutex.Lock()
	_, held := o.localstatequerySessions[ctx.ConnectionId]
	o.localstatequeryAcquireMutex.Unlock()
	require.False(t, held)
}

// Over the wire, a default gouroboros client's tip Acquire during a boundary
// job is acquired within its own 5s timeout and its connection stays usable.
func TestLocalstatequeryProtocol_TipAcquireDuringBoundaryJob(t *testing.T) {
	t.Parallel()

	o, db, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	boundary := holdLocalStateQueryBoundary(t, o)
	client := newLocalStateQueryTestClient(t, o)

	require.NoError(t, client.AcquireVolatileTip())
	require.Empty(t, boundary.opening, "wire Acquire must not open a view")
	settledTip := moveTestTip(t, db, 2)
	boundary.settle()
	point, err := client.GetChainPoint()
	require.NoError(t, err)
	require.Equal(t, settledTip.Slot, point.Slot)
	require.NoError(t, client.Release())
}

// TestLocalstatequeryProtocol_UnansweredQueryEndsConnection pins what a
// client sees for a query Dingo does not answer: the protocol has no failure
// reply to a query, so the call fails and the connection ends, and the server
// callback's error is ledger.ErrQueryNotAnswered, naming the query. Another
// connection to the same node is unaffected.
func TestLocalstatequeryProtocol_UnansweredQueryEndsConnection(t *testing.T) {
	t.Parallel()

	o, _, _ := newSnapshotTestOuroboros(t, OuroborosConfig{})
	require.NoError(t, testLedgerState(t, o).LedgerDB().SetEpoch(
		0, 0, nil, nil, nil, nil, testQueryEra, 1, 100, nil,
	))
	ctx := olocalstatequery.CallbackContext{ConnectionId: ouroboros.ConnectionId{}}
	acquireSnapshotTestSession(t, o, ctx)
	_, err := o.localstatequeryServerQuery(
		ctx,
		olocalstatequery.QueryWrapper{Query: &olocalstatequery.BlockQuery{
			Query: &olocalstatequery.ShelleyQuery{
				Era:   testQueryEra,
				Query: &olocalstatequery.ShelleyDebugEpochStateQuery{},
			},
		}},
	)
	require.ErrorIs(t, err, ledger.ErrQueryNotAnswered)
	require.ErrorContains(t, err, "DebugEpochState")
	// The session pins a metadata read connection. Held, it makes the wire
	// Acquire below open a new SQLite connection inside the Acquire wait, which
	// a fully parallel race run can push past the client's Acquire timeout.
	require.NoError(t, o.localstatequeryServerRelease(ctx))

	client := newLocalStateQueryTestClient(t, o)
	require.NoError(t, client.AcquireVolatileTip())
	_, err = client.GetCurrentEra()
	require.NoError(t, err, "the era lookup DebugEpochState starts with")
	_, err = client.DebugEpochState()
	require.Error(t, err)
	_, err = client.GetChainPoint()
	require.Error(t, err, "the connection ended with the failed query")

	other := newLocalStateQueryTestClient(t, o)
	require.NoError(t, other.AcquireVolatileTip())
	_, err = other.GetChainPoint()
	require.NoError(t, err)
	require.NoError(t, other.Release())
}

// testQueryEra is the era index the query fixtures send their Shelley-based
// queries in: Conway, the era of the fixture ledgers.
const testQueryEra = 6
