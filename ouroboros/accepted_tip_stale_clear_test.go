package ouroboros

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
)

// TestChainsyncClientAcceptedTipSurvivesStaleLedgerRejection checks that a late ledger
// rejection of an OLDER header leaves the connection's accepted header tip
// alone while the tip names a NEWER accepted header.
func TestChainsyncClientAcceptedTipSurvivesStaleLedgerRejection(t *testing.T) {
	t.Parallel()

	var localTip, firstHash, secondHash gledger.Blake2b256
	localTip[0], firstHash[0], secondHash[0] = 0x01, 0x02, 0x03
	f := newDeferredHeaderFixture(t, localTip)

	first := nonByronTestHeader{&testBlockHeader{
		hash:        firstHash,
		prevHash:    localTip,
		blockNumber: 10,
		slotNumber:  86400,
	}}
	second := nonByronTestHeader{&testBlockHeader{
		hash:        secondHash,
		prevHash:    firstHash,
		blockNumber: 11,
		slotNumber:  86420,
	}}

	f.rollForward(t, first)
	evt := testutil.RequireReceive(
		t,
		f.ledgerCh,
		5*time.Second,
		"the first header must reach the ledger queue",
	)
	firstEvent, ok := evt.Data.(ledger.ChainsyncEvent)
	require.True(t, ok)
	require.NotNil(t, firstEvent.PeerTipAdmission)

	// The pipelined child extends the local chain through the accepted tip.
	f.rollForward(t, second)
	_ = testutil.RequireReceive(
		t,
		f.ledgerCh,
		5*time.Second,
		"the second header must reach the ledger queue",
	)

	f.o.acceptedHeaderMu.Lock()
	got, recorded := f.o.acceptedHeaderTips[f.conn]
	f.o.acceptedHeaderMu.Unlock()
	require.True(t, recorded)
	require.Equal(t, secondHash.Bytes(), got)

	// The ledger rejects the older header only now: its admission callback runs
	// asynchronously, after the newer header was already accepted.
	firstEvent.PeerTipAdmission(false)

	f.o.acceptedHeaderMu.Lock()
	got, recorded = f.o.acceptedHeaderTips[f.conn]
	f.o.acceptedHeaderMu.Unlock()
	require.True(
		t,
		recorded,
		"rejecting an older header must not clear the accepted tip of a newer accepted header",
	)
	require.Equal(t, secondHash.Bytes(), got)
}

// A header the peer abandoned by rolling back is not a header the peer still
// owes: its cursor has moved past it, so withdrawing it must not park a
// recovery that re-intersects a healthy peer when the next block is applied.
// A ledger rejection of the same header still does.
func TestChainsyncClientWithdrawnHeaderParksNoRecovery(t *testing.T) {
	t.Parallel()

	var localTip, headerHash gledger.Blake2b256
	localTip[0], headerHash[0] = 0x01, 0x02
	header := nonByronTestHeader{&testBlockHeader{
		hash:        headerHash,
		prevHash:    localTip,
		blockNumber: 10,
		slotNumber:  86400,
	}}

	rollForward := func(
		t *testing.T,
	) (deferredHeaderFixture, ledger.ChainsyncEvent) {
		t.Helper()
		f := newDeferredHeaderFixture(t, localTip)
		f.rollForward(t, header)
		evt := testutil.RequireReceive(
			t, f.ledgerCh, 5*time.Second,
			"the header must reach the ledger queue",
		)
		data, ok := evt.Data.(ledger.ChainsyncEvent)
		require.True(t, ok)
		require.NotNil(t, data.PeerTipAdmission)
		return f, data
	}
	recoveryParked := func(f deferredHeaderFixture) bool {
		f.o.deferredHeaderRecoveryMu.Lock()
		defer f.o.deferredHeaderRecoveryMu.Unlock()
		_, parked := f.o.deferredHeaderRecovery[f.conn]
		return parked
	}

	t.Run("a ledger rejection parks a recovery", func(t *testing.T) {
		t.Parallel()
		f, data := rollForward(t)
		data.PeerTipAdmission(false)
		require.True(t, recoveryParked(f),
			"a rejected header is recovered from the peer")
	})

	t.Run("a withdrawal parks none and still rejects the tip", func(t *testing.T) {
		t.Parallel()
		f, data := rollForward(t)
		require.NotNil(t, data.PeerHeaderWithdrawn,
			"the event must carry a withdrawal callback")
		data.PeerHeaderWithdrawn()

		require.False(t, recoveryParked(f),
			"a header the peer rolled back over must not be recovered")
		f.o.acceptedHeaderMu.Lock()
		_, recorded := f.o.acceptedHeaderTips[f.conn]
		f.o.acceptedHeaderMu.Unlock()
		require.False(t, recorded,
			"the withdrawn header is no longer the accepted tip")
		for {
			evt := testutil.RequireReceive(
				t, f.tipCh, 5*time.Second,
				"the withdrawn header's tip update must be rejected",
			)
			update, ok := evt.Data.(chainselection.PeerTipUpdateEvent)
			if ok && update.Rejected {
				break
			}
		}
	})
}
