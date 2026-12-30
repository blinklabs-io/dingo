// Copyright 2025 Blink Labs Software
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
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// During catch-up no peer offers a historical endorser block. A peer whose
// chain has the ranking block certifying it holds it all the same; one behind
// that block or on a fork without it may not. A peer's retained headers can
// start above the certifying block, and then only a header it shares with the
// local chain above that block shows which of the two it is.
func TestLeiosBackfillAsksPeersWhoseChainCertifies(t *testing.T) {
	t.Parallel()
	block := func(slot uint64, id byte) ocommon.Point {
		return ocommon.NewPoint(slot, gledger.Blake2b256{id}.Bytes())
	}
	parent, certifier := block(200, 1), block(230, 2)
	next, tip, queued := block(260, 3), block(300, 4), block(340, 5)
	forkCertifier := block(230, 12)
	forkNext, forkTip := block(270, 13), block(310, 14)

	peers := []struct {
		name string
		// retained bounds the delivered headers that are kept.
		retained int
		// intersect is the point the peer rolled back to before delivering.
		intersect ocommon.Point
		delivered []ocommon.Point
		// asked and forkAsked report whether the peer is asked for an endorser
		// block certified by certifier and by forkCertifier.
		asked, forkAsked bool
	}{
		{name: "untracked"},
		{
			name:      "behind",
			retained:  10,
			delivered: []ocommon.Point{parent},
		},
		{
			name:      "certifier retained",
			retained:  10,
			delivered: []ocommon.Point{parent, certifier, next},
			asked:     true,
		},
		{
			name:      "fork certifier retained",
			retained:  10,
			delivered: []ocommon.Point{parent, forkCertifier, forkNext},
			forkAsked: true,
		},
		{
			name:     "fork truncated above certifier",
			retained: 2,
			delivered: []ocommon.Point{
				parent, forkCertifier, forkNext, forkTip,
			},
		},
		{
			name:      "unrelated chain above certifier",
			retained:  10,
			delivered: []ocommon.Point{block(900, 20)},
		},
		{
			name:      "rolled back to unknown point above certifier",
			intersect: forkNext,
		},
		{
			name:      "truncated to local blocks",
			retained:  2,
			delivered: []ocommon.Point{parent, certifier, next, tip},
			asked:     true,
		},
		{
			name:      "truncated to queued header",
			retained:  1,
			delivered: []ocommon.Point{parent, certifier, next, tip, queued},
			asked:     true,
		},
		{
			name:      "intersected at local block above certifier",
			intersect: tip,
			asked:     true,
		},
	}
	names := make([]string, 0, len(peers))
	for _, peer := range peers {
		names = append(names, peer.name)
	}
	cm, conns := newLeiosBackfillSelectorPeers(t, names...)
	cfg := chainsync.DefaultConfig()
	cfg.MaxClients = len(peers)
	state := chainsync.NewStateWithConfig(nil, nil, cfg)
	o := newOuroboros(OuroborosConfig{ConnManager: cm, ChainsyncState: state})
	ls := newTestLedgerState(t)
	installTestLedger(o, ls)
	for i, point := range []ocommon.Point{parent, certifier, next, tip} {
		appendTestChainTip(t, ls.Chain(), ochainsync.Tip{
			Point: point, BlockNumber: uint64(i),
		})
	}
	require.NoError(t, ls.Chain().AddBlockHeader(t.Context(), &testBlockHeader{
		hash:        gledger.NewBlake2b256(queued.Hash),
		prevHash:    gledger.NewBlake2b256(tip.Hash),
		slotNumber:  queued.Slot,
		blockNumber: 4,
	}))
	for i, peer := range peers {
		connId := conns[i].Id()
		if len(peer.intersect.Hash) > 0 {
			require.True(t, state.AddClientConnId(connId))
			state.RecordClientProtocolPoint(
				connId, state.ClientSession(connId), peer.intersect,
			)
		}
		if len(peer.delivered) > 0 {
			recordLeiosPeerChainForTest(
				t, state, connId, peer.retained, peer.delivered...,
			)
		}
	}
	nameOf := func(connIds []ouroboros.ConnectionId) []string {
		var ret []string
		for i, conn := range conns {
			if slices.Contains(connIds, conn.Id()) {
				ret = append(ret, names[i])
			}
		}
		return ret
	}
	var wantAsked, wantForkAsked []string
	for _, peer := range peers {
		if peer.asked {
			wantAsked = append(wantAsked, peer.name)
		}
		if peer.forkAsked {
			wantForkAsked = append(wantForkAsked, peer.name)
		}
	}
	point := ocommon.NewPoint(200, []byte{1, 2})

	asked, err := sweepLeiosBackfillForTest(
		ledger.WithCertifyingBlock(t.Context(), certifier), o, point, conns,
	)
	require.ErrorContains(t, err, "not served")
	require.Equal(t, wantAsked, nameOf(asked))

	// The local chain does not have this certifier, so sharing a later block
	// with it shows nothing.
	asked, err = sweepLeiosBackfillForTest(
		ledger.WithCertifyingBlock(t.Context(), forkCertifier), o, point, conns,
	)
	require.ErrorContains(t, err, "not served")
	require.Equal(t, wantForkAsked, nameOf(asked))

	asked, err = sweepLeiosBackfillForTest(t.Context(), o, point, conns)
	require.ErrorIs(t, err, ledger.ErrEndorserBlockFetchNoPeer)
	require.Empty(t, asked, "without a certifying block no chain shows it")
}

// An offer belongs to the connection it was made on.
func TestLeiosClosureOfferEndsWithItsConnection(t *testing.T) {
	t.Parallel()
	o := newOuroboros(OuroborosConfig{})
	connId := namedConnId("peer")
	point := ocommon.NewPoint(200, []byte{1, 2})
	done := make(chan any)
	o.leiosPeerAnnouncedForTest(connId, done, point)
	connKey := leiosConnectionIdString(connId)
	require.NoError(t, o.checkLeiosPeerOffer(connKey, done, point, 0, true))
	require.True(t, o.leiosPeerHoldsEndorserBlock(t.Context(), connId, point))
	close(done)
	require.False(t, o.leiosPeerHoldsEndorserBlock(t.Context(), connId, point))
}
