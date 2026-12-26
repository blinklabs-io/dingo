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

package dingo

import (
	"testing"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/event"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// The ouroboros-consensus ChainSync client (MiniProtocol/ChainSync/Client.hs
// rollBackward and rollForward) applies each roll to the peer's candidate in
// message order on the client's own thread. A roll-forward is staged in chain
// selection before the callback returns, so the rollback before it must be
// too: a rollback handed to another goroutine can land after the headers that
// follow it and set the peer's frontier back to the rollback point.
func TestChainsyncPeerRollbackPrecedesLaterRollForwardInPraos(t *testing.T) {
	t.Parallel()
	n := &Node{
		chainSelector: chainselection.NewChainSelector(
			chainselection.ChainSelectorConfig{
				SecurityParam:             2160,
				DisableEventSubscriptions: true,
			},
		),
	}
	cs := n.chainSelector
	conn := staleObserveConnId()
	localTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(100, []byte("local-tip")),
		BlockNumber: 100,
	}
	cs.SetLocalTip(localTip)
	require.True(t, cs.UpdatePeerTip(conn, localTip, nil))
	peerTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(101, []byte("peer-101")),
		BlockNumber: 101,
	}

	// MsgRollBackward to the intersection, as after MsgFindIntersect.
	rollback := chainselection.PeerRollbackEvent{
		ConnectionId: conn,
		Point:        localTip.Point,
		Tip:          peerTip,
	}
	var published []chainselection.PeerRollbackEvent
	if !n.chainsyncObservePeerRollback(rollback) {
		published = append(published, rollback)
	}

	// MsgRollForward of the next header, admitted by the ledger.
	update := chainselection.PeerTipUpdateEvent{
		ConnectionId:     conn,
		AdmissionID:      1,
		Tip:              peerTip,
		ObservedTip:      peerTip,
		ObservedPrevHash: localTip.Point.Hash,
	}
	require.Equal(t, chainselection.PeerTipUpdateAccepted,
		n.chainsyncObservePeerTip(update))
	n.chainsyncResolvePeerTip(update, true)

	// The rollback subscription's goroutine runs after the callback moved on.
	for _, e := range published {
		cs.HandlePeerRollbackEvent(
			event.NewEvent(chainselection.PeerRollbackEventType, e),
		)
	}

	tracked := cs.GetPeerTip(conn)
	require.NotNil(t, tracked)
	require.Equal(t, peerTip.Point, tracked.ObservedTip.Point,
		"the peer's frontier was set back to a rollback it had already moved past")
}
