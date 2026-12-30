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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosfetch "github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	"github.com/stretchr/testify/require"
)

// offerLeiosClosureForTest records that each connection's peer announced the
// endorser block at point and offered its transactions.
func offerLeiosClosureForTest(
	t *testing.T,
	o *Ouroboros,
	point ocommon.Point,
	connIds ...ouroboros.ConnectionId,
) {
	t.Helper()
	for _, connId := range connIds {
		o.leiosPeerAnnouncedForTest(connId, nil, point)
		require.NoError(t, o.checkLeiosPeerOffer(
			leiosConnectionIdString(connId), nil, point, 0, true,
		))
	}
}

// recordLeiosPeerChainForTest tracks connId as a chainsync client that has
// delivered the given blocks, of which the newest limit are retained.
func recordLeiosPeerChainForTest(
	t *testing.T,
	state *chainsync.State,
	connId ouroboros.ConnectionId,
	limit int,
	points ...ocommon.Point,
) {
	t.Helper()
	if !state.HasClientConnId(connId) {
		require.True(t, state.AddClientConnId(connId))
	}
	session := state.ClientSession(connId)
	for _, point := range points {
		state.RecordClientRollForward(
			connId, session, point, 7, false, limit,
		)
	}
}

// sweepLeiosBackfillForTest runs one by-point fetch over peers whose attempts
// all fail and returns the connections it asked.
func sweepLeiosBackfillForTest(
	ctx context.Context,
	o *Ouroboros,
	point ocommon.Point,
	peers []*ouroboros.Connection,
) ([]ouroboros.ConnectionId, error) {
	connIds := make([]ouroboros.ConnectionId, 0, len(peers))
	for _, peer := range peers {
		connIds = append(connIds, peer.Id())
	}
	var asked []ouroboros.ConnectionId
	err := o.fetchEndorserBlockWithCandidates(
		ctx,
		point.Slot,
		point.Hash,
		connIds,
		o.connManager.GetConnectionById,
		func(
			_ context.Context,
			connId ouroboros.ConnectionId,
			_ *oleiosfetch.Client,
			_ ocommon.Point,
			_ time.Time,
		) error {
			asked = append(asked, connId)
			return errors.New("not served")
		},
	)
	return asked, err
}

// cardano-node closes the connection of a peer that requests an endorser block
// or transactions it does not hold, so only a peer that offered the
// transactions may be asked.
func TestLeiosBackfillAsksOnlyPeersThatOfferedClosure(t *testing.T) {
	t.Parallel()
	cm, peers := newLeiosBackfillSelectorPeers(
		t, "silent", "announced", "body", "closure", "other",
	)
	announced, body, closure, other := peers[1], peers[2], peers[3], peers[4]
	state := chainsync.NewStateWithConfig(nil, nil, chainsync.DefaultConfig())
	// The active peer is promoted ahead of the others when its manifest was
	// fetched, which does not show that it holds the transactions.
	state.SetClientConnId(body.Id())
	o := newOuroboros(OuroborosConfig{ConnManager: cm, ChainsyncState: state})
	point := ocommon.NewPoint(200, []byte{1, 2})
	o.leiosPeerAnnouncedForTest(announced.Id(), nil, point)
	o.leiosPeerAnnouncedForTest(body.Id(), nil, point)
	require.NoError(t, o.checkLeiosPeerOffer(
		leiosConnectionIdString(body.Id()), nil, point, 100, false,
	))
	o.recordLeiosBackfillSource(point, body.Id(), body.LeiosNotify().Client)
	offerLeiosClosureForTest(t, o, point, closure.Id())
	offerLeiosClosureForTest(
		t, o, ocommon.NewPoint(point.Slot+1, point.Hash), other.Id(),
	)

	asked, err := sweepLeiosBackfillForTest(t.Context(), o, point, peers)
	require.ErrorContains(t, err, "not served")
	require.Equal(t, []ouroboros.ConnectionId{closure.Id()}, asked)
}

// With no peer known to hold the endorser block nothing is sent, and the
// ledger is told there was no one to ask, which does not count toward its halt.
func TestLeiosBackfillWithoutHolderReportsNoPeer(t *testing.T) {
	t.Parallel()
	cm, peers := newLeiosBackfillSelectorPeers(t, "one", "two")
	o := newOuroboros(OuroborosConfig{ConnManager: cm})

	asked, err := sweepLeiosBackfillForTest(
		t.Context(), o, ocommon.NewPoint(200, []byte{1, 2}), peers,
	)
	require.ErrorIs(t, err, ledger.ErrEndorserBlockFetchNoPeer)
	require.Empty(t, asked)
}
