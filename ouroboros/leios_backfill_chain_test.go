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
	"testing"

	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// During catch-up no peer offers a historical endorser block. A peer whose
// chain has the ranking block certifying it holds it all the same; one behind
// that block or on a fork without it may not.
func TestLeiosBackfillAsksPeersWhoseChainCertifies(t *testing.T) {
	t.Parallel()
	cm, peers := newLeiosBackfillSelectorPeers(
		t, "untracked", "behind", "forked", "certified", "ahead",
	)
	cfg := chainsync.DefaultConfig()
	cfg.MaxClients = len(peers)
	state := chainsync.NewStateWithConfig(nil, nil, cfg)
	o := newOuroboros(OuroborosConfig{ConnManager: cm, ChainsyncState: state})
	point := ocommon.NewPoint(200, []byte{1, 2})
	certifier := ocommon.NewPoint(230, []byte{3, 4})
	parent := ocommon.NewPoint(200, []byte{5})
	for i, chain := range [][]ocommon.Point{
		1: {parent},
		2: {parent, ocommon.NewPoint(231, []byte{6})},
		3: {parent, certifier},
		4: {ocommon.NewPoint(900, []byte{7})},
	} {
		if len(chain) > 0 {
			recordLeiosPeerChainForTest(t, state, peers[i].Id(), chain...)
		}
	}

	asked, err := sweepLeiosBackfillForTest(
		ledger.WithCertifyingBlock(t.Context(), certifier), o, point, peers,
	)
	require.ErrorContains(t, err, "not served")
	require.ElementsMatch(
		t,
		[]ouroboros.ConnectionId{peers[3].Id(), peers[4].Id()},
		asked,
	)

	asked, err = sweepLeiosBackfillForTest(t.Context(), o, point, peers)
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
