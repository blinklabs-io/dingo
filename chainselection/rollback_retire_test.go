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

package chainselection

import (
	"testing"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// The ledger admits the headers it queued before a rollback after the
// rollback has reached chain selection. In the ouroboros-consensus ChainSync
// client (MiniProtocol/ChainSync/Client.hs rollBackward) a rolled-back header
// leaves the candidate for good; admitting it later must not make it the
// peer's frontier again.
func TestPeerRollbackRetiresCandidatesStagedBeforeIt(t *testing.T) {
	t.Parallel()
	for _, tracked := range []bool{true, false} {
		name := "untracked"
		if tracked {
			name = "tracked"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			connId := newTestConnectionId(31)
			cs := NewChainSelector(ChainSelectorConfig{
				SecurityParam:             2160,
				DisableEventSubscriptions: true,
			})
			localTip := ochainsync.Tip{
				Point:       ocommon.Point{Slot: 100, Hash: []byte("local-tip")},
				BlockNumber: 100,
			}
			cs.SetLocalTip(localTip)
			if tracked {
				require.True(t, cs.UpdatePeerTip(connId, localTip, nil))
			}
			abandoned := PeerTipUpdateEvent{
				ConnectionId: connId,
				AdmissionID:  1,
				Tip: ochainsync.Tip{
					Point:       ocommon.Point{Slot: 101, Hash: []byte("abandoned")},
					BlockNumber: 101,
				},
				ObservedTip: ochainsync.Tip{
					Point:       ocommon.Point{Slot: 101, Hash: []byte("abandoned")},
					BlockNumber: 101,
				},
				ObservedPrevHash: localTip.Point.Hash,
			}
			require.Equal(t, PeerTipUpdateAccepted,
				cs.PreparePeerTipAdmissionDisposition(abandoned))

			cs.HandlePeerRollbackEvent(newRollbackEvent(
				connId, localTip.Point, localTip,
			))
			cs.CommitPeerTipAdmissionPinned(abandoned)

			peerTip := cs.GetPeerTip(connId)
			require.NotNil(t, peerTip)
			require.Equal(t, localTip.Point, peerTip.ObservedTip.Point,
				"a header the peer rolled back became its frontier again")
		})
	}
}
