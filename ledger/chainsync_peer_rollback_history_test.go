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
	"context"
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A peer's rollback withdraws the headers it sent past the rollback point.
// Replaying one after the local rollback would rebuild a chain the peer has
// already left.
func TestPeerRollbackWithdrawsHeaderHistoryPastItsPoint(t *testing.T) {
	t.Parallel()

	for name, toOrigin := range map[string]bool{
		"to a block": false,
		"to origin":  true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fixture := newChainsyncRollbackFixtureFromOrigin(t)
			peerChain := originPeerChain(fixture, 3)
			point := ocommon.NewPointOrigin()
			kept := 0
			if !toOrigin {
				point = peerChain[0].Point
				kept = 1
			}
			require.NoError(t, fixture.ls.chain.Rollback(
				context.Background(),
				ocommon.NewPointOrigin(),
			))

			var pending pendingPublishes
			fixture.ls.chainsyncMutex.Lock()
			fixture.ls.processChainsyncRollback(ChainsyncEvent{
				ConnectionId: fixture.connId,
				Rollback:     true,
				Point:        point,
			}, &pending)
			fixture.ls.chainsyncMutex.Unlock()
			pending.flush()

			history := fixture.ls.peerHeaderHistorySnapshot(
				connIdKey(fixture.connId),
			)
			if kept == 0 {
				assert.Nil(t, history, "no withdrawn header is retained")
			} else {
				require.NotNil(t, history)
				assert.Len(t, history.order, kept)
			}
			if kept == 0 {
				fixture.ls.RecoverAfterLocalRollback(
					context.Background(),
					[]ouroboros.ConnectionId{fixture.connId},
					point,
				)
				assert.Zero(
					t,
					fixture.ls.chain.HeaderCount(),
					"withdrawn headers are not queued again",
				)
			}
		})
	}
}
