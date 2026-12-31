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
	"fmt"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// originPeerChain records a peer chain of count headers starting at slot 0 on
// a parent of origin, none of them stored locally.
func originPeerChain(
	fixture *chainsyncRollbackFixture,
	count int,
) []ChainsyncEvent {
	var prevHash lcommon.Blake2b256
	events := make([]ChainsyncEvent, 0, count)
	for i := range count {
		hash := testHashBytes(fmt.Sprintf("origin-fork-%d", i))
		header := mockHeader{
			hash:        lcommon.NewBlake2b256(hash),
			prevHash:    prevHash,
			blockNumber: uint64(i),
			slot:        uint64(i),
		}
		event := ChainsyncEvent{
			ConnectionId: fixture.connId,
			Point:        ocommon.NewPoint(header.slot, hash),
			BlockHeader:  header,
			HeaderCryptoVerificationGeneration: fixture.ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}
		fixture.ls.recordPeerHeaderHistory(event)
		events = append(events, event)
		prevHash = header.hash
	}
	return events
}

func requireEventPoints(t *testing.T, want, got []ChainsyncEvent) {
	t.Helper()
	require.Len(t, got, len(want))
	for i := range want {
		assert.Equal(t, want[i].Point, got[i].Point, "header %d", i)
	}
}

func TestFindPeerForkPathReachesOrigin(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	chain := originPeerChain(fixture, 3)
	head := chain[len(chain)-1]

	ancestor, path, err := fixture.ls.findPeerForkPath(
		head,
		head.BlockHeader.PrevHash().Bytes(),
		fixture.currentTip.Point.Slot,
	)

	require.NoError(t, err)
	require.NotNil(t, ancestor, "origin is a common ancestor")
	assert.Equal(t, ocommon.NewPointOrigin(), *ancestor)
	requireEventPoints(t, chain, path)
}

func TestFindPeerForkPathCachedReachesOrigin(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	chain := originPeerChain(fixture, 3)
	history := fixture.ls.peerHeaderHistorySnapshot(connIdKey(fixture.connId))
	cache := make(map[string]peerHeaderHistoryPathCacheEntry)

	// The second head resolves from the links the first one cached.
	for _, depth := range []int{2, 1} {
		head := chain[depth]
		ancestor, path, err := fixture.ls.findPeerForkPathCached(
			context.Background(),
			head,
			head.BlockHeader.PrevHash().Bytes(),
			ocommon.NewPointOrigin(),
			history,
			cache,
		)
		require.NoError(t, err)
		require.NotNil(t, ancestor, "origin is a common ancestor")
		assert.Equal(t, ocommon.NewPointOrigin(), *ancestor)
		requireEventPoints(t, chain[:depth], path)
	}
}

// TestRecoverPeerHeaderHistoryFromOrigin replays a peer chain after a rollback
// to origin, including its slot-0 block.
func TestRecoverPeerHeaderHistoryFromOrigin(t *testing.T) {
	t.Parallel()

	for _, count := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d headers", count), func(t *testing.T) {
			t.Parallel()

			fixture := newChainsyncRollbackFixtureFromOrigin(t)
			require.NoError(t, fixture.ls.chain.Rollback(
				context.Background(), ocommon.NewPointOrigin(),
			))
			chain := originPeerChain(fixture, count)

			fixture.ls.chainsyncMutex.Lock()
			queued, err := fixture.ls.recoverPeerHeaderHistoryFromPointLocked(
				context.Background(),
				fixture.connId,
				ocommon.NewPointOrigin(),
			)
			fixture.ls.chainsyncMutex.Unlock()

			require.NoError(t, err)
			assert.Equal(t, count, queued)
			assert.Equal(
				t,
				chain[count-1].Point,
				fixture.ls.chain.HeaderTip().Point,
			)
		})
	}
}
