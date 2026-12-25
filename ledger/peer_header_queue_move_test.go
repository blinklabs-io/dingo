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
	"fmt"
	"sync/atomic"
	"testing"

	dbtypes "github.com/blinklabs-io/dingo/database/types"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"
)

// addQueuedBlock fetches the block of the oldest queued header: the header
// leaves the queue and the block joins the chain, not yet applied.
func addQueuedBlock(t *testing.T, f verifiedAncestryFixture, index int) {
	t.Helper()
	block := withBlockCbor(t, f.blocks[index])
	require.True(t, f.ls.chain.HoldsQueuedHeaderHash(block.Hash().Bytes()))
	require.NoError(t, f.ls.chain.AddBlock(t.Context(), block, nil))
	require.False(t, f.ls.chain.HoldsQueuedHeaderHash(block.Hash().Bytes()))
}

// TestPeerHeaderVerifiesWhileItsParentLeavesTheQueue covers a header whose
// parent is fetched, and so moves from the header queue to the chain, while
// the header is verified. The parent is on the local chain or its queue the
// whole time, so the header must not be withheld as unconnected. The parent
// moves at each point where verification looks up its retained record.
func TestPeerHeaderVerifiesWhileItsParentLeavesTheQueue(t *testing.T) {
	t.Parallel()
	for _, moveAt := range []int{1, 2} {
		t.Run(fmt.Sprintf("at lookup %d", moveAt), func(t *testing.T) {
			t.Parallel()
			f := laggingLedgerQueuedChildFixture(t, []uint64{5, 5, 6, 6, 6})
			parent := f.blocks[3].Hash().Bytes()
			lookups := 0
			retained := f.ls.config.PeerHeaderLookupFunc
			f.ls.config.PeerHeaderLookupFunc = func(
				conn ouroboros.ConnectionId, hash []byte,
			) (ChainsyncEvent, []byte, bool) {
				if bytes.Equal(hash, parent) {
					if lookups++; lookups == moveAt {
						addQueuedBlock(t, f, 3)
					}
				}
				return retained(conn, hash)
			}
			require.NoError(t, f.ls.ValidatePeerChainSelectionHeaderCrypto(
				ouroboros.ConnectionId{},
				f.blocks[4].Header(),
			))
			require.GreaterOrEqual(t, lookups, moveAt, "the parent never moved")
		})
	}
}

// A parent that the connection no longer retains is found only in the queue or
// on the chain. When it moves between the two reads, the queue read has to come
// first: a chain read before the move and a queue read after it both miss it.
func TestPeerHeaderFindsAnUnretainedParentThatLeavesTheQueue(t *testing.T) {
	t.Parallel()
	f := laggingLedgerQueuedChildFixture(t, []uint64{5, 5, 6, 6, 6})
	parent := f.blocks[3].Hash().Bytes()
	retained := f.ls.config.PeerHeaderLookupFunc
	f.ls.config.PeerHeaderLookupFunc = func(
		conn ouroboros.ConnectionId, hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if bytes.Equal(hash, parent) {
			return ChainsyncEvent{}, nil, false
		}
		return retained(conn, hash)
	}
	var afterChainRead atomic.Pointer[func()]
	move := func() { addQueuedBlock(t, f, 3) }
	afterChainRead.Store(&move)
	f.ls.db.SetBlobStore(raceBlobStore{
		BlobStore: f.ls.db.Blob(),
		indexKey:  dbtypes.BlockHashIndexKey(parent),
		after:     &afterChainRead,
	})
	require.NoError(t, f.ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		f.blocks[4].Header(),
	))
}

// A header can extend a path that was verified, and cached, before its last
// header was queued and lost from the connection's history. The queue stands in
// for the lost record.
func TestPeerHeaderExtendsACachedPathThatWasQueued(t *testing.T) {
	t.Parallel()
	f := newVerifiedAncestryFixtureAt(t, tamperNone, -1, nil, 3)
	verify := func(index int) error {
		return f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[index].Header(),
		)
	}
	require.NoError(t, verify(3))
	require.NoError(
		t,
		f.ls.chain.AddBlockHeader(t.Context(), f.blocks[3].Header()),
	)
	delete(f.raw, string(f.blocks[3].Hash().Bytes()))
	require.NoError(t, verify(4))
}

// TestPeerHeaderOpCertCounterFollowsUnqueuedParent covers a header whose
// parent the connection delivered but the ledger has not queued yet, because
// queueing is asynchronous. The grandparent is queued without a current
// verdict. The counters run through the queue and the parent.
func TestPeerHeaderOpCertCounterFollowsUnqueuedParent(t *testing.T) {
	t.Parallel()
	verify := func(t *testing.T, parentCounter, counter uint64) error {
		t.Helper()
		f := newVerifiedAncestryFixtureAt(
			t, tamperNone, -1,
			[]uint64{0, 0, 0, parentCounter, counter}, 2,
		)
		require.NoError(
			t,
			f.ls.chain.AddBlockHeader(t.Context(), f.blocks[2].Header()),
		)
		f.stamps[string(f.blocks[3].Hash().Bytes())] =
			f.ls.CurrentHeaderCryptoVerificationGeneration()
		return f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[4].Header(),
		)
	}
	for _, counter := range []uint64{1, 2} {
		name := fmt.Sprintf("counter %d is accepted", counter)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, verify(t, 1, counter))
		})
	}
	t.Run("stale against the parent is rejected", func(t *testing.T) {
		t.Parallel()
		err := verify(t, 1, 0)
		require.ErrorContains(t, err, "below last seen 1")
		require.False(t, IsHeaderVerificationDeferred(err))
	})
}

// TestPeerForkFetchedAncestorLostFromHistory covers a candidate ancestor that
// was fetched since the path was cached: it left the header queue, the ledger
// has not applied it yet, and the connection no longer retains it. The chain
// stands in for the retained record as the queue does, and as there the
// ancestor is still authenticated.
func TestPeerForkFetchedAncestorLostFromHistory(t *testing.T) {
	t.Parallel()
	verify := func(t *testing.T, tamper tamperOption) error {
		t.Helper()
		f := queuedAncestryScenario(t, tamper, true)
		addQueuedBlock(t, f, 2)
		return f.ls.ValidatePeerChainSelectionHeaderCrypto(
			ouroboros.ConnectionId{},
			f.blocks[4].Header(),
		)
	}
	t.Run("valid", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, verify(t, tamperNone))
	})
	t.Run("bad signature", func(t *testing.T) {
		t.Parallel()
		err := verify(t, tamperKESSig)
		require.ErrorContains(t, err, "signature")
		require.False(t, IsHeaderVerificationDeferred(err))
	})
}
