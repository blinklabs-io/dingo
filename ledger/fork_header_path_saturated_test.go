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
	"sync"
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
)

type observedBlockHashIndex struct {
	blob.BlobStore
	afterGet func([]byte) error
}

func (s observedBlockHashIndex) Get(txn dbtypes.Txn, key []byte) ([]byte, error) {
	value, err := s.BlobStore.Get(txn, key)
	if hash, ok := bytes.CutPrefix(key, []byte(dbtypes.BlockHashIndexKeyPrefix)); ok {
		if fault := s.afterGet(hash); fault != nil {
			return nil, fault
		}
	}
	return value, err
}

func observeBlockHashIndex(t *testing.T, ls *LedgerState, afterGet func([]byte) error) {
	t.Helper()
	store := observedBlockHashIndex{BlobStore: ls.db.Blob(), afterGet: afterGet}
	_, drain := ls.db.SetBlobStore(store)
	drain()
	t.Cleanup(func() {
		_, drain := ls.db.SetBlobStore(store.BlobStore)
		drain()
	})
}

type saturatedForkPathScenario struct {
	fixture *chainsyncRollbackFixture
	headers []mockHeader
	mu      sync.Mutex
	known   map[string]mockHeader
	// blockReads and peerReads count block-store and peer-record lookups.
	blockReads int
	peerReads  int
}

func newBabbageForkPathFixture(t *testing.T) *chainsyncRollbackFixture {
	t.Helper()
	blocks, err := fixtures.GenerateBabbageChain(1, lcommon.Blake2b256{}, 10, 10, 2)
	require.NoError(t, err)
	raw := func(block gledger.Block) chain.RawBlock {
		return chain.RawBlock{
			Slot:        block.SlotNumber(),
			Hash:        block.Hash().Bytes(),
			BlockNumber: block.BlockNumber(),
			Type:        uint(block.Type()),
			PrevHash:    block.PrevHash().Bytes(),
			Cbor:        block.Cbor(),
		}
	}
	return newChainsyncRollbackFixtureWithBlocks(t, newTestDB(t), raw(blocks[0]), raw(blocks[1]), nil)
}

// newSaturatedForkPathScenario builds a peer chain of limit+extra headers
// extending the local tip. Headers become visible to the peer lookup only
// once delivered.
func newSaturatedForkPathScenario(
	t *testing.T,
	extra int,
) *saturatedForkPathScenario {
	t.Helper()
	fixture := newBabbageForkPathFixture(t)
	s := &saturatedForkPathScenario{
		fixture: fixture,
		known:   make(map[string]mockHeader),
	}
	observeBlockHashIndex(t, fixture.ls, func([]byte) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.blockReads++
		return nil
	})
	s.headers = make([]mockHeader, fixture.ls.peerHeaderHistoryLimit()+extra)
	prevHash := fixture.currentTip.Point.Hash
	for i := range s.headers {
		s.headers[i] = mockHeader{
			hash: lcommon.NewBlake2b256(
				testHashBytes(fmt.Sprintf("saturated-%d", i)),
			),
			prevHash:    lcommon.NewBlake2b256(prevHash),
			blockNumber: fixture.currentTip.BlockNumber + uint64(i) + 1,
			slot:        fixture.currentTip.Point.Slot + uint64(i) + 1,
		}
		prevHash = s.headers[i].Hash().Bytes()
	}
	fixture.ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.peerReads++
		header, ok := s.known[string(hash)]
		if !ok {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point:       ocommon.NewPoint(header.slot, hash),
			BlockHeader: header,
			HeaderCryptoVerificationGeneration: fixture.ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, header.PrevHash().Bytes(), true
	}
	return s
}

// deliver records header i in the peer history, resets the lookup counters
// and resolves the header's fork path.
func (s *saturatedForkPathScenario) deliver(
	i int,
) (ocommon.Point, []gledger.BlockHeader, bool, error) {
	header := s.headers[i]
	s.mu.Lock()
	s.known[string(header.Hash().Bytes())] = header
	s.blockReads, s.peerReads = 0, 0
	s.mu.Unlock()
	return s.fixture.ls.peerHeaderForkPath(s.fixture.connId, header)
}

func (s *saturatedForkPathScenario) reads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blockReads + s.peerReads
}

func (s *saturatedForkPathScenario) exposeThrough(i int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for index := 0; index <= i; index++ {
		header := s.headers[index]
		s.known[string(header.Hash().Bytes())] = header
	}
	s.blockReads, s.peerReads = 0, 0
}

func (s *saturatedForkPathScenario) resetReads() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blockReads, s.peerReads = 0, 0
}

// adopt adds headers to the primary chain and the block store.
func (s *saturatedForkPathScenario) adopt(t *testing.T, headers []mockHeader) {
	t.Helper()
	raw := make([]chain.RawBlock, 0, len(headers))
	for _, header := range headers {
		raw = append(raw, chain.RawBlock{
			Slot:        header.slot,
			Hash:        header.Hash().Bytes(),
			BlockNumber: header.blockNumber,
			Type:        uint(gledger.BlockTypeBabbage),
			PrevHash:    header.PrevHash().Bytes(),
			Cbor:        []byte{0x80},
		})
	}
	require.NoError(t, s.fixture.ls.chain.AddRawBlocks(t.Context(), raw))
}

// A peer far ahead of the local tip keeps delivering headers after its cached
// path reaches the history limit. Such a header cannot be verified until the
// local tip advances, so each delivery must not repeat the full ancestry walk
// (one block lookup and one peer record lookup per step).
func TestPeerHeaderForkPathSaturatedCacheSkipsAncestryWalk(t *testing.T) {
	t.Parallel()

	s := newSaturatedForkPathScenario(t, 4)
	limit := s.fixture.ls.peerHeaderHistoryLimit()
	// The walk accepts limit+1 headers; the next one is past what can be
	// verified.
	for i := range s.headers {
		_, path, found, err := s.deliver(i)
		if i <= limit {
			require.NoError(t, err, "header %d", i)
			require.True(t, found, "header %d", i)
			require.Len(t, path, i+1)
			continue
		}
		require.ErrorIs(t, err, errHeaderVerificationDeferred, "header %d", i)
		require.False(t, found, "header %d", i)
		require.Zero(
			t,
			s.reads(),
			"header %d beyond the history limit must not re-walk its ancestry",
			i,
		)
	}
}

// A first header whose retained ancestry cannot reach the local chain has no
// resolved path to seed the ordinary saturated cache. Retain that bounded
// walk so retries and descendants defer without reading every block again,
// but retry once the local chain enters the walk's reachable window.
func TestPeerHeaderForkPathCachesUnresolvedAncestryWalk(t *testing.T) {
	t.Parallel()

	s := newSaturatedForkPathScenario(t, 5)
	limit := s.fixture.ls.peerHeaderHistoryLimit()
	targetIndex := limit + 2
	s.exposeThrough(targetIndex + 2)

	_, _, found, err := s.fixture.ls.peerHeaderForkPath(
		s.fixture.connId,
		s.headers[targetIndex],
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.False(t, found)
	require.Greater(t, s.reads(), limit,
		"the initial lookup must exercise the bounded ancestry walk")
	s.fixture.ls.forkHeaderNonceCacheMutex.Lock()
	cached, cachedOK := s.fixture.ls.forkHeaderPathCache[connIdKey(s.fixture.connId)]
	s.fixture.ls.forkHeaderNonceCacheMutex.Unlock()
	require.True(t, cachedOK)
	require.True(t, cached.unresolved)
	require.Len(t, cached.headers, limit+1)

	s.resetReads()
	_, _, found, err = s.fixture.ls.peerHeaderForkPath(
		s.fixture.connId,
		s.headers[targetIndex],
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.False(t, found)
	require.Zero(t, s.reads(), "the repeated header must reuse the deferral")

	s.resetReads()
	_, _, found, err = s.fixture.ls.peerHeaderForkPath(
		s.fixture.connId,
		s.headers[targetIndex+1],
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.False(t, found)
	require.Zero(t, s.reads(), "a descendant must extend the deferral")

	s.resetReads()
	_, _, found, err = s.fixture.ls.peerHeaderForkPath(
		s.fixture.connId,
		s.headers[targetIndex+2],
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.False(t, found)
	require.Zero(t, s.reads(), "a second descendant must extend the deferral")

	s.resetReads()
	_, _, found, err = s.fixture.ls.peerHeaderForkPath(
		s.fixture.connId,
		s.headers[targetIndex+2],
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.False(t, found)
	require.Zero(t, s.reads(), "the repeated descendant must reuse the deferral")

	s.adopt(t, s.headers[:2])
	s.resetReads()
	ancestor, path, found, err := s.fixture.ls.peerHeaderForkPath(
		s.fixture.connId,
		s.headers[targetIndex],
	)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, s.headers[1].Hash().Bytes(), ancestor.Hash)
	require.Len(t, path, limit+1)
	require.Positive(t, s.reads(),
		"the cache must retry after the local chain enters the walk window")
}

// The primary chain can adopt the cached path and the deferred headers after
// it while the ledger tip has not reached any of them, so the cached path is
// never re-anchored. The next header then has a held parent and must be
// verified against it rather than deferred.
func TestPeerHeaderForkPathSaturatedCacheResumesWhenChainCatchesUp(
	t *testing.T,
) {
	t.Parallel()

	s := newSaturatedForkPathScenario(t, 4)
	limit := s.fixture.ls.peerHeaderHistoryLimit()
	for i := 0; i <= limit+2; i++ {
		_, _, _, err := s.deliver(i)
		if i > limit {
			require.ErrorIs(t, err, errHeaderVerificationDeferred)
		}
	}

	s.adopt(t, s.headers[:limit+3])
	parent := s.headers[limit+2]
	require.Equal(t, parent.blockNumber, s.fixture.ls.chain.Tip().BlockNumber)

	ancestor, path, found, err := s.deliver(limit + 3)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, parent.Hash().Bytes(), ancestor.Hash)
	require.Len(t, path, 1)
}

// The walk reads the limit+1 ancestors closest to a header. A chain tip one
// block below the lowest of them still defers without the walk; a tip at it
// lets the walk reach a held ancestor.
func TestPeerHeaderForkPathSaturatedCacheWalkBoundary(t *testing.T) {
	t.Parallel()

	s := newSaturatedForkPathScenario(t, 5)
	limit := s.fixture.ls.peerHeaderHistoryLimit()
	for i := 0; i <= limit+2; i++ {
		_, _, _, err := s.deliver(i)
		if i > limit {
			require.ErrorIs(t, err, errHeaderVerificationDeferred)
		}
	}
	// Header limit+3 reads ancestors limit+2 down to 2; the tip sits one
	// block below them.
	s.adopt(t, s.headers[:2])
	_, _, found, err := s.deliver(limit + 3)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.False(t, found)
	require.Zero(t, s.reads())

	// Header limit+4 extends that deferred tail and reads ancestors limit+3
	// down to 3; the tip sits at the lowest of them.
	s.adopt(t, s.headers[2:4])
	ancestor, path, found, err := s.deliver(limit + 4)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, s.headers[3].Hash().Bytes(), ancestor.Hash)
	require.Len(t, path, limit+1)
}
