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
	"encoding/hex"
	"strconv"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// peerHeaderStore models the header history the ouroboros component keeps per
// peer: ledger reads it to verify a header's ancestry, and drops a header from
// it through InvalidatePeerHeaderHistory when the header was not admitted.
type peerHeaderStore struct {
	mu      sync.Mutex
	headers map[string]ChainsyncEvent
}

func newPeerHeaderStore(ls *LedgerState) *peerHeaderStore {
	s := &peerHeaderStore{headers: map[string]ChainsyncEvent{}}
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		e, ok := s.headers[hex.EncodeToString(hash)]
		if !ok {
			return ChainsyncEvent{}, nil, false
		}
		return e, e.BlockHeader.PrevHash().Bytes(), true
	}
	return s
}

func (s *peerHeaderStore) holds(hash []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.headers[hex.EncodeToString(hash)]
	return ok
}

// deliver sends e to the ledger as the ouroboros component does, with its
// crypto verified against the current ledger view.
func (s *peerHeaderStore) deliver(ls *LedgerState, e ChainsyncEvent) {
	e.HeaderCryptoVerificationGeneration = ls.
		CurrentHeaderCryptoVerificationGeneration()
	key := hex.EncodeToString(e.Point.Hash)
	s.mu.Lock()
	s.headers[key] = e
	s.mu.Unlock()
	e.InvalidatePeerHeaderHistory = func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.headers, key)
	}
	ls.handleEventChainsync(event.NewEvent(ChainsyncEventType, e))
}

// A fork header that does not yet beat the local tip must stay in the peer's
// header history: its descendants are verified against it, and the fork wins
// once it is longer. Dropping it leaves every later header of that fork
// deferred on an unavailable parent, so the node never leaves the losing chain.
func TestChainsyncLosingForkHeaderIsKeptUntilTheForkWins(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	store := newPeerHeaderStore(f.ls)
	var requested []ocommon.Point
	f.ls.config.BlockfetchRequestRangeFunc = func(
		_ ouroboros.ConnectionId,
		start, end ocommon.Point,
	) (uint64, error) {
		requested = append(requested, start, end)
		return 1, nil
	}
	t.Cleanup(func() {
		f.ls.chainsyncBlockfetchMutex.Lock()
		defer f.ls.chainsyncBlockfetchMutex.Unlock()
		f.ls.discardForkCandidateLocked()
	})

	// The peer's fork leaves our chain two blocks below the tip and is one
	// block longer than our chain. Its first block is earlier than our
	// tip's slot; its second is later but no longer than our chain.
	ancestor := f.tipAtDepth(2)
	prevHash := ancestor.Point.Hash
	var forkHeaders []mockHeader
	for i, slotOffset := range []uint64{1, 21, 31} {
		hash := testHashBytes("slot-battle-fork-" + strconv.Itoa(i))
		forkHeaders = append(forkHeaders, mockHeader{
			hash:        lcommon.NewBlake2b256(hash),
			prevHash:    lcommon.NewBlake2b256(prevHash),
			blockNumber: ancestor.BlockNumber + uint64(i) + 1,
			slot:        ancestor.Point.Slot + slotOffset,
		})
		prevHash = hash
	}
	last := forkHeaders[len(forkHeaders)-1]
	peerTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(last.slot, last.hash.Bytes()),
		BlockNumber: last.blockNumber,
	}

	for i, header := range forkHeaders {
		store.deliver(f.ls, ChainsyncEvent{
			ConnectionId: f.connId,
			Point: ocommon.NewPoint(
				header.slot, header.hash.Bytes(),
			),
			Tip:         peerTip,
			BlockHeader: header,
			BlockNumber: header.blockNumber,
		})
		require.True(
			t,
			store.holds(header.hash.Bytes()),
			"header %d left the peer's history, so its child is unverifiable",
			i,
		)
	}

	require.Len(t, requested, 2, "the longer fork must be fetched")
	assert.Equal(t, forkHeaders[0].hash.Bytes(), requested[0].Hash)
	assert.Equal(t, last.hash.Bytes(), requested[1].Hash)
}

// The preferred block of a slot battle arrives while our chain holds the other
// one. Its header must stay in the peer's history while its body is fetched,
// or the peer's next header is deferred on an unavailable parent and never
// joins the candidate.
func TestChainsyncPreferredForkHeaderIsKeptWhileItsBodyIsFetched(
	t *testing.T,
) {
	t.Parallel()

	fixture := newForkCandidateFixture(t, 432000)
	fixture.ls.config.Consensus = equalLengthWinsProvider{
		Provider: consensus.NewPraosProvider(),
	}
	store := newPeerHeaderStore(fixture.ls)
	request := captureForkCandidateRequest(t, fixture)
	// The rival block differs from ours by its protocol version.
	blocks, err := fixtures.NewSequence(gledger.GetEraById(alonzo.EraIdAlonzo)).
		WithStart(
			fixture.ancestorTip.BlockNumber+1,
			fixture.currentTip.Point.Slot,
			lcommon.NewBlake2b256(fixture.ancestorTip.Point.Hash),
		).
		WithSlotIncrement(7).
		WithProtocolVersion(6, 1).
		Blocks(2)
	require.NoError(t, err)
	require.Equal(t, fixture.currentTip.Point.Slot, blocks[0].SlotNumber())
	require.NotEqual(
		t, fixture.currentTip.Point.Hash, blocks[0].Hash().Bytes(),
		"the two producers' blocks must differ",
	)
	point := ocommon.NewPoint(
		blocks[0].SlotNumber(), blocks[0].Hash().Bytes(),
	)

	store.deliver(fixture.ls, ChainsyncEvent{
		ConnectionId: fixture.connId,
		Point:        point,
		Tip: ochainsync.Tip{
			Point: point, BlockNumber: blocks[0].BlockNumber(),
		},
		BlockHeader: blocks[0].Header(),
		BlockNumber: blocks[0].BlockNumber(),
		Type:        uint(blocks[0].Type()),
	})
	require.Equal(
		t,
		point,
		request.start,
		"the preferred block must be fetched",
	)

	_, headers, found, err := fixture.ls.peerHeaderForkPathContext(
		context.Background(), fixture.connId, blocks[1].Header(),
	)
	require.NoError(t, err)
	require.True(t, found, "the next header's ancestry is unavailable")
	assert.Len(t, headers, 2)
}

// Applying the block that won the race publishes a new ledger snapshot while
// the preferred fork's bodies are in flight. Header verification inputs are
// unchanged, so the node must still switch once the bodies arrive.
func TestForkCandidateSwitchesAfterLocalBlockIsApplied(t *testing.T) {
	t.Parallel()

	fixture := newForkCandidateFixture(t, 432000)
	blocks, err := fixtures.GenerateAlonzoChain(
		fixture.ancestorTip.BlockNumber+1,
		lcommon.NewBlake2b256(fixture.ancestorTip.Point.Hash),
		fixture.currentTip.Point.Slot+9,
		1,
		2,
	)
	require.NoError(t, err)
	authorizeForkProducers(t, fixture, blocks)

	runLedgerPipeline(t, fixture)
	deliverForkCandidate(t, fixture, blocks, func() {
		fixture.ls.Lock()
		defer fixture.ls.Unlock()
		fixture.ls.publishSnapshotsLocked()
	})

	tip := blocks[len(blocks)-1]
	require.Equal(
		t, tip.Hash().Bytes(), fixture.ls.chain.Tip().Point.Hash,
		"the node did not switch to the fetched fork",
	)
	requireLedgerTipAt(t, fixture, tip)
}
