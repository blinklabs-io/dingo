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

package nodeadapter

import (
	"bytes"
	"context"
	"encoding/hex"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// ogmiosTestChainState follows a real chain with an applied tip the test
// moves by hand.
type ogmiosTestChainState struct {
	chain *chain.Chain

	mu      sync.Mutex
	applied ochainsync.Tip
	// intersect answers GetFirstIntersectPoint; nil finds nothing.
	intersect *ocommon.Point
	offered   []ocommon.Point
}

func (s *ogmiosTestChainState) Tip() ochainsync.Tip {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

func (s *ogmiosTestChainState) apply(block gledger.Block) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = ochainsync.Tip{
		Point: ocommon.NewPoint(
			block.SlotNumber(), block.Hash().Bytes(),
		),
		BlockNumber: block.BlockNumber(),
	}
}

func (s *ogmiosTestChainState) Chain() *chain.Chain { return s.chain }

func (s *ogmiosTestChainState) GetFirstIntersectPoint(
	_ context.Context,
	points []ocommon.Point,
) (*ocommon.Point, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offered = points
	return s.intersect, nil
}

func (s *ogmiosTestChainState) GetChainFromPointContext(
	ctx context.Context,
	point ocommon.Point,
	inclusive bool,
) (*chain.ChainIterator, error) {
	return s.chain.FromPointContext(ctx, point, inclusive)
}

// newOgmiosTestChain adds the first count real blocks of the immutable test
// data to a chain, whose applied tip stays at the origin.
func newOgmiosTestChain(
	t *testing.T,
	count int,
) (*ogmiosTestChainState, []gledger.Block) {
	t.Helper()
	manager, err := chain.NewManager(t.Context(), nil, nil)
	require.NoError(t, err)
	state := &ogmiosTestChainState{chain: manager.PrimaryChain()}
	imm, err := immutable.New("../../../database/immutable/testdata")
	require.NoError(t, err)
	blocks, err := imm.BlocksInChunk(0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = blocks.Close() })
	var added []gledger.Block
	for len(added) < count {
		entry, err := blocks.Next()
		require.NoError(t, err)
		require.NotNil(t, entry)
		block, err := gledger.NewBlockFromCbor(entry.Type, entry.Cbor)
		require.NoError(t, err)
		require.NoError(t, state.chain.AddBlock(t.Context(), block, nil))
		added = append(added, block)
	}
	return state, added
}

func nextEvent(
	ctx context.Context,
	cursor ogmios.ChainCursor,
) chan ogmiosCursorResult {
	done := make(chan ogmiosCursorResult, 1)
	go func() {
		event, err := cursor.Next(ctx)
		done <- ogmiosCursorResult{event, err}
	}()
	return done
}

type ogmiosCursorResult struct {
	event ogmios.ChainEvent
	err   error
}

func TestOgmiosCursorServesABlockOnlyOnceTheLedgerAppliedIt(t *testing.T) {
	t.Parallel()
	state, blocks := newOgmiosTestChain(t, 2)
	cursor, err := ogmiosChain{state: state}.FromOrigin(t.Context())
	require.NoError(t, err)
	t.Cleanup(cursor.Close)

	done := nextEvent(t.Context(), cursor)
	testutil.RequireNoReceive(
		t, done, 100*time.Millisecond, "a block the ledger has not applied",
	)
	state.apply(blocks[0])
	got := testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the block after it is applied",
	)
	require.NoError(t, got.err)
	require.NotNil(t, got.event.Block)
	require.Equal(t, blocks[0].Hash().String(), got.event.Block.Hash().String())
	require.Equal(t, ogmios.ChainTip{
		Slot:   blocks[0].SlotNumber(),
		ID:     hex.EncodeToString(blocks[0].Hash().Bytes()),
		Height: blocks[0].BlockNumber(),
	}, got.event.Tip)
}

func TestOgmiosCursorReportsARollbackPastWhatTheClientHas(t *testing.T) {
	t.Parallel()
	state, blocks := newOgmiosTestChain(t, 3)
	state.apply(blocks[1])
	cursor, err := ogmiosChain{state: state}.FromOrigin(t.Context())
	require.NoError(t, err)
	t.Cleanup(cursor.Close)
	for _, block := range blocks[:2] {
		event, err := cursor.Next(t.Context())
		require.NoError(t, err)
		require.Equal(t, block.Hash().String(), event.Block.Hash().String())
	}

	rollback := ocommon.NewPoint(
		blocks[0].SlotNumber(), blocks[0].Hash().Bytes(),
	)
	require.NoError(t, state.chain.Rollback(t.Context(), rollback))
	got, err := cursor.Next(t.Context())
	require.NoError(t, err)
	require.Nil(t, got.Block)
	require.Equal(t, ogmios.ChainPoint{
		Slot: blocks[0].SlotNumber(),
		ID:   hex.EncodeToString(blocks[0].Hash().Bytes()),
	}, got.RollBackTo)

	// A rollback is reported once; the cursor then waits for the chain.
	testutil.RequireNoReceive(
		t,
		nextEvent(t.Context(), cursor),
		200*time.Millisecond,
		"a second report of the same rollback",
	)
}

// A block held for the ledger that the chain then drops was never shown to
// the client, so a rollback to where the client already stands is not news.
func TestOgmiosCursorDropsARollbackToWhereTheClientStands(t *testing.T) {
	t.Parallel()
	state, blocks := newOgmiosTestChain(t, 3)
	state.apply(blocks[0])
	cursor, err := ogmiosChain{state: state}.FromOrigin(t.Context())
	require.NoError(t, err)
	t.Cleanup(cursor.Close)
	first, err := cursor.Next(t.Context())
	require.NoError(t, err)
	require.Equal(t, blocks[0].Hash().String(), first.Block.Hash().String())

	// The second block is ahead of the ledger, so the cursor holds it.
	done := nextEvent(t.Context(), cursor)
	testutil.RequireNoReceive(
		t, done, 100*time.Millisecond, "the second block before it is applied",
	)
	rollback := ocommon.NewPoint(
		blocks[0].SlotNumber(), blocks[0].Hash().Bytes(),
	)
	require.NoError(t, state.chain.Rollback(t.Context(), rollback))
	testutil.RequireNoReceive(
		t, done, 200*time.Millisecond, "a rollback to the client's own point",
	)
}

func TestOgmiosCursorNextEndsWithItsContext(t *testing.T) {
	t.Parallel()
	state, _ := newOgmiosTestChain(t, 1)
	cursor, err := ogmiosChain{state: state}.FromOrigin(t.Context())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := nextEvent(ctx, cursor)
	testutil.RequireNoReceive(
		t, done, 100*time.Millisecond, "a block the ledger has not applied",
	)
	cancel()
	got := testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after cancellation",
	)
	require.ErrorIs(t, got.err, context.Canceled)
}

func TestOgmiosChainIntersect(t *testing.T) {
	t.Parallel()
	state, blocks := newOgmiosTestChain(t, 2)
	state.apply(blocks[1])
	adapter := ogmiosChain{state: state}
	known := ogmios.ChainPoint{
		Slot: blocks[0].SlotNumber(),
		ID:   hex.EncodeToString(blocks[0].Hash().Bytes()),
	}

	// Without a point on the chain there is no intersection, and the tip
	// still comes back.
	_, _, tip, err := adapter.Intersect(
		t.Context(), []ogmios.ChainPoint{{Origin: true}, known},
	)
	require.ErrorIs(t, err, ogmios.ErrNoIntersection)
	require.Equal(t, uint64(blocks[1].SlotNumber()), tip.Slot)
	require.Equal(t, []ocommon.Point{
		ocommon.NewPointOrigin(),
		ocommon.NewPoint(blocks[0].SlotNumber(), blocks[0].Hash().Bytes()),
	}, state.offered, "points reach the ledger in the client's order")

	point := ocommon.NewPoint(blocks[0].SlotNumber(), blocks[0].Hash().Bytes())
	state.intersect = &point
	cursor, intersection, _, err := adapter.Intersect(
		t.Context(), []ogmios.ChainPoint{known},
	)
	require.NoError(t, err)
	t.Cleanup(cursor.Close)
	require.Equal(t, known, intersection)

	// The cursor resumes after the intersection.
	next, err := cursor.Next(t.Context())
	require.NoError(t, err)
	require.Equal(t, blocks[1].Hash().String(), next.Block.Hash().String())

	_, _, _, err = adapter.Intersect(
		t.Context(), []ogmios.ChainPoint{{Slot: 1, ID: "zz"}},
	)
	require.Error(t, err)
	require.NotErrorIs(t, err, ogmios.ErrNoIntersection)
}

func TestOgmiosByronEpochSlotsFollowsTheByronGenesis(t *testing.T) {
	t.Parallel()
	require.Zero(t, ogmiosByronEpochSlots(nil), "no config")
	for network, k := range map[string]uint64{
		"mainnet": 2160,
		"preprod": 2160,
		"preview": 432,
	} {
		cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
			cardano.EmbeddedConfigPath(network),
			network,
			cardano.EmbeddedConfigFS,
		)
		require.NoError(t, err, network)
		require.Equal(t, 10*k, ogmiosByronEpochSlots(cfg), network)
	}
}

// The ledger must have applied the very block held, not another one at its
// slot: a fork block can share the slot of the block the ledger applied.
func TestOgmiosCursorAppliedNeedsTheHeldBlockNotAnother(t *testing.T) {
	t.Parallel()
	state, blocks := newOgmiosTestChain(t, 3)
	cursor, err := ogmiosChain{state: state}.FromOrigin(t.Context())
	require.NoError(t, err)
	t.Cleanup(cursor.Close)
	held, ok := cursor.(*ogmiosCursor)
	require.True(t, ok)
	point := func(block gledger.Block) ocommon.Point {
		return ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
	}

	require.False(t, held.applied(point(blocks[0])), "nothing applied at origin")

	state.apply(blocks[1])
	require.True(t, held.applied(point(blocks[0])), "behind the tip")
	require.True(t, held.applied(point(blocks[1])), "the tip itself")
	require.False(t, held.applied(point(blocks[2])), "ahead of the tip")

	forkAtTipSlot := ocommon.NewPoint(
		blocks[1].SlotNumber(), bytes32(0xee),
	)
	require.False(
		t, held.applied(forkAtTipSlot), "another block at the tip's slot",
	)
	// A block that shares its slot with its child, as a Byron epoch boundary
	// block does, has been applied once the child is.
	parentAtTipSlot := ocommon.NewPoint(
		blocks[1].SlotNumber(), blocks[1].PrevHash().Bytes(),
	)
	require.True(t, held.applied(parentAtTipSlot), "the tip's parent")
}

func bytes32(value byte) []byte {
	return bytes.Repeat([]byte{value}, 32)
}

func TestOgmiosCursorCloseEndsAWaitForTheLedger(t *testing.T) {
	t.Parallel()
	state, _ := newOgmiosTestChain(t, 1)
	cursor, err := ogmiosChain{state: state}.FromOrigin(t.Context())
	require.NoError(t, err)

	// The block is ahead of the ledger and the request is still live.
	done := nextEvent(t.Context(), cursor)
	testutil.RequireNoReceive(
		t, done, 100*time.Millisecond, "a block the ledger has not applied",
	)
	cursor.Close()
	got := testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after the cursor is closed",
	)
	require.Error(t, got.err)
}

func TestOgmiosChainIntersectOnAnEmptyChainNeedsTheOrigin(t *testing.T) {
	t.Parallel()
	state, _ := newOgmiosTestChain(t, 1)
	// The ledger answers the origin for any points while it has applied
	// nothing.
	origin := ocommon.NewPointOrigin()
	state.intersect = &origin
	adapter := ogmiosChain{state: state}

	for _, points := range [][]ogmios.ChainPoint{
		{},
		{{Slot: 5, ID: hex.EncodeToString(bytes32(1))}},
	} {
		_, _, _, err := adapter.Intersect(t.Context(), points)
		require.ErrorIs(t, err, ogmios.ErrNoIntersection)
	}
	cursor, intersection, _, err := adapter.Intersect(
		t.Context(), []ogmios.ChainPoint{{Origin: true}},
	)
	require.NoError(t, err)
	t.Cleanup(cursor.Close)
	require.Equal(t, ogmios.ChainPoint{Origin: true}, intersection)
}
