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

package ouroboros

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	csmock "github.com/blinklabs-io/ouroboros-mock/chainsync"
	"github.com/stretchr/testify/require"
)

// pipeliningFixture serves a chain of real Conway blocks whose first block is
// the applied ledger tip.
type pipeliningFixture struct {
	*chainsyncServerFixture
	blocks []gledger.Block
}

func newPipeliningFixture(t *testing.T, mode csmock.Mode) *pipeliningFixture {
	t.Helper()
	blocks, err := testfixtures.GenerateConwayChainWithTransactions(3)
	require.NoError(t, err)
	f := &pipeliningFixture{
		chainsyncServerFixture: newChainsyncServerFixtureServing(
			t, mode, OuroborosConfig{}, true,
		),
		blocks: blocks,
	}
	f.addBlock(t, 0)
	f.applyBlock(t, 0)
	return f
}

func (f *pipeliningFixture) point(i int) ocommon.Point {
	return ocommon.NewPoint(
		f.blocks[i].SlotNumber(),
		f.blocks[i].Hash().Bytes(),
	)
}

func (f *pipeliningFixture) addBlock(t *testing.T, i int) {
	t.Helper()
	require.NoError(
		t,
		f.o.ledgerState.Chain().AddBlock(context.Background(), f.blocks[i], nil),
	)
}

func (f *pipeliningFixture) applyBlock(t *testing.T, i int) {
	t.Helper()
	publishTestAppliedTip(t, f.ledgerState, ochainsync.Tip{
		Point:       f.point(i),
		BlockNumber: f.blocks[i].BlockNumber(),
	})
}

// followFrom intersects at block i and consumes the rollback to it.
func (f *pipeliningFixture) followFrom(t *testing.T, i int) {
	t.Helper()
	require.NoError(t, f.h.FindIntersect([]ocommon.Point{f.point(i)}))
	require.True(t, f.observe(t).IsIntersectFound())
	require.NoError(t, f.h.RequestNext())
	require.True(t, f.observe(t).IsRollBackward())
}

func (f *pipeliningFixture) requireRollForward(t *testing.T, i int) {
	t.Helper()
	msg := f.observe(t)
	require.True(
		t, msg.IsRollForward(),
		"expected RollForward of block %d, got %v", i, msg,
	)
	tip, ok := msg.Tip()
	require.True(t, ok)
	require.Equal(t, f.point(i), tip.Point)
}

func (f *pipeliningFixture) requireRollBackward(t *testing.T, i int) {
	t.Helper()
	msg := f.observe(t)
	require.True(t, msg.IsRollBackward(), "expected RollBackward, got %v", msg)
	point, ok := msg.Point()
	require.True(t, ok)
	require.Equal(t, f.point(i), point)
}

// A node-to-node peer is sent the header of the block that extends the applied
// tip before the ledger applies it, at most one such header, and is rolled back
// if the chain drops the block.
func TestChainsyncServerPipelinesTentativeHeaderToPeer(t *testing.T) {
	t.Parallel()

	f := newPipeliningFixture(t, csmock.ModeNtN)
	f.followFrom(t, 0)
	f.addBlock(t, 1)
	f.addBlock(t, 2)

	require.NoError(t, f.h.RequestNext())
	f.requireRollForward(t, 1)

	// Block 2 sits on the unapplied block 1, so it stays held.
	require.NoError(t, f.h.RequestNext())
	require.True(t, f.observe(t).IsAwaitReply())

	require.NoError(t, f.o.ledgerState.Chain().Rollback(
		context.Background(), f.point(0),
	))
	f.requireRollBackward(t, 0)
}

// The held successor is released once its parent is applied.
func TestChainsyncServerPipelinesSuccessorWhenParentApplies(t *testing.T) {
	t.Parallel()

	f := newPipeliningFixture(t, csmock.ModeNtN)
	f.followFrom(t, 0)
	f.addBlock(t, 1)
	f.addBlock(t, 2)
	require.NoError(t, f.h.RequestNext())
	f.requireRollForward(t, 1)
	require.NoError(t, f.h.RequestNext())
	require.True(t, f.observe(t).IsAwaitReply())

	f.applyBlock(t, 1)
	f.requireRollForward(t, 2)
}

// A block that was announced and then dropped is not announced early again.
func TestChainsyncServerDoesNotRepeatTrapHeader(t *testing.T) {
	t.Parallel()

	f := newPipeliningFixture(t, csmock.ModeNtN)
	f.followFrom(t, 0)
	f.addBlock(t, 1)
	require.NoError(t, f.h.RequestNext())
	f.requireRollForward(t, 1)
	require.NoError(t, f.o.ledgerState.Chain().Rollback(
		context.Background(), f.point(0),
	))
	require.NoError(t, f.h.RequestNext())
	f.requireRollBackward(t, 0)

	f.addBlock(t, 1)
	require.NoError(t, f.h.RequestNext())
	require.True(
		t, f.observe(t).IsAwaitReply(),
		"a trap header must wait for the ledger",
	)
	f.applyBlock(t, 1)
	f.requireRollForward(t, 1)
}

// Dropping only the child of the tentative header leaves the announced block
// on the chain, so it stays tentative and fetchable and is not made a trap.
func TestTentativeHeaderSurvivesChildRollback(t *testing.T) {
	t.Parallel()

	f := newPipeliningFixture(t, csmock.ModeNtN)
	f.followFrom(t, 0)
	f.addBlock(t, 1)
	f.addBlock(t, 2)
	require.NoError(t, f.h.RequestNext())
	f.requireRollForward(t, 1)
	require.True(t, f.o.isTentativeHeader(f.point(1)))

	require.NoError(t, f.o.ledgerState.Chain().Rollback(
		context.Background(), f.point(1),
	))

	require.True(
		t, f.o.isTentativeHeader(f.point(1)),
		"a held tentative header must stay fetchable after its child is dropped",
	)
	f.o.tentative.mu.Lock()
	trapped := f.o.tentative.trapIssuers != nil
	f.o.tentative.mu.Unlock()
	require.False(t, trapped, "a held tentative header is not a trap header")
}

// A local client reads ledger state at the points it is sent, so it waits.
func TestChainsyncServerDoesNotPipelineToLocalClient(t *testing.T) {
	t.Parallel()

	f := newPipeliningFixture(t, csmock.ModeNtC)
	f.followFrom(t, 0)
	f.addBlock(t, 1)
	require.NoError(t, f.h.RequestNext())
	require.True(t, f.observe(t).IsAwaitReply())
	f.applyBlock(t, 1)
	f.requireRollForward(t, 1)
}

// A peer sent the tentative header can fetch its block before the ledger
// applies it, and no other block ahead of the applied tip.
func TestBlockfetchServesTentativeBlock(t *testing.T) {
	t.Parallel()

	conway, err := testfixtures.GenerateConwayChainWithTransactions(3)
	require.NoError(t, err)
	blocks := make([]chain.RawBlock, 0, len(conway))
	for _, block := range conway {
		blocks = append(blocks, chain.RawBlock{
			Slot:        block.SlotNumber(),
			Hash:        block.Hash().Bytes(),
			BlockNumber: block.BlockNumber(),
			Type:        uint(block.Type()), //nolint:gosec // block types are small
			PrevHash:    block.PrevHash().Bytes(),
			Cbor:        block.Cbor(),
		})
	}
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) })
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(
		t,
		cm.SetLedger(testSecurityParamLedger{securityParam: 2160}),
	)
	f := newBlockfetchRangeFixtureForBlocks(t, db, cm, nil, blocks, 0)

	// MsgStartBatch, then MsgBlock and MsgBatchDone; or MsgNoBlocks.
	f.requestRange(t, f.point(1), f.point(1))
	require.Equal(t, []byte{3}, f.readMessageTypes(t, 1))

	iter, err := cm.PrimaryChain().FromPoint(f.point(1), true)
	require.NoError(t, err)
	t.Cleanup(iter.Cancel)
	next, err := iter.Next(false)
	require.NoError(t, err)
	peer := newChainsyncServerFixtureServing(
		t, csmock.ModeNtN, OuroborosConfig{}, true,
	)
	require.True(
		t,
		f.o.chainsyncServerMayPipeline(peer.callbackContext(), next),
	)

	f.requestRange(t, f.point(1), f.point(1))
	require.Equal(t, []byte{2}, f.readMessageTypes(t, 1))
	require.Equal(t, []byte{4, 5}, f.readMessageTypes(t, 2))
	f.requestRange(t, f.point(1), f.point(2))
	require.Equal(t, []byte{3}, f.readMessageTypes(t, 1))
}

func TestTentativeHeadersTrapRule(t *testing.T) {
	t.Parallel()

	a := hotIdentity{issueNo: 1}
	b := hotIdentity{issueNo: 2}
	var state tentativeHeaders
	require.True(t, state.allows(10, a))

	state.trap(&tentativeHeader{blockNumber: 10, identity: a})
	require.False(t, state.allows(9, b), "below the trap header")
	require.False(t, state.allows(10, a), "same height and producer")
	require.True(t, state.allows(10, b), "same height, other producer")
	require.True(t, state.allows(11, a), "above the trap header")

	state.trap(&tentativeHeader{blockNumber: 10, identity: b})
	require.False(t, state.allows(10, a))
	require.False(t, state.allows(10, b))

	state.trap(&tentativeHeader{blockNumber: 11, identity: a})
	require.False(t, state.allows(10, b))
	require.True(t, state.allows(11, b))
}

// pendingHeaderLedger reports every header as still awaiting verification.
type pendingHeaderLedger struct{ ProtocolLedger }

func (pendingHeaderLedger) HeaderVerificationPending(ocommon.Point) bool {
	return true
}

func TestChainsyncServerDoesNotPipelineUnverifiedHeader(t *testing.T) {
	t.Parallel()

	blocks, err := testfixtures.GenerateConwayChainWithTransactions(2)
	require.NoError(t, err)
	f := &pipeliningFixture{
		chainsyncServerFixture: newChainsyncServerFixtureServing(
			t, csmock.ModeNtN, OuroborosConfig{}, true,
			func(o *Ouroboros) {
				o.ledgerState = pendingHeaderLedger{o.ledgerState}
			},
		),
		blocks: blocks,
	}
	f.addBlock(t, 0)
	f.applyBlock(t, 0)
	f.followFrom(t, 0)
	f.addBlock(t, 1)

	require.NoError(t, f.h.RequestNext())
	require.True(t, f.observe(t).IsAwaitReply())
}

// A certifying block's header offers an endorser block as certified, which is
// only established when the ledger applies the block.
func TestPipelineIdentityRefusesLeiosCertifyingBlock(t *testing.T) {
	t.Parallel()

	f := newChainsyncServerFixture(t, csmock.ModeNtN)
	identity := func(raw []byte) bool {
		_, ok := f.o.pipelineIdentity(&chain.ChainIteratorResult{
			Point: ocommon.NewPoint(5, []byte{5}),
			Block: models.Block{Type: gledger.BlockTypeDijkstra, Cbor: raw},
		})
		return ok
	}

	_, plain := testDijkstraBlockRaw(t, 5)
	require.True(t, identity(plain), "control: a plain block qualifies")
	require.False(t, identity(testDijkstraCertRBRaw(
		t, 5, make([]byte, lcommon.Blake2b256Size),
	)))
}

// A membership read that could not settle says nothing about the tentative
// header: it is neither trapped nor refreshed, so the next call retries.
func TestSettleTentativeKeepsHeaderWhenMembershipUnsettled(t *testing.T) {
	t.Parallel()

	f := newPipeliningFixture(t, csmock.ModeNtN)
	f.followFrom(t, 0)
	f.addBlock(t, 1)
	f.addBlock(t, 2)
	require.NoError(t, f.h.RequestNext())
	f.requireRollForward(t, 1)
	require.NoError(t, f.o.ledgerState.Chain().Rollback(
		context.Background(), f.point(1),
	))

	f.o.tentative.mu.Lock()
	defer f.o.tentative.mu.Unlock()
	announced := f.o.tentative.current.withdrawals
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	f.o.settleTentativeLocked(cancelled, f.o.ledgerState.Chain())
	require.NotNil(t, f.o.tentative.current, "an unsettled read must not retire the header")
	require.Nil(t, f.o.tentative.trapIssuers, "an unsettled read must not trap the header")
	require.Equal(t, announced, f.o.tentative.current.withdrawals,
		"an unsettled read must leave the withdrawal generation for a retry")

	f.o.settleTentativeLocked(context.Background(), f.o.ledgerState.Chain())
	require.NotNil(t, f.o.tentative.current)
	require.Nil(t, f.o.tentative.trapIssuers)
	require.NotEqual(t, announced, f.o.tentative.current.withdrawals,
		"the retry must refresh the generation of a held header")
}
