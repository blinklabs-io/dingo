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
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// forkSwitchReaderSettle is how long a reader that must stay blocked is given
// to return the ancestor instead.
const forkSwitchReaderSettle = 200 * time.Millisecond

// switchToFork switches the fixture's chain to a two-block fork from the
// ancestor of its current block, without a ledger pipeline: the chain holds
// the fork's blocks and the ledger sits at the ancestor, the window a reader
// must not see.
func switchToFork(
	t *testing.T,
	fixture *chainsyncRollbackFixture,
) gledger.Block {
	t.Helper()
	blocks, err := fixtures.GenerateAlonzoChain(
		fixture.ancestorTip.BlockNumber+1,
		lcommon.NewBlake2b256(fixture.ancestorTip.Point.Hash),
		fixture.currentTip.Point.Slot+9,
		1,
		2,
	)
	require.NoError(t, err)
	authorizeForkProducers(t, fixture, blocks)
	deliverForkCandidate(t, fixture, blocks)
	winning := blocks[len(blocks)-1]
	require.Equal(t, winning.Hash().Bytes(), fixture.ls.chain.Tip().Point.Hash)
	require.Equal(t, fixture.ancestorTip.Point.Hash, fixture.ls.Tip().Point.Hash,
		"the ledger must sit at the ancestor until its pipeline applies the fork")
	return winning
}

func TestForkSwitchShowsReadersOldTipOrNewTip(t *testing.T) {
	t.Parallel()

	fixture := newForkCandidateFixture(t, 432000)
	fixture.ls.forkSwitchHoldMax = testutil.AsyncWait
	winning := switchToFork(t, fixture)

	visible := fixture.ls.VisibleTip()
	assert.Equal(t, fixture.currentTip.Point.Hash, visible.Point.Hash,
		"a tip reader must see the tip from before the switch")
	assert.Equal(t, fixture.currentTip.BlockNumber, visible.BlockNumber)

	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	chainTip, err := fixture.ls.ForkSwitchPrimaryChainTip(ctx)
	require.NoError(t, err)
	assert.Equal(t, winning.Hash().Bytes(), chainTip.Point.Hash)

	var stillCurrent bool
	require.NoError(t, fixture.ls.WithResolvingTxRevalidationSession(ctx, func(
		_ func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		current func() bool,
		_ func(func() error) (bool, error),
		_ func([]models.UtxoId) ([]models.Utxo, error),
		_ func([]byte) (bool, error),
	) error {
		stillCurrent = current()
		return nil
	}))
	assert.False(t, stillCurrent,
		"a mempool judged at the ancestor must not commit during the switch")

	views := make(chan QueryPoint, 1)
	go func() {
		view, at, err := fixture.ls.AcquireTipQueryView(ctx)
		if err == nil {
			view.Close()
		}
		views <- at
	}()
	reads := make(chan ochainsync.Tip, 1)
	go func() {
		_, tip, _ := fixture.ls.UtxosByRefsBounded(ctx, nil, 0)
		reads <- tip
	}()
	testutil.RequireNoReceive(t, views, forkSwitchReaderSettle,
		"a volatile-tip query view must not open at the ancestor")
	testutil.RequireNoReceive(t, reads, forkSwitchReaderSettle,
		"a live UTxO read must not read the ancestor")

	runLedgerPipeline(t, fixture)
	at := testutil.RequireReceive(t, views, testutil.AsyncWait,
		"the query view must open once the fork is applied")
	assert.Equal(t, winning.Hash().Bytes(), at.Hash)
	tip := testutil.RequireReceive(t, reads, testutil.AsyncWait,
		"the live UTxO read must answer once the fork is applied")
	assert.Equal(t, winning.Hash().Bytes(), tip.Point.Hash)
	assert.Equal(t, winning.BlockNumber(), tip.BlockNumber)
	assert.Equal(t, winning.Hash().Bytes(), fixture.ls.VisibleTip().Point.Hash)
}

func TestForkSwitchHoldEndsWhenForkIsNotApplied(t *testing.T) {
	t.Parallel()

	fixture := newForkCandidateFixture(t, 432000)
	fixture.ls.forkSwitchHoldMax = 50 * time.Millisecond
	switchToFork(t, fixture)

	testutil.WaitForCondition(t, func() bool {
		return !fixture.ls.forkSwitchHeld()
	}, testutil.AsyncWait, "the hold must end when the fork is never applied")
	assert.Equal(t, fixture.ancestorTip.Point.Hash,
		fixture.ls.VisibleTip().Point.Hash)
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	view, at, err := fixture.ls.AcquireTipQueryView(ctx)
	require.NoError(t, err)
	view.Close()
	assert.Equal(t, fixture.ancestorTip.Point.Hash, at.Hash)
}

// A fork may end at or before the old tip's slot. A publication of the
// unchanged tip between the hold beginning and the rewind committing then
// reaches the fork's slot, but must not end the hold: the rewind to the
// ancestor has yet to happen.
func TestForkSwitchHoldOutlivesPriorTipPublication(t *testing.T) {
	t.Parallel()

	fixture := newForkCandidateFixture(t, 432000)
	fixture.ls.forkSwitchHoldMax = testutil.AsyncWait
	hold := fixture.ls.beginForkSwitchHold(
		fixture.ancestorTip.Point.Slot,
		fixture.currentTip.Point.Slot,
	)
	require.NotNil(t, hold)
	t.Cleanup(func() { fixture.ls.endForkSwitchHold(hold) })

	fixture.ls.Lock()
	fixture.ls.publishSnapshotsLocked()
	fixture.ls.Unlock()
	assert.True(t, fixture.ls.forkSwitchHeld(),
		"republishing the old tip must not end the hold before the rewind")
	assert.Equal(t, fixture.currentTip.Point.Hash,
		fixture.ls.VisibleTip().Point.Hash)

	fixture.ls.forkSwitchRewound(hold)
	fixture.ls.Lock()
	fixture.ls.publishSnapshotsLocked()
	fixture.ls.Unlock()
	assert.False(t, fixture.ls.forkSwitchHeld(),
		"a tip at the fork's slot after the rewind must end the hold")
}
