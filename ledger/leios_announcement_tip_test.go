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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// An endorser block validates against the announcing ranking block as ledger
// tip, and a voter has only the vote window to act on it. The ledger must say
// so as soon as the chunk ending with that block commits; waiting for the next
// block to be applied delays the vote by a full block interval.
func TestLeiosAnnouncingBlockAtTipIsNotifiedWithoutNextBlock(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	announcing, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	f.storeOriginAndBlock(false)
	f.ls.chainsyncState = SyncingChainsyncState
	f.storeBlock(announcing)

	type atTip struct {
		header lcommon.BlockHeader
		tip    []byte
	}
	notified := make(chan atTip, 1)
	f.ls.config.ValidateLeiosAnnouncement = func(
		context.Context,
		lcommon.BlockHeader,
	) error {
		return nil
	}
	f.ls.config.LeiosAnnouncementAtTip = func(header lcommon.BlockHeader) {
		f.ls.RLock()
		tip := bytes.Clone(f.ls.currentTip.Point.Hash)
		f.ls.RUnlock()
		notified <- atTip{header: header, tip: tip}
	}

	results := make(chan readChainResult, 1)
	results <- readChainResult{blocks: []gledger.Block{announcing}}
	close(results)
	require.NoError(t, f.ls.ledgerProcessBlocksFromSource(
		t.Context(),
		results,
	))

	got := testutil.RequireReceive(
		t,
		notified,
		5*time.Second,
		"announcing block committed as ledger tip",
	)
	require.Equal(t, announcing.Hash().Bytes(), got.header.Hash().Bytes())
	require.Equal(t, announcing.Hash().Bytes(), got.tip,
		"the announcing block must already be the ledger tip")
}

func TestLeiosApplyDoesNotWaitForUncertifiedAnnouncement(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	f.ebAvailable = false
	announcing, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, f.originHash, false, true,
	)
	f.storeOriginAndBlock(false)
	f.storeBlock(announcing)
	blocks := []gledger.Block{announcing}
	for range 3 {
		parent := blocks[len(blocks)-1]
		successor, _ := f.block(
			parent.BlockNumber()+1,
			parent.SlotNumber()+1,
			parent.Hash().Bytes(),
			false,
			false,
		)
		f.storeBlock(successor)
		blocks = append(blocks, successor)
	}
	f.ls.chainsyncState = SyncingChainsyncState
	var waitCalls, availableCalls int
	f.ls.config.ValidateLeiosAnnouncement = func(
		context.Context, lcommon.BlockHeader,
	) error {
		waitCalls++
		return nil
	}
	f.ls.config.ValidateAvailableLeiosAnnouncement = func(
		context.Context, lcommon.BlockHeader,
	) error {
		availableCalls++
		return errors.New("announcement body still diffusing")
	}
	results := make(chan readChainResult, 1)
	results <- readChainResult{blocks: blocks}
	close(results)
	require.NoError(t, f.ls.ledgerProcessBlocksFromSource(t.Context(), results))
	require.Equal(t, blocks[len(blocks)-1].Hash().Bytes(), f.ls.Tip().Point.Hash)
	require.Zero(
		t, waitCalls, "an unrelated ranking block must not wait for the body",
	)
	require.Equal(t, 1, availableCalls)
	f.requireEndorserEffects(false)
}

func TestLeiosApplyRetainsWaitForCertifyingSuccessor(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	parent := f.announce()
	certifier, _, _ := f.certifyingChild(parent)
	f.ls.currentTip = ochainsync.Tip{
		Point:       ocommon.NewPoint(parent.SlotNumber(), parent.Hash().Bytes()),
		BlockNumber: parent.BlockNumber(),
	}
	f.ls.leiosApplyAnnouncer = parent.Header()
	f.ebAvailable = false
	var waitCalls, availableCalls int
	f.ls.config.ValidateLeiosAnnouncement = func(
		context.Context, lcommon.BlockHeader,
	) error {
		waitCalls++
		return nil
	}
	f.ls.config.ValidateAvailableLeiosAnnouncement = func(
		context.Context, lcommon.BlockHeader,
	) error {
		availableCalls++
		return nil
	}
	_, err := f.ls.prepareBlockApplySnapshot(
		t.Context(), []gledger.Block{certifier}, f.ls.currentEpoch, true,
	)
	require.ErrorIs(t, err, errCertifiedEndorserBlockUnavailable)
	require.Equal(t, 1, waitCalls)
	require.Zero(t, availableCalls)
	f.requireEndorserEffects(false)
}
