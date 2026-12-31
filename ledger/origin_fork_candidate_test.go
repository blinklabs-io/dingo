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
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// A candidate rooted at origin replaces the whole selected chain, and the
// chain accepts only block number 0 as its first block after a rollback to
// origin. A candidate starting at any other number is rejected before its
// validation transaction opens, so the selected chain is never rewound for a
// replacement the chain would refuse.
func TestOriginForkCandidateWithWrongFirstBlockNumberIsRejected(
	t *testing.T,
) {
	t.Parallel()

	fixture := newForkCandidateFixture(t, 432000)
	blocks, err := fixtures.GenerateAlonzoChain(
		1, lcommon.Blake2b256{}, 0, 1, 3,
	)
	require.NoError(t, err)
	candidate := &forkCandidate{
		connection: fixture.connId,
		ancestor:   ocommon.NewPointOrigin(),
		localTip:   fixture.currentTip,
		generation: fixture.ls.CurrentHeaderCryptoVerificationGeneration(),
	}
	for _, block := range blocks {
		point := ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
		candidate.path = append(candidate.path, ChainsyncEvent{
			ConnectionId: fixture.connId,
			Point:        point,
			BlockHeader:  block.Header(),
			Type:         uint(block.Type()),
		})
		candidate.blocks = append(candidate.blocks, BlockfetchEvent{
			ConnectionId: fixture.connId, Point: point, Block: block,
		})
	}
	logs := &syncLogBuffer{}
	fixture.ls.config.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	db := &staleForkLedgerDB{LedgerDB: fixture.ls.ledgerDB()}
	fixture.ls.ldb = db
	f := &staleForkFixture{
		chainsyncRollbackFixture: fixture,
		db:                       db,
		logs:                     logs,
		candidate:                candidate,
	}

	err = f.ls.validateForkCandidate(
		t.Context(), candidate.ancestor, candidate.localTip,
		blocks, candidate.path,
	)
	var notFit chain.BlockNotFitChainTipError
	require.ErrorAs(t, err, &notFit)
	require.Zero(t, db.begins.Load(), "rejected before validation opens")

	f.ls.finishForkCandidate(candidate)
	f.requireUnchanged(t, fixture.currentTip.Point)
	require.Contains(t, logs.String(), "rejecting fork candidate before rollback")
}
