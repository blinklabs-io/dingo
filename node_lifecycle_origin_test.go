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

package dingo

import (
	"context"
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/internal/dblifecycle"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestLiveTruncateKeepsChainGenesisAnchor guards the chain manager that
// reinitializeCoreStorage builds after a live truncate: it must carry the
// network genesis hash, or a chain later rolled back to origin checks only the
// block number of its first header and accepts a Byron header naming any
// previous hash.
func TestLiveTruncateKeepsChainGenesisAnchor(t *testing.T) {
	t.Parallel()

	n, points := newLiveLifecycleTestNode(t, 10)
	require.NotEmpty(t, n.config.cardanoNodeConfig.ByronGenesisHash)

	targetSlot := points[5].Slot
	_, err := n.Truncate(context.Background(), dblifecycle.TruncateTarget{
		Slot: &targetSlot,
	})
	require.NoError(t, err)

	c := n.chainManager.PrimaryChain()
	require.NoError(
		t,
		c.RollbackUnbounded(context.Background(), ocommon.NewPointOrigin()),
	)

	// Block number 0 satisfies the unanchored check; only the previous hash,
	// which is not the preview genesis hash, makes this header invalid.
	header := &byron.ByronEpochBoundaryBlockHeader{
		PrevBlock: common.NewBlake2b256(make([]byte, 32)),
	}
	err = c.AddBlockHeader(context.Background(), header)
	_, ok := errors.AsType[chain.BlockNotFitChainTipError](err)
	require.Truef(
		t,
		ok,
		"rebuilt chain manager: want BlockNotFitChainTipError, got %T: %v",
		err,
		err,
	)
	require.Zero(t, c.HeaderCount())
}
