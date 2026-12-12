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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// Both values come from the snapshot published last, never one from each of
// two publications.
func TestCurrentEpochAndPParamsReadOneSnapshot(t *testing.T) {
	t.Parallel()
	ls := &LedgerState{}
	first := &dijkstra.DijkstraProtocolParameters{LeiosCommitteeSize: 1}
	second := &dijkstra.DijkstraProtocolParameters{LeiosCommitteeSize: 2}
	ls.consensus.Store(&consensusSnapshot{
		currentEpoch:   models.Epoch{EpochId: 7},
		currentPParams: first,
	})
	epoch, pparams := ls.CurrentEpochAndPParams()
	require.Equal(t, uint64(7), epoch)
	require.Same(t, first, pparams)

	ls.consensus.Store(&consensusSnapshot{
		currentEpoch:   models.Epoch{EpochId: 8},
		currentPParams: second,
	})
	epoch, pparams = ls.CurrentEpochAndPParams()
	require.Equal(t, uint64(8), epoch)
	require.Same(t, second, pparams)
}

// The parameters and tip ReadParams reports come from one publication. A
// reader that loads a publication's consensus snapshot before its tip is
// stored must wait for that tip rather than pair the new parameters with the
// tip of the publication before, which an epoch boundary would make wrong.
func TestCurrentPParamsForReportingAndTipReadOnePublication(t *testing.T) {
	t.Parallel()
	ls := &LedgerState{}
	first := &dijkstra.DijkstraProtocolParameters{LeiosCommitteeSize: 1}
	second := &dijkstra.DijkstraProtocolParameters{LeiosCommitteeSize: 2}
	firstTip := ochainsync.Tip{Point: ocommon.NewPoint(10, []byte{1})}
	secondTip := ochainsync.Tip{Point: ocommon.NewPoint(20, []byte{2})}
	ls.consensus.Store(&consensusSnapshot{generation: 1, currentPParams: first})
	ls.tip.Store(&tipSnapshot{generation: 1, currentTip: firstTip})
	pparams, tip := ls.CurrentPParamsForReportingAndTip()
	require.Same(t, first, pparams)
	require.Equal(t, firstTip, tip)

	// The publisher has stored the next consensus snapshot but not its tip.
	ls.consensus.Store(&consensusSnapshot{generation: 2, currentPParams: second})
	type result struct {
		pparams lcommon.ProtocolParameters
		tip     ochainsync.Tip
	}
	got := make(chan result, 1)
	go func() {
		pparams, tip := ls.CurrentPParamsForReportingAndTip()
		got <- result{pparams, tip}
	}()
	// The window has to outlast the reader goroutine's start: one that has
	// not loaded the consensus snapshot when the tip below is stored reads a
	// matched pair and proves nothing.
	testutil.RequireNoReceive(
		t, got, 500*time.Millisecond,
		"returned generation 2 parameters before generation 2's tip was published",
	)
	ls.tip.Store(&tipSnapshot{generation: 2, currentTip: secondTip})
	r := testutil.RequireReceive(t, got, 5*time.Second, "published pair")
	require.Same(t, second, r.pparams)
	require.Equal(t, secondTip, r.tip)
}
