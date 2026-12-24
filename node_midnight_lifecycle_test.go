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
	"testing"

	"github.com/blinklabs-io/dingo/internal/dblifecycle"
	midnightindexer "github.com/blinklabs-io/dingo/midnight/indexer"
	"github.com/blinklabs-io/dingo/plugin"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// midnightCheckpointSlot reads the Midnight indexer's backfill checkpoint
// from the node's current storage. A rebuilt indexer that backfilled the
// replaced database leaves it at the ledger tip; one that was never
// recreated, or that was handed the closed database, leaves none.
func midnightCheckpointSlot(t *testing.T, n *Node) (uint64, bool) {
	t.Helper()
	cp, err := n.apiDatabase().Metadata().GetBackfillCheckpoint("midnight", nil)
	require.NoError(t, err)
	if cp == nil {
		return 0, false
	}
	return cp.LastSlot, true
}

func setMidnightIndexerEnabled(n *Node, enabled bool) {
	n.config.midnight = MidnightConfig{Enabled: enabled}
	if enabled {
		n.config.storageFeatures = []plugin.StorageFeature{
			plugin.StorageFeatureMidnight,
		}
	} else {
		n.config.storageFeatures = nil
	}
}

func TestMidnightBackfillUsesAppliedAncestorAfterInterruptedRollback(t *testing.T) {
	t.Parallel()
	n, points, _ := newIndexerLifecycleTestNodeAtBlock(t, 4, nil, 0)
	applied := points[len(points)-1]
	// The chain's removed point no longer has a primary index entry, but
	// the interrupted rollback has not moved the durable ledger tip yet.
	orphan := ocommon.NewPoint(applied.Slot+10, make([]byte, 32))
	require.NoError(t, n.db.SetTip(ochainsync.Tip{
		Point: orphan, BlockNumber: uint64(len(points) + 1),
	}, nil))
	idx, err := midnightindexer.New(n.midnightIndexerConfig())
	require.NoError(t, err)
	require.NoError(t, idx.Start())
	t.Cleanup(func() {
		require.NoError(t, idx.Stop(context.Background()))
	})
	slot, ok := midnightCheckpointSlot(t, n)
	require.True(t, ok, "the surviving prefix must be backfilled")
	require.Equal(t, applied.Slot, slot)
}

// TestLiveTruncateReinitializesMidnightIndexerByEnableGate drives a real live
// truncate and checks that the Midnight indexer is recreated against the
// rebuilt storage only when the subsystem is enabled.
func TestLiveTruncateReinitializesMidnightIndexerByEnableGate(t *testing.T) {
	t.Parallel()

	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "disabled", true: "enabled"}[enabled],
			func(t *testing.T) {
				t.Parallel()

				const numBlocks = 20
				n, points, _ := newIndexerLifecycleTestNodeAtBlock(
					t, numBlocks, nil, 0,
				)
				setMidnightIndexerEnabled(n, enabled)

				targetSlot := points[numBlocks/2].Slot
				_, err := n.Truncate(
					context.Background(),
					dblifecycle.TruncateTarget{Slot: &targetSlot},
				)
				require.NoError(t, err)

				slot, ok := midnightCheckpointSlot(t, n)
				if !enabled {
					require.Nil(t, n.midnightIndexer,
						"a disabled Midnight indexer must not be recreated")
					require.False(t, ok,
						"a disabled Midnight indexer must not backfill")
					return
				}
				require.NotNil(t, n.midnightIndexer)
				require.True(t, ok,
					"the recreated indexer must backfill the rebuilt storage")
				require.Equal(t, targetSlot, slot,
					"backfill must stop at the truncated ledger tip")
				require.NoError(t, n.midnightIndexer.Stop(t.Context()))
			})
	}
}

// TestLiveRestoreReinitializesMidnightIndexerByEnableGate is the restore
// counterpart: the indexer is recreated against the restored storage only
// when the subsystem is enabled.
func TestLiveRestoreReinitializesMidnightIndexerByEnableGate(t *testing.T) {
	t.Parallel()

	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "disabled", true: "enabled"}[enabled],
			func(t *testing.T) {
				t.Parallel()

				const numBlocks = 20
				n, points, _ := newIndexerLifecycleTestNodeAtBlock(
					t, numBlocks, nil, 0,
				)
				snapshotDir := snapshotTestDir(t, "snapshot")
				_, err := n.Snapshot(context.Background(), snapshotDir, "", "")
				require.NoError(t, err)
				setMidnightIndexerEnabled(n, enabled)

				_, err = n.Restore(context.Background(), snapshotDir)
				require.NoError(t, err)

				slot, ok := midnightCheckpointSlot(t, n)
				if !enabled {
					require.Nil(t, n.midnightIndexer,
						"a disabled Midnight indexer must not be recreated")
					require.False(t, ok,
						"a disabled Midnight indexer must not backfill")
					return
				}
				require.NotNil(t, n.midnightIndexer)
				require.True(t, ok,
					"the recreated indexer must backfill the restored storage")
				require.Equal(t, points[len(points)-1].Slot, slot,
					"backfill must stop at the restored ledger tip")
				require.NoError(t, n.midnightIndexer.Stop(t.Context()))
			})
	}
}
