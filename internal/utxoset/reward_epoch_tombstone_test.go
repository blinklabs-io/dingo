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

package utxoset_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/stretchr/testify/require"
)

// boundaryOutputs is more outputs than a walk of one slot of the state
// journal steps over before it seeks within the slot.
const boundaryOutputs = 1000

func boundaryKey(i int) []byte {
	key := make([]byte, 28)
	binary.BigEndian.PutUint32(key, uint32(i)) //nolint:gosec // a test index
	return key
}

func boundaryOutput(i int) models.RewardAccountOutput {
	return models.RewardAccountOutput{
		Epoch: 5, StakingKey: boundaryKey(i),
		PoolKeyHash: bytes.Repeat([]byte{0xd1}, 28), RewardType: "member",
		Amount: types.Uint64(uint64(i) + 1), Spendable: true,
		CapturedSlot: 10, BoundarySlot: 20,
	}
}

// applyRewardsAt commits changes as the block at slot.
func applyRewardsAt(
	t *testing.T,
	set *utxoset.Set,
	slot uint64,
	changes []ledger.RewardOutputChange,
) {
	t.Helper()
	tip := slotPoint(slot)
	require.NoError(t, set.ApplyLedgerChanges(&tip, ledger.LedgerChanges{
		Utxo: []ledger.UtxoEvent{{
			Point: tip,
			Added: []ledger.UtxoOutput{{
				Ref:  models.UtxoId{Hash: bytes.Repeat([]byte{byte(slot)}, 32)},
				Cbor: []byte{0x80},
			}},
		}},
		RewardOutputs: changes,
	}))
}

// boundarySet saves boundaryOutputs outputs of epoch 5 at slot 10, in two
// commits that share the slot as the chunks of one precompute do, and folds
// output 0 at slot 15.
func boundarySet(t *testing.T) *utxoset.Set {
	t.Helper()
	set := openRecoverySet(t, utxoset.Config{})
	applySlots(t, set, 9)
	var puts []ledger.RewardOutputChange
	for i := range boundaryOutputs {
		puts = append(puts, ledger.RewardOutputChange{
			Kind: ledger.RewardOutputPut, Slot: 10, Output: boundaryOutput(i),
		})
	}
	applyRewardsAt(t, set, 10, puts[:boundaryOutputs/2])
	applyRewardsAt(t, set, 11, puts[boundaryOutputs/2:])
	for slot := uint64(12); slot < 15; slot++ {
		applyRewardsAt(t, set, slot, nil)
	}
	applyRewardsAt(t, set, 15, []ledger.RewardOutputChange{{
		Kind: ledger.RewardOutputDelete, Slot: 15, Output: boundaryOutput(0),
	}})
	return set
}

// The reward rows as of a slot before the boundary that saved an epoch hold
// none of it, and reading them does not walk a journal entry per output.
func TestRewardRowsAsOfBeforeTheirBoundary(t *testing.T) {
	t.Parallel()
	set := boundarySet(t)
	at := func(slot uint64) *uint64 { return &slot }

	before := set.JournalEntriesVisited()
	rowsBefore := set.RangeRowsVisited()
	epochs, err := set.RewardOutputEpochs(at(9))
	require.NoError(t, err)
	require.Empty(t, epochs)
	require.Less(t, set.RangeRowsVisited()-rowsBefore, uint64(10),
		"listing the epochs as of slot 9 stepped over the epoch's rows")
	rows, err := set.EpochRewardOutputs(5, boundaryOutputs+1, at(9))
	require.NoError(t, err)
	require.Empty(t, rows)
	visited := set.JournalEntriesVisited() - before
	require.Less(t, visited, uint64(boundaryOutputs),
		"reads as of slot 9 walked %d journal entries", visited)
	before = set.JournalEntriesVisited()
	cred, err := set.CredentialRewardOutputs(0, boundaryKey(0), at(9))
	require.NoError(t, err)
	require.Empty(t, cred)
	visited = set.JournalEntriesVisited() - before
	require.Less(t, visited, uint64(boundaryOutputs),
		"a credential's outputs as of slot 9 walked %d journal entries", visited)

	for _, tc := range []struct {
		slot   uint64
		rows   int
		output int
	}{{12, boundaryOutputs, 1}, {16, boundaryOutputs - 1, 0}} {
		epochs, err := set.RewardOutputEpochs(at(tc.slot))
		require.NoError(t, err)
		require.Equal(t, []uint64{5}, epochs, "as of slot %d", tc.slot)
		rows, err := set.EpochRewardOutputs(5, boundaryOutputs+1, at(tc.slot))
		require.NoError(t, err)
		require.Len(t, rows, tc.rows, "as of slot %d", tc.slot)
		cred, err := set.CredentialRewardOutputs(0, boundaryKey(0), at(tc.slot))
		require.NoError(t, err)
		require.Len(t, cred, tc.output, "as of slot %d", tc.slot)
	}
}

// A rollback that keeps the boundary keeps every output it saved, restoring
// one folded after it; a rollback below the boundary drops them all.
func TestRewardRowsRollBackAtTheirBoundary(t *testing.T) {
	t.Parallel()
	set := boundarySet(t)
	require.NoError(t, set.RollbackTo(slotPoint(12)))
	rows, err := set.EpochRewardOutputs(5, boundaryOutputs+1, nil)
	require.NoError(t, err)
	require.Len(t, rows, boundaryOutputs, "the fold at slot 15 was not undone")
	cred, err := set.CredentialRewardOutputs(0, boundaryKey(0), nil)
	require.NoError(t, err)
	require.Len(t, cred, 1)

	require.NoError(t, set.RollbackTo(slotPoint(9)))
	epochs, err := set.RewardOutputEpochs(nil)
	require.NoError(t, err)
	require.Empty(t, epochs)
	rows, err = set.EpochRewardOutputs(5, boundaryOutputs+1, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	for _, i := range []int{0, boundaryOutputs - 1} {
		cred, err := set.CredentialRewardOutputs(0, boundaryKey(i), nil)
		require.NoError(t, err)
		require.Empty(t, cred, "output %d", i)
	}
}
