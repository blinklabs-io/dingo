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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func TestCommitMarkRejectsIncompleteCapture(t *testing.T) {
	t.Parallel()
	s := epochSummary(9, 11)
	s.BoundarySlot = 901
	s.TotalPoolCount = 1
	_, err := commitMark(42, s, nil)
	require.ErrorIs(t, err, ErrHistoricalStateUnavailable)
	row := markSnapshot(
		t,
		9,
		"01010101010101010101010101010101010101010101010101010101",
		11,
	)
	row.CalculationVersion = models.RewardStakeCalculationVersion
	rows := []*models.PoolStakeSnapshot{row}
	d, err := commitMark(42, s, rows)
	require.NoError(t, err)
	require.Equal(t, s.BoundarySlot, d.Boundary)
	row.TotalStake++
	_, err = commitMark(42, s, rows)
	require.Error(t, err)
	row.TotalStake--
	row.PoolKeyHash = row.PoolKeyHash[1:]
	_, err = commitMark(42, s, rows)
	require.Error(t, err)
}

func TestMarkDistribution(t *testing.T) {
	t.Parallel()
	db := fxOpenDB(t)
	row := markSnapshot(t, 2, ssPool1Hex, oneTrillion)
	row.CalculationVersion = models.RewardStakeCalculationVersion
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).SavePoolStakeSnapshots([]*models.PoolStakeSnapshot{row}, nil),
	)
	summary := epochSummary(2, oneTrillion)
	summary.BoundarySlot = 201
	summary.TotalPoolCount = 1
	require.NoError(t, seedDB(t, db).SaveEpochSummary(summary, nil))
	ls := &LedgerState{
		db: db, currentEra: eras.ConwayEraDesc,
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(t),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.consensus.Store(&consensusSnapshot{
		currentEpoch: models.Epoch{EpochId: 9}, currentEra: eras.ConwayEraDesc,
	})
	d, err := ls.MarkDistribution(t.Context(), 2)
	require.NoError(t, err)
	require.Equal(t, uint64(201), d.Boundary)
	require.Len(t, d.Entries, 1)
	require.Equal(t, oneTrillion, d.Entries[0].Stake)
	require.NoError(t, d.Verify(d.Root))
	_, err = ls.MarkDistribution(t.Context(), 3)
	require.ErrorIs(t, err, ErrHistoricalStateUnavailable)
}

func TestWriteStakeProofBlocks(t *testing.T) {
	t.Parallel()
	ls := &LedgerState{db: fxOpenDB(t)}
	const boundary = 154828800
	boot := stakeproof.Bootstrap{
		Point: stakeproof.Point{Target: 556, Slot: boundary - 100},
		Pools: []stakeproof.PoolID{{1}},
	}
	var previous stakeproof.Hash
	for i, slot := range []uint64{boot.Slot, boundary - 50, boundary + 1} {
		height := uint64(i + 1)
		block, err := fixtures.NewBlockBuilder(conway.EraConway).
			WithBlockNumber(height).
			WithSlot(slot).
			WithPreviousHash(previous).
			Build()
		require.NoError(t, err)
		require.NoError(t, ls.db.BlockCreate(models.Block{
			ID: height, Number: height, Slot: slot, Type: uint(block.Type()),
			Hash: block.Hash().Bytes(), PrevHash: previous.Bytes(),
			Cbor: block.Cbor(),
		}, nil))
		previous = block.Hash()
		if i == 0 {
			boot.Header = previous
		}
	}
	var src, proof bytes.Buffer
	require.NoError(t, ls.WriteStakeProofBlocks(
		t.Context(), boot.Header, previous, &src,
	))
	d, err := stakeproof.Generate(
		bytes.NewReader(src.Bytes()), &boot, previous, &proof,
	)
	require.NoError(t, err)
	checkpoint, err := boot.Checkpoint()
	require.NoError(t, err)
	got, err := stakeproof.VerifyTransition(&proof, checkpoint, previous)
	require.NoError(t, err)
	require.Equal(t, d, got)
	require.Equal(t, []stakeproof.Entry{{Pool: boot.Pools[0]}}, d.Entries)
	require.Error(t, ls.WriteStakeProofBlocks(
		t.Context(), previous, boot.Header, &src,
	))
}
