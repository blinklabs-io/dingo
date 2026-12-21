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
	"encoding/json"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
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
	require.Equal(t, s.BoundarySlot, d.Distribution().Boundary)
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
	tree, err := ls.MarkTree(t.Context(), 2)
	require.NoError(t, err)
	cached, err := ls.MarkTree(t.Context(), 2)
	require.NoError(t, err)
	require.Same(t, tree, cached)
	d.Entries[0].Stake++
	require.Equal(t, oneTrillion, tree.Total())
	require.Equal(t, oneTrillion, tree.Distribution().Entries[0].Stake)
	// A same-height replacement must invalidate the cached distribution.
	row.TotalStake++
	require.NoError(
		t,
		seedDB(
			t,
			db,
		).SavePoolStakeSnapshots([]*models.PoolStakeSnapshot{row}, nil),
	)
	_, err = ls.MarkTree(t.Context(), 2)
	require.ErrorContains(t, err, "inconsistent stake snapshot total")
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

// Cache misses read and validate all pool rows. Each hit still acquires a
// pinned query view. Both paths include JSON encoding but exclude HTTP.
func BenchmarkMarkOpening(b *testing.B) {
	db, err := dbtest.NewDatabase(b, &database.Config{DataDir: b.TempDir()})
	require.NoError(b, err)
	ls := &LedgerState{
		db:         db,
		currentEra: eras.ConwayEraDesc,
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(b),
		},
	}
	fxAttachLedgerDB(b, ls)
	ls.consensus.Store(
		&consensusSnapshot{
			currentEpoch: models.Epoch{EpochId: 301},
			currentEra:   eras.ConwayEraDesc,
		},
	)
	const n = 3000
	rows := make([]*models.PoolStakeSnapshot, n)
	for i := range rows {
		id := stakeproof.PoolID{byte(i >> 8), byte(i)}
		rows[i] = &models.PoolStakeSnapshot{
			Epoch:              209,
			SnapshotType:       models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:        id[:],
			TotalStake:         types.Uint64(oneTrillion),
			CapturedSlot:       4924799,
			CalculationVersion: models.RewardStakeCalculationVersion,
		}
	}
	require.NoError(b, seedDB(b, db).SavePoolStakeSnapshots(rows, nil))
	sm := epochSummary(209, n*oneTrillion)
	sm.TotalPoolCount = n
	sm.BoundarySlot = 4924800
	require.NoError(b, seedDB(b, db).SaveEpochSummary(sm, nil))
	pool := stakeproof.PoolID(rows[n/2].PoolKeyHash)
	for _, name := range []string{"miss", "hit"} {
		b.Run(name, func(b *testing.B) {
			_, err := ls.MarkTree(b.Context(), 209)
			require.NoError(b, err)
			for b.Loop() {
				if name == "miss" {
					ls.markCache.Store(nil)
				}
				tree, err := ls.MarkTree(b.Context(), 209)
				if err != nil {
					b.Fatal(err)
				}
				proof, err := tree.Prove(pool)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := json.Marshal(proof); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
