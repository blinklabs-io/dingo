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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// An API node answers UTxO RPC outputs by reference from the ledger's live
// UTxO set, not from the IndexerDB: an output only the IndexerDB holds is not
// returned, and the tip is the ledger's.
func TestAPINodeReadsUtxosByRefFromTheLiveSet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	n, stop := bootSetNode(t, t.TempDir(), "preview")
	defer stop()
	idx, err := dbtest.NewIndexerDatabase(t, n.db, dbtest.IndexerOptions{})
	require.NoError(t, err)

	blocks, err := testfixtures.GenerateConwayChainWithTransactions(2)
	require.NoError(t, err)
	var ref models.UtxoId
	for _, blk := range blocks {
		require.NoError(t, n.db.BlockCreate(models.Block{
			Hash:     blk.Hash().Bytes(),
			PrevHash: blk.PrevHash().Bytes(),
			Cbor:     blk.Cbor(),
			Slot:     blk.SlotNumber(),
			Number:   blk.BlockNumber(),
			Type:     uint(blk.Type()),
		}, nil))
		offsets, err := database.NewBlockIndexer(
			blk.SlotNumber(), blk.Hash().Bytes(),
		).ComputeOffsets(blk.Cbor(), blk)
		require.NoError(t, err)
		point := ocommon.NewPoint(blk.SlotNumber(), blk.Hash().Bytes())
		for i, tx := range blk.Transactions() {
			require.NoError(t, idx.SetTransaction(
				ctx, tx, point, uint32(i), 0, nil, nil, offsets, nil, 0, //nolint:gosec // a block's transaction count
			))
			ref = models.UtxoId{Hash: tx.Hash().Bytes(), Idx: 0}
		}
	}
	require.NotNil(t, ref.Hash, "the fixture chain carries a transaction")
	last := blocks[len(blocks)-1]
	store, err := indexerdb.NewStore(idx, idx, 0)
	require.NoError(t, err)
	require.NoError(t, idx.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			return store.SetTip(indexerdb.Tip{
				Slot:        last.SlotNumber(),
				BlockNumber: last.BlockNumber(),
				Hash:        last.Hash().Bytes(),
			}, txn)
		},
	))
	indexerOnly := &Node{indexerDB: idx, indexerStore: store}
	held, _, err := indexerOnly.utxorpcQueryDatabase().UtxosByRefsBounded(
		ctx, []models.UtxoId{ref}, 0,
	)
	require.NoError(t, err)
	require.Len(t, held, 1, "the IndexerDB holds the output")

	n.indexerDB, n.indexerStore = idx, store
	got, tip, err := n.utxorpcQueryDatabase().UtxosByRefsBounded(
		ctx, []models.UtxoId{ref}, 0,
	)
	require.NoError(t, err)
	require.Empty(t, got, "the live set does not hold the output")
	require.Equal(t, n.ledgerState.Tip(), tip)
}
