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

package mesh

import (
	"context"
	"net/http"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A rollback that lands right after the block is read must not change what
// the same response reports for that block's balance. The doubles model a
// snapshot by keeping the lookups it was opened with, and a rollback by
// replacing the live lookups from the hook.

func TestAccountBalanceTipIsOneSnapshotAcrossRollback(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	paymentKey := testKeyHash(0x61)
	addr := testAddress(t, lcommon.AddressTypeKeyNone, paymentKey, nil)
	deps.database.scanTip = ochainsync.Tip{
		Point:       ocommon.NewPoint(500, testHash(0x62)),
		BlockNumber: 25,
	}
	deps.database.utxos = func([]lcommon.Address) ([]models.Utxo, error) {
		return []models.Utxo{
			testUtxo(testHash(0x63), 0, 7_000_000, paymentKey, nil),
		}, nil
	}
	rollback := func() {
		deps.database.scanTip = ochainsync.Tip{
			Point:       ocommon.NewPoint(400, testHash(0x64)),
			BlockNumber: 24,
		}
		deps.database.utxos = func([]lcommon.Address) ([]models.Utxo, error) {
			return []models.Utxo{
				testUtxo(testHash(0x65), 0, 3_000_000, paymentKey, nil),
			}, nil
		}
	}
	deps.database.afterAnchor = rollback
	h := newTestHandler(t, deps)

	rec := postJSON(t, h, "/account/balance", balanceRequest(addr))
	resp := decodeResponse[AccountBalanceResponse](t, rec)
	require.Equal(t, int64(25), resp.BlockIdentifier.Index)
	require.Equal(
		t, "7000000", resp.Balances[0].Value,
		"the balance must belong to the block the response reports",
	)
}

func TestAccountBalanceHistoricalIsOneSnapshotAcrossRollback(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	paymentKey := testKeyHash(0x66)
	addr := testAddress(t, lcommon.AddressTypeKeyNone, paymentKey, nil)
	histHash := testHash(0x67)
	deps.database.blockByIndex = func(uint64) (models.Block, error) {
		return models.Block{Hash: histHash, Number: 120, Slot: 1200}, nil
	}
	utxosAtSlot := func(amount uint64) func(
		lcommon.Address, uint64,
	) ([]models.Utxo, error) {
		return func(lcommon.Address, uint64) ([]models.Utxo, error) {
			return []models.Utxo{
				testUtxo(testHash(0x68), 0, amount, paymentKey, nil),
			}, nil
		}
	}
	deps.database.utxosAtSlot = utxosAtSlot(7_000_000)
	deps.database.afterBlockRead = func() {
		deps.database.utxosAtSlot = utxosAtSlot(3_000_000)
	}
	h := newTestHandler(t, deps)

	req := balanceRequest(addr)
	req.BlockIdentifier = byIndex(120)
	rec := postJSON(t, h, "/account/balance", req)
	resp := decodeResponse[AccountBalanceResponse](t, rec)
	require.Equal(t, int64(120), resp.BlockIdentifier.Index)
	require.Equal(
		t, "7000000", resp.Balances[0].Value,
		"the balance must belong to the block the response reports",
	)
}

func TestBlockIsOneSnapshotAcrossRollback(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	blockHash := testHash(0x69)
	txHash := testHash(0x6a)
	paymentKey := testKeyHash(0x6b)
	deps.database.blockByIndex = func(uint64) (models.Block, error) {
		return models.Block{
			Hash: blockHash, PrevHash: testHash(0x6c), Number: 9, Slot: 900,
		}, nil
	}
	deps.database.txsByBlockHash = func([]byte) ([]models.Transaction, error) {
		return []models.Transaction{{
			Hash:  txHash,
			Valid: true,
			Outputs: []models.Utxo{
				testUtxo(txHash, 0, 4_000_000, paymentKey, nil),
			},
		}}, nil
	}
	deps.database.afterBlockRead = func() {
		deps.database.txsByBlockHash = func(
			[]byte,
		) ([]models.Transaction, error) {
			return nil, nil
		}
	}
	h := newTestHandler(t, deps)

	rec := postJSON(t, h, "/block", blockRequest(byIndex(9)))
	resp := decodeResponse[BlockResponse](t, rec)
	require.Len(
		t, resp.Block.Transactions, 1,
		"the transactions must belong to the block the response reports",
	)
}

func TestMeshSnapshotIsFixedWhenOpened(t *testing.T) {
	t.Parallel()

	db, indexerDB := newAdapterDatabase(t)
	meshDB := NewMeshDatabase(indexerDB)
	ctx := context.Background()
	first := testHash(0x71)
	require.NoError(t, db.BlockCreate(models.Block{
		Hash: first, Number: 1, Slot: 10,
	}, nil))
	second := testHash(0x72)

	err := meshDB.ReadSnapshot(
		ctx,
		func(ctx context.Context, snap MeshSnapshot) error {
			block, err := snap.BlockByHash(ctx, first)
			require.NoError(t, err)
			require.Equal(t, first, block.Hash)

			require.NoError(t, db.BlockCreate(models.Block{
				Hash: second, PrevHash: first, Number: 2, Slot: 20,
			}, nil))
			_, err = snap.BlockByHash(ctx, second)
			require.ErrorIs(t, err, models.ErrBlockNotFound)
			_, err = snap.BlockByIndex(ctx, 2)
			require.ErrorIs(t, err, models.ErrBlockNotFound)
			return nil
		},
	)
	require.NoError(t, err)

	_, err = snapshotBlockByHash(meshDB, second)
	require.NoError(t, err, "a later snapshot sees the new block")
}

// The block index lives in the block store the ledger writes, under the
// ledger's own commits, while the rows a response pairs with a block come
// from the IndexerDB. After a ledger rollback, and before the IndexerDB rolls
// back, a block at a height or hash the IndexerDB tip covers can belong to the
// new chain while the IndexerDB rows still describe the old one. The snapshot
// must not hand out such a block.
func TestMeshSnapshotRefusesBlocksWhileIndexerTipIsOffChain(t *testing.T) {
	t.Parallel()

	db, indexerDB := newAdapterDatabase(t)
	ctx := context.Background()
	for number := uint64(1); number <= 3; number++ {
		var prev []byte
		if number > 1 {
			prev = testHash(byte(0x80 + number - 1))
		}
		require.NoError(t, db.BlockCreate(models.Block{
			Hash: testHash(byte(0x80 + number)), PrevHash: prev,
			Number: number, Slot: number * 10, Cbor: []byte{byte(number)},
		}, nil))
	}
	store, err := indexerdb.NewStore(indexerDB, indexerDB, 0)
	require.NoError(t, err)
	require.NoError(t, indexerDB.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			return store.SetTip(indexerdb.Tip{
				Slot: 30, BlockNumber: 3, Hash: testHash(0x83),
			}, txn)
		},
	))
	meshDB := NewBoundedDatabase(NewMeshDatabase(indexerDB))

	readBlocks := func() (byIndex, byHash error) {
		require.NoError(t, meshDB.ReadSnapshot(ctx,
			func(ctx context.Context, snap MeshSnapshot) error {
				_, byIndex = snap.BlockByIndex(ctx, 3)
				_, byHash = snap.BlockByHash(ctx, testHash(0x7c))
				return nil
			},
		))
		return byIndex, byHash
	}
	byIndex, _ := readBlocks()
	require.NoError(t, byIndex, "control: the tip block is served")

	// The ledger rolls block 3 back and adopts a new block 3 in a lower slot
	// the IndexerDB tip still covers.
	old, err := database.BlockByHash(ctx, db, testHash(0x83))
	require.NoError(t, err)
	require.NoError(t, db.BlockBlobTxn().Do(func(txn *database.Txn) error {
		return database.BlockRetireTxn(txn, old)
	}))
	require.NoError(t, db.BlockCreate(models.Block{
		Hash: testHash(0x7c), PrevHash: testHash(0x82),
		Number: 3, Slot: 25, Cbor: []byte{0x7c},
	}, nil))

	byIndex, byHash := readBlocks()
	require.ErrorIs(t, byIndex, errIndexerTipOffChain)
	require.ErrorIs(t, byHash, errIndexerTipOffChain)
}

// A block store that does not pin a read version (GCS, S3) shows a rollback
// that commits after the first lookup to the later lookups of the same
// snapshot. Swapping the snapshot's transaction for one opened after the
// rollback models that live read: the tip check of the first lookup must not
// vouch for the second.
func TestMeshSnapshotRechecksIndexerTipOnEachLookup(t *testing.T) {
	t.Parallel()

	db, _ := newAdapterDatabase(t)
	ctx := context.Background()
	for number := uint64(1); number <= 3; number++ {
		var prev []byte
		if number > 1 {
			prev = testHash(byte(0x80 + number - 1))
		}
		require.NoError(t, db.BlockCreate(models.Block{
			Hash: testHash(byte(0x80 + number)), PrevHash: prev,
			Number: number, Slot: number * 10, Cbor: []byte{byte(number)},
		}, nil))
	}
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(30, testHash(0x83)),
		BlockNumber: 3,
	}
	before, _, err := database.NewReadSnapshotContext(ctx, db)
	require.NoError(t, err)
	defer before.Release()
	snap := &meshSnapshot{db: db, txn: before, tip: tip}
	_, err = snap.BlockByIndex(ctx, 3)
	require.NoError(t, err, "control: the tip block is served before the rollback")

	old, err := database.BlockByHash(ctx, db, testHash(0x83))
	require.NoError(t, err)
	require.NoError(t, db.BlockBlobTxn().Do(func(txn *database.Txn) error {
		return database.BlockRetireTxn(txn, old)
	}))
	require.NoError(t, db.BlockCreate(models.Block{
		Hash: testHash(0x7c), PrevHash: testHash(0x82),
		Number: 3, Slot: 25, Cbor: []byte{0x7c},
	}, nil))
	after, _, err := database.NewReadSnapshotContext(ctx, db)
	require.NoError(t, err)
	defer after.Release()
	snap.txn = after

	_, err = snap.BlockByIndex(ctx, 3)
	require.ErrorIs(t, err, errIndexerTipOffChain)
	_, err = snap.BlockByHash(ctx, testHash(0x7c))
	require.ErrorIs(t, err, errIndexerTipOffChain)
}

// A block lookup refused because the IndexerDB has not caught up with a
// rollback is a retriable condition, not a missing block.
func TestBlockLookupWhileIndexerTipIsOffChainIsRetriable(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	deps.database.blockByIndex = func(uint64) (models.Block, error) {
		return models.Block{}, errIndexerTipOffChain
	}
	h := newTestHandler(t, deps)

	rec := postJSON(t, h, "/block", blockRequest(byIndex(3)))
	requireMeshError(t, rec, ErrUnavailable, http.StatusInternalServerError)
}
