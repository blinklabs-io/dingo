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
	"math"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// newAdapterDatabase opens a real database backed by the default
// badger/sqlite providers in a temporary directory. The adapter is the
// only place where Mesh's dependency interface meets the storage
// layer's own numbering and lookup helpers, so it is exercised against
// real storage rather than a double.
func newAdapterDatabase(
	t *testing.T,
) (consensus, indexerDB *database.Database) {
	t.Helper()
	consensus, err := dbtest.NewDatabase(
		t, &database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	indexerDB, err = dbtest.NewIndexerDatabase(
		t, consensus, dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	return consensus, indexerDB
}

// snapshotBlockByIndex looks a block up by height in a read snapshot of its
// own.
func snapshotBlockByIndex(
	meshDB MeshDatabase,
	height uint64,
) (models.Block, error) {
	var block models.Block
	err := meshDB.ReadSnapshot(
		context.Background(),
		func(ctx context.Context, snap MeshSnapshot) error {
			var err error
			block, err = snap.BlockByIndex(ctx, height)
			return err
		},
	)
	return block, err
}

// snapshotBlockByHash looks a block up by hash in a read snapshot of its own.
func snapshotBlockByHash(
	meshDB MeshDatabase,
	hash []byte,
) (models.Block, error) {
	var block models.Block
	err := meshDB.ReadSnapshot(
		context.Background(),
		func(ctx context.Context, snap MeshSnapshot) error {
			var err error
			block, err = snap.BlockByHash(ctx, hash)
			return err
		},
	)
	return block, err
}

func TestMeshDatabaseAdapterBlockByIndexUsesChainHeight(t *testing.T) {
	t.Parallel()

	db, indexerDB := newAdapterDatabase(t)
	meshDB := NewMeshDatabase(indexerDB)

	// Heights 0, 1 and 2, stored in chain order as a from-genesis node
	// would, so storage indices run 1, 2, 3.
	for height := range uint64(3) {
		var prevHash []byte
		if height > 0 {
			prevHash = testHash(byte(height - 1))
		}
		require.NoError(t, db.BlockCreate(models.Block{
			Hash:     testHash(byte(height)),
			PrevHash: prevHash,
			Number:   height,
			Slot:     height * 20,
		}, nil))
	}

	for height := range uint64(3) {
		block, err := snapshotBlockByIndex(meshDB, height)

		require.NoError(t, err, "height %d", height)
		require.Equal(
			t, height, block.Number,
			"index %d resolved to height %d",
			height, block.Number,
		)
		require.Equal(
			t, testHash(byte(height)), block.Hash,
		)
	}
}

// TestMeshDatabaseAdapterBlockByHash asserts hash lookups reach the
// blob store's hash index rather than the height index.
func TestMeshDatabaseAdapterBlockByHash(t *testing.T) {
	t.Parallel()

	db, indexerDB := newAdapterDatabase(t)
	meshDB := NewMeshDatabase(indexerDB)
	hash := testHash(0x5a)
	require.NoError(t, db.BlockCreate(models.Block{
		Hash:   hash,
		Number: 41,
		Slot:   410,
	}, nil))

	block, err := snapshotBlockByHash(meshDB, hash)

	require.NoError(t, err)
	require.Equal(t, hash, block.Hash)
	require.Equal(t, uint64(41), block.Number)

	_, err = snapshotBlockByHash(meshDB, testHash(0x5b))
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

// TestMeshDatabaseAdapterEmptyDatabaseLookups shares one read-only empty
// database across the lookups that must report not-found or empty results
// and honor a cancelled context.
func TestMeshDatabaseAdapterEmptyDatabaseLookups(t *testing.T) {
	t.Parallel()

	_, indexerDB := newAdapterDatabase(t)
	meshDB := NewMeshDatabase(indexerDB)

	t.Run("block by index not found", func(t *testing.T) {
		_, err := snapshotBlockByIndex(meshDB, 9999)
		require.ErrorIs(t, err, models.ErrBlockNotFound)
	})

	t.Run("block index overflow", func(t *testing.T) {
		_, err := snapshotBlockByIndex(meshDB, math.MaxUint64)
		require.ErrorIs(t, err, models.ErrBlockNotFound)
	})

	t.Run("transaction lookups", func(t *testing.T) {
		tx, err := meshDB.GetTransactionByHash(
			context.Background(), testHash(0x5c),
		)
		require.NoError(t, err)
		require.Nil(t, tx)

		require.NoError(t, meshDB.ReadSnapshot(
			context.Background(),
			func(ctx context.Context, snap MeshSnapshot) error {
				txs, err := snap.GetTransactionsByBlockHash(
					ctx, testHash(0x5d),
				)
				require.NoError(t, err)
				require.Empty(t, txs)
				return nil
			},
		))
	})

	t.Run("cancelled context", func(t *testing.T) {
		adapter := &meshDatabaseAdapter{db: indexerDB}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.NoError(t, adapter.ReadSnapshot(
			t.Context(),
			func(_ context.Context, snap MeshSnapshot) error {
				_, err := snap.BlockByHash(ctx, make([]byte, 32))
				require.ErrorIs(t, err, context.Canceled)
				_, err = snap.BlockByIndex(ctx, 0)
				require.ErrorIs(t, err, context.Canceled)
				return nil
			},
		))
		_, err := adapter.GetTransactionByHash(ctx, make([]byte, 32))
		require.ErrorIs(t, err, context.Canceled)
		err = adapter.ReadSnapshot(
			ctx,
			func(context.Context, MeshSnapshot) error {
				t.Fatal("a cancelled context must not open a snapshot")
				return nil
			},
		)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestMeshHeightWithBoundaryBlockStorageOffset(t *testing.T) {
	t.Parallel()
	db, indexerDB := newAdapterDatabase(t)
	for i, number := range []uint64{0, 0, 1, 2} {
		require.NoError(
			t,
			db.BlockCreate(
				models.Block{
					ID:     uint64(i) + 1,
					Number: number,
					Slot:   uint64(i) * 20,
					Hash:   testHash(byte(i)),
					Cbor:   []byte{byte(i)},
				},
				nil,
			),
		)
	}
	block, err := snapshotBlockByIndex(NewMeshDatabase(indexerDB), 2)
	require.NoError(t, err)
	require.Equal(t, uint64(2), block.Number)
	require.Equal(t, testHash(3), block.Hash)
}

func TestMeshRetainsUnsupportedHeightBoundary(t *testing.T) {
	t.Parallel()
	db, indexerDB := newAdapterDatabase(t)
	require.NoError(t, db.BlockCreate(models.Block{
		ID: 1, Number: math.MaxUint64, Slot: 1, Hash: testHash(0xa9),
		Cbor: []byte{0x80},
	}, nil))
	block, err := database.BlockByNumber(
		context.Background(), db, math.MaxUint64,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), block.Number)
	_, err = snapshotBlockByIndex(
		NewMeshDatabase(indexerDB), math.MaxUint64,
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

func TestMeshHeightBoundaryIsSignedInt64(t *testing.T) {
	t.Parallel()
	db, indexerDB := newAdapterDatabase(t)
	require.NoError(t, db.BlockCreate(models.Block{
		ID: 1, Number: math.MaxInt64, Slot: 1, Hash: testHash(0xaa),
		Cbor: []byte{0x80},
	}, nil))
	require.NoError(t, db.BlockCreate(models.Block{
		ID: 2, Number: math.MaxInt64 + 1, Slot: 2, Hash: testHash(0xab),
		Cbor: []byte{0x80},
	}, nil))
	meshDB := NewMeshDatabase(indexerDB)
	block, err := snapshotBlockByIndex(meshDB, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, testHash(0xaa), block.Hash)
	_, err = snapshotBlockByIndex(
		meshDB, uint64(math.MaxInt64)+1,
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}
