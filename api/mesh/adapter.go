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
	"errors"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// meshDatabaseAdapter adapts *database.Database to MeshDatabase.
// It keeps the Mesh server free of a direct *database.Database dependency.
type meshDatabaseAdapter struct {
	db *database.Database
}

// NewMeshDatabase wraps a *database.Database as a MeshDatabase for use in
// the Mesh server config.
func NewMeshDatabase(db *database.Database) MeshDatabase {
	return &meshDatabaseAdapter{db: db}
}

func (a *meshDatabaseAdapter) GetTransactionByHash(ctx context.Context,
	hash []byte,
) (*models.Transaction, error) {
	return a.db.GetTransactionByHashWithAddresses(ctx, hash, nil)
}

func (a *meshDatabaseAdapter) ScanUtxosByAddress(
	ctx context.Context,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
	visit func([]models.UtxoWithOrdering) error,
) (ochainsync.Tip, error) {
	return a.db.ScanUtxosByAddress(ctx, q, maxCandidates, maxBytes, visit)
}

func (a *meshDatabaseAdapter) UtxoBalanceByAddress(
	ctx context.Context,
	addr lcommon.Address,
) (models.AddressBalance, ochainsync.Tip, error) {
	return a.db.UtxoBalanceByExactAddress(ctx, addr)
}

// ReadSnapshot opens one coordinated read snapshot of the IndexerDB and hands
// a view over it to fn.
func (a *meshDatabaseAdapter) ReadSnapshot(
	ctx context.Context,
	fn func(context.Context, MeshSnapshot) error,
) error {
	txn, tip, err := database.NewReadSnapshotContext(ctx, a.db)
	if err != nil {
		return fmt.Errorf("open Mesh read snapshot: %w", err)
	}
	defer txn.Release()
	return fn(ctx, &meshSnapshot{db: a.db, txn: txn, tip: tip})
}

// errIndexerTipOffChain reports a block lookup refused because the IndexerDB
// tip is not a block in the block store's chain index.
var errIndexerTipOffChain = errors.New(
	"IndexerDB tip is not on the block store chain",
)

// meshSnapshot reads every value through one read transaction.
type meshSnapshot struct {
	db  *database.Database
	txn *database.Txn
	tip ochainsync.Tip
}

func (s *meshSnapshot) Tip() ochainsync.Tip { return s.tip }

// onIndexerChain refuses block lookups while the IndexerDB tip is missing from
// the block store's chain index. The block index is written by the ledger's
// commits, which the IndexerDB snapshot does not hold off, so after a ledger
// rollback and before the IndexerDB follows it, a height or hash at or below
// the IndexerDB tip can name a block of the new chain while the IndexerDB rows
// still describe the old one. Once the tip is back in the index, every block
// the index holds at or below it is an ancestor of the tip.
//
// A block store transaction on GCS or S3 does not pin a read version, so a
// rollback can commit between this check and a block read. Callers therefore
// check after the read: a tip still in the index then proves the block read
// before it belonged to the tip's chain. The check is not cached for that
// reason.
func (s *meshSnapshot) onIndexerChain() error {
	if len(s.tip.Point.Hash) == 0 {
		return nil
	}
	_, err := database.BlockIDByPointMetadataTxn(s.txn, s.tip.Point)
	if errors.Is(err, models.ErrBlockNotFound) {
		err = errIndexerTipOffChain
	}
	return err
}

func (s *meshSnapshot) BlockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	if err := ctx.Err(); err != nil {
		return models.Block{}, err
	}
	block, err := database.BlockByHashTxn(s.txn, hash)
	if cancelErr := ctx.Err(); cancelErr != nil {
		return models.Block{}, cancelErr
	}
	if tipErr := s.onIndexerChain(); tipErr != nil {
		return models.Block{}, tipErr
	}
	return block, err
}

func (s *meshSnapshot) BlockByIndex(
	ctx context.Context,
	height uint64,
) (models.Block, error) {
	if height > math.MaxInt64 {
		return models.Block{}, fmt.Errorf(
			"block height %d exceeds the Mesh index range: %w",
			height,
			models.ErrBlockNotFound,
		)
	}
	if err := ctx.Err(); err != nil {
		return models.Block{}, err
	}
	block, err := database.BlockByNumberTxn(s.txn, height)
	if cancelErr := ctx.Err(); cancelErr != nil {
		return models.Block{}, cancelErr
	}
	if tipErr := s.onIndexerChain(); tipErr != nil {
		return models.Block{}, tipErr
	}
	return block, err
}

func (s *meshSnapshot) GetTransactionsByBlockHash(
	ctx context.Context,
	hash []byte,
) ([]models.Transaction, error) {
	return s.db.GetTransactionsByBlockHashWithAddresses(ctx, hash, s.txn)
}

func (s *meshSnapshot) UtxoBalanceByAddressAtSlot(
	ctx context.Context,
	addr lcommon.Address,
	slot uint64,
) (models.AddressBalance, error) {
	return s.db.UtxoBalanceByAddressAtSlot(ctx, addr, slot, s.txn)
}

// boundedDatabase hides the blocks above the IndexerDB tip: the block store
// is written by the ledger, which is ahead of the IndexerDB that holds the
// blocks' transactions, and a block answered from the store alone would be
// empty.
type boundedDatabase struct {
	MeshDatabase
}

// NewBoundedDatabase makes db's read snapshots answer only for blocks at or
// below the tip each snapshot is anchored at. A block above it is reported
// as not found.
func NewBoundedDatabase(db MeshDatabase) MeshDatabase {
	return &boundedDatabase{MeshDatabase: db}
}

// ReadSnapshot bounds the snapshot's blocks by the tip the snapshot itself
// was anchored at, not by a separate read of the tip.
func (b *boundedDatabase) ReadSnapshot(
	ctx context.Context,
	fn func(context.Context, MeshSnapshot) error,
) error {
	return b.MeshDatabase.ReadSnapshot(
		ctx,
		func(ctx context.Context, snap MeshSnapshot) error {
			return fn(ctx, &boundedSnapshot{MeshSnapshot: snap})
		},
	)
}

// boundedSnapshot hides the blocks above the snapshot's own tip.
type boundedSnapshot struct {
	MeshSnapshot
}

func (b *boundedSnapshot) bound(block models.Block) (models.Block, error) {
	if block.Slot > b.Tip().Point.Slot {
		return models.Block{}, models.ErrBlockNotFound
	}
	return block, nil
}

func (b *boundedSnapshot) BlockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	block, err := b.MeshSnapshot.BlockByHash(ctx, hash)
	if err != nil {
		return block, err
	}
	return b.bound(block)
}

func (b *boundedSnapshot) BlockByIndex(
	ctx context.Context,
	height uint64,
) (models.Block, error) {
	block, err := b.MeshSnapshot.BlockByIndex(ctx, height)
	if err != nil {
		return block, err
	}
	return b.bound(block)
}
