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

package server

import (
	"context"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// databaseAdapter adapts *database.Database to MidnightDatabase.
// BlockByHash, BlocksRecent, and BlockBeforeSlot are package-level functions
// in the database package rather than methods, so this adapter bridges the
// gap while keeping the rest of this package free of a direct
// *database.Database dependency (mirrors api/mesh's meshDatabaseAdapter).
type databaseAdapter struct {
	db *database.Database
}

// NewDatabase wraps a *database.Database as a MidnightDatabase for use in
// the Midnight gRPC server config.
func NewDatabase(db *database.Database) MidnightDatabase {
	return &databaseAdapter{db: db}
}

func (a *databaseAdapter) GetLatestMidnightGovernanceDatum(
	ctx context.Context,
	datumType string,
	blockNumber uint64,
) (*models.MidnightGovernanceDatum, error) {
	txn, err := a.readTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer txn.Release()
	return a.db.Metadata().GetLatestMidnightGovernanceDatum(
		datumType, blockNumber, txn.Metadata(),
	)
}

func (a *databaseAdapter) GetMidnightAriadneParamsAtOrBeforeEpoch(
	ctx context.Context,
	epoch uint64,
) (*models.MidnightAriadneParams, error) {
	txn, err := a.readTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer txn.Release()
	return a.db.Metadata().GetMidnightAriadneParamsAtOrBeforeEpoch(
		epoch, txn.Metadata(),
	)
}

func (a *databaseAdapter) ReadEpochCandidates(
	ctx context.Context,
	fn func(EpochCandidatesReader) error,
) error {
	txn, err := a.readTransaction(ctx)
	if err != nil {
		return err
	}
	defer txn.Release()
	return fn(&epochCandidatesReader{db: a.db, txn: txn})
}

// epochCandidatesReader reads every row through one transaction.
type epochCandidatesReader struct {
	db  *database.Database
	txn *database.Txn
}

func (r *epochCandidatesReader) GetMidnightEpochCandidatesByEpoch(
	epoch uint64,
) (*models.MidnightEpochCandidates, error) {
	return r.db.Metadata().GetMidnightEpochCandidatesByEpoch(
		epoch, r.txn.Metadata(),
	)
}

func (r *epochCandidatesReader) GetMidnightCommitteeCandidateRegistrationsByTxHashes(
	txHashes [][]byte,
) ([]models.MidnightCommitteeCandidateRegistration, error) {
	return r.db.Metadata().GetMidnightCommitteeCandidateRegistrationsByTxHashes(
		txHashes, r.txn.Metadata(),
	)
}

func (r *epochCandidatesReader) GetPoolStakeSnapshotsByEpoch(
	epoch uint64,
	snapshotType string,
) ([]*models.PoolStakeSnapshot, error) {
	return r.db.GetPoolStakeSnapshotsByEpoch(epoch, snapshotType, r.txn)
}

func (r *epochCandidatesReader) IndexedBlockNumber() (uint64, bool, error) {
	value, err := r.db.GetSyncState(indexerdb.TipSyncKey, r.txn)
	if err != nil {
		return 0, false, err
	}
	tip, err := indexerdb.DecodeTip(value)
	if err != nil {
		return 0, false, err
	}
	return tip.BlockNumber, !tip.IsZero(), nil
}

func (a *databaseAdapter) GetEpoch(
	ctx context.Context,
	epochId uint64,
) (*models.Epoch, error) {
	txn, err := a.readTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer txn.Release()
	return a.db.GetEpoch(epochId, txn)
}

func (a *databaseAdapter) GetEpochBySlot(
	ctx context.Context,
	slot uint64,
) (*models.Epoch, error) {
	txn, err := a.readTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer txn.Release()
	return a.db.GetEpochBySlot(slot, txn)
}

func (a *databaseAdapter) readTransaction(
	ctx context.Context,
) (*database.Txn, error) {
	txn := a.db.TransactionContext(ctx, false)
	if txn.Metadata() == nil {
		txn.Release()
		return nil, types.ErrNilTxn
	}
	return txn, nil
}

func (a *databaseAdapter) BlockByHash(ctx context.Context, hash []byte) (models.Block, error) {
	return database.BlockByHash(ctx, a.db, hash)
}

func (a *databaseAdapter) RetainedBlockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	return database.RetainedBlockByHash(ctx, a.db, hash)
}

func (a *databaseAdapter) BlockByNumber(ctx context.Context, number uint64) (models.Block, error) {
	if number > math.MaxUint64-database.BlockInitialIndex {
		return models.Block{}, fmt.Errorf(
			"block number %d exceeds supported range: %w",
			number,
			models.ErrBlockNotFound,
		)
	}
	if err := ctx.Err(); err != nil {
		return models.Block{}, err
	}
	block, err := database.BlockByNumber(ctx, a.db, number)
	if cancelErr := ctx.Err(); cancelErr != nil {
		return models.Block{}, cancelErr
	}
	return block, err
}

func (a *databaseAdapter) BlocksRecent(ctx context.Context, count int) ([]models.Block, error) {
	return database.BlocksRecent(ctx, a.db, count)
}

func (a *databaseAdapter) IsCanonicalBlock(
	ctx context.Context,
	hash []byte,
) (bool, error) {
	return database.IsCanonicalBlock(ctx, a.db, hash)
}

func (a *databaseAdapter) BlockBeforeSlot(ctx context.Context, slot uint64) (models.Block, error) {
	return database.BlockBeforeSlot(ctx, a.db, slot)
}
