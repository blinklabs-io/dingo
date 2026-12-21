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
	"context"
	"errors"
	"io"
	"math"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
)

// MarkDistribution commits to the captured pool rows of epoch. This read
// needs neither the historical circulating supply nor the reward inputs.
func (ls *LedgerState) MarkDistribution(
	ctx context.Context,
	epoch uint64,
) (stakeproof.Distribution, error) {
	view, err := ls.AcquireQueryView(ctx, QueryPoint{})
	if err != nil {
		return stakeproof.Distribution{}, err
	}
	defer view.Close()
	db := ls.ledgerDBContext(ctx)
	summary, err := db.GetEpochSummary(epoch, view.txn)
	if err != nil {
		return stakeproof.Distribution{}, err
	}
	if summary == nil || !summary.SnapshotReady || summary.Epoch != epoch {
		return stakeproof.Distribution{}, ErrHistoricalStateUnavailable
	}
	rows, err := db.GetPoolStakeSnapshotsByEpoch(
		epoch,
		models.PoolStakeSnapshotTypeMark,
		view.txn,
	)
	if err != nil {
		return stakeproof.Distribution{}, err
	}
	if ls.config.CardanoNodeConfig == nil ||
		ls.config.CardanoNodeConfig.ShelleyGenesis() == nil {
		return stakeproof.Distribution{}, errors.New("missing network magic")
	}
	return commitMark(
		ls.config.CardanoNodeConfig.ShelleyGenesis().NetworkMagic,
		summary,
		rows,
	)
}

func commitMark(
	network uint32,
	summary *models.EpochSummary,
	rows []*models.PoolStakeSnapshot,
) (stakeproof.Distribution, error) {
	// The summary survives ordinary pruning, including for empty epochs.
	if uint64(len(rows)) != summary.TotalPoolCount {
		return stakeproof.Distribution{}, ErrHistoricalStateUnavailable
	}
	entries := make([]stakeproof.Entry, len(rows))
	for i, row := range rows {
		if row == nil || row.Epoch != summary.Epoch ||
			row.SnapshotType != models.PoolStakeSnapshotTypeMark ||
			len(row.PoolKeyHash) != len(stakeproof.PoolID{}) ||
			row.CalculationVersion != models.RewardStakeCalculationVersion {
			return stakeproof.Distribution{}, errors.New(
				"invalid stake snapshot row",
			)
		}
		entries[i] = stakeproof.Entry{
			Pool:  stakeproof.PoolID(row.PoolKeyHash),
			Stake: uint64(row.TotalStake),
		}
	}
	d, err := stakeproof.Commit(
		stakeproof.Mark{
			Network:  network,
			Epoch:    summary.Epoch,
			Boundary: summary.BoundarySlot,
		},
		entries,
	)
	if err != nil {
		return stakeproof.Distribution{}, err
	}
	if d.Total != uint64(summary.TotalActiveStake) {
		return stakeproof.Distribution{}, errors.New(
			"inconsistent stake snapshot total",
		)
	}
	return d, nil
}

// WriteStakeProofBlocks exports the canonical bodies following start through
// the first block of the next epoch. Generate checks the boundary and hashes
// again against the caller's checkpoint before returning a commitment.
func (ls *LedgerState) WriteStakeProofBlocks(
	ctx context.Context, start, end stakeproof.Hash, w io.Writer,
) error {
	first, err := database.RetainedBlockByHash(ctx, ls.db, start[:])
	if err != nil {
		return err
	}
	last, err := database.RetainedBlockByHash(ctx, ls.db, end[:])
	if err != nil {
		return err
	}
	if last.ID <= first.ID || last.ID == math.MaxUint64 {
		return errors.New("invalid stake proof block range")
	}
	prev := start
	err = database.ForEachCanonicalBlockByIndexRangeDB(
		ctx,
		ls.db,
		first.ID+1,
		last.ID+1,
		func(b models.Block) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !bytes.Equal(b.PrevHash, prev[:]) || len(b.Hash) != 32 {
				return errors.New("incomplete stake proof history")
			}
			prev = stakeproof.Hash(b.Hash)
			return stakeproof.WriteBlock(w, b.Cbor)
		},
	)
	if err != nil {
		return err
	}
	if prev != end {
		return errors.New("stake proof end block unavailable")
	}
	return nil
}
