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

package epochengine

import (
	"context"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/rewards"
)

// ErrRewardProvenanceUnavailable reports that the inputs of the reward
// calculation an epoch carries out are not all held.
var ErrRewardProvenanceUnavailable = errors.New(
	"reward calculation inputs unavailable",
)

// RewardProvenance is the reward calculation carried out during an epoch, the
// one the boundary into the next epoch applies, and what it ran on. For the
// first two rounds of a network whose genesis does not seed the go snapshot,
// it runs on that empty snapshot, whose rewards the boundary suppresses.
type RewardProvenance struct {
	Params   rewards.Parameters
	Pots     rewards.Pots
	Snapshot rewards.Snapshot
	Result   *rewards.Result
}

// RewardProvenance recomputes the reward calculation carried out during
// epoch from its inputs, reading and writing nothing else. Those inputs are
// fixed when the epoch begins, so the answer is the same at every point in
// it.
//
// The calculation runs with maxLovelaceSupply as maxLL rather than the
// genesis value, and with no registration prefilter: its callers report what
// a reference tool derives, not the rewards this node pays.
func (e *Engine) RewardProvenance(
	ctx context.Context,
	txn ledgerdb.Txn,
	epoch uint64,
	maxLovelaceSupply uint64,
) (*RewardProvenance, error) {
	newEpoch := epoch + 1
	epochs, ok := StakeRewardEpochsForApplication(newEpoch)
	if !ok {
		return nil, fmt.Errorf(
			"%w: epoch %d calculates no rewards",
			ErrRewardProvenanceUnavailable, epoch,
		)
	}
	// On a network that starts in Byron, the first two Shelley rounds have
	// part of their basis in Byron and run on an empty snapshot, as the
	// boundary runs them: the first wholly on the first Shelley epoch with no
	// blocks, the second on its own performance and pots epochs.
	byronPerformance, byronSnapshot, _, err := e.byronBasisRound(
		txn, newEpoch,
	)
	if err != nil {
		return nil, err
	}
	if byronPerformance {
		epochs = StakeRewardEpochs{
			Snapshot: epoch, Performance: epoch, Pots: epoch, Bootstrap: true,
		}
	}
	ldb := e.ledgerDB()
	pots, err := ldb.GetRewardAdaPots(epochs.Pots, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward ADA pots for epoch %d: %w", epochs.Pots, err,
		)
	}
	if pots == nil {
		return nil, fmt.Errorf(
			"%w: no ADA pots for epoch %d",
			ErrRewardProvenanceUnavailable, epochs.Pots,
		)
	}
	ret := &RewardProvenance{
		Pots: rewards.Pots{
			Reserves: uint64(pots.Reserves),
			Treasury: uint64(pots.Treasury),
			Fees:     uint64(pots.Fees),
		},
	}
	_, params, err := e.RewardParameters(
		ctx,
		txn, epochs.Performance, epochs.Pots, pots,
	)
	if errors.Is(err, ErrRewardParametersMissing) {
		return nil, fmt.Errorf("%w: %w", ErrRewardProvenanceUnavailable, err)
	}
	if err != nil {
		return nil, err
	}
	params.MaxLovelaceSupply = maxLovelaceSupply
	ret.Params = params
	// The first two rounds run on the genesis distribution only where genesis
	// seeds the go snapshot; elsewhere that snapshot is still empty and the
	// boundary pays them nothing. They report the snapshot the boundary uses:
	// the genesis one, or none with the blocks the epoch counted.
	emptySnapshot := byronPerformance || byronSnapshot
	countBlocks := byronSnapshot
	if epochs.Bootstrap && !emptySnapshot {
		warmGenesis, err := e.SeedsGenesisStakeSnapshots(txn)
		if err != nil {
			return nil, err
		}
		emptySnapshot = !warmGenesis
		countBlocks = newEpoch > 1
	}
	if emptySnapshot {
		if countBlocks {
			_, total, known, err := e.host.RewardBlockCounts(
				txn, epochs.Performance, nil,
			)
			if err != nil {
				return nil, err
			}
			if !known {
				return nil, fmt.Errorf(
					"%w: no block counts for epoch %d",
					ErrRewardProvenanceUnavailable, epochs.Performance,
				)
			}
			ret.Snapshot.TotalBlocks = total
		}
		return e.calculateRewardProvenance(ret, epochs)
	}
	if err := e.EnsureRewardStakeInputsReady(txn, epochs.Snapshot); err != nil {
		if errors.Is(err, ErrRewardStakeInputsNotReady) ||
			errors.Is(err, ErrRewardStakeInputsUnrecoverable) {
			return nil, fmt.Errorf(
				"%w: %w", ErrRewardProvenanceUnavailable, err,
			)
		}
		return nil, err
	}
	snapshotRow, err := ldb.GetRewardSnapshot(epochs.Snapshot, "mark", txn)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward snapshot for epoch %d: %w", epochs.Snapshot, err,
		)
	}
	if snapshotRow == nil {
		return nil, fmt.Errorf(
			"%w: no reward snapshot for epoch %d",
			ErrRewardProvenanceUnavailable, epochs.Snapshot,
		)
	}
	poolInputs, err := ldb.GetRewardPoolInputs(epochs.Snapshot, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward pool inputs for epoch %d: %w", epochs.Snapshot, err,
		)
	}
	stakeInputs, err := ldb.GetRewardStakeInputs(epochs.Snapshot, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward stake inputs for epoch %d: %w", epochs.Snapshot, err,
		)
	}
	// Only the per-credential rows are pruned to the retention window; the
	// boundary rebuilds them the same way.
	if len(stakeInputs) == 0 && snapshotRow.TotalDelegators > 0 {
		stakeInputs, err = e.RebuildPrunedRewardStakeInputs(
			ldb, txn, epochs.Snapshot, snapshotRow, poolInputs,
		)
		if err != nil {
			if errors.Is(err, ErrRewardStakeInputsUnrecoverable) {
				return nil, fmt.Errorf(
					"%w: %w", ErrRewardProvenanceUnavailable, err,
				)
			}
			return nil, err
		}
		if len(stakeInputs) == 0 {
			return nil, fmt.Errorf(
				"%w: no stake inputs for epoch %d",
				ErrRewardProvenanceUnavailable, epochs.Snapshot,
			)
		}
	}
	var blockCounts map[string]uint64
	var totalBlocks uint64
	// The calculation carried out during epoch 0 reads genesis's empty
	// previous block counts, as the boundary calculation does.
	if newEpoch > 1 {
		var known bool
		blockCounts, totalBlocks, known, err = e.RewardBlockCounts(
			ldb, txn, epochs.Performance, poolInputs,
		)
		if err != nil {
			return nil, err
		}
		if !known {
			return nil, fmt.Errorf(
				"%w: no block counts for epoch %d",
				ErrRewardProvenanceUnavailable, epochs.Performance,
			)
		}
	}
	ret.Snapshot, err = e.rewardCalculatorSnapshot(ctx,
		ldb, txn, snapshotRow, poolInputs, stakeInputs,
		blockCounts, totalBlocks, 0, false,
	)
	if err != nil {
		return nil, err
	}
	return e.calculateRewardProvenance(ret, epochs)
}

func (e *Engine) calculateRewardProvenance(
	ret *RewardProvenance,
	epochs StakeRewardEpochs,
) (*RewardProvenance, error) {
	var err error
	ret.Result, err = rewards.Calculate(ret.Pots, ret.Snapshot, ret.Params)
	if err != nil {
		return nil, fmt.Errorf(
			"calculate stake rewards for snapshot epoch %d: %w",
			epochs.Snapshot, err,
		)
	}
	return ret, nil
}
