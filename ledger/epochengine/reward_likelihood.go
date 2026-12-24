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
	"errors"
	"fmt"
	"maps"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/rewardlikelihood"
)

const RewardLikelihoodSampleCount = rewardlikelihood.SampleCount

func EncodeRewardLikelihood(values []float32) ([]byte, error) {
	return rewardlikelihood.Encode(values)
}

func DecodeRewardLikelihood(data []byte) ([]float32, error) {
	return rewardlikelihood.Decode(data)
}

func RewardLeaderProbability(
	activeSlotsCoeff, relativeStake, decentralization float64,
) float64 {
	return rewardlikelihood.LeaderProbability(
		activeSlotsCoeff,
		relativeStake,
		decentralization,
	)
}

func RewardPoolLikelihood(
	blocks uint64,
	slots uint64,
	leaderProbability float64,
) []float32 {
	return rewardlikelihood.Pool(blocks, slots, leaderProbability)
}

func CombineRewardLikelihood(previous, current []float32) ([]float32, error) {
	return rewardlikelihood.Combine(previous, current)
}

func RewardPerformanceEstimate(likelihood []float32) (float64, error) {
	return rewardlikelihood.Performance(likelihood)
}

func rewardRatFloat64(r interface{ Float64() (float64, bool) }) float64 {
	value, _ := r.Float64()
	return value
}

func RewardLikelihoodHistoryComplete(
	previous *models.RewardLikelihoodState,
	epoch uint64,
	epochs StakeRewardEpochs,
) bool {
	if previous != nil {
		return previous.Complete
	}
	return epoch == 1 ||
		(epochs.Bootstrap && epochs.Snapshot == epochs.Pots)
}

func (e *Engine) SaveRewardLikelihoodForApplication(
	app *StakeRewardApplication,
	boundarySlot uint64,
	txn ledgerdb.Txn,
) error {
	if app == nil {
		return errors.New("save reward likelihood: application is nil")
	}
	ldb := e.host.RewardLikelihoodDB()
	epoch := app.Epochs.Pots + 1
	previousState, err := ldb.GetRewardLikelihoodStateBeforeEpoch(epoch, txn)
	if err != nil {
		return fmt.Errorf("get previous reward likelihood state: %w", err)
	}
	previous := make(map[string][]float32)
	if previousState != nil {
		rows, err := ldb.GetRewardPoolLikelihoods(previousState.Epoch, txn)
		if err != nil {
			return fmt.Errorf("get previous reward pool likelihoods: %w", err)
		}
		for _, row := range rows {
			values, err := DecodeRewardLikelihood(row.LogWeights)
			if err != nil {
				return fmt.Errorf(
					"decode likelihood for pool %x: %w",
					row.PoolKeyHash,
					err,
				)
			}
			previous[string(row.PoolKeyHash)] = values
		}
	}
	activeSlotsCoeff := rewardRatFloat64(app.Params.ActiveSlotsCoeff)
	decentralization := rewardRatFloat64(app.Params.Decentralization)
	// The ledger keeps a likelihood for every pool in the reward snapshot's
	// pool set, a pool without delegated stake included, and ranks only
	// pools holding one when choosing the non-myopic top pools. Reward pool
	// inputs omit pools without stake and pools the round skips, so the
	// snapshot's pool rows supply the rest.
	snapshotPools, err := e.ledgerDB().GetPoolStakeSnapshotsByEpoch(
		app.Epochs.Snapshot,
		models.PoolStakeSnapshotTypeMark,
		txn,
	)
	if err != nil {
		return fmt.Errorf("get reward snapshot pools: %w", err)
	}
	blockCounts, countsKnown, err := e.rewardLikelihoodBlockCounts(
		app,
		epoch,
		snapshotPools,
		txn,
	)
	if err != nil {
		return err
	}
	if !countsKnown {
		snapshotPools = nil
	}
	rows := make(
		[]*models.RewardPoolLikelihood,
		0,
		max(len(app.LikelihoodPoolInputs), len(snapshotPools)),
	)
	seen := make(map[string]struct{}, cap(rows))
	addPool := func(poolKeyHash []byte, stake uint64) error {
		if _, ok := seen[string(poolKeyHash)]; ok {
			return nil
		}
		seen[string(poolKeyHash)] = struct{}{}
		relativeStake := 0.0
		if app.TotalCirculation != 0 {
			relativeStake = float64(stake) / float64(app.TotalCirculation)
		}
		probability := RewardLeaderProbability(
			activeSlotsCoeff,
			relativeStake,
			decentralization,
		)
		blocks := blockCounts[string(poolKeyHash)]
		if blocks > app.Params.EpochLength {
			return fmt.Errorf(
				"reward likelihood for pool %x: %d blocks exceed %d epoch slots",
				poolKeyHash,
				blocks,
				app.Params.EpochLength,
			)
		}
		current := RewardPoolLikelihood(
			blocks,
			app.Params.EpochLength,
			probability,
		)
		old := previous[string(poolKeyHash)]
		if old == nil {
			old = make([]float32, RewardLikelihoodSampleCount)
		}
		combined, err := CombineRewardLikelihood(old, current)
		if err != nil {
			return err
		}
		encoded, err := EncodeRewardLikelihood(combined)
		if err != nil {
			return err
		}
		estimate, err := RewardPerformanceEstimate(combined)
		if err != nil {
			return err
		}
		rows = append(rows, &models.RewardPoolLikelihood{
			Epoch:               epoch,
			PoolKeyHash:         poolKeyHash,
			LogWeights:          encoded,
			PerformanceEstimate: estimate,
		})
		return nil
	}
	for _, pool := range app.LikelihoodPoolInputs {
		if pool == nil {
			continue
		}
		if err := addPool(pool.PoolKeyHash, uint64(pool.DelegatedStake)); err != nil {
			return err
		}
	}
	for _, pool := range snapshotPools {
		if pool == nil {
			continue
		}
		if err := addPool(pool.PoolKeyHash, uint64(pool.TotalStake)); err != nil {
			return err
		}
	}
	state := &models.RewardLikelihoodState{
		Epoch:        epoch,
		RewardPot:    types.Uint64(app.AvailableRewards),
		CapturedSlot: app.Pots.CapturedSlot,
		BoundarySlot: boundarySlot,
		Complete: RewardLikelihoodHistoryComplete(
			previousState,
			epoch,
			app.Epochs,
		),
	}
	if err := ldb.SaveRewardLikelihoodState(state, rows, txn); err != nil {
		return fmt.Errorf("save reward likelihood state: %w", err)
	}
	return nil
}

// rewardLikelihoodBlockCounts returns the performance epoch's block counts for
// every pool the likelihood save covers. The reward round loads counts only
// for its reward pool inputs, but a snapshot pool without one is not
// necessarily unstaked or idle: the round also skips a staked pool whose
// registration data is incomplete, and that pool's blocks still count toward
// its likelihood. known is false when the host holds no counts for the
// performance epoch, so a pool without a reward input cannot be given a
// likelihood: reading its count as zero would record a wrong one.
func (e *Engine) rewardLikelihoodBlockCounts(
	app *StakeRewardApplication,
	epoch uint64,
	snapshotPools []*models.PoolStakeSnapshot,
	txn ledgerdb.Txn,
) (counts map[string]uint64, known bool, err error) {
	// The rounds applied at epochs 0 and 1 count no blocks: the update
	// calculated during epoch 0 reads genesis's empty previous-epoch counts.
	if epoch <= 1 {
		return app.LikelihoodBlockCounts, true, nil
	}
	inputs := make(map[string]struct{}, len(app.LikelihoodPoolInputs))
	for _, pool := range app.LikelihoodPoolInputs {
		if pool != nil {
			inputs[string(pool.PoolKeyHash)] = struct{}{}
		}
	}
	var missing []*models.RewardPoolInput
	for _, pool := range snapshotPools {
		if pool == nil {
			continue
		}
		if _, ok := inputs[string(pool.PoolKeyHash)]; ok {
			continue
		}
		missing = append(
			missing,
			&models.RewardPoolInput{PoolKeyHash: pool.PoolKeyHash},
		)
	}
	if len(missing) == 0 {
		return app.LikelihoodBlockCounts, true, nil
	}
	extra, _, known, err := e.RewardBlockCounts(
		e.ledgerDB(),
		txn,
		app.Epochs.Performance,
		missing,
	)
	if err != nil {
		return nil, false, fmt.Errorf(
			"get reward snapshot pool block counts: %w",
			err,
		)
	}
	if !known {
		return app.LikelihoodBlockCounts, false, nil
	}
	counts = make(
		map[string]uint64,
		len(app.LikelihoodBlockCounts)+len(extra),
	)
	maps.Copy(counts, app.LikelihoodBlockCounts)
	maps.Copy(counts, extra)
	return counts, true, nil
}
