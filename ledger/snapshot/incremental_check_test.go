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

package snapshot

import (
	"context"
	"fmt"
	"maps"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
)

type storedStakeInput struct {
	pool       string
	stake      uint64
	registered bool
}

// verifyIncrementalDistribution compares an incremental snap-point read with
// the read of every credential taken in the same transaction: the pool totals
// and, once the changes are applied to the stored set it was measured against,
// the stake inputs. It returns the read of every credential.
func (m *Manager) verifyIncrementalDistribution(
	ctx context.Context,
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	got *StakeDistribution,
) (*StakeDistribution, error) {
	want, err := NewCalculator(m.db, m.logger).calculateStakeDistributionForEraInTxn(
		ctx, txn, evt.SnapshotSlot, evt.BoundarySlot, m.expiryEpoch(evt.NewEpoch), evt.IncomingEraID,
	)
	if err != nil {
		return nil, fmt.Errorf("check incremental stake capture: %w", err)
	}
	if !maps.Equal(got.PoolStakes, want.PoolStakes) ||
		!maps.Equal(got.DelegatorCount, want.DelegatorCount) ||
		got.TotalStake != want.TotalStake ||
		got.TotalActiveStake != want.TotalActiveStake ||
		got.TotalPools != want.TotalPools {
		return nil, fmt.Errorf(
			"incremental stake capture totals differ: pools %v/%v delegators %v/%v total %d/%d active %d/%d",
			got.PoolStakes, want.PoolStakes,
			got.DelegatorCount, want.DelegatorCount,
			got.TotalStake, want.TotalStake,
			got.TotalActiveStake, want.TotalActiveStake,
		)
	}
	rows, err := m.db.GetRewardStakeInputs(got.Incremental.BaseEpoch, txn)
	if err != nil {
		return nil, fmt.Errorf("check incremental stake capture: %w", err)
	}
	set := make(map[string]storedStakeInput, len(rows))
	for _, row := range rows {
		set[models.NewStakeCredentialRef(row.CredentialTag, row.StakingKey).MapKey()] = storedStakeInput{
			pool: string(row.PoolKeyHash), stake: uint64(row.Stake), registered: row.Registered,
		}
	}
	for _, ref := range got.Incremental.Candidates {
		delete(set, ref.MapKey())
	}
	for _, input := range got.StakeInputs {
		set[models.NewStakeCredentialRef(input.CredentialTag, input.StakingKey).MapKey()] = storedStakeInput{
			pool: string(input.PoolKeyHash), stake: input.Stake, registered: input.Registered,
		}
	}
	full := make(map[string]storedStakeInput, len(want.StakeInputs))
	for _, input := range want.StakeInputs {
		full[models.NewStakeCredentialRef(input.CredentialTag, input.StakingKey).MapKey()] = storedStakeInput{
			pool: string(input.PoolKeyHash), stake: input.Stake, registered: input.Registered,
		}
	}
	if !maps.Equal(set, full) {
		for key, value := range full {
			if set[key] != value {
				return nil, fmt.Errorf(
					"incremental stake inputs differ for credential %x: got %+v want %+v",
					key, set[key], value,
				)
			}
		}
		for key, value := range set {
			if _, ok := full[key]; !ok {
				return nil, fmt.Errorf(
					"incremental stake inputs hold credential %x the full read lacks: %+v",
					key, value,
				)
			}
		}
	}
	return want, nil
}

type storedRewardInput struct {
	pool       string
	stake      uint64
	owner      bool
	registered bool
}

type storedPoolInput struct {
	delegated  uint64
	owner      uint64
	delegators uint64
}

// verifyStoredBoundarySet compares the stake inputs and pool inputs stored
// for the boundary with those the read of every credential produces.
func (m *Manager) verifyStoredBoundarySet(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	full *StakeDistribution,
) error {
	bundle, err := m.buildRewardStateInputs(
		evt.NewEpoch, "mark", full, evt, m.db, txn,
	)
	if err != nil {
		return fmt.Errorf("check stored stake capture: %w", err)
	}
	if bundle == nil {
		return nil
	}
	stored, err := m.db.GetRewardStakeInputs(evt.NewEpoch, txn)
	if err != nil {
		return fmt.Errorf("check stored stake capture: %w", err)
	}
	key := func(row *models.RewardStakeInput) string {
		return models.NewStakeCredentialRef(row.CredentialTag, row.StakingKey).MapKey()
	}
	value := func(row *models.RewardStakeInput) storedRewardInput {
		return storedRewardInput{
			pool: string(row.PoolKeyHash), stake: uint64(row.Stake),
			owner: row.Owner, registered: row.Registered,
		}
	}
	have := make(map[string]storedRewardInput, len(stored))
	for _, row := range stored {
		have[key(row)] = value(row)
	}
	want := make(map[string]storedRewardInput, len(bundle.stakeInputs))
	for _, row := range bundle.stakeInputs {
		want[key(row)] = value(row)
	}
	for k, v := range want {
		if have[k] != v {
			return fmt.Errorf(
				"stored stake input differs for credential %x: got %+v want %+v",
				k, have[k], v,
			)
		}
	}
	for k, v := range have {
		if _, ok := want[k]; !ok {
			return fmt.Errorf("stored stake input %x is not in the full set: %+v", k, v)
		}
	}
	pools, err := m.db.GetRewardPoolInputs(evt.NewEpoch, txn)
	if err != nil {
		return fmt.Errorf("check stored stake capture: %w", err)
	}
	poolHave := make(map[string]storedPoolInput, len(pools))
	for _, input := range pools {
		poolHave[string(input.PoolKeyHash)] = storedPoolInput{
			uint64(input.DelegatedStake), uint64(input.OwnerStake), input.DelegatorCount,
		}
	}
	for _, input := range bundle.poolInputs {
		w := storedPoolInput{
			uint64(input.DelegatedStake), uint64(input.OwnerStake), input.DelegatorCount,
		}
		if poolHave[string(input.PoolKeyHash)] != w {
			return fmt.Errorf(
				"stored pool input differs for pool %x: got %+v want %+v",
				input.PoolKeyHash, poolHave[string(input.PoolKeyHash)], w,
			)
		}
	}
	if len(pools) != len(bundle.poolInputs) {
		return fmt.Errorf(
			"stored %d pool inputs, the full set has %d", len(pools), len(bundle.poolInputs),
		)
	}
	return nil
}
