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

package nodeadapter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// StakePools composes the ledger queries Ogmios composes for the request, so
// the same pools come back with the same parameters and stake.
func (s *ogmiosLedgerState) StakePools(
	ctx context.Context,
	request ogmios.StakePoolsRequest,
) ([]ogmios.StakePool, error) {
	era, err := s.shelleyEra(ctx)
	if err != nil {
		return nil, err
	}
	if request.IncludeStake && era < eras.ConwayEraDesc.Id {
		return nil, ogmios.ErrLedgerUnavailableInEra
	}
	// A filter naming no pool selects none. The ledger reads an empty pool
	// set as every pool, so it is not asked.
	if request.Filter && len(request.IDs) == 0 {
		return []ogmios.StakePool{}, nil
	}
	ids := request.IDs
	if !request.Filter {
		if ids, err = s.registeredPools(ctx, era); err != nil {
			return nil, err
		}
	}
	params, err := s.stakePoolParameters(ctx, era, ids)
	if err != nil {
		return nil, err
	}
	if !request.IncludeStake {
		pools := make([]ogmios.StakePool, 0, len(params))
		for id, p := range params {
			pools = append(pools, ogmios.StakePool{ID: id, Parameters: p})
		}
		return sortedStakePools(pools), nil
	}
	// Listing every pool asks the distribution for no pool in particular,
	// which the ledger reads as every pool, as it does a filter that names
	// none.
	distrIDs := ids
	if !request.Filter {
		distrIDs = nil
	}
	distr, err := s.stakePoolStake(ctx, era, distrIDs)
	if err != nil {
		return nil, err
	}
	// A pool with stake and no registration is listed with its stake alone,
	// and a registered pool nobody delegates to with zero stake.
	pools := make([]ogmios.StakePool, 0, len(params)+len(distr))
	for id, p := range params {
		stake := distr[id]
		pools = append(
			pools, ogmios.StakePool{ID: id, Parameters: p, Stake: &stake},
		)
	}
	for id, stake := range distr {
		if _, ok := params[id]; ok {
			continue
		}
		pools = append(pools, ogmios.StakePool{ID: id, Stake: &stake})
	}
	return sortedStakePools(pools), nil
}

func sortedStakePools(pools []ogmios.StakePool) []ogmios.StakePool {
	slices.SortFunc(pools, func(a, b ogmios.StakePool) int {
		return bytes.Compare(a.ID[:], b.ID[:])
	})
	return pools
}

// poolIDSet is the set a pool query carries, sorted and without duplicates as
// the ledger takes it.
func poolIDSet(ids []lcommon.Blake2b224) cbor.SetType[lcommon.PoolId] {
	sorted := slices.Clone(ids)
	slices.SortFunc(sorted, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	sorted = slices.Compact(sorted)
	members := make([]lcommon.PoolId, 0, len(sorted))
	for _, id := range sorted {
		members = append(members, lcommon.PoolId(id))
	}
	return cbor.NewSetType(members, false)
}

func (s *ogmiosLedgerState) registeredPools(
	ctx context.Context,
	era uint,
) ([]lcommon.Blake2b224, error) {
	reply, err := s.shelleyQueryInEra(
		ctx, era, &olocalstatequery.ShelleyStakePoolsQuery{},
	)
	if err != nil {
		return nil, err
	}
	var ids cbor.SetType[lcommon.PoolId]
	if err := reencode(reply, &ids); err != nil {
		return nil, fmt.Errorf("decode stake pools: %w", err)
	}
	ret := make([]lcommon.Blake2b224, 0, len(ids.Items()))
	for _, id := range ids.Items() {
		ret = append(ret, lcommon.Blake2b224(id))
	}
	return ret, nil
}

func (s *ogmiosLedgerState) stakePoolParameters(
	ctx context.Context,
	era uint,
	ids []lcommon.Blake2b224,
) (map[lcommon.Blake2b224]*ogmios.StakePoolParameters, error) {
	reply, err := s.shelleyQueryInEra(
		ctx, era,
		&olocalstatequery.ShelleyStakePoolParamsQuery{PoolIds: poolIDSet(ids)},
	)
	if err != nil {
		return nil, err
	}
	withoutBLS, err := dropPoolBLSKeys(reply)
	if err != nil {
		return nil, fmt.Errorf("decode stake pool parameters: %w", err)
	}
	// The result type reads the pools from inside the one-element wrapper
	// the ledger put around them, so it is handed the wrapper back.
	var result olocalstatequery.StakePoolParamsResult
	if err := reencode([]any{withoutBLS}, &result); err != nil {
		return nil, fmt.Errorf("decode stake pool parameters: %w", err)
	}
	ret := make(
		map[lcommon.Blake2b224]*ogmios.StakePoolParameters,
		len(result.Results),
	)
	for id, p := range result.Results {
		if p.Margin == nil || p.Margin.Rat == nil {
			return nil, fmt.Errorf("stake pool %s has no margin", id)
		}
		params := &ogmios.StakePoolParameters{
			VRF:           p.VrfKeyHash,
			Pledge:        uint64(p.Pledge),
			Cost:          uint64(p.FixedCost),
			Margin:        new(big.Rat).Set(p.Margin.Rat),
			RewardAccount: p.RewardAccount.String(),
			Owners:        slices.Clone(p.PoolOwners),
			Relays:        slices.Clone(p.Relays),
		}
		if p.PoolMetadata != nil {
			params.Metadata = &ogmios.StakePoolMetadata{
				URL:  p.PoolMetadata.Url,
				Hash: slices.Clone(p.PoolMetadata.MetadataHash[:]),
			}
		}
		ret[lcommon.Blake2b224(id)] = params
	}
	return ret, nil
}

// stakePoolStake is the stake each pool holds, as GetSPOStakeDistr reads it;
// no ids means every pool.
func (s *ogmiosLedgerState) stakePoolStake(
	ctx context.Context,
	era uint,
	ids []lcommon.Blake2b224,
) (map[lcommon.Blake2b224]uint64, error) {
	reply, err := s.shelleyQueryInEra(
		ctx, era,
		&olocalstatequery.ShelleySPOStakeDistrQuery{PoolIds: poolIDSet(ids)},
	)
	if err != nil {
		return nil, err
	}
	var distr map[lcommon.Blake2b224]uint64
	if err := reencode(reply, &distr); err != nil {
		return nil, fmt.Errorf("decode stake pool distribution: %w", err)
	}
	return distr, nil
}

func (s *ogmiosLedgerState) StakePoolsPerformances(
	ctx context.Context,
) (ogmios.StakePoolsPerformances, error) {
	reply, err := s.shelleyQuery(
		ctx, &olocalstatequery.ShelleyRewardInfoPoolsQuery{},
	)
	if err != nil {
		return ogmios.StakePoolsPerformances{}, err
	}
	var info struct {
		cbor.StructAsArray
		Params olocalstatequery.RewardParams
		Pools  map[lcommon.Blake2b224]olocalstatequery.RewardInfoPool
	}
	if err := reencode(reply, &info); err != nil {
		return ogmios.StakePoolsPerformances{}, fmt.Errorf(
			"decode reward info pools: %w", err,
		)
	}
	if info.Params.A0 == nil || info.Params.A0.Rat == nil {
		return ogmios.StakePoolsPerformances{}, errors.New(
			"reward parameters have no pledge influence",
		)
	}
	ret := ogmios.StakePoolsPerformances{
		DesiredNumberOfStakePools: info.Params.NOpt,
		PledgeInfluence:           new(big.Rat).Set(info.Params.A0.Rat),
		TotalRewards:              info.Params.RPot,
		TotalStake:                info.Params.TotalStake,
		Pools: make(
			[]ogmios.StakePoolPerformance,
			0,
			len(info.Pools),
		),
	}
	for _, id := range slices.SortedFunc(
		maps.Keys(info.Pools),
		func(a, b lcommon.Blake2b224) int { return bytes.Compare(a[:], b[:]) },
	) {
		pool := info.Pools[id]
		if pool.Margin == nil || pool.Margin.Rat == nil {
			return ogmios.StakePoolsPerformances{}, fmt.Errorf(
				"stake pool %s has no margin", lcommon.PoolId(id),
			)
		}
		ret.Pools = append(ret.Pools, ogmios.StakePoolPerformance{
			ID:                     id,
			Stake:                  pool.Stake,
			OwnerStake:             pool.OwnerStake,
			Pledge:                 pool.OwnerPledge,
			Cost:                   pool.Cost,
			Margin:                 new(big.Rat).Set(pool.Margin.Rat),
			ApproximatePerformance: pool.PerformanceEstimate,
		})
	}
	return ret, nil
}

func (s *ogmiosLedgerState) OperationalCertificates(
	ctx context.Context,
) (map[lcommon.Blake2b224]uint64, error) {
	reply, err := s.shelleyQuery(
		ctx, &olocalstatequery.ShelleyDebugChainDepStateQuery{},
	)
	if err != nil {
		return nil, err
	}
	encoded, err := cbor.Encode(reply)
	if err != nil {
		return nil, fmt.Errorf("encode chain-dependent state: %w", err)
	}
	var state olocalstatequery.DebugChainDepStateResult
	if err := state.UnmarshalCBOR(encoded); err != nil {
		return nil, fmt.Errorf("decode chain-dependent state: %w", err)
	}
	return maps.Clone(state.OpCertCounters), nil
}

// reencode reads a reply the ledger built for the wire into out, the way a
// client reads it.
// dropPoolBLSKeys removes the BLS key a pool registration carries from
// protocol version 12, the third of the ten fields the ledger then writes, so
// every record has the nine fields the result type reads. Ogmios reports no
// BLS key.
func dropPoolBLSKeys(reply any) (cbor.RawMessage, error) {
	var pools map[lcommon.PoolId]cbor.RawMessage
	if err := reencode(reply, &pools); err != nil {
		return nil, err
	}
	for id, raw := range pools {
		var fields []cbor.RawMessage
		if _, err := cbor.Decode(raw, &fields); err != nil {
			return nil, err
		}
		if len(fields) != 10 {
			continue
		}
		trimmed, err := cbor.Encode(slices.Delete(fields, 2, 3))
		if err != nil {
			return nil, err
		}
		pools[id] = trimmed
	}
	encoded, err := cbor.Encode(pools)
	if err != nil {
		return nil, err
	}
	return cbor.RawMessage(encoded), nil
}

func reencode(reply any, out any) error {
	encoded, err := cbor.Encode(reply)
	if err != nil {
		return err
	}
	_, err = cbor.Decode(encoded, out)
	return err
}
