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
	"context"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// rewardRoundParameters seeds a reward round whose performance epoch is
// epoch 2 and calculation epoch is epoch 3, with the given eras and enacted
// Dijkstra parameters, and returns the reward parameters the engine derives
// with the operator minPoolMargin set to configured basis points.
func rewardRoundParameters(
	t *testing.T,
	configured uint,
	performanceEra, calculationEra uint,
	performanceMajor uint,
) rewards.Parameters {
	t.Helper()
	ls, db := newRewardCalculationTestLedger(t)
	ls.activeEras = append(
		append([]eras.EraDesc(nil), eras.Eras...),
		eras.DijkstraEraDesc,
	)
	ls.config.MinPoolMargin = configured

	conwayParams := mockledger.NewMockConwayProtocolParams()
	conwayParams.NOpt = 10
	conwayParams.A0 = rewardCalcRat(1, 2)
	conwayParams.Rho = rewardCalcRat(1, 100)
	conwayParams.Tau = rewardCalcRat(0, 1)
	conwayParams.MinPoolCost = 170_000_000
	conwayParams.ProtocolVersion = lcommon.ProtocolParametersProtocolVersion{
		Major: performanceMajor,
	}
	encode := func(eraID uint) []byte {
		var raw []byte
		var err error
		if eraID >= eras.DijkstraEraDesc.Id {
			raw, err = cbor.Encode(&dijkstra.DijkstraProtocolParameters{
				ConwayProtocolParameters:  conwayParams,
				RefScriptCostMultiplier:   rewardCalcRat(1, 1),
				MinPoolMargin:             rewardCalcRat(1, 100),
				LeiosQuorumStakeThreshold: rewardCalcRat(1, 2),
				CommitteeStakeCoverage:    rewardCalcRat(1, 2),
				QuorumStakeThreshold:      rewardCalcRat(1, 2),
			})
		} else {
			raw, err = cbor.Encode(&conwayParams)
		}
		require.NoError(t, err)
		return raw
	}
	performanceCBOR := encode(performanceEra)
	calculationCBOR := encode(calculationEra)
	require.NoError(t, seedDB(t, db).SetEpoch(100, 2, nil, nil, nil, nil, performanceEra, 1, 100, nil))
	require.NoError(t, seedDB(t, db).SetEpoch(200, 3, nil, nil, nil, nil, calculationEra, 1, 1_000, nil))
	require.NoError(t, seedDB(t, db).SetPParams(performanceCBOR, 100, 2, performanceEra, nil))
	require.NoError(t, seedDB(t, db).SetPParams(calculationCBOR, 200, 3, calculationEra, nil))

	txn := db.Transaction(context.Background(), false)
	defer func() { _ = txn.Rollback() }()
	_, params, err := ls.engine().RewardParameters(
		t.Context(),
		txn, 2, 3, &models.RewardAdaPots{Reserves: 100_000_000},
	)
	require.NoError(t, err)
	return params
}

// The reward split margin floor is the greatest of the declared margin, the
// operator-configured minPoolMargin and the enacted minimum; the enacted
// minimum cost is untouched by the configured value.
func TestRewardParametersConfiguredMinPoolMarginCombinesWithEnacted(
	t *testing.T,
) {
	t.Parallel()
	dijkstraID := eras.DijkstraEraDesc.Id

	for _, tc := range []struct {
		name           string
		configured     uint
		performanceEra uint
		calculationEra uint
		major          uint
		wantMargin     *big.Rat
		wantCost       uint64
	}{
		{"configured above enacted", 250, dijkstraID, dijkstraID, 12, big.NewRat(1, 40), 170_000_000},
		{"enacted above configured", 50, dijkstraID, dijkstraID, 12, big.NewRat(1, 100), 170_000_000},
		{"unset equals enacted only", 0, dijkstraID, dijkstraID, 12, big.NewRat(1, 100), 170_000_000},
		{"first dijkstra round applies only the configured floor", 250, eras.ConwayEraDesc.Id, dijkstraID, 9, big.NewRat(1, 40), 0},
		{"first dijkstra round unset applies nothing", 0, eras.ConwayEraDesc.Id, dijkstraID, 9, nil, 0},
		{"conway round ignores the configured floor", 250, eras.ConwayEraDesc.Id, eras.ConwayEraDesc.Id, 9, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			params := rewardRoundParameters(
				t, tc.configured, tc.performanceEra, tc.calculationEra, tc.major,
			)
			if tc.wantMargin == nil {
				require.Nil(t, params.MinPoolMargin)
			} else {
				require.NotNil(t, params.MinPoolMargin)
				require.Zero(
					t,
					tc.wantMargin.Cmp(params.MinPoolMargin),
					"margin floor %s, want %s",
					params.MinPoolMargin.RatString(), tc.wantMargin.RatString(),
				)
			}
			require.Equal(t, tc.wantCost, params.MinPoolCost)
		})
	}
}

func TestMinPoolMarginRat(t *testing.T) {
	t.Parallel()

	require.Nil(t, epochengine.MinPoolMarginRat(0))
	require.Zero(t, big.NewRat(150, 10_000).Cmp(epochengine.MinPoolMarginRat(150)))
	require.Zero(t, big.NewRat(1, 1).Cmp(epochengine.MinPoolMarginRat(10_000)))
}

// ApplyMinPoolMarginConfig raises the floor only when the value is nonzero AND
// the calculation era is Dijkstra or later, and never lowers an enacted floor.
func TestApplyMinPoolMarginConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		bp      uint
		eraID   uint
		enacted *big.Rat
		wantRat *big.Rat // nil => expect nil
	}{
		{name: "disabled zero at dijkstra", bp: 0, eraID: eras.DijkstraEraDesc.Id},
		{name: "pre-dijkstra ignored", bp: 150, eraID: eras.ConwayEraDesc.Id},
		{
			name:    "dijkstra sets rat",
			bp:      150,
			eraID:   eras.DijkstraEraDesc.Id,
			wantRat: big.NewRat(150, 10_000),
		},
		{
			name:    "post-dijkstra sets rat",
			bp:      500,
			eraID:   eras.DijkstraEraDesc.Id + 1,
			wantRat: big.NewRat(500, 10_000),
		},
		{
			name:    "configured above enacted wins",
			bp:      500,
			eraID:   eras.DijkstraEraDesc.Id,
			enacted: big.NewRat(1, 100),
			wantRat: big.NewRat(500, 10_000),
		},
		{
			name:    "enacted above configured stays",
			bp:      50,
			eraID:   eras.DijkstraEraDesc.Id,
			enacted: big.NewRat(1, 100),
			wantRat: big.NewRat(1, 100),
		},
		{
			name:    "zero keeps the enacted floor",
			bp:      0,
			eraID:   eras.DijkstraEraDesc.Id,
			enacted: big.NewRat(1, 100),
			wantRat: big.NewRat(1, 100),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			params := rewards.Parameters{ProtocolMajorVersion: 9}
			if tt.enacted != nil {
				params.MinPoolMargin = new(big.Rat).Set(tt.enacted)
			}
			epochengine.ApplyMinPoolMarginConfig(
				&params,
				epochengine.Config{MinPoolMargin: tt.bp},
				tt.eraID,
			)
			if tt.wantRat == nil {
				require.Nil(t, params.MinPoolMargin)
				return
			}
			require.NotNil(t, params.MinPoolMargin)
			require.Zero(t, tt.wantRat.Cmp(params.MinPoolMargin))
		})
	}
}

func minPoolMarginSplitCredential(fill byte) rewards.Credential {
	var hash [rewards.CredentialHashSize]byte
	for i := range hash {
		hash[i] = fill
	}
	return rewards.Credential{Hash: hash}
}

// minPoolMarginSplit runs the reward split for one pool declaring margin under
// the reward parameters built from the enacted Dijkstra minima and the
// operator-configured floor, as RewardParameters builds them.
func minPoolMarginSplit(
	t *testing.T,
	declared *big.Rat,
	enacted *big.Rat,
	configured uint,
) *rewards.Result {
	t.Helper()
	params := rewards.Parameters{
		MonetaryExpansion: big.NewRat(1, 100),
		TreasuryExpansion: big.NewRat(0, 1),
		Decentralization:  big.NewRat(0, 1),
		PledgeInfluence:   big.NewRat(1, 2),
		ActiveSlotsCoeff:  big.NewRat(1, 10),
		OptimalPoolCount:  10,
		EpochLength:       100,
		MaxLovelaceSupply: 100_010_000,
	}
	if enacted != nil {
		pp := mockledger.NewMockConwayProtocolParams()
		pp.ProtocolVersion = lcommon.ProtocolParametersProtocolVersion{Major: 12}
		// Only the margin is under test; the cost clamp stays out of the split.
		pp.MinPoolCost = 0
		epochengine.ApplyPoolMinimaPParams(
			&params,
			&dijkstra.DijkstraProtocolParameters{
				ConwayProtocolParameters: pp,
				MinPoolMargin:            &cbor.Rat{Rat: enacted},
			},
		)
	}
	epochengine.ApplyMinPoolMarginConfig(
		&params,
		epochengine.Config{MinPoolMargin: configured},
		eras.DijkstraEraDesc.Id,
	)
	owner := minPoolMarginSplitCredential(2)
	member := minPoolMarginSplitCredential(3)
	result, err := rewards.Calculate(
		rewards.Pots{Reserves: 100_000_000},
		rewards.Snapshot{
			TotalActiveStake: 1_000,
			Pools: []rewards.Pool{{
				ID:                      rewards.PoolID{1},
				RewardAccount:           minPoolMarginSplitCredential(4),
				Margin:                  declared,
				Pledge:                  100,
				Cost:                    1_000,
				DelegatedStake:          1_000,
				OwnerStake:              100,
				BlocksProduced:          10,
				TotalBlocks:             10,
				RewardAccountRegistered: true,
				RewardAccountEligible:   true,
				Owners:                  map[rewards.Credential]struct{}{owner: {}},
				Delegators: []rewards.Delegator{
					{Credential: owner, Stake: 100, Registered: true, Eligible: true},
					{Credential: member, Stake: 900, Registered: true, Eligible: true},
				},
			}},
		},
		params,
	)
	require.NoError(t, err)
	return result
}

// The split pays max(declared, configured floor, enacted minimum): a pool is
// paid exactly as if it had declared the greatest of the three.
func TestRewardSplitUsesGreatestOfDeclaredConfiguredAndEnactedMargin(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		declared   *big.Rat
		enacted    *big.Rat
		configured uint
		effective  *big.Rat
		floorBinds bool
	}{
		{"configured wins", big.NewRat(1, 200), big.NewRat(1, 100), 500, big.NewRat(5, 100), true},
		{"enacted wins", big.NewRat(1, 200), big.NewRat(2, 100), 100, big.NewRat(2, 100), true},
		{"declared wins", big.NewRat(8, 100), big.NewRat(1, 100), 500, big.NewRat(8, 100), false},
		{"configured without enacted", big.NewRat(1, 200), nil, 500, big.NewRat(5, 100), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := minPoolMarginSplit(t, tc.declared, tc.enacted, tc.configured)
			want := minPoolMarginSplit(t, tc.effective, nil, 0)
			if tc.floorBinds {
				require.NotEqual(
					t,
					minPoolMarginSplit(t, tc.declared, nil, 0).AccountRewards,
					want.AccountRewards,
					"the floor must bind for the case to prove the clamp",
				)
			}
			require.Equal(t, want.AccountRewards, got.AccountRewards)
			require.Equal(t, want.PoolRewards, got.PoolRewards)
		})
	}
}

// With the setting unset the split is exactly the enacted-parameter split.
func TestRewardSplitWithUnsetMinPoolMarginMatchesEnactedOnly(t *testing.T) {
	t.Parallel()

	declared := big.NewRat(1, 200)
	enacted := big.NewRat(1, 100)
	unset := minPoolMarginSplit(t, declared, enacted, 0)
	// The enacted minimum raises the declared margin; the result must equal a
	// pool that declared that margin outright with no floor and no minimum.
	want := minPoolMarginSplit(t, enacted, nil, 0)
	require.NotEqual(
		t,
		minPoolMarginSplit(t, declared, nil, 0).AccountRewards,
		unset.AccountRewards,
		"the enacted minimum must bind for the case to prove the split",
	)
	require.Equal(t, want.AccountRewards, unset.AccountRewards)
	require.Equal(t, want.PoolRewards, unset.PoolRewards)
}
