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
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// wirePoolParams is one pool's parameters as GetStakePoolParams writes them.
type wirePoolParams struct {
	cbor.StructAsArray
	Operator      lcommon.Blake2b224
	VrfKeyHash    lcommon.Blake2b256
	Pledge        uint64
	Cost          uint64
	Margin        cbor.Rat
	RewardAccount lcommon.Address
	Owners        cbor.SetType[lcommon.Blake2b224]
	Relays        []lcommon.PoolRelay
	Metadata      *lcommon.PoolMetadata
}

type ogmiosPoolFixture struct {
	params        map[lcommon.PoolId]wirePoolParams
	rewardAccount lcommon.Address
	owner         lcommon.Blake2b224
	host          string
}

func newOgmiosPoolFixture(
	t *testing.T,
	ids ...lcommon.Blake2b224,
) ogmiosPoolFixture {
	t.Helper()
	f := ogmiosPoolFixture{
		params: map[lcommon.PoolId]wirePoolParams{},
		owner:  lcommon.Blake2b224{0x99},
		host:   "relay.example",
	}
	account, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet, nil,
		f.owner[:],
	)
	require.NoError(t, err)
	f.rewardAccount = account
	for i, id := range ids {
		f.params[lcommon.PoolId(id)] = wirePoolParams{
			Operator:      id,
			VrfKeyHash:    lcommon.Blake2b256{0xaa},
			Pledge:        uint64(100 + i),
			Cost:          uint64(340 + i),
			Margin:        cbor.Rat{Rat: big.NewRat(1, int64(50+i))},
			RewardAccount: account,
			Owners:        cbor.NewSetType([]lcommon.Blake2b224{f.owner}, true),
			Relays: []lcommon.PoolRelay{{
				Type: lcommon.PoolRelayTypeMultiHostName, Hostname: &f.host,
			}},
			Metadata: &lcommon.PoolMetadata{
				Url: "https://example.com", Hash: lcommon.PoolMetadataHash{0xde},
			},
		}
	}
	return f
}

func (f ogmiosPoolFixture) want(
	id lcommon.Blake2b224,
	i int,
) *ogmios.StakePoolParameters {
	return &ogmios.StakePoolParameters{
		VRF:           lcommon.Blake2b256{0xaa},
		Pledge:        uint64(100 + i),
		Cost:          uint64(340 + i),
		Margin:        big.NewRat(1, int64(50+i)),
		RewardAccount: f.rewardAccount.String(),
		Owners:        []lcommon.Blake2b224{f.owner},
		Relays: []lcommon.PoolRelay{{
			Type: lcommon.PoolRelayTypeMultiHostName, Hostname: &f.host,
		}},
		Metadata: &ogmios.StakePoolMetadata{
			URL:  "https://example.com",
			Hash: []byte{0xde},
		},
	}
}

func poolDistr(t *testing.T, distr map[lcommon.PoolId]uint64) []any {
	t.Helper()
	encoded, err := cbor.Encode(distr)
	require.NoError(t, err)
	return []any{cbor.RawMessage(encoded)}
}

func askedPoolIDs(
	t *testing.T,
	backend *ogmiosTestBackend,
	name string,
) [][]lcommon.PoolId {
	t.Helper()
	var ret [][]lcommon.PoolId
	for _, query := range backend.view(0).asked {
		if ogmiosQueryName(query) != name {
			continue
		}
		inner := query.(*olocalstatequery.BlockQuery).
			Query.(*olocalstatequery.ShelleyQuery).Query
		switch q := inner.(type) {
		case *olocalstatequery.ShelleyStakePoolParamsQuery:
			ret = append(ret, q.PoolIds.Items())
		case *olocalstatequery.ShelleySPOStakeDistrQuery:
			ret = append(ret, q.PoolIds.Items())
		}
	}
	return ret
}

func TestOgmiosStakePoolsListEveryRegisteredPool(t *testing.T) {
	t.Parallel()
	a, b := lcommon.Blake2b224{1}, lcommon.Blake2b224{2}
	f := newOgmiosPoolFixture(t, a, b)
	state, backend := acquireTip(t, map[string]any{
		"era": eras.BabbageEraDesc.Id,
		"stakepools": []any{cbor.NewSetType(
			[]lcommon.PoolId{lcommon.PoolId(b), lcommon.PoolId(a)}, true,
		)},
		"poolparams": []any{f.params},
	})
	got, err := state.StakePools(t.Context(), ogmios.StakePoolsRequest{})
	require.NoError(t, err)
	require.Equal(t, []ogmios.StakePool{
		{ID: a, Parameters: f.want(a, 0)},
		{ID: b, Parameters: f.want(b, 1)},
	}, got)
	require.Equal(
		t,
		[][]lcommon.PoolId{{lcommon.PoolId(a), lcommon.PoolId(b)}},
		askedPoolIDs(t, backend, "poolparams"),
		"the parameters of every registered pool, sorted",
	)
}

func TestOgmiosStakePoolsMergeStakeAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	both, paramsOnly, stakeOnly :=
		lcommon.Blake2b224{1}, lcommon.Blake2b224{2}, lcommon.Blake2b224{3}
	f := newOgmiosPoolFixture(t, both, paramsOnly)
	state, backend := acquireTip(t, map[string]any{
		"era":        eras.ConwayEraDesc.Id,
		"poolparams": []any{f.params},
		"spodistr": poolDistr(t, map[lcommon.PoolId]uint64{
			lcommon.PoolId(both):      7,
			lcommon.PoolId(stakeOnly): 9,
		}),
	})
	got, err := state.StakePools(t.Context(), ogmios.StakePoolsRequest{
		Filter:       true,
		IDs:          []lcommon.Blake2b224{stakeOnly, both, paramsOnly, both},
		IncludeStake: true,
	})
	require.NoError(t, err)
	seven, zero, nine := uint64(7), uint64(0), uint64(9)
	// A registered pool without stake reports zero, and stake without a
	// registration is listed with no parameters.
	require.Equal(t, []ogmios.StakePool{
		{ID: both, Parameters: f.want(both, 0), Stake: &seven},
		{ID: paramsOnly, Parameters: f.want(paramsOnly, 1), Stake: &zero},
		{ID: stakeOnly, Stake: &nine},
	}, got)
	asked := []lcommon.PoolId{
		lcommon.PoolId(both), lcommon.PoolId(paramsOnly),
		lcommon.PoolId(stakeOnly),
	}
	require.Equal(
		t, [][]lcommon.PoolId{asked}, askedPoolIDs(t, backend, "poolparams"),
	)
	require.Equal(
		t, [][]lcommon.PoolId{asked}, askedPoolIDs(t, backend, "spodistr"),
	)
}

func TestOgmiosStakePoolsWithStakeAskTheWholeDistribution(t *testing.T) {
	t.Parallel()
	a := lcommon.Blake2b224{1}
	f := newOgmiosPoolFixture(t, a)
	state, backend := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"stakepools": []any{
			cbor.NewSetType([]lcommon.PoolId{lcommon.PoolId(a)}, true),
		},
		"poolparams": []any{f.params},
		"spodistr":   poolDistr(t, map[lcommon.PoolId]uint64{}),
	})
	_, err := state.StakePools(
		t.Context(), ogmios.StakePoolsRequest{IncludeStake: true},
	)
	require.NoError(t, err)
	require.Equal(
		t, [][]lcommon.PoolId{{}}, askedPoolIDs(t, backend, "spodistr"),
		"no pool named, which the ledger reads as every pool",
	)
}

func TestOgmiosStakePoolStakeIsUnavailableBeforeConway(t *testing.T) {
	t.Parallel()
	state, backend := acquireTip(t, map[string]any{
		"era": eras.BabbageEraDesc.Id,
	})
	_, err := state.StakePools(
		t.Context(), ogmios.StakePoolsRequest{IncludeStake: true},
	)
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	for _, asked := range backend.view(0).asked {
		require.Contains(
			t, []string{"era", "point"}, ogmiosQueryName(asked),
			"nothing was asked of the ledger",
		)
	}
}

func TestOgmiosStakePoolQueriesAreUnavailableInByron(t *testing.T) {
	t.Parallel()
	state, _ := acquireTip(t, map[string]any{"era": eras.ByronEraDesc.Id})
	_, err := state.StakePools(t.Context(), ogmios.StakePoolsRequest{})
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	_, err = state.StakePoolsPerformances(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	_, err = state.OperationalCertificates(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
}

func TestOgmiosStakePoolsPerformancesTakeEachPoolsTerms(t *testing.T) {
	t.Parallel()
	a, b := lcommon.Blake2b224{1}, lcommon.Blake2b224{2}
	state, _ := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		// The ledger writes the reward parameters and the pools as a pair
		// inside the one-element wrapper every reply has.
		"rewardinfo": []any{[]any{
			olocalstatequery.RewardParams{
				NOpt: 500, A0: rat(3, 10), RPot: 11, TotalStake: 12,
			},
			map[lcommon.Blake2b224]olocalstatequery.RewardInfoPool{
				b: {
					Stake: 1, OwnerPledge: 2, OwnerStake: 3, Cost: 4,
					Margin: rat(1, 5), PerformanceEstimate: 0.25,
				},
				a: {
					Stake: 5, OwnerPledge: 6, OwnerStake: 7, Cost: 8,
					Margin: rat(1, 9), PerformanceEstimate: 1,
				},
			},
		}},
	})
	got, err := state.StakePoolsPerformances(t.Context())
	require.NoError(t, err)
	require.Equal(t, ogmios.StakePoolsPerformances{
		DesiredNumberOfStakePools: 500,
		PledgeInfluence:           big.NewRat(3, 10),
		TotalRewards:              11,
		TotalStake:                12,
		Pools: []ogmios.StakePoolPerformance{
			{
				ID: a, Stake: 5, OwnerStake: 7, Pledge: 6, Cost: 8,
				Margin: big.NewRat(1, 9), ApproximatePerformance: 1,
			},
			{
				ID: b, Stake: 1, OwnerStake: 3, Pledge: 2, Cost: 4,
				Margin: big.NewRat(1, 5), ApproximatePerformance: 0.25,
			},
		},
	}, got)
}

func TestOgmiosStakePoolsFilterNamingNoPoolSelectsNone(t *testing.T) {
	t.Parallel()
	pool := lcommon.Blake2b224{1}
	f := newOgmiosPoolFixture(t, pool)
	for _, includeStake := range []bool{false, true} {
		state, backend := acquireTip(t, map[string]any{
			"era":        eras.ConwayEraDesc.Id,
			"poolparams": []any{f.params},
			"spodistr": poolDistr(t, map[lcommon.PoolId]uint64{
				lcommon.PoolId(pool): 7,
			}),
		})
		got, err := state.StakePools(t.Context(), ogmios.StakePoolsRequest{
			Filter: true, IncludeStake: includeStake,
		})
		require.NoError(t, err)
		require.Empty(t, got)
		require.Empty(t, askedPoolIDs(t, backend, "poolparams"))
		require.Empty(t, askedPoolIDs(t, backend, "spodistr"))
	}
}

// wireBLSPoolParams is a registration as the ledger writes it from protocol
// version 12 when the pool has a BLS key: the key is the third field.
type wireBLSPoolParams struct {
	cbor.StructAsArray
	Operator      lcommon.Blake2b224
	VrfKeyHash    lcommon.Blake2b256
	BlsKey        lcommon.LeiosKey
	Pledge        uint64
	Cost          uint64
	Margin        cbor.Rat
	RewardAccount lcommon.Address
	Owners        cbor.SetType[lcommon.Blake2b224]
	Relays        []lcommon.PoolRelay
	Metadata      *lcommon.PoolMetadata
}

func TestOgmiosStakePoolsReadRegistrationsCarryingABLSKey(t *testing.T) {
	t.Parallel()
	plain, bls := lcommon.Blake2b224{1}, lcommon.Blake2b224{2}
	f := newOgmiosPoolFixture(t, plain, bls)
	p := f.params[lcommon.PoolId(bls)]
	params := map[lcommon.PoolId]any{
		lcommon.PoolId(plain): f.params[lcommon.PoolId(plain)],
		lcommon.PoolId(bls): wireBLSPoolParams{
			Operator: p.Operator, VrfKeyHash: p.VrfKeyHash,
			BlsKey: lcommon.LeiosKey{
				PublicKey:       make([]byte, 96),
				PossessionProof: make([]byte, 48),
			},
			Pledge: p.Pledge, Cost: p.Cost, Margin: p.Margin,
			RewardAccount: p.RewardAccount, Owners: p.Owners,
			Relays: p.Relays, Metadata: p.Metadata,
		},
	}
	state, _ := acquireTip(t, map[string]any{
		"era":        eras.DijkstraEraDesc.Id,
		"poolparams": []any{params},
	})
	got, err := state.StakePools(t.Context(), ogmios.StakePoolsRequest{
		Filter: true, IDs: []lcommon.Blake2b224{plain, bls},
	})
	require.NoError(t, err)
	require.Equal(t, []ogmios.StakePool{
		{ID: plain, Parameters: f.want(plain, 0)},
		{ID: bls, Parameters: f.want(bls, 1)},
	}, got)
}
