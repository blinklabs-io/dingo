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
	"encoding/hex"
	"encoding/json"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

func rat(num, den int64) *cbor.Rat {
	return &cbor.Rat{Rat: big.NewRat(num, den)}
}

func ratValue(num, den int64) cbor.Rat {
	return cbor.Rat{Rat: big.NewRat(num, den)}
}

func requireParametersJSON(
	t *testing.T,
	params lcommon.ProtocolParameters,
	want string,
) {
	t.Helper()
	got, err := ogmiosProtocolParameters(params)
	require.NoError(t, err)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, want, string(encoded))
}

func TestOgmiosShelleyParameters(t *testing.T) {
	t.Parallel()
	entropy := lcommon.Nonce{Type: lcommon.NonceTypeNeutral}
	want := `{"minFeeCoefficient":44,"minFeeConstant":{"ada":{"lovelace":155381}},
		"minUtxoDepositCoefficient":0,
		"minUtxoDepositConstant":{"ada":{"lovelace":1000000}},
		"maxBlockBodySize":{"bytes":65536},"maxBlockHeaderSize":{"bytes":1100},
		"maxTransactionSize":{"bytes":16384},
		"stakeCredentialDeposit":{"ada":{"lovelace":2000000}},
		"stakePoolDeposit":{"ada":{"lovelace":500000000}},
		"stakePoolRetirementEpochBound":18,"stakePoolPledgeInfluence":"3/10",
		"minStakePoolCost":{"ada":{"lovelace":340000000}},
		"desiredNumberOfStakePools":150,
		"federatedBlockProductionRatio":"1/1",
		"monetaryExpansion":"3/1000","treasuryExpansion":"1/5",
		"extraEntropy":"neutral","version":{"major":2,"minor":0}}`
	// Shelley, Allegra and Mary share one parameter set and one form.
	requireParametersJSON(t, &shelley.ShelleyProtocolParameters{
		MinFeeA: 44, MinFeeB: 155381, MaxBlockBodySize: 65536,
		MaxTxSize: 16384, MaxBlockHeaderSize: 1100, KeyDeposit: 2000000,
		PoolDeposit: 500000000, MaxEpoch: 18, NOpt: 150, A0: rat(3, 10),
		Rho: rat(3, 1000), Tau: rat(1, 5), Decentralization: rat(1, 1),
		ExtraEntropy: entropy, ProtocolMajor: 2, ProtocolMinor: 0,
		MinUtxoValue: 1000000, MinPoolCost: 340000000,
	}, want)
	requireParametersJSON(t, &mary.MaryProtocolParameters{
		MinFeeA: 44, MinFeeB: 155381, MaxBlockBodySize: 65536,
		MaxTxSize: 16384, MaxBlockHeaderSize: 1100, KeyDeposit: 2000000,
		PoolDeposit: 500000000, MaxEpoch: 18, NOpt: 150, A0: rat(3, 10),
		Rho: rat(3, 1000), Tau: rat(1, 5), Decentralization: rat(1, 1),
		ExtraEntropy: entropy, ProtocolMajor: 2, ProtocolMinor: 0,
		MinUtxoValue: 1000000, MinPoolCost: 340000000,
	}, want)
}

func TestOgmiosExtraEntropyIsTheNonce(t *testing.T) {
	t.Parallel()
	nonce := lcommon.Nonce{Type: lcommon.NonceTypeNonce}
	nonce.Value[0] = 0xab
	got, err := ogmiosProtocolParameters(&shelley.ShelleyProtocolParameters{
		A0: rat(0, 1), Rho: rat(0, 1), Tau: rat(0, 1),
		Decentralization: rat(0, 1), ExtraEntropy: nonce,
	})
	require.NoError(t, err)
	require.NotNil(t, got.ExtraEntropy)
	require.Equal(
		t, "ab00000000000000000000000000000000000000000000000000000000000000",
		*got.ExtraEntropy,
	)
}

func plutusFixture() (map[uint][]int64, lcommon.ExUnitPrice, lcommon.ExUnits, lcommon.ExUnits) {
	return map[uint][]int64{0: {1, 2}, 1: {3}, 2: {-4, 5}},
		lcommon.ExUnitPrice{
			MemPrice:  rat(577, 10000),
			StepPrice: rat(721, 10000000),
		},
		lcommon.ExUnits{Memory: 14000000, Steps: 10000000000},
		lcommon.ExUnits{Memory: 62000000, Steps: 40000000000}
}

func TestOgmiosAlonzoParametersPriceByTheByte(t *testing.T) {
	t.Parallel()
	models, prices, perTx, perBlock := plutusFixture()
	got, err := ogmiosProtocolParameters(&alonzo.AlonzoProtocolParameters{
		MinFeeA: 44, MinFeeB: 155381, MaxBlockBodySize: 90112,
		MaxTxSize: 16384, MaxBlockHeaderSize: 1100, KeyDeposit: 2000000,
		PoolDeposit: 500000000, MaxEpoch: 18, NOpt: 500, A0: rat(3, 10),
		Rho: rat(3, 1000), Tau: rat(1, 5), Decentralization: rat(0, 1),
		ExtraEntropy:  lcommon.Nonce{Type: lcommon.NonceTypeNeutral},
		ProtocolMajor: 6, ProtocolMinor: 0, MinPoolCost: 340000000,
		AdaPerUtxoByte: 34482, CostModels: models, ExecutionCosts: prices,
		MaxTxExUnits: perTx, MaxBlockExUnits: perBlock, MaxValueSize: 5000,
		CollateralPercentage: 150, MaxCollateralInputs: 3,
	})
	require.NoError(t, err)
	// The ledger prices a UTxO by the 8-byte word, Ogmios by the byte, and
	// the division is the integer one.
	require.Equal(t, uint64(4310), got.MinUtxoDepositCoefficient)
	require.Equal(t, "0", got.MinUtxoDepositConstant.Amount.String())
	require.Equal(t, map[string][]int64{
		"plutus:v1": {1, 2}, "plutus:v2": {3}, "plutus:v3": {-4, 5},
	}, got.PlutusCostModels)
	require.Equal(
		t,
		uint64(14000000),
		got.MaxExecutionUnitsPerTransaction.Memory,
	)
	require.Equal(t, uint64(40000000000), got.MaxExecutionUnitsPerBlock.CPU)
	require.Equal(t, ogmios.Bytes(5000), *got.MaxValueSize)
	require.NotNil(t, got.FederatedBlockProductionRatio)
	require.NotNil(t, got.ExtraEntropy)
	require.Nil(t, got.MinFeeReferenceScripts)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	require.Contains(
		t,
		string(encoded),
		`"scriptExecutionPrices":{"memory":"577/10000","cpu":"721/10000000"}`,
	)
}

func TestOgmiosBabbageParametersHaveNoFederation(t *testing.T) {
	t.Parallel()
	models, prices, perTx, perBlock := plutusFixture()
	got, err := ogmiosProtocolParameters(&babbage.BabbageProtocolParameters{
		MinFeeA: 44, MinFeeB: 155381, MaxBlockBodySize: 90112,
		MaxTxSize: 16384, MaxBlockHeaderSize: 1100, KeyDeposit: 2000000,
		PoolDeposit: 500000000, MaxEpoch: 18, NOpt: 500, A0: rat(3, 10),
		Rho: rat(3, 1000), Tau: rat(1, 5), ProtocolMajor: 8,
		MinPoolCost: 170000000, AdaPerUtxoByte: 4310, CostModels: models,
		ExecutionCosts: prices, MaxTxExUnits: perTx, MaxBlockExUnits: perBlock,
		MaxValueSize: 5000, CollateralPercentage: 150, MaxCollateralInputs: 3,
	})
	require.NoError(t, err)
	require.Nil(t, got.FederatedBlockProductionRatio)
	require.Nil(t, got.ExtraEntropy)
	require.Equal(
		t,
		uint64(4310),
		got.MinUtxoDepositCoefficient,
		"by the byte already",
	)
	require.Equal(t, uint64(8), got.Version.Major)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "federatedBlockProductionRatio")
	require.NotContains(t, string(encoded), "extraEntropy")
	require.NotContains(t, string(encoded), "stakePoolVotingThresholds")
}

func conwayFixture() *conway.ConwayProtocolParameters {
	models, prices, perTx, perBlock := plutusFixture()
	return &conway.ConwayProtocolParameters{
		MinFeeA: 44, MinFeeB: 155381, MaxBlockBodySize: 90112,
		MaxTxSize: 16384, MaxBlockHeaderSize: 1100, KeyDeposit: 2000000,
		PoolDeposit: 500000000, MaxEpoch: 18, NOpt: 500, A0: rat(3, 10),
		Rho: rat(3, 1000), Tau: rat(1, 5),
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: 10,
			Minor: 0,
		},
		MinPoolCost: 170000000, AdaPerUtxoByte: 4310, CostModels: models,
		ExecutionCosts: prices, MaxTxExUnits: perTx, MaxBlockExUnits: perBlock,
		MaxValueSize: 5000, CollateralPercentage: 150, MaxCollateralInputs: 3,
		PoolVotingThresholds: conway.PoolVotingThresholds{
			MotionNoConfidence: ratValue(
				51,
				100,
			), CommitteeNormal: ratValue(52, 100),
			CommitteeNoConfidence: ratValue(
				53,
				100,
			), HardForkInitiation: ratValue(54, 100),
			PpSecurityGroup: ratValue(55, 100),
		},
		DRepVotingThresholds: conway.DRepVotingThresholds{
			MotionNoConfidence: ratValue(
				61,
				100,
			), CommitteeNormal: ratValue(62, 100),
			CommitteeNoConfidence: ratValue(
				63,
				100,
			), UpdateToConstitution: ratValue(64, 100),
			HardForkInitiation: ratValue(
				65,
				100,
			), PpNetworkGroup: ratValue(66, 100),
			PpEconomicGroup: ratValue(
				67,
				100,
			), PpTechnicalGroup: ratValue(68, 100),
			PpGovGroup: ratValue(
				69,
				100,
			), TreasuryWithdrawal: ratValue(70, 100),
		},
		MinCommitteeSize: 7, CommitteeTermLimit: 146, GovActionValidityPeriod: 6,
		GovActionDeposit: 100000000000, DRepDeposit: 500000000,
		DRepInactivityPeriod: 20, MinFeeRefScriptCostPerByte: rat(15, 1),
	}
}

func TestOgmiosConwayParameters(t *testing.T) {
	t.Parallel()
	got, err := ogmiosProtocolParameters(conwayFixture())
	require.NoError(t, err)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	for name, want := range map[string]string{
		"minFeeReferenceScripts":                 `{"range":25600,"base":15.0,"multiplier":1.2}`,
		"maxReferenceScriptsSizePerTransaction":  `{"bytes":204800}`,
		"stakePoolVotingThresholds":              `{"noConfidence":"51/100","constitutionalCommittee":{"default":"13/25","stateOfNoConfidence":"53/100"},"hardForkInitiation":"27/50","protocolParametersUpdate":{"security":"11/20"}}`,
		"delegateRepresentativeVotingThresholds": `{"noConfidence":"61/100","constitutionalCommittee":{"default":"31/50","stateOfNoConfidence":"63/100"},"constitution":"16/25","hardForkInitiation":"13/20","protocolParametersUpdate":{"network":"33/50","economic":"67/100","technical":"17/25","governance":"69/100"},"treasuryWithdrawals":"7/10"}`,
		"constitutionalCommitteeMinSize":         `7`,
		"constitutionalCommitteeMaxTermLength":   `146`,
		"governanceActionLifetime":               `6`,
		"governanceActionDeposit":                `{"ada":{"lovelace":100000000000}}`,
		"delegateRepresentativeDeposit":          `{"ada":{"lovelace":500000000}}`,
		"delegateRepresentativeMaxIdleTime":      `20`,
		"version":                                `{"major":10,"minor":0}`,
		"minUtxoDepositCoefficient":              `4310`,
	} {
		require.JSONEq(t, want, string(fields[name]), name)
	}
	require.NotContains(t, fields, "maxReferenceScriptsSizePerBlock")
	require.NotContains(t, fields, "federatedBlockProductionRatio")
}

func TestOgmiosDijkstraParametersCarryTheirOwnReferenceScriptRules(
	t *testing.T,
) {
	t.Parallel()
	got, err := ogmiosProtocolParameters(&dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: *conwayFixture(),
		MaxRefScriptSizePerBlock: 1048576, MaxRefScriptSizePerTx: 204800,
		RefScriptCostStride: 12800, RefScriptCostMultiplier: rat(3, 2),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(12800), got.MinFeeReferenceScripts.Range)
	require.Equal(t, "15/1", got.MinFeeReferenceScripts.Base.String())
	require.Equal(t, "3/2", got.MinFeeReferenceScripts.Multiplier.String())
	require.Equal(
		t,
		ogmios.Bytes(204800),
		*got.MaxReferenceScriptsSizePerTransaction,
	)
	require.Equal(
		t,
		ogmios.Bytes(1048576),
		*got.MaxReferenceScriptsSizePerBlock,
	)
}

// The values are Preview's, and the expected fields are what the node 12
// Ogmios build answers for them.
func TestOgmiosDijkstraParametersAddLeiosAndPeras(t *testing.T) {
	t.Parallel()
	params := &dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: *conwayFixture(),
		MaxRefScriptSizePerBlock: 1048576, MaxRefScriptSizePerTx: 204800,
		RefScriptCostStride: 25600, RefScriptCostMultiplier: rat(6, 5),
		MinPoolMargin:                    rat(0, 1),
		LeiosAnnouncementPeriodLength:    1000,
		LeiosVotePeriodLength:            4000,
		LeiosDiffusionPeriodLength:       7000,
		LeiosCommitteeSize:               600,
		LeiosQuorumStakeThreshold:        rat(3, 4),
		MaxEndorserBlockReferencesSize:   40000,
		MaxEndorserBlockTxsSize:          260000,
		MaxEndorserBlockExUnits:          lcommon.ExUnits{Memory: 720000000, Steps: 200000000000},
		MaxRefScriptSizePerEndorserBlock: 4000000,
		PerasMinCandidateBlockAge:        90,
		PerasHealingFactor:               rat(1, 2),
		PerasCertBoost:                   15,
		PerasTargetCommitteeSize:         800,
		PerasQuorumThresholdSafetyMargin: rat(1, 20),
	}
	got, err := ogmiosProtocolParameters(params)
	require.NoError(t, err)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	for name, want := range map[string]string{
		"maxStakePoolPledgeLeverage":              `null`,
		"minStakePoolMargin":                      `"0/1"`,
		"leiosAnnouncementPeriodLength":           `{"milliseconds":1000}`,
		"leiosVotePeriodLength":                   `{"milliseconds":4000}`,
		"leiosDiffusionPeriodLength":              `{"milliseconds":7000}`,
		"leiosCommitteeSize":                      `600`,
		"leiosQuorumStakeThreshold":               `"3/4"`,
		"maxEndorserBlockReferencesSize":          `{"bytes":40000}`,
		"maxEndorserBlockTransactionsSize":        `{"bytes":260000}`,
		"maxExecutionUnitsPerEndorserBlock":       `{"memory":720000000,"cpu":200000000000}`,
		"maxReferenceScriptsSizePerEndorserBlock": `{"bytes":4000000}`,
		"perasMinCandidateBlockAge":               `90`,
		"perasHealingFactor":                      `"1/2"`,
		"perasCertificateBoost":                   `15`,
		"perasTargetCommitteeSize":                `800`,
		"perasBootstrapRound":                     `null`,
		"perasQuorumThresholdSafetyMargin":        `"1/20"`,
		"referenceInputsCostPerMultiAssetByte":    `0`,
		"referenceInputsCostPerDatumByte":         `0`,
	} {
		require.Contains(t, fields, name)
		require.JSONEq(t, want, string(fields[name]), name)
	}

	round := uint32(7)
	params.PerasBootstrapRound = &round
	params.MaxPledgeLeverage = rat(10, 1)
	got, err = ogmiosProtocolParameters(params)
	require.NoError(t, err)
	encoded, err = json.Marshal(got)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.JSONEq(t, `7`, string(fields["perasBootstrapRound"]))
	require.JSONEq(t, `"10/1"`, string(fields["maxStakePoolPledgeLeverage"]))

	params.PerasHealingFactor = nil
	_, err = ogmiosProtocolParameters(params)
	require.ErrorIs(t, err, errPParamsInvalid)
}

func TestOgmiosParametersRefuseWhatTheyCannotWriteExactly(t *testing.T) {
	t.Parallel()
	t.Run("missing ratio", func(t *testing.T) {
		t.Parallel()
		_, err := ogmiosProtocolParameters(&shelley.ShelleyProtocolParameters{})
		require.ErrorIs(t, err, errPParamsInvalid)
	})
	t.Run("unknown language", func(t *testing.T) {
		t.Parallel()
		p := conwayFixture()
		p.CostModels = map[uint][]int64{9: {1}}
		_, err := ogmiosProtocolParameters(p)
		require.ErrorIs(t, err, errPParamsInvalid)
	})
	t.Run("negative execution units", func(t *testing.T) {
		t.Parallel()
		p := conwayFixture()
		p.MaxTxExUnits.Memory = -1
		_, err := ogmiosProtocolParameters(p)
		require.ErrorIs(t, err, errPParamsInvalid)
	})
	t.Run("another era's type", func(t *testing.T) {
		t.Parallel()
		_, err := ogmiosProtocolParameters(nil)
		require.ErrorIs(t, err, errPParamsInvalid)
	})
}

func acquireTip(
	t *testing.T,
	replies map[string]any,
) (ogmios.LedgerState, *ogmiosTestBackend) {
	t.Helper()
	backend := newOgmiosTestBackend(replies)
	state, err := ogmiosLedgerStates{backend: backend}.Acquire(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(state.Close)
	return state, backend
}

func TestOgmiosEconomyQueriesAreUnavailableInByron(t *testing.T) {
	t.Parallel()
	state, backend := acquireTip(t, map[string]any{"era": eras.ByronEraDesc.Id})
	_, err := state.ProtocolParameters(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	_, err = state.TreasuryAndReserves(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	_, err = state.Nonces(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	_, err = state.LiveStakeDistribution(t.Context())
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	_, err = state.ProjectedRewards(
		t.Context(),
		ogmios.ProjectedRewardsRequest{},
	)
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	for _, asked := range backend.view(0).asked {
		require.Contains(
			t, []string{"era", "point"}, ogmiosQueryName(asked),
			"nothing but the era and the acquired point was asked",
		)
	}
}

func TestOgmiosProtocolParametersAreReadFromTheStatesEra(t *testing.T) {
	t.Parallel()
	state, backend := acquireTip(t, map[string]any{
		"era":     eras.ConwayEraDesc.Id,
		"pparams": []any{conwayFixture()},
	})
	got, err := state.ProtocolParameters(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(10), got.Version.Major)
	asked := backend.view(0).asked
	shelleyQuery := asked[len(asked)-1].(*olocalstatequery.BlockQuery).
		Query.(*olocalstatequery.ShelleyQuery)
	require.Equal(t, eras.ConwayEraDesc.Id, shelleyQuery.Era)
}

func TestOgmiosTreasuryAndReservesAreExactAndSigned(t *testing.T) {
	t.Parallel()
	state, _ := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"account": []any{olocalstatequery.AccountState{
			Treasury: 45_000_000_000_000_000, Reserves: -3,
		}},
	})
	pots, err := state.TreasuryAndReserves(t.Context())
	require.NoError(t, err)
	require.Equal(t, "45000000000000000", pots.Treasury.String())
	require.Equal(t, "-3", pots.Reserves.String())
}

func TestOgmiosNoncesAreTheLedgersFourNonces(t *testing.T) {
	t.Parallel()
	nonce := func(b byte) lcommon.Nonce {
		n := lcommon.Nonce{Type: lcommon.NonceTypeNonce}
		n.Value[0] = b
		return n
	}
	state, _ := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"nonces": ledger.ChainDepNonces{
			Epoch:     nonce(1),
			Candidate: nonce(2),
			Evolving: lcommon.Nonce{
				Type: lcommon.NonceTypeNeutral,
			},
			LastEpochLastAncestor: nonce(4),
		},
	})
	got, err := state.Nonces(t.Context())
	require.NoError(t, err)
	pad := func(b byte) string {
		return hex.EncodeToString(append([]byte{b}, make([]byte, 31)...))
	}
	require.Equal(t, ogmios.Nonces{
		Epoch: pad(1), Candidate: pad(2), Evolving: "neutral",
		LastEpochLastAncestor: pad(4),
	}, got)
}

func TestOgmiosLiveStakeDistribution(t *testing.T) {
	t.Parallel()
	var poolB, poolA lcommon.PoolId
	poolA[0], poolB[0] = 1, 2
	vrf := lcommon.Blake2b256{}
	vrf[0] = 0xcd
	state, _ := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"pooldistr": []any{[]any{
			map[lcommon.PoolId]olocalstatequery.PoolDistr2IndividualStake{
				poolB: {StakeFraction: rat(1, 3), VrfHash: vrf},
				poolA: {
					StakeFraction: rat(64666784451745, 32381463809418351),
					VrfHash:       vrf,
				},
			},
			uint64(0),
		}},
	})
	got, err := state.LiveStakeDistribution(t.Context())
	require.NoError(t, err)
	require.Len(t, got, 2)
	byID := map[string]ogmios.PoolStake{}
	for _, pool := range got {
		byID[pool.PoolID] = pool
	}
	a := byID[poolA.String()]
	require.Equal(t, "64666784451745/32381463809418351", a.Stake.String())
	require.Equal(t, hex.EncodeToString(vrf[:]), a.VRF)
	require.Equal(t, "1/3", byID[poolB.String()].Stake.String())
}

func TestOgmiosProjectedRewardsAskForTheRequestedKeysOnce(t *testing.T) {
	t.Parallel()
	var key lcommon.Blake2b224
	key[0] = 7
	var pool lcommon.Blake2b224
	pool[0] = 9
	keyCredential := olocalstatequery.StakeCredential{Tag: 0, Bytes: key}
	scriptCredential := olocalstatequery.StakeCredential{Tag: 1, Bytes: key}
	state, backend := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"nonmyopic": []any{olocalstatequery.NonMyopicMemberRewardsResult{
			olocalstatequery.NewNonMyopicCoinKey(1000000): {pool: 688},
			olocalstatequery.NewNonMyopicCredentialKey(
				keyCredential,
			): {pool: 5},
			olocalstatequery.NewNonMyopicCredentialKey(
				scriptCredential,
			): {pool: 11},
		}},
	})
	var hash [28]byte
	copy(hash[:], key[:])
	got, err := state.ProjectedRewards(
		t.Context(),
		ogmios.ProjectedRewardsRequest{
			// The ledger takes a set, so a repeated subject is asked once.
			Stake: []uint64{1000000, 1000000},
			Credentials: []ogmios.StakeCredential{
				{Hash: hash}, {Hash: hash}, {Hash: hash, Script: true},
			},
		},
	)
	require.NoError(t, err)
	poolID := lcommon.PoolId(pool).String()
	// The key and the script share a name, and the key's rewards come last
	// so that they are the ones the reply keeps, as in Ogmios's reply.
	require.Equal(t, []ogmios.ProjectedReward{
		{Key: hex.EncodeToString(key[:]), Pools: map[string]uint64{poolID: 11}},
		{Key: hex.EncodeToString(key[:]), Pools: map[string]uint64{poolID: 5}},
		{Key: "1000000", Pools: map[string]uint64{poolID: 688}},
	}, got)

	var asked []*olocalstatequery.ShelleyNonMyopicMemberRewardsQuery
	for _, query := range backend.view(0).asked {
		if ogmiosQueryName(query) == "nonmyopic" {
			asked = append(asked, query.(*olocalstatequery.BlockQuery).
				Query.(*olocalstatequery.ShelleyQuery).
				Query.(*olocalstatequery.ShelleyNonMyopicMemberRewardsQuery))
		}
	}
	require.Len(t, asked, 1)
	// The fake backend answers whatever was asked, so compare the keys
	// themselves: each credential must carry the requested hash unchanged
	// under its own tag.
	var want []cbor.RawMessage
	for _, k := range []olocalstatequery.NonMyopicMemberRewardsKey{
		olocalstatequery.NewNonMyopicCoinKey(1000000),
		olocalstatequery.NewNonMyopicCredentialKey(keyCredential),
		olocalstatequery.NewNonMyopicCredentialKey(scriptCredential),
	} {
		encoded, err := k.MarshalCBOR()
		require.NoError(t, err)
		want = append(want, encoded)
	}
	require.ElementsMatch(t, want, asked[0].Stakes.Items())
}

// The reply is built from a map, so a shared name must still come out in the
// same order on every call.
func TestOgmiosProjectedRewardsOrderASharedNameTheSameEveryTime(t *testing.T) {
	t.Parallel()
	var key lcommon.Blake2b224
	key[0] = 7
	var pool lcommon.Blake2b224
	pool[0] = 9
	state, _ := acquireTip(t, map[string]any{
		"era": eras.ConwayEraDesc.Id,
		"nonmyopic": []any{olocalstatequery.NonMyopicMemberRewardsResult{
			olocalstatequery.NewNonMyopicCredentialKey(
				olocalstatequery.StakeCredential{Tag: 0, Bytes: key},
			): {pool: 5},
			olocalstatequery.NewNonMyopicCredentialKey(
				olocalstatequery.StakeCredential{Tag: 1, Bytes: key},
			): {pool: 11},
		}},
	})
	var hash [28]byte
	copy(hash[:], key[:])
	request := ogmios.ProjectedRewardsRequest{
		Credentials: []ogmios.StakeCredential{
			{Hash: hash}, {Hash: hash, Script: true},
		},
	}
	poolID := lcommon.PoolId(pool).String()
	for range 50 {
		got, err := state.ProjectedRewards(t.Context(), request)
		require.NoError(t, err)
		require.Len(t, got, 2)
		require.Equal(t, uint64(5), got[1].Pools[poolID], "the key comes last")
	}
}
