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

package ogmios

import (
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

type fakeGenesis struct {
	byron    *byron.ByronGenesis
	shelley  *shelley.ShelleyGenesis
	alonzo   *alonzo.AlonzoGenesis
	conway   *conway.ConwayGenesis
	dijkstra *dijkstra.DijkstraGenesis
}

func (f *fakeGenesis) ByronGenesis() *byron.ByronGenesis          { return f.byron }
func (f *fakeGenesis) ShelleyGenesis() *shelley.ShelleyGenesis    { return f.shelley }
func (f *fakeGenesis) AlonzoGenesis() *alonzo.AlonzoGenesis       { return f.alonzo }
func (f *fakeGenesis) ConwayGenesis() *conway.ConwayGenesis       { return f.conway }
func (f *fakeGenesis) DijkstraGenesis() *dijkstra.DijkstraGenesis { return f.dijkstra }

func newGenesisSession(t *testing.T, genesis GenesisSource) monitorSession {
	t.Helper()
	return monitorSession{
		t, newSessionFactory(&txSubmission{}, nil, nil, nil, genesis)(),
	}
}

func rat(num, den int64) *cbor.Rat {
	return &cbor.Rat{Rat: big.NewRat(num, den)}
}

func TestGenesisConfigurationRejectsWhatOgmiosRejects(t *testing.T) {
	t.Parallel()
	s := newGenesisSession(t, &fakeGenesis{})
	notFound := `Error in $.params: key "era" not found`
	invalid := "Error in $.params: Invalid era parameter. Only 'byron', " +
		"'shelley', 'alonzo', 'conway' and 'dijkstra' have a genesis " +
		"configuration"
	for params, message := range map[string]string{
		``:            notFound,
		`null`:        notFound,
		`{}`:          notFound,
		`{"other":1}`: notFound,
		`[]`: "Error in $.params: parsing genesisConfiguration failed, " +
			"expected Object, but encountered Array",
		`{"era":1}`: "Error in $.params.era: parsing Text failed, " +
			"expected String, but encountered Number",
		`{"era":"mary"}`:    invalid,
		`{"era":"babbage"}`: invalid,
	} {
		var reply struct {
			Method *string `json:"method"`
			Error  struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(
			[]byte(s.call("queryNetwork/genesisConfiguration", params)), &reply,
		), params)
		require.Equal(t, -32600, reply.Error.Code, params)
		require.Equal(t, "Invalid request: "+message+".", reply.Error.Message, params)
		require.Nil(t, reply.Method, "a rejected request names no method")
	}
}

func TestGenesisConfigurationOfAnUnconfiguredEra(t *testing.T) {
	t.Parallel()
	s := newGenesisSession(t, &fakeGenesis{})
	// Ogmios reports a Conway or Dijkstra genesis it cannot read as 2004.
	s.requireError(
		"queryNetwork/genesisConfiguration", `{"era":"dijkstra"}`,
		`{"code":2004,"message":"Failed to retrieve genesis configuration.",`+
			`"data":"Missing 'DijkstraGenesisFile' from node's configuration."}`,
	)
	s.requireError(
		"queryNetwork/genesisConfiguration", `{"era":"Conway"}`,
		`{"code":2004,"message":"Failed to retrieve genesis configuration.",`+
			`"data":"Missing 'ConwayGenesisFile' from node's configuration."}`,
	)
	// The earlier eras' genesis files are read with a failing IO action, so
	// Ogmios answers an internal error instead.
	for era, key := range map[string]string{
		"byron":   "ByronGenesisFile",
		"shelley": "ShelleyGenesisFile",
		"alonzo":  "AlonzoGenesisFile",
	} {
		s.requireError(
			"queryNetwork/genesisConfiguration", `{"era":"`+era+`"}`,
			`{"code":-32603,"message":"user error (Missing '`+key+`' `+
				`from node's configuration.)"}`,
		)
	}
}

func TestGenesisConfigurationOfByron(t *testing.T) {
	t.Parallel()
	g := &byron.ByronGenesis{
		StartTime: 1506203091,
		BootStakeholders: map[string]int{
			"5411c7bf87c252609831a337a713e4859668cba7bba70a9c3ef7c398": 1,
			"1deb82908402c7ee3efeb16f369d97fba316ee621d09b32b8969e54b": 1,
		},
		HeavyDelegation: map[string]byron.ByronGenesisHeavyDelegation{
			"1deb82908402c7ee3efeb16f369d97fba316ee621d09b32b8969e54b": {
				IssuerPk:   strings.Repeat("AQID", 21) + "BA==",
				DelegatePk: strings.Repeat("BQYH", 21) + "CA==",
			},
		},
		NonAvvmBalances: map[string]string{
			"2cWKMJemoBain3UWCzSY5wDvcqfZUmtmwoBrRZyXy9d6CnqDzKQJsWUbFSTfPfmz9rvU2": "3000000",
		},
		AvvmDistr: map[string]string{
			// base64url, which Ogmios writes as base16.
			"-0BJDi-gauylk4LptQTgjMeo7kY9lTCbZv12vwOSTZk=": "9999300000000",
		},
		ProtocolConsts: byron.ByronGenesisProtocolConsts{
			K: 2160, ProtocolMagic: 764824073,
		},
		BlockVersionData: byron.ByronGenesisBlockVersionData{
			ScriptVersion:     0,
			SlotDuration:      20000,
			MaxBlockSize:      2000000,
			MaxHeaderSize:     2000000,
			MaxTxSize:         4096,
			MaxProposalSize:   700,
			MpcThd:            20000000000000,
			HeavyDelThd:       300000000000,
			UpdateVoteThd:     1000000000000,
			UpdateProposalThd: 100000000000000,
			UpdateImplicit:    10000,
			UnlockStakeEpoch:  18446744073709551615,
			SoftforkRule: byron.ByronGenesisBlockVersionDataSoftforkRule{
				InitThd: 900000000000000, MinThd: 600000000000000,
				ThdDecrement: 50000000000000,
			},
			TxFeePolicy: byron.ByronGenesisBlockVersionDataTxFeePolicy{
				Multiplier: 43946000000, Summand: 155381000000000,
			},
		},
	}
	s := newGenesisSession(t, &fakeGenesis{byron: g})
	s.requireResult("queryNetwork/genesisConfiguration", `{"era":"byron"}`, `{
		"era":"byron",
		"genesisKeyHashes":[
			"1deb82908402c7ee3efeb16f369d97fba316ee621d09b32b8969e54b",
			"5411c7bf87c252609831a337a713e4859668cba7bba70a9c3ef7c398"],
		"genesisDelegations":{
			"1deb82908402c7ee3efeb16f369d97fba316ee621d09b32b8969e54b":{
				"issuer":{"verificationKey":"`+strings.Repeat("010203", 21)+`04"},
				"delegate":{"verificationKey":"`+strings.Repeat("050607", 21)+`08"}}},
		"startTime":"2017-09-23T21:44:51Z",
		"initialFunds":{
			"2cWKMJemoBain3UWCzSY5wDvcqfZUmtmwoBrRZyXy9d6CnqDzKQJsWUbFSTfPfmz9rvU2":
				{"ada":{"lovelace":3000000}}},
		"initialVouchers":{
			"fb40490e2fa06aeca59382e9b504e08cc7a8ee463d95309b66fd76bf03924d99":
				{"ada":{"lovelace":9999300000000}}},
		"securityParameter":2160,
		"networkMagic":764824073,
		"updatableParameters":{
			"scriptVersion":0,
			"slotDuration":20000,
			"maxBlockBodySize":{"bytes":2000000},
			"maxBlockHeaderSize":{"bytes":2000000},
			"maxTransactionSize":{"bytes":4096},
			"maxUpdateProposalSize":{"bytes":700},
			"multiPartyComputationThreshold":"1/50",
			"heavyDelegationThreshold":"3/10000",
			"updateVoteThreshold":"1/1000",
			"updateProposalThreshold":"1/10",
			"updateProposalTimeToLive":10000,
			"unlockStakeEpoch":18446744073709551615,
			"softForkInitThreshold":"9/10",
			"softForkMinThreshold":"3/5",
			"softForkDecrementThreshold":"1/20",
			"minFeeConstant":{"ada":{"lovelace":155381}},
			"minFeeCoefficient":44}}`)
}

func TestGenesisConfigurationOfShelley(t *testing.T) {
	t.Parallel()
	addr, err := lcommon.NewAddress(
		"addr_test1vz09v9yfxguvlp0zsnrpa3tdtm7el8xufp3m5lsm7qxzclgmzkket",
	)
	require.NoError(t, err)
	addrBytes, err := addr.Bytes()
	require.NoError(t, err)
	g := &shelley.ShelleyGenesis{
		SystemStart:       time.Date(2022, 10, 25, 0, 0, 0, 0, time.UTC),
		NetworkMagic:      2,
		NetworkId:         "Testnet",
		ActiveSlotsCoeff:  cbor.Rat{Rat: big.NewRat(1, 20)},
		SecurityParam:     432,
		EpochLength:       86400,
		SlotsPerKESPeriod: 129600,
		MaxKESEvolutions:  62,
		SlotLength:        cbor.Rat{Rat: big.NewRat(1, 5)},
		UpdateQuorum:      5,
		MaxLovelaceSupply: 45000000000000000,
		ProtocolParameters: shelley.ShelleyGenesisProtocolParams{
			MinFeeA: 44, MinFeeB: 155381, MaxBlockBodySize: 65536,
			MaxTxSize: 16384, MaxBlockHeaderSize: 1100, KeyDeposit: 2000000,
			PoolDeposit: 500000000, MaxEpoch: 18, NOpt: 150,
			A0: rat(3, 10), Rho: rat(3, 1000), Tau: rat(1, 5),
			Decentralization: rat(1, 1), MinUtxoValue: 1000000,
			MinPoolCost: 340000000,
		},
		GenDelegs: map[string]map[string]string{
			"b2": {"delegate": "d2", "vrf": "f2"},
			"a1": {"delegate": "d1", "vrf": "f1"},
		},
		InitialFunds: map[string]uint64{
			hex.EncodeToString(addrBytes): 1000,
		},
	}
	g.ProtocolParameters.ProtocolVersion.Major = 6
	s := newGenesisSession(t, &fakeGenesis{shelley: g})
	s.requireResult("queryNetwork/genesisConfiguration", `{"era":"shelley"}`, `{
		"era":"shelley",
		"startTime":"2022-10-25T00:00:00Z",
		"networkMagic":2,
		"network":"testnet",
		"activeSlotsCoefficient":"1/20",
		"securityParameter":432,
		"epochLength":86400,
		"slotsPerKesPeriod":129600,
		"maxKesEvolutions":62,
		"slotLength":{"milliseconds":200},
		"updateQuorum":5,
		"maxLovelaceSupply":45000000000000000,
		"initialParameters":{
			"minFeeCoefficient":44,
			"minFeeConstant":{"ada":{"lovelace":155381}},
			"maxBlockBodySize":{"bytes":65536},
			"maxBlockHeaderSize":{"bytes":1100},
			"maxTransactionSize":{"bytes":16384},
			"stakeCredentialDeposit":{"ada":{"lovelace":2000000}},
			"stakePoolDeposit":{"ada":{"lovelace":500000000}},
			"stakePoolRetirementEpochBound":18,
			"desiredNumberOfStakePools":150,
			"stakePoolPledgeInfluence":"3/10",
			"minStakePoolCost":{"ada":{"lovelace":340000000}},
			"monetaryExpansion":"3/1000",
			"treasuryExpansion":"1/5",
			"federatedBlockProductionRatio":"1/1",
			"extraEntropy":"neutral",
			"minUtxoDepositConstant":{"ada":{"lovelace":1000000}},
			"minUtxoDepositCoefficient":0,
			"version":{"major":6,"minor":0}},
		"initialDelegates":[
			{"issuer":{"id":"a1"},"delegate":{"id":"d1","vrfVerificationKeyHash":"f1"}},
			{"issuer":{"id":"b2"},"delegate":{"id":"d2","vrfVerificationKeyHash":"f2"}}],
		"initialFunds":{
			"addr_test1vz09v9yfxguvlp0zsnrpa3tdtm7el8xufp3m5lsm7qxzclgmzkket":
				{"ada":{"lovelace":1000}}},
		"initialStakePools":{"stakePools":{},"delegators":{}}}`)
}

func TestGenesisConfigurationOfAlonzo(t *testing.T) {
	t.Parallel()
	g := &alonzo.AlonzoGenesis{
		LovelacePerUtxoWord:  34482,
		MaxValueSize:         5000,
		CollateralPercentage: 150,
		MaxCollateralInputs:  3,
		ExecutionPrices: alonzo.AlonzoGenesisExecutionPrices{
			Steps: rat(721, 10000000), Mem: rat(577, 10000),
		},
		MaxTxExUnits:    alonzo.AlonzoGenesisExUnits{Mem: 10000000, Steps: 10000000000},
		MaxBlockExUnits: alonzo.AlonzoGenesisExUnits{Mem: 50000000, Steps: 40000000000},
		CostModels: alonzo.AlonzoGenesisCostModels{
			"PlutusV1": {197209, 0, 1},
			"PlutusV2": {1, 2, 3},
		},
	}
	s := newGenesisSession(t, &fakeGenesis{alonzo: g})
	// Only the Plutus V1 model is written, and the deposit is per byte.
	s.requireResult("queryNetwork/genesisConfiguration", `{"era":"alonzo"}`, `{
		"era":"alonzo",
		"updatableParameters":{
			"minUtxoDepositCoefficient":4310,
			"plutusCostModels":{"plutus:v1":[197209,0,1]},
			"scriptExecutionPrices":{"memory":"577/10000","cpu":"721/10000000"},
			"maxExecutionUnitsPerTransaction":{"memory":10000000,"cpu":10000000000},
			"maxExecutionUnitsPerBlock":{"memory":50000000,"cpu":40000000000},
			"maxValueSize":{"bytes":5000},
			"collateralPercentage":150,
			"maxCollateralInputs":3}}`)
}

func TestGenesisConfigurationOfConway(t *testing.T) {
	t.Parallel()
	keyMember := "keyHash-" + strings.Repeat("11", 28)
	scriptMember := "scriptHash-" + strings.Repeat("22", 28)
	g := &conway.ConwayGenesis{
		PoolVotingThresholds: conway.ConwayGenesisPoolVotingThresholds{
			MotionNoConfidence: rat(51, 100), CommitteeNormal: rat(52, 100),
			CommitteeNoConfidence: rat(53, 100), HardForkInitiation: rat(54, 100),
			PpSecurityGroup: rat(55, 100),
		},
		DRepVotingThresholds: conway.ConwayGenesisDRepVotingThresholds{
			MotionNoConfidence: rat(61, 100), CommitteeNormal: rat(62, 100),
			CommitteeNoConfidence: rat(63, 100), UpdateToConstitution: rat(64, 100),
			HardForkInitiation: rat(65, 100), PpNetworkGroup: rat(66, 100),
			PpEconomicGroup: rat(67, 100), PpTechnicalGroup: rat(68, 100),
			PpGovGroup: rat(69, 100), TreasuryWithdrawal: rat(70, 100),
		},
		MinCommitteeSize:           7,
		CommitteeTermLimit:         146,
		GovActionValidityPeriod:    6,
		GovActionDeposit:           100000000000,
		DRepDeposit:                500000000,
		DRepInactivityPeriod:       20,
		MinFeeRefScriptCostPerByte: rat(15, 1),
		PlutusV3CostModel:          []int64{100788, 420},
		Constitution: conway.ConwayGenesisConstitution{
			Anchor: conway.ConwayGenesisConstitutionAnchor{
				Url: "ipfs://constitution", DataHash: strings.Repeat("ab", 32),
			},
		},
		Committee: conway.ConwayGenesisCommittee{
			Members:   map[string]int{keyMember: 100, scriptMember: 200},
			Threshold: rat(2, 3),
		},
	}
	s := newGenesisSession(t, &fakeGenesis{conway: g})
	// The ledger orders script credentials first, and Ogmios writes the
	// reference script fee tiers as constants.
	s.requireResult("queryNetwork/genesisConfiguration", `{"era":"conway"}`, `{
		"era":"conway",
		"constitution":{
			"metadata":{"url":"ipfs://constitution","hash":"`+strings.Repeat("ab", 32)+`"},
			"guardrails":null},
		"constitutionalCommittee":{
			"members":[
				{"from":"script","id":"`+strings.Repeat("22", 28)+`","mandate":{"epoch":200}},
				{"from":"verificationKey","id":"`+strings.Repeat("11", 28)+`","mandate":{"epoch":100}}],
			"quorum":"2/3"},
		"updatableParameters":{
			"stakePoolVotingThresholds":{
				"noConfidence":"51/100",
				"constitutionalCommittee":{"default":"13/25","stateOfNoConfidence":"53/100"},
				"hardForkInitiation":"27/50",
				"protocolParametersUpdate":{"security":"11/20"}},
			"delegateRepresentativeVotingThresholds":{
				"noConfidence":"61/100",
				"constitutionalCommittee":{"default":"31/50","stateOfNoConfidence":"63/100"},
				"constitution":"16/25",
				"hardForkInitiation":"13/20",
				"protocolParametersUpdate":{"network":"33/50","economic":"67/100",
					"technical":"17/25","governance":"69/100"},
				"treasuryWithdrawals":"7/10"},
			"constitutionalCommitteeMinSize":7,
			"constitutionalCommitteeMaxTermLength":146,
			"governanceActionLifetime":6,
			"governanceActionDeposit":{"ada":{"lovelace":100000000000}},
			"delegateRepresentativeDeposit":{"ada":{"lovelace":500000000}},
			"delegateRepresentativeMaxIdleTime":20,
			"plutusCostModels":{"plutus:v3":[100788,420]},
			"minFeeReferenceScripts":{"base":15.0,"range":25600,"multiplier":1.2}}}`)
}

func TestGenesisConfigurationOfDijkstra(t *testing.T) {
	t.Parallel()
	g := &dijkstra.DijkstraGenesis{
		MaxRefScriptSizePerBlock: 1048576,
		MaxRefScriptSizePerTx:    204800,
		RefScriptCostStride:      25600,
		RefScriptCostMultiplier:  rat(6, 5),
	}
	s := newGenesisSession(t, &fakeGenesis{dijkstra: g})
	s.requireResult("queryNetwork/genesisConfiguration", `{"era":"DIJKSTRA"}`, `{
		"era":"dijkstra",
		"maxReferenceScriptsSizePerTransaction":{"bytes":204800},
		"maxReferenceScriptsSizePerBlock":{"bytes":1048576},
		"minFeeReferenceScripts":{"range":25600,"multiplier":1.2}}`)
}

func TestGenesisConfigurationOfDijkstraHasUpdatableParameters(t *testing.T) {
	t.Parallel()
	round := uint32(3)
	g := &dijkstra.DijkstraGenesis{
		MaxRefScriptSizePerBlock:         1048576,
		MaxRefScriptSizePerTx:            204800,
		RefScriptCostStride:              25600,
		RefScriptCostMultiplier:          rat(6, 5),
		MinPoolMargin:                    rat(0, 1),
		PlutusV4CostModel:                []int64{100788, 420, -900},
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
		PerasBootstrapRound:              &round,
		PerasQuorumThresholdSafetyMargin: rat(1, 20),
		RefInputsCostPerMultiAssetByte:   2,
		RefInputsCostPerDatumByte:        3,
	}
	s := newGenesisSession(t, &fakeGenesis{dijkstra: g})
	s.requireResult("queryNetwork/genesisConfiguration", `{"era":"dijkstra"}`, `{
		"era":"dijkstra",
		"maxReferenceScriptsSizePerTransaction":{"bytes":204800},
		"maxReferenceScriptsSizePerBlock":{"bytes":1048576},
		"minFeeReferenceScripts":{"range":25600,"multiplier":1.2},
		"updatableParameters":{
			"minFeeReferenceScripts":{"range":25600,"multiplier":1.2},
			"maxReferenceScriptsSizePerBlock":{"bytes":1048576},
			"maxReferenceScriptsSizePerTransaction":{"bytes":204800},
			"maxStakePoolPledgeLeverage":null,
			"minStakePoolMargin":"0/1",
			"plutusCostModels":{"plutus:v4":[100788,420,-900]},
			"leiosAnnouncementPeriodLength":{"milliseconds":1000},
			"leiosVotePeriodLength":{"milliseconds":4000},
			"leiosDiffusionPeriodLength":{"milliseconds":7000},
			"leiosCommitteeSize":600,
			"leiosQuorumStakeThreshold":"3/4",
			"maxEndorserBlockReferencesSize":{"bytes":40000},
			"maxEndorserBlockTransactionsSize":{"bytes":260000},
			"maxExecutionUnitsPerEndorserBlock":{"memory":720000000,"cpu":200000000000},
			"maxReferenceScriptsSizePerEndorserBlock":{"bytes":4000000},
			"perasMinCandidateBlockAge":90,
			"perasHealingFactor":"1/2",
			"perasCertificateBoost":15,
			"perasTargetCommitteeSize":800,
			"perasBootstrapRound":3,
			"perasQuorumThresholdSafetyMargin":"1/20",
			"referenceInputsCostPerMultiAssetByte":2,
			"referenceInputsCostPerDatumByte":3}}`)
}
