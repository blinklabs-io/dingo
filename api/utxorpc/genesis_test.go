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

package utxorpc

import (
	"encoding/hex"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	"github.com/stretchr/testify/require"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

func loadEmbeddedGenesis(
	t *testing.T,
	network string,
) *utxorpcCardano.Genesis {
	t.Helper()
	nodeCfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath(network),
	)
	require.NoError(t, err)
	g, err := buildCardanoGenesis(nodeCfg)
	require.NoError(t, err)
	return g
}

func rat(num int32, den uint32) *utxorpcCardano.RationalNumber {
	return &utxorpcCardano.RationalNumber{Numerator: num, Denominator: den}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

// Expected values are read from config/cardano/preview/*-genesis.json and
// mapped the way cardano-node's UTxO RPC server maps them.
func TestBuildCardanoGenesisByronPreview(t *testing.T) {
	t.Parallel()
	g := loadEmbeddedGenesis(t, "preview")

	require.Equal(t, uint64(1666656000), g.GetStartTime())
	require.Equal(t, uint32(432), g.GetProtocolConsts().GetK())
	require.Equal(t, uint32(2), g.GetProtocolConsts().GetProtocolMagic())

	bvd := g.GetBlockVersionData()
	require.NotNil(t, bvd)
	require.Equal(t, uint32(0), bvd.GetScriptVersion())
	require.Equal(t, "20000", bvd.GetSlotDuration())
	require.Equal(t, "2000000", bvd.GetMaxBlockSize())
	require.Equal(t, "2000000", bvd.GetMaxHeaderSize())
	require.Equal(t, "4096", bvd.GetMaxTxSize())
	require.Equal(t, "700", bvd.GetMaxProposalSize())
	require.Equal(t, "20000000000000", bvd.GetMpcThd())
	require.Equal(t, "300000000000", bvd.GetHeavyDelThd())
	require.Equal(t, "1000000000000", bvd.GetUpdateVoteThd())
	require.Equal(t, "100000000000000", bvd.GetUpdateProposalThd())
	require.Equal(t, "10000", bvd.GetUpdateImplicit())
	require.Equal(t, "18446744073709551615", bvd.GetUnlockStakeEpoch())
	require.Equal(t, "900000000000000", bvd.GetSoftforkRule().GetInitThd())
	require.Equal(t, "600000000000000", bvd.GetSoftforkRule().GetMinThd())
	require.Equal(
		t,
		"50000000000000",
		bvd.GetSoftforkRule().GetThdDecrement(),
	)
	require.Equal(t, "155381000000000", bvd.GetTxFeePolicy().GetSummand())
	require.Equal(t, "43946000000", bvd.GetTxFeePolicy().GetMultiplier())

	const stakeholder = "021e737009040bf7f1e7b1bcc148f29d748d4a6b561902c95e4a9f36"
	require.Len(t, g.GetBootStakeholders(), 7)
	require.Equal(t, uint64(1), g.GetBootStakeholders()[stakeholder])

	require.Len(t, g.GetHeavyDelegation(), 7)
	hd := g.GetHeavyDelegation()[stakeholder]
	require.NotNil(t, hd)
	require.Equal(
		t,
		"558952d17442e8cc73f0c7dd606e329b38ed2ec0c1f83fe2567d28b21ef2223d"+
			"2d23640cd0531f75832b50e519631c48643fcfaa7168851645dce07b90d87f0e",
		hd.GetCert(),
	)
	require.Equal(
		t,
		"JEnSVQTPGriTx1+lAMkKhCNsMBDNPGw+NiEvNPh4ui6IdvxrO+WkQPTy5U865XB4"+
			"VFvi/zb7d+H1bilnztQNBg==",
		hd.GetDelegatePk(),
	)
	require.Equal(
		t,
		"6hSFCotivD08t02n43RMiaF9LzwtYVrFMu/WX6ShfEsxfdXFL5Y6c+DwHSZOCywU"+
			"0RJz5er2icIO03UytC9NTg==",
		hd.GetIssuerPk(),
	)
	require.Equal(t, uint32(0), hd.GetOmega())

	require.Len(t, g.GetNonAvvmBalances(), 8)
	require.Equal(
		t,
		"0",
		g.GetNonAvvmBalances()["FHnt4NL7yPXjpZtYj1YUiX9QYYUZGXDT9gA2PJXQFkTSMx3EgawXK5BUrCHdhe2"],
	)
	// Preview's Byron genesis has an empty AVVM distribution.
	require.Empty(t, g.GetAvvmDistr())
}

func TestBuildCardanoGenesisByronMainnetAvvm(t *testing.T) {
	t.Parallel()
	g := loadEmbeddedGenesis(t, "mainnet")

	require.Len(t, g.GetAvvmDistr(), 14505)
	require.Equal(
		t,
		"9999300000000",
		g.GetAvvmDistr()["-0BJDi-gauylk4LptQTgjMeo7kY9lTCbZv12vwOSTZk="],
	)
}

func TestBuildCardanoGenesisAlonzoPreview(t *testing.T) {
	t.Parallel()
	g := loadEmbeddedGenesis(t, "preview")

	require.Equal(t, int64(34482), g.GetLovelacePerUtxoWord().GetInt())
	require.Equal(t, rat(721, 10000000), g.GetExecutionPrices().GetSteps())
	require.Equal(t, rat(577, 10000), g.GetExecutionPrices().GetMemory())
	require.Equal(t, uint64(10000000), g.GetMaxTxExUnits().GetMemory())
	require.Equal(t, uint64(10000000000), g.GetMaxTxExUnits().GetSteps())
	require.Equal(t, uint64(50000000), g.GetMaxBlockExUnits().GetMemory())
	require.Equal(t, uint64(40000000000), g.GetMaxBlockExUnits().GetSteps())
	require.Equal(t, uint32(5000), g.GetMaxValueSize())
	require.Equal(t, uint32(150), g.GetCollateralPercentage())
	require.Equal(t, uint32(3), g.GetMaxCollateralInputs())

	v1 := g.GetCostModels().GetPlutusV1().GetValues()
	require.Len(t, v1, 166)
	// addInteger-cpu-arguments-intercept, the first PlutusV1 parameter.
	require.Equal(t, int64(197209), v1[0])
	require.Nil(t, g.GetCostModels().GetPlutusV2())
}

func TestBuildCardanoGenesisConwayPreview(t *testing.T) {
	t.Parallel()
	g := loadEmbeddedGenesis(t, "preview")

	require.Equal(t, uint64(0), g.GetCommitteeMinSize())
	require.Equal(t, uint64(365), g.GetCommitteeMaxTermLength())
	require.Equal(t, uint64(30), g.GetGovActionLifetime())
	require.Equal(t, int64(100000000000), g.GetGovActionDeposit().GetInt())
	require.Equal(t, int64(500000000), g.GetDrepDeposit().GetInt())
	require.Equal(t, uint64(20), g.GetDrepActivity())
	require.Equal(t, rat(15, 1), g.GetMinFeeRefScriptCostPerByte())

	pvt := g.GetPoolVotingThresholds()
	require.Equal(t, rat(51, 100), pvt.GetMotionNoConfidence())
	require.Equal(t, rat(51, 100), pvt.GetCommitteeNormal())
	require.Equal(t, rat(51, 100), pvt.GetCommitteeNoConfidence())
	require.Equal(t, rat(51, 100), pvt.GetHardForkInitiation())
	require.Equal(t, rat(51, 100), pvt.GetPpSecurityGroup())

	dvt := g.GetDrepVotingThresholds()
	require.Equal(t, rat(67, 100), dvt.GetMotionNoConfidence())
	require.Equal(t, rat(67, 100), dvt.GetCommitteeNormal())
	require.Equal(t, rat(3, 5), dvt.GetCommitteeNoConfidence())
	require.Equal(t, rat(3, 4), dvt.GetUpdateToConstitution())
	require.Equal(t, rat(3, 5), dvt.GetHardForkInitiation())
	require.Equal(t, rat(67, 100), dvt.GetPpNetworkGroup())
	require.Equal(t, rat(67, 100), dvt.GetPpEconomicGroup())
	require.Equal(t, rat(67, 100), dvt.GetPpTechnicalGroup())
	require.Equal(t, rat(3, 4), dvt.GetPpGovGroup())
	require.Equal(t, rat(67, 100), dvt.GetTreasuryWithdrawal())

	committee := g.GetCommittee()
	require.Equal(t, rat(2, 3), committee.GetThreshold())
	require.Equal(
		t,
		map[string]uint64{
			"ff9babf23fef3f54ec29132c07a8e23807d7b395b143ecd8ff79f4c7": 1000,
		},
		committee.GetMembers(),
	)

	constitution := g.GetConstitution()
	require.Equal(
		t,
		"ipfs://bafkreifnwj6zpu3ixa4siz2lndqybyc5wnnt3jkwyutci4e2tmbnj3xrdm",
		constitution.GetAnchor().GetUrl(),
	)
	require.Equal(
		t,
		mustHex(
			t,
			"ca41a91f399259bcefe57f9858e91f6d00e1a38d6d9c63d4052914ea7bd70cb2",
		),
		constitution.GetAnchor().GetContentHash(),
	)
	require.Equal(
		t,
		mustHex(t, "fa24fb305126805cf2164c161d852a0e7330cf988f1fe558cf7d4a64"),
		constitution.GetHash(),
	)

	require.Len(t, g.GetCostModels().GetPlutusV3().GetValues(), 251)
}

// The Byron ledger keeps only the set of genesis keys, so cardano-node
// reports weight 1 for every boot stakeholder whatever the file says.
func TestAddByronGenesisBootStakeholdersWeightOne(t *testing.T) {
	t.Parallel()
	ret := &utxorpcCardano.Genesis{}
	err := addByronGenesis(ret, &byron.ByronGenesis{
		BootStakeholders: map[string]int{
			"aa": 1,
			"bb": 2,
			"cc": -1,
		},
	})
	require.NoError(t, err)
	require.Equal(
		t,
		map[string]uint64{"aa": 1, "bb": 1, "cc": 1},
		ret.GetBootStakeholders(),
	)
}

// cardano-node parses Byron balances to integers and prints them back, so a
// non-canonical amount in the file comes back in canonical decimal form.
func TestAddByronGenesisBalancesCanonical(t *testing.T) {
	t.Parallel()
	ret := &utxorpcCardano.Genesis{}
	err := addByronGenesis(ret, &byron.ByronGenesis{
		AvvmDistr:       map[string]string{"k": "0010"},
		NonAvvmBalances: map[string]string{"a": "007"},
	})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"k": "10"}, ret.GetAvvmDistr())
	require.Equal(t, map[string]string{"a": "7"}, ret.GetNonAvvmBalances())

	err = addByronGenesis(&utxorpcCardano.Genesis{}, &byron.ByronGenesis{
		NonAvvmBalances: map[string]string{"a": "lots"},
	})
	require.Error(t, err)
}

type genesisLedger struct {
	UtxorpcLedgerState
	cfg *cardano.CardanoNodeConfig
}

func (l genesisLedger) CardanoNodeConfig() *cardano.CardanoNodeConfig {
	return l.cfg
}

func TestReadGenesisChainIdentity(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"mainnet", "prime-mainnet", "prime-testnet"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
				cardano.EmbeddedConfigFS, cardano.EmbeddedConfigPath(name),
			)
			require.NoError(t, err)
			srv := newByronQueryServer(t, genesisLedger{cfg: cfg})
			resp, err := srv.ReadGenesis(
				t.Context(), connect.NewRequest(&query.ReadGenesisRequest{}),
			)
			require.NoError(t, err)
			require.Equal(t, "cardano:"+name, resp.Msg.GetCaip2())
			require.Equal(
				t,
				mustHex(t, cfg.ShelleyGenesisHash),
				resp.Msg.GetGenesis(),
			)
		})
	}
}

// TestReadGenesisVectorChainIdentity covers the networks that share Cardano
// mainnet's magic and that gouroboros does not register.
func TestReadGenesisVectorChainIdentity(t *testing.T) {
	t.Parallel()
	for name, hash := range map[string]string{
		"vector-mainnet": "2dc036ec7f13994762414806fd83efe6e04086b8b978d0f8093cfa33e5668eea",
		"vector-testnet": "e0cee684c016ea3bb360b48878f48c2cc5961939bca0943be9e5162b186c039c",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
				cardano.EmbeddedConfigFS, cardano.EmbeddedConfigPath("mainnet"),
			)
			require.NoError(t, err)
			cfg.ShelleyGenesisHash = hash
			srv := newByronQueryServer(t, genesisLedger{cfg: cfg})
			resp, err := srv.ReadGenesis(
				t.Context(), connect.NewRequest(&query.ReadGenesisRequest{}),
			)
			require.NoError(t, err)
			require.Equal(t, "cardano:"+name, resp.Msg.GetCaip2())
		})
	}
}
