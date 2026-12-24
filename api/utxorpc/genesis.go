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
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

// The Byron, Alonzo and Conway sections follow cardano-node's UTxO RPC
// server (cardano-rpc's Type/Genesis.hs): Byron quantities are decimal
// strings in the genesis file's own units, the Alonzo genesis supplies only
// the PlutusV1 cost model and the Conway genesis only PlutusV3, and the
// Byron ftsSeed, VSS certificates and VSS TTLs are left unset.

func addByronGenesis(
	ret *utxorpcCardano.Genesis,
	g *byron.ByronGenesis,
) error {
	if g.StartTime < 0 {
		return fmt.Errorf("byron start time out of range: %d", g.StartTime)
	}
	ret.StartTime = uint64(g.StartTime)

	k, err := uint32FromInt(g.ProtocolConsts.K, "byron k")
	if err != nil {
		return err
	}
	magic, err := uint32FromInt(
		g.ProtocolConsts.ProtocolMagic,
		"byron protocol magic",
	)
	if err != nil {
		return err
	}
	ret.ProtocolConsts = &utxorpcCardano.ProtocolConsts{
		K:             k,
		ProtocolMagic: magic,
	}

	bvd := g.BlockVersionData
	scriptVersion, err := uint32FromInt(
		bvd.ScriptVersion,
		"byron script version",
	)
	if err != nil {
		return err
	}
	ret.BlockVersionData = &utxorpcCardano.BlockVersionData{
		ScriptVersion:     scriptVersion,
		SlotDuration:      strconv.Itoa(bvd.SlotDuration),
		MaxBlockSize:      strconv.Itoa(bvd.MaxBlockSize),
		MaxHeaderSize:     strconv.Itoa(bvd.MaxHeaderSize),
		MaxTxSize:         strconv.Itoa(bvd.MaxTxSize),
		MaxProposalSize:   strconv.Itoa(bvd.MaxProposalSize),
		MpcThd:            strconv.FormatInt(bvd.MpcThd, 10),
		HeavyDelThd:       strconv.FormatInt(bvd.HeavyDelThd, 10),
		UpdateVoteThd:     strconv.FormatInt(bvd.UpdateVoteThd, 10),
		UpdateProposalThd: strconv.FormatInt(bvd.UpdateProposalThd, 10),
		UpdateImplicit:    strconv.Itoa(bvd.UpdateImplicit),
		UnlockStakeEpoch:  strconv.FormatUint(bvd.UnlockStakeEpoch, 10),
		SoftforkRule: &utxorpcCardano.SoftforkRule{
			InitThd: strconv.FormatInt(bvd.SoftforkRule.InitThd, 10),
			MinThd:  strconv.FormatInt(bvd.SoftforkRule.MinThd, 10),
			ThdDecrement: strconv.FormatInt(
				bvd.SoftforkRule.ThdDecrement,
				10,
			),
		},
		TxFeePolicy: &utxorpcCardano.TxFeePolicy{
			Multiplier: strconv.FormatInt(bvd.TxFeePolicy.Multiplier, 10),
			Summand:    strconv.FormatInt(bvd.TxFeePolicy.Summand, 10),
		},
	}

	if ret.AvvmDistr, err = byronBalances(g.AvvmDistr, "AVVM"); err != nil {
		return err
	}
	if ret.NonAvvmBalances, err = byronBalances(
		g.NonAvvmBalances,
		"non-AVVM",
	); err != nil {
		return err
	}
	if len(g.BootStakeholders) > 0 {
		ret.BootStakeholders = make(
			map[string]uint64,
			len(g.BootStakeholders),
		)
		// The Byron ledger keeps only the set of genesis keys, so
		// cardano-node reports weight 1 whatever the file says.
		for k := range g.BootStakeholders {
			ret.BootStakeholders[k] = 1
		}
	}
	if len(g.HeavyDelegation) > 0 {
		ret.HeavyDelegation = make(
			map[string]*utxorpcCardano.HeavyDelegation,
			len(g.HeavyDelegation),
		)
		for k, v := range g.HeavyDelegation {
			omega, err := uint32FromInt(v.Omega, "byron heavy delegation omega")
			if err != nil {
				return err
			}
			ret.HeavyDelegation[k] = &utxorpcCardano.HeavyDelegation{
				Cert:       v.Cert,
				DelegatePk: v.DelegatePk,
				IssuerPk:   v.IssuerPk,
				Omega:      omega,
			}
		}
	}
	return nil
}

// byronBalances renders each lovelace amount in canonical decimal form, as
// cardano-node does after parsing the genesis file.
func byronBalances(
	in map[string]string,
	label string,
) (map[string]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		amount, ok := new(big.Int).SetString(v, 10)
		if !ok || amount.Sign() < 0 {
			return nil, fmt.Errorf(
				"byron %s balance for %s is not a lovelace amount: %q",
				label,
				k,
				v,
			)
		}
		out[k] = amount.String()
	}
	return out, nil
}

func addAlonzoGenesis(
	ret *utxorpcCardano.Genesis,
	g *alonzo.AlonzoGenesis,
) error {
	if g.ExecutionPrices.Steps == nil || g.ExecutionPrices.Mem == nil {
		return errors.New("alonzo execution prices missing")
	}
	priceSteps, err := rationalToUtxorpc(
		g.ExecutionPrices.Steps.Rat,
		"alonzo step price",
	)
	if err != nil {
		return err
	}
	priceMem, err := rationalToUtxorpc(
		g.ExecutionPrices.Mem.Rat,
		"alonzo memory price",
	)
	if err != nil {
		return err
	}
	maxValueSize, err := uint32FromUint(g.MaxValueSize, "max value size")
	if err != nil {
		return err
	}
	collateralPercentage, err := uint32FromUint(
		g.CollateralPercentage,
		"collateral percentage",
	)
	if err != nil {
		return err
	}
	maxCollateralInputs, err := uint32FromUint(
		g.MaxCollateralInputs,
		"max collateral inputs",
	)
	if err != nil {
		return err
	}

	ret.LovelacePerUtxoWord = lcommon.ToUtxorpcBigInt(g.LovelacePerUtxoWord)
	ret.ExecutionPrices = &utxorpcCardano.ExPrices{
		Steps:  priceSteps,
		Memory: priceMem,
	}
	ret.MaxTxExUnits = &utxorpcCardano.ExUnits{
		Steps:  g.MaxTxExUnits.Steps,
		Memory: g.MaxTxExUnits.Mem,
	}
	ret.MaxBlockExUnits = &utxorpcCardano.ExUnits{
		Steps:  g.MaxBlockExUnits.Steps,
		Memory: g.MaxBlockExUnits.Mem,
	}
	ret.MaxValueSize = maxValueSize
	ret.CollateralPercentage = collateralPercentage
	ret.MaxCollateralInputs = maxCollateralInputs
	if v1, ok := g.CostModels["PlutusV1"]; ok {
		genesisCostModels(ret).PlutusV1 = &utxorpcCardano.CostModel{
			Values: v1,
		}
	}
	return nil
}

func addConwayGenesis(
	ret *utxorpcCardano.Genesis,
	g *conway.ConwayGenesis,
) error {
	minFeeRefScriptCostPerByte, err := genesisRatToUtxorpc(
		g.MinFeeRefScriptCostPerByte,
		"min fee ref script cost per byte",
	)
	if err != nil {
		return err
	}
	pvt := g.PoolVotingThresholds
	poolThresholds, err := genesisRatsToUtxorpc(
		"pool voting threshold",
		pvt.MotionNoConfidence,
		pvt.CommitteeNormal,
		pvt.CommitteeNoConfidence,
		pvt.HardForkInitiation,
		pvt.PpSecurityGroup,
	)
	if err != nil {
		return err
	}
	dvt := g.DRepVotingThresholds
	drepThresholds, err := genesisRatsToUtxorpc(
		"DRep voting threshold",
		dvt.MotionNoConfidence,
		dvt.CommitteeNormal,
		dvt.CommitteeNoConfidence,
		dvt.UpdateToConstitution,
		dvt.HardForkInitiation,
		dvt.PpNetworkGroup,
		dvt.PpEconomicGroup,
		dvt.PpTechnicalGroup,
		dvt.PpGovGroup,
		dvt.TreasuryWithdrawal,
	)
	if err != nil {
		return err
	}
	committeeThreshold, err := genesisRatToUtxorpc(
		g.Committee.Threshold,
		"committee threshold",
	)
	if err != nil {
		return err
	}
	committeeMembers := make(map[string]uint64, len(g.Committee.Members))
	for k, v := range g.Committee.Members {
		// Members are keyed "keyHash-<hex>" or "scriptHash-<hex>";
		// cardano-node reports the bare credential hash.
		_, credHex, ok := strings.Cut(k, "-")
		if !ok {
			return fmt.Errorf("committee member %q has no credential type", k)
		}
		if v < 0 {
			return fmt.Errorf(
				"committee member %s expiry out of range: %d",
				k,
				v,
			)
		}
		committeeMembers[credHex] = uint64(v)
	}
	anchorHash, err := hex.DecodeString(g.Constitution.Anchor.DataHash)
	if err != nil {
		return fmt.Errorf("decode constitution anchor hash: %w", err)
	}
	guardrailHash, err := hex.DecodeString(g.Constitution.Script)
	if err != nil {
		return fmt.Errorf("decode constitution script hash: %w", err)
	}

	ret.CommitteeMinSize = uint64(g.MinCommitteeSize)
	ret.CommitteeMaxTermLength = g.CommitteeTermLimit
	ret.GovActionLifetime = g.GovActionValidityPeriod
	ret.GovActionDeposit = lcommon.ToUtxorpcBigInt(g.GovActionDeposit)
	ret.DrepDeposit = lcommon.ToUtxorpcBigInt(g.DRepDeposit)
	ret.DrepActivity = g.DRepInactivityPeriod
	ret.MinFeeRefScriptCostPerByte = minFeeRefScriptCostPerByte
	ret.PoolVotingThresholds = &utxorpcCardano.PoolVotingThresholds{
		MotionNoConfidence:    poolThresholds[0],
		CommitteeNormal:       poolThresholds[1],
		CommitteeNoConfidence: poolThresholds[2],
		HardForkInitiation:    poolThresholds[3],
		PpSecurityGroup:       poolThresholds[4],
	}
	ret.DrepVotingThresholds = &utxorpcCardano.DRepVotingThresholds{
		MotionNoConfidence:    drepThresholds[0],
		CommitteeNormal:       drepThresholds[1],
		CommitteeNoConfidence: drepThresholds[2],
		UpdateToConstitution:  drepThresholds[3],
		HardForkInitiation:    drepThresholds[4],
		PpNetworkGroup:        drepThresholds[5],
		PpEconomicGroup:       drepThresholds[6],
		PpTechnicalGroup:      drepThresholds[7],
		PpGovGroup:            drepThresholds[8],
		TreasuryWithdrawal:    drepThresholds[9],
	}
	ret.Committee = &utxorpcCardano.Committee{
		Members:   committeeMembers,
		Threshold: committeeThreshold,
	}
	ret.Constitution = &utxorpcCardano.Constitution{
		Anchor: &utxorpcCardano.Anchor{
			Url:         g.Constitution.Anchor.Url,
			ContentHash: anchorHash,
		},
		Hash: guardrailHash,
	}
	genesisCostModels(ret).PlutusV3 = &utxorpcCardano.CostModel{
		Values: g.PlutusV3CostModel,
	}
	return nil
}

func genesisCostModels(
	ret *utxorpcCardano.Genesis,
) *utxorpcCardano.CostModelMap {
	if ret.GetCostModels() == nil {
		ret.CostModels = &utxorpcCardano.CostModelMap{}
	}
	return ret.GetCostModels()
}

func genesisRatToUtxorpc(
	r *lcommon.GenesisRat,
	label string,
) (*utxorpcCardano.RationalNumber, error) {
	if r == nil {
		return nil, fmt.Errorf("%s is nil", label)
	}
	return rationalToUtxorpc(r.Rat, label)
}

func genesisRatsToUtxorpc(
	label string,
	rats ...*lcommon.GenesisRat,
) ([]*utxorpcCardano.RationalNumber, error) {
	ret := make([]*utxorpcCardano.RationalNumber, len(rats))
	for i, r := range rats {
		v, err := genesisRatToUtxorpc(r, fmt.Sprintf("%s %d", label, i))
		if err != nil {
			return nil, err
		}
		ret[i] = v
	}
	return ret, nil
}
