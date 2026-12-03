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

package blockfrost

import (
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strconv"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// The functions below render a governance action as cardano-ledger's JSON,
// which db-sync stores as the proposal description and Blockfrost serves.

func ledgerActionID(id *lcommon.GovActionId) any {
	if id == nil {
		return nil
	}
	return map[string]any{
		"txId":        hex.EncodeToString(id.TransactionId[:]),
		"govActionIx": id.GovActionIdx,
	}
}

func ledgerCredential(script bool, hash []byte) map[string]string {
	if script {
		return map[string]string{"scriptHash": hex.EncodeToString(hash)}
	}
	return map[string]string{"keyHash": hex.EncodeToString(hash)}
}

// ledgerCredentialKey is a credential as a JSON object key.
func ledgerCredentialKey(script bool, hash []byte) string {
	if script {
		return "scriptHash-" + hex.EncodeToString(hash)
	}
	return "keyHash-" + hex.EncodeToString(hash)
}

func ledgerRewardAccount(addr *lcommon.Address) map[string]any {
	network := "Testnet"
	if addr.NetworkId() == lcommon.AddressNetworkMainnet {
		network = "Mainnet"
	}
	hash := addr.StakeKeyHash()
	return map[string]any{
		"network": network,
		"credential": ledgerCredential(
			addr.Type() == lcommon.AddressTypeNoneScript, hash[:],
		),
	}
}

// ledgerRational is a unit interval as the ledger renders it: a JSON number
// when the value has a finite decimal expansion of fewer than 19 places, as
// 0.66 does, and its numerator and denominator otherwise, as for 7/19 or
// 1/524288 (BoundedRatio's ToJSON: the expansion is limited to
// maxDecimalsWord64 = 19 places and fails on reaching it).
func ledgerRational(r *big.Rat) any {
	if r == nil {
		return nil
	}
	// A denominator of 2^a 5^b has a decimal expansion of max(a, b) places.
	rest := new(big.Int).Set(r.Denom())
	places := map[int64]int{}
	for _, factor := range []int64{2, 5} {
		f := big.NewInt(factor)
		for new(big.Int).Rem(rest, f).Sign() == 0 {
			rest.Quo(rest, f)
			places[factor]++
		}
	}
	decimals := max(places[2], places[5])
	if !rest.IsInt64() || rest.Int64() != 1 || decimals >= maxLedgerDecimals {
		return map[string]any{
			"numerator":   r.Num(),
			"denominator": r.Denom(),
		}
	}
	return json.Number(r.FloatString(decimals))
}

// maxLedgerDecimals is the decimal places at which the ledger stops
// rendering a ratio as a number and falls back to its numerator and
// denominator.
const maxLedgerDecimals = 19

func ledgerRat(r *cbor.Rat) any {
	if r == nil {
		return nil
	}
	return ledgerRational(r.Rat)
}

// ledgerParameterUpdate renders the parameters an update sets, under
// cardano-ledger's Conway PParams JSON names; parameters it leaves alone are
// absent.
func ledgerParameterUpdate(u *conway.ConwayProtocolParameterUpdate) map[string]any {
	ret := map[string]any{}
	setUint := func(name string, v *uint) {
		if v != nil {
			ret[name] = *v
		}
	}
	setUint64 := func(name string, v *uint64) {
		if v != nil {
			ret[name] = *v
		}
	}
	setRat := func(name string, v *cbor.Rat) {
		if v != nil {
			ret[name] = ledgerRat(v)
		}
	}
	setUint("txFeePerByte", u.MinFeeA)
	setUint("txFeeFixed", u.MinFeeB)
	setUint("maxBlockBodySize", u.MaxBlockBodySize)
	setUint("maxTxSize", u.MaxTxSize)
	setUint("maxBlockHeaderSize", u.MaxBlockHeaderSize)
	setUint("stakeAddressDeposit", u.KeyDeposit)
	setUint("stakePoolDeposit", u.PoolDeposit)
	setUint("poolRetireMaxEpoch", u.MaxEpoch)
	setUint("stakePoolTargetNum", u.NOpt)
	setRat("poolPledgeInfluence", u.A0)
	setRat("monetaryExpansion", u.Rho)
	setRat("treasuryCut", u.Tau)
	if v := u.ProtocolVersion; v != nil {
		ret["protocolVersion"] = map[string]uint{"major": v.Major, "minor": v.Minor}
	}
	setUint64("minPoolCost", u.MinPoolCost)
	setUint64("utxoCostPerByte", u.AdaPerUtxoByte)
	if u.CostModels != nil {
		models := make(map[string][]int64, len(u.CostModels))
		for language, costs := range u.CostModels {
			models["PlutusV"+strconv.FormatUint(uint64(language)+1, 10)] = costs
		}
		ret["costModels"] = models
	}
	if p := u.ExecutionCosts; p != nil {
		ret["executionUnitPrices"] = map[string]any{
			"priceMemory": ledgerRat(p.MemPrice),
			"priceSteps":  ledgerRat(p.StepPrice),
		}
	}
	if e := u.MaxTxExUnits; e != nil {
		ret["maxTxExecutionUnits"] = map[string]int64{"memory": e.Memory, "steps": e.Steps}
	}
	if e := u.MaxBlockExUnits; e != nil {
		ret["maxBlockExecutionUnits"] = map[string]int64{"memory": e.Memory, "steps": e.Steps}
	}
	setUint("maxValueSize", u.MaxValueSize)
	setUint("collateralPercentage", u.CollateralPercentage)
	setUint("maxCollateralInputs", u.MaxCollateralInputs)
	if t := u.PoolVotingThresholds; t != nil {
		ret["poolVotingThresholds"] = map[string]any{
			"motionNoConfidence":    ledgerRat(&t.MotionNoConfidence),
			"committeeNormal":       ledgerRat(&t.CommitteeNormal),
			"committeeNoConfidence": ledgerRat(&t.CommitteeNoConfidence),
			"hardForkInitiation":    ledgerRat(&t.HardForkInitiation),
			"ppSecurityGroup":       ledgerRat(&t.PpSecurityGroup),
		}
	}
	if t := u.DRepVotingThresholds; t != nil {
		ret["dRepVotingThresholds"] = map[string]any{
			"motionNoConfidence":    ledgerRat(&t.MotionNoConfidence),
			"committeeNormal":       ledgerRat(&t.CommitteeNormal),
			"committeeNoConfidence": ledgerRat(&t.CommitteeNoConfidence),
			"updateToConstitution":  ledgerRat(&t.UpdateToConstitution),
			"hardForkInitiation":    ledgerRat(&t.HardForkInitiation),
			"ppNetworkGroup":        ledgerRat(&t.PpNetworkGroup),
			"ppEconomicGroup":       ledgerRat(&t.PpEconomicGroup),
			"ppTechnicalGroup":      ledgerRat(&t.PpTechnicalGroup),
			"ppGovGroup":            ledgerRat(&t.PpGovGroup),
			"treasuryWithdrawal":    ledgerRat(&t.TreasuryWithdrawal),
		}
	}
	setUint("committeeMinSize", u.MinCommitteeSize)
	setUint64("committeeMaxTermLength", u.CommitteeTermLimit)
	setUint64("govActionLifetime", u.GovActionValidityPeriod)
	setUint64("govActionDeposit", u.GovActionDeposit)
	setUint64("dRepDeposit", u.DRepDeposit)
	setUint64("dRepActivity", u.DRepInactivityPeriod)
	setRat("minFeeRefScriptCostPerByte", u.MinFeeRefScriptCostPerByte)
	return ret
}

// ledgerConstitution renders a constitution as the ledger does: the script
// key is present only when the constitution names a guardrail script.
func ledgerConstitution(anchor lcommon.GovAnchor, script []byte) map[string]any {
	ret := map[string]any{
		"anchor": map[string]string{
			"url":      anchor.Url,
			"dataHash": hex.EncodeToString(anchor.DataHash[:]),
		},
	}
	if len(script) > 0 {
		ret["script"] = hex.EncodeToString(script)
	}
	return ret
}
