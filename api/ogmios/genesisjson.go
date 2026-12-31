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
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// GenesisSource holds the node's genesis configurations. Each method returns
// nil when the node configuration names no genesis file for that era.
type GenesisSource interface {
	ByronGenesis() *byron.ByronGenesis
	ShelleyGenesis() *shelley.ShelleyGenesis
	AlonzoGenesis() *alonzo.AlonzoGenesis
	ConwayGenesis() *conway.ConwayGenesis
	DijkstraGenesis() *dijkstra.DijkstraGenesis
}

// Ogmios hard-codes the Conway reference script fee tiers: the genesis holds
// only the base price.
const (
	conwayRefScriptCostStride        = 25600
	conwayRefScriptCostMultiplierNum = 12
	conwayRefScriptCostMultiplierDen = 10
)

func encodeByronGenesis(g *byron.ByronGenesis) (map[string]any, error) {
	keyHashes := make([]string, 0, len(g.BootStakeholders))
	for keyHash := range g.BootStakeholders {
		keyHashes = append(keyHashes, keyHash)
	}
	slices.Sort(keyHashes)
	delegations := make(map[string]any, len(g.HeavyDelegation))
	for keyHash, delegation := range g.HeavyDelegation {
		issuer, err := base64Hex(base64.StdEncoding, delegation.IssuerPk)
		if err != nil {
			return nil, fmt.Errorf("heavy delegation issuer: %w", err)
		}
		delegate, err := base64Hex(base64.StdEncoding, delegation.DelegatePk)
		if err != nil {
			return nil, fmt.Errorf("heavy delegation delegate: %w", err)
		}
		delegations[keyHash] = map[string]any{
			"issuer":   map[string]any{"verificationKey": issuer},
			"delegate": map[string]any{"verificationKey": delegate},
		}
	}
	funds := make(map[string]any, len(g.NonAvvmBalances))
	for address, balance := range g.NonAvvmBalances {
		amount, err := decimalLovelace(balance)
		if err != nil {
			return nil, fmt.Errorf("balance of %s: %w", address, err)
		}
		funds[address] = amount
	}
	vouchers := make(map[string]any, len(g.AvvmDistr))
	for key, balance := range g.AvvmDistr {
		redeemKey, err := base64Hex(base64.URLEncoding, key)
		if err != nil {
			return nil, fmt.Errorf("voucher key %s: %w", key, err)
		}
		amount, err := decimalLovelace(balance)
		if err != nil {
			return nil, fmt.Errorf("voucher of %s: %w", key, err)
		}
		vouchers[redeemKey] = amount
	}
	return map[string]any{
		"era":                "byron",
		"genesisKeyHashes":   keyHashes,
		"genesisDelegations": delegations,
		"startTime":          encodeUTCTime(time.Unix(int64(g.StartTime), 0)),
		"initialFunds":       funds,
		"initialVouchers":    vouchers,
		"securityParameter":  g.ProtocolConsts.K,
		"networkMagic":       g.ProtocolConsts.ProtocolMagic,
		"updatableParameters": encodeByronParameters(
			g.BlockVersionData,
		),
	}, nil
}

func encodeByronParameters(p byron.ByronGenesisBlockVersionData) map[string]any {
	// The genesis keeps each threshold as parts of the same scale a Byron
	// update proposal uses.
	portion := func(parts int64) string {
		r := new(big.Rat).SetFrac(
			big.NewInt(parts), big.NewInt(byronLovelacePortionScale),
		)
		return r.Num().String() + "/" + r.Denom().String()
	}
	// The genesis keeps the fee policy scaled by 10^9.
	nano := big.NewInt(1_000_000_000)
	return map[string]any{
		"scriptVersion":                  p.ScriptVersion,
		"slotDuration":                   p.SlotDuration,
		"maxBlockBodySize":               map[string]any{"bytes": p.MaxBlockSize},
		"maxBlockHeaderSize":             map[string]any{"bytes": p.MaxHeaderSize},
		"maxTransactionSize":             map[string]any{"bytes": p.MaxTxSize},
		"maxUpdateProposalSize":          map[string]any{"bytes": p.MaxProposalSize},
		"multiPartyComputationThreshold": portion(p.MpcThd),
		"heavyDelegationThreshold":       portion(p.HeavyDelThd),
		"updateVoteThreshold":            portion(p.UpdateVoteThd),
		"updateProposalThreshold":        portion(p.UpdateProposalThd),
		"updateProposalTimeToLive":       p.UpdateImplicit,
		"unlockStakeEpoch":               p.UnlockStakeEpoch,
		"softForkInitThreshold":          portion(p.SoftforkRule.InitThd),
		"softForkMinThreshold":           portion(p.SoftforkRule.MinThd),
		"softForkDecrementThreshold":     portion(p.SoftforkRule.ThdDecrement),
		"minFeeConstant": lovelace(roundHalfEven(
			big.NewInt(p.TxFeePolicy.Summand), nano,
		)),
		"minFeeCoefficient": jsonInteger{roundHalfEven(
			big.NewInt(p.TxFeePolicy.Multiplier), nano,
		)},
	}
}

func encodeShelleyGenesis(g *shelley.ShelleyGenesis) (map[string]any, error) {
	activeSlots, err := ratString(g.ActiveSlotsCoeff.Rat)
	if err != nil {
		return nil, fmt.Errorf("active slots coefficient: %w", err)
	}
	if g.SlotLength.Rat == nil {
		return nil, errors.New("missing slot length")
	}
	// Ogmios writes a slot length in whole milliseconds, rounded down.
	slotLength := new(big.Int).Quo(
		new(big.Int).Mul(g.SlotLength.Num(), big.NewInt(1000)),
		g.SlotLength.Denom(),
	)
	params, err := encodeShelleyGenesisParameters(g.ProtocolParameters)
	if err != nil {
		return nil, err
	}
	delegates, err := encodeGenesisDelegates(g.GenDelegs)
	if err != nil {
		return nil, err
	}
	funds := make(map[string]any, len(g.InitialFunds))
	for raw, amount := range g.InitialFunds {
		addrBytes, err := hex.DecodeString(raw)
		if err != nil {
			return nil, fmt.Errorf("initial funds address %s: %w", raw, err)
		}
		addr, err := lcommon.NewAddressFromBytes(addrBytes)
		if err != nil {
			return nil, fmt.Errorf("initial funds address %s: %w", raw, err)
		}
		funds[addr.String()] = lovelaceUint(amount)
	}
	pools := make(map[string]any, len(g.Staking.Pools))
	for raw, pool := range g.Staking.Pools {
		encoded, err := encodePoolParams(&pool)
		if err != nil {
			return nil, fmt.Errorf("genesis stake pool %s: %w", raw, err)
		}
		id, ok := encoded["id"].(string)
		if !ok {
			return nil, fmt.Errorf("genesis stake pool %s has no id", raw)
		}
		pools[id] = encoded
	}
	delegators := make(map[string]any, len(g.Staking.Stake))
	for credential, pool := range g.Staking.Stake {
		poolHash, err := hex.DecodeString(pool)
		if err != nil || len(poolHash) != lcommon.Blake2b224Size {
			return nil, fmt.Errorf("genesis delegation to pool %q", pool)
		}
		delegators[credential] = lcommon.PoolId(poolHash).String()
	}
	return map[string]any{
		"era":                    "shelley",
		"startTime":              encodeUTCTime(g.SystemStart),
		"networkMagic":           g.NetworkMagic,
		"network":                strings.ToLower(g.NetworkId),
		"activeSlotsCoefficient": activeSlots,
		"securityParameter":      g.SecurityParam,
		"epochLength":            g.EpochLength,
		"slotsPerKesPeriod":      g.SlotsPerKESPeriod,
		"maxKesEvolutions":       g.MaxKESEvolutions,
		"slotLength":             map[string]any{"milliseconds": slotLength},
		"updateQuorum":           g.UpdateQuorum,
		"maxLovelaceSupply":      g.MaxLovelaceSupply,
		"initialParameters":      params,
		"initialDelegates":       delegates,
		"initialFunds":           funds,
		"initialStakePools": map[string]any{
			"stakePools": pools,
			"delegators": delegators,
		},
	}, nil
}

func encodeShelleyGenesisParameters(
	p shelley.ShelleyGenesisProtocolParams,
) (map[string]any, error) {
	ratios := map[string]*cbor.Rat{
		"stakePoolPledgeInfluence":      p.A0,
		"monetaryExpansion":             p.Rho,
		"treasuryExpansion":             p.Tau,
		"federatedBlockProductionRatio": p.Decentralization,
	}
	ret := map[string]any{
		"minFeeCoefficient":             p.MinFeeA,
		"minFeeConstant":                lovelaceUint(uint64(p.MinFeeB)),
		"maxBlockBodySize":              map[string]any{"bytes": p.MaxBlockBodySize},
		"maxBlockHeaderSize":            map[string]any{"bytes": p.MaxBlockHeaderSize},
		"maxTransactionSize":            map[string]any{"bytes": p.MaxTxSize},
		"stakeCredentialDeposit":        lovelaceUint(uint64(p.KeyDeposit)),
		"stakePoolDeposit":              lovelaceUint(uint64(p.PoolDeposit)),
		"stakePoolRetirementEpochBound": p.MaxEpoch,
		"desiredNumberOfStakePools":     p.NOpt,
		"minStakePoolCost":              lovelaceUint(uint64(p.MinPoolCost)),
		"extraEntropy":                  encodeExtraEntropy(p.ExtraEntropy),
		"minUtxoDepositConstant":        lovelaceUint(uint64(p.MinUtxoValue)),
		// The Shelley genesis has no per-byte UTxO deposit; Ogmios writes 0.
		"minUtxoDepositCoefficient": 0,
		"version": map[string]any{
			"major": p.ProtocolVersion.Major,
			"minor": p.ProtocolVersion.Minor,
		},
	}
	for key, r := range ratios {
		value, err := optionalRat(r)
		if err != nil {
			return nil, fmt.Errorf("initial parameter %s: %w", key, err)
		}
		ret[key] = value
	}
	return ret, nil
}

func encodeExtraEntropy(n lcommon.Nonce) string {
	if n.Type == lcommon.NonceTypeNeutral {
		return "neutral"
	}
	return hex.EncodeToString(n.Value[:])
}

// encodeGenesisDelegates lists the genesis delegations in genesis key hash
// order, as Ogmios writes the ledger's map.
func encodeGenesisDelegates(delegs map[string]map[string]string) ([]any, error) {
	issuers := make([]string, 0, len(delegs))
	for issuer := range delegs {
		issuers = append(issuers, issuer)
	}
	slices.Sort(issuers)
	ret := make([]any, 0, len(issuers))
	for _, issuer := range issuers {
		delegation := delegs[issuer]
		delegate, okDelegate := delegation["delegate"]
		vrf, okVrf := delegation["vrf"]
		if !okDelegate || !okVrf {
			return nil, fmt.Errorf("genesis delegation of %s is incomplete", issuer)
		}
		ret = append(ret, map[string]any{
			"issuer": map[string]any{"id": issuer},
			"delegate": map[string]any{
				"id":                     delegate,
				"vrfVerificationKeyHash": vrf,
			},
		})
	}
	return ret, nil
}

func encodeAlonzoGenesis(g *alonzo.AlonzoGenesis) (map[string]any, error) {
	memory, err := optionalRat(g.ExecutionPrices.Mem)
	if err != nil {
		return nil, fmt.Errorf("memory price: %w", err)
	}
	cpu, err := optionalRat(g.ExecutionPrices.Steps)
	if err != nil {
		return nil, fmt.Errorf("cpu price: %w", err)
	}
	// Ogmios writes only the Plutus V1 cost model of an Alonzo genesis.
	v1, ok := g.CostModels["PlutusV1"]
	if !ok {
		return nil, errors.New("alonzo genesis has no PlutusV1 cost model")
	}
	return map[string]any{
		"era": "alonzo",
		"updatableParameters": map[string]any{
			// An Alonzo deposit is per 8-byte word; Ogmios writes it per byte.
			"minUtxoDepositCoefficient": g.LovelacePerUtxoWord / 8,
			"plutusCostModels":          map[string]any{"plutus:v1": v1},
			"scriptExecutionPrices": map[string]any{
				"memory": memory,
				"cpu":    cpu,
			},
			"maxExecutionUnitsPerTransaction": map[string]any{
				"memory": g.MaxTxExUnits.Mem,
				"cpu":    g.MaxTxExUnits.Steps,
			},
			"maxExecutionUnitsPerBlock": map[string]any{
				"memory": g.MaxBlockExUnits.Mem,
				"cpu":    g.MaxBlockExUnits.Steps,
			},
			"maxValueSize":         map[string]any{"bytes": g.MaxValueSize},
			"collateralPercentage": g.CollateralPercentage,
			"maxCollateralInputs":  g.MaxCollateralInputs,
		},
	}, nil
}

func encodeConwayGenesis(g *conway.ConwayGenesis) (map[string]any, error) {
	var guardrails any
	if g.Constitution.Script != "" {
		guardrails = map[string]any{"hash": g.Constitution.Script}
	}
	committee, err := encodeGenesisCommittee(g.Committee)
	if err != nil {
		return nil, err
	}
	params, err := encodeConwayGenesisParameters(g)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"era": "conway",
		"constitution": map[string]any{
			"metadata": map[string]any{
				"url":  g.Constitution.Anchor.Url,
				"hash": g.Constitution.Anchor.DataHash,
			},
			"guardrails": guardrails,
		},
		"constitutionalCommittee": committee,
		"updatableParameters":     params,
	}, nil
}

// encodeGenesisCommittee lists the genesis committee in the ledger's
// credential order, each member with the epoch its mandate ends.
func encodeGenesisCommittee(c conway.ConwayGenesisCommittee) (map[string]any, error) {
	type member struct {
		cred  lcommon.Credential
		epoch int
	}
	members := make([]member, 0, len(c.Members))
	for key, epoch := range c.Members {
		cred, err := genesisCommitteeCredential(key)
		if err != nil {
			return nil, err
		}
		members = append(members, member{cred: cred, epoch: epoch})
	}
	slices.SortFunc(members, func(a, b member) int {
		return compareCredentials(a.cred, b.cred)
	})
	encoded := make([]any, 0, len(members))
	for _, m := range members {
		entry := encodeCommitteeMember(m.cred)
		entry["mandate"] = map[string]any{"epoch": m.epoch}
		encoded = append(encoded, entry)
	}
	quorum, err := optionalRat(c.Threshold)
	if err != nil {
		return nil, fmt.Errorf("committee quorum: %w", err)
	}
	return map[string]any{"members": encoded, "quorum": quorum}, nil
}

// genesisCommitteeCredential reads a Conway genesis committee key,
// "keyHash-<hex>" or "scriptHash-<hex>".
func genesisCommitteeCredential(key string) (lcommon.Credential, error) {
	credType := uint(lcommon.CredentialTypeAddrKeyHash)
	raw, found := strings.CutPrefix(key, "keyHash-")
	if !found {
		credType = lcommon.CredentialTypeScriptHash
		raw, found = strings.CutPrefix(key, "scriptHash-")
	}
	hash, err := hex.DecodeString(raw)
	if !found || err != nil || len(hash) != lcommon.Blake2b224Size {
		return lcommon.Credential{}, fmt.Errorf(
			"genesis committee member %q", key,
		)
	}
	return lcommon.Credential{
		CredType:   credType,
		Credential: lcommon.CredentialHash(hash),
	}, nil
}

func encodeConwayGenesisParameters(g *conway.ConwayGenesis) (map[string]any, error) {
	ratios := []struct {
		name string
		rat  *cbor.Rat
	}{
		{"pool noConfidence", g.PoolVotingThresholds.MotionNoConfidence},
		{"pool committee", g.PoolVotingThresholds.CommitteeNormal},
		{"pool committee no confidence", g.PoolVotingThresholds.CommitteeNoConfidence},
		{"pool hardForkInitiation", g.PoolVotingThresholds.HardForkInitiation},
		{"pool security", g.PoolVotingThresholds.PpSecurityGroup},
		{"drep noConfidence", g.DRepVotingThresholds.MotionNoConfidence},
		{"drep committee", g.DRepVotingThresholds.CommitteeNormal},
		{"drep committee no confidence", g.DRepVotingThresholds.CommitteeNoConfidence},
		{"drep constitution", g.DRepVotingThresholds.UpdateToConstitution},
		{"drep hardForkInitiation", g.DRepVotingThresholds.HardForkInitiation},
		{"drep network", g.DRepVotingThresholds.PpNetworkGroup},
		{"drep economic", g.DRepVotingThresholds.PpEconomicGroup},
		{"drep technical", g.DRepVotingThresholds.PpTechnicalGroup},
		{"drep governance", g.DRepVotingThresholds.PpGovGroup},
		{"drep treasuryWithdrawals", g.DRepVotingThresholds.TreasuryWithdrawal},
	}
	values := make(map[string]string, len(ratios))
	for _, r := range ratios {
		value, err := optionalRat(r.rat)
		if err != nil {
			return nil, fmt.Errorf("voting threshold %s: %w", r.name, err)
		}
		values[r.name] = value
	}
	if g.MinFeeRefScriptCostPerByte == nil ||
		g.MinFeeRefScriptCostPerByte.Rat == nil {
		return nil, errors.New("missing reference script cost per byte")
	}
	return map[string]any{
		"stakePoolVotingThresholds": map[string]any{
			"noConfidence": values["pool noConfidence"],
			"constitutionalCommittee": map[string]any{
				"default":             values["pool committee"],
				"stateOfNoConfidence": values["pool committee no confidence"],
			},
			"hardForkInitiation": values["pool hardForkInitiation"],
			"protocolParametersUpdate": map[string]any{
				"security": values["pool security"],
			},
		},
		"delegateRepresentativeVotingThresholds": map[string]any{
			"noConfidence": values["drep noConfidence"],
			"constitutionalCommittee": map[string]any{
				"default":             values["drep committee"],
				"stateOfNoConfidence": values["drep committee no confidence"],
			},
			"constitution":       values["drep constitution"],
			"hardForkInitiation": values["drep hardForkInitiation"],
			"protocolParametersUpdate": map[string]any{
				"network":    values["drep network"],
				"economic":   values["drep economic"],
				"technical":  values["drep technical"],
				"governance": values["drep governance"],
			},
			"treasuryWithdrawals": values["drep treasuryWithdrawals"],
		},
		"constitutionalCommitteeMinSize":       g.MinCommitteeSize,
		"constitutionalCommitteeMaxTermLength": g.CommitteeTermLimit,
		"governanceActionLifetime":             g.GovActionValidityPeriod,
		"governanceActionDeposit":              lovelaceUint(g.GovActionDeposit),
		"delegateRepresentativeDeposit":        lovelaceUint(g.DRepDeposit),
		"delegateRepresentativeMaxIdleTime":    g.DRepInactivityPeriod,
		"plutusCostModels": map[string]any{
			"plutus:v3": g.PlutusV3CostModel,
		},
		"minFeeReferenceScripts": map[string]any{
			"base":  haskellDouble{g.MinFeeRefScriptCostPerByte.Rat},
			"range": conwayRefScriptCostStride,
			"multiplier": haskellDouble{big.NewRat(
				conwayRefScriptCostMultiplierNum,
				conwayRefScriptCostMultiplierDen,
			)},
		},
	}, nil
}

func encodeDijkstraGenesis(g *dijkstra.DijkstraGenesis) (map[string]any, error) {
	if g.RefScriptCostMultiplier == nil || g.RefScriptCostMultiplier.Rat == nil {
		return nil, errors.New("missing reference script cost multiplier")
	}
	minFee := map[string]any{
		"range":      g.RefScriptCostStride,
		"multiplier": haskellDouble{g.RefScriptCostMultiplier.Rat},
	}
	ret := map[string]any{
		"era":                                   "dijkstra",
		"maxReferenceScriptsSizePerTransaction": Bytes(g.MaxRefScriptSizePerTx),
		"maxReferenceScriptsSizePerBlock":       Bytes(g.MaxRefScriptSizePerBlock),
		"minFeeReferenceScripts":                minFee,
	}
	added, err := NewDijkstraParameters(&dijkstra.DijkstraProtocolParameters{
		MaxPledgeLeverage:                g.MaxPledgeLeverage,
		MinPoolMargin:                    g.MinPoolMargin,
		LeiosAnnouncementPeriodLength:    g.LeiosAnnouncementPeriodLength,
		LeiosVotePeriodLength:            g.LeiosVotePeriodLength,
		LeiosDiffusionPeriodLength:       g.LeiosDiffusionPeriodLength,
		LeiosCommitteeSize:               g.LeiosCommitteeSize,
		LeiosQuorumStakeThreshold:        g.LeiosQuorumStakeThreshold,
		MaxEndorserBlockReferencesSize:   g.MaxEndorserBlockReferencesSize,
		MaxEndorserBlockTxsSize:          g.MaxEndorserBlockTxsSize,
		MaxEndorserBlockExUnits:          g.MaxEndorserBlockExUnits,
		MaxRefScriptSizePerEndorserBlock: g.MaxRefScriptSizePerEndorserBlock,
		PerasMinCandidateBlockAge:        g.PerasMinCandidateBlockAge,
		PerasHealingFactor:               g.PerasHealingFactor,
		PerasCertBoost:                   g.PerasCertBoost,
		PerasTargetCommitteeSize:         g.PerasTargetCommitteeSize,
		PerasBootstrapRound:              g.PerasBootstrapRound,
		PerasQuorumThresholdSafetyMargin: g.PerasQuorumThresholdSafetyMargin,
		RefInputsCostPerMultiAssetByte:   g.RefInputsCostPerMultiAssetByte,
		RefInputsCostPerDatumByte:        g.RefInputsCostPerDatumByte,
	})
	if err != nil {
		return nil, err
	}
	if added != nil {
		// The upgrade parameters repeat the reference script rules above
		// and add the Plutus V4 cost model and the Dijkstra parameters.
		ret["updatableParameters"] = struct {
			MinFeeReferenceScripts                map[string]any     `json:"minFeeReferenceScripts"`
			MaxReferenceScriptsSizePerBlock       Bytes              `json:"maxReferenceScriptsSizePerBlock"`
			MaxReferenceScriptsSizePerTransaction Bytes              `json:"maxReferenceScriptsSizePerTransaction"`
			PlutusCostModels                      map[string][]int64 `json:"plutusCostModels"`
			*DijkstraParameters
		}{
			MinFeeReferenceScripts:                minFee,
			MaxReferenceScriptsSizePerBlock:       Bytes(g.MaxRefScriptSizePerBlock),
			MaxReferenceScriptsSizePerTransaction: Bytes(g.MaxRefScriptSizePerTx),
			PlutusCostModels: map[string][]int64{
				"plutus:v4": g.PlutusV4CostModel,
			},
			DijkstraParameters: added,
		}
	}
	return ret, nil
}

func base64Hex(encoding *base64.Encoding, value string) (string, error) {
	raw, err := encoding.DecodeString(value)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

func decimalLovelace(value string) (map[string]any, error) {
	amount, ok := new(big.Int).SetString(value, 10)
	if !ok || amount.Sign() < 0 {
		return nil, fmt.Errorf("invalid lovelace amount %q", value)
	}
	return lovelace(amount), nil
}

// codeInvalidGenesis answers a genesis configuration the node cannot read.
const codeInvalidGenesis = 2004

var errGenesisUnavailable = errors.New("genesis configurations unavailable")

func (l *ledgerState) genesisConfiguration(
	_ context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	era, fault := decodeGenesisEra(raw)
	if fault != nil {
		return nil, fault
	}
	if l.genesis == nil {
		return nil, internalError(errGenesisUnavailable)
	}
	var (
		result map[string]any
		err    error
	)
	switch era {
	case "byron":
		g := l.genesis.ByronGenesis()
		if g == nil {
			return nil, missingBaseGenesis("ByronGenesisFile")
		}
		result, err = encodeByronGenesis(g)
	case "shelley":
		g := l.genesis.ShelleyGenesis()
		if g == nil {
			return nil, missingBaseGenesis("ShelleyGenesisFile")
		}
		result, err = encodeShelleyGenesis(g)
	case "alonzo":
		g := l.genesis.AlonzoGenesis()
		if g == nil {
			return nil, missingBaseGenesis("AlonzoGenesisFile")
		}
		result, err = encodeAlonzoGenesis(g)
	case "conway":
		g := l.genesis.ConwayGenesis()
		if g == nil {
			return nil, invalidGenesis("ConwayGenesisFile")
		}
		result, err = encodeConwayGenesis(g)
	default:
		g := l.genesis.DijkstraGenesis()
		if g == nil {
			return nil, invalidGenesis("DijkstraGenesisFile")
		}
		result, err = encodeDijkstraGenesis(g)
	}
	if err != nil {
		return nil, internalError(err)
	}
	return result, nil
}

// decodeGenesisEra reads the era a genesisConfiguration request names, with
// Ogmios's wording for each way the params can be wrong. Ogmios ignores
// other keys and the era's case.
func decodeGenesisEra(raw json.RawMessage) (string, *rpcError) {
	params := map[string]json.RawMessage{}
	if len(raw) > 0 && string(raw) != "null" {
		if json.Unmarshal(raw, &params) != nil || params == nil {
			return "", paramsRejected(
				"Error in $.params: parsing genesisConfiguration failed, " +
					"expected Object, but encountered " + jsonKind(raw),
			)
		}
	}
	field, ok := params["era"]
	if !ok {
		return "", paramsRejected(`Error in $.params: key "era" not found`)
	}
	var era string
	if kind := jsonKind(field); kind != "String" ||
		json.Unmarshal(field, &era) != nil {
		return "", paramsRejected(
			"Error in $.params.era: parsing Text failed, expected String, " +
				"but encountered " + kind,
		)
	}
	era = strings.ToLower(era)
	switch era {
	case "byron", "shelley", "alonzo", "conway", "dijkstra":
		return era, nil
	}
	return "", paramsRejected(
		"Error in $.params: Invalid era parameter. Only 'byron', 'shelley', " +
			"'alonzo', 'conway' and 'dijkstra' have a genesis configuration",
	)
}

// invalidGenesis answers a Conway or Dijkstra genesis the node configuration
// names no file for, as Ogmios does for a genesis it cannot read.
func invalidGenesis(key string) *rpcError {
	return &rpcError{
		Code:    codeInvalidGenesis,
		Message: "Failed to retrieve genesis configuration.",
		Data:    "Missing '" + key + "' from node's configuration.",
	}
}

// missingBaseGenesis answers a Byron, Shelley or Alonzo genesis the node
// configuration names no file for. Ogmios reads those with a failing IO
// action, so the client sees an internal error rather than 2004.
func missingBaseGenesis(key string) *rpcError {
	return &rpcError{
		Code: -32603,
		Message: "user error (Missing '" + key +
			"' from node's configuration.)",
	}
}
