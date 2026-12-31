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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strconv"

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
)

// shelleyEra is the era of the state's ledger, for a query that exists from
// Shelley on. Byron has none of them.
func (s *ogmiosLedgerState) shelleyEra(ctx context.Context) (uint, error) {
	era, err := s.currentEra(ctx)
	if err != nil {
		return 0, err
	}
	if era == eras.ByronEraDesc.Id {
		return 0, ogmios.ErrLedgerUnavailableInEra
	}
	return era, nil
}

// shelleyQuery asks the state a Shelley-based query in its own era and returns
// the single reply the ledger wraps every answer in.
func (s *ogmiosLedgerState) shelleyQuery(
	ctx context.Context,
	query any,
) (any, error) {
	era, err := s.shelleyEra(ctx)
	if err != nil {
		return nil, err
	}
	return s.shelleyQueryInEra(ctx, era, query)
}

func (s *ogmiosLedgerState) shelleyQueryInEra(
	ctx context.Context,
	era uint,
	query any,
) (any, error) {
	result, err := s.query(ctx, &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.ShelleyQuery{Era: era, Query: query},
	})
	if err != nil {
		return nil, err
	}
	reply, ok := result.([]any)
	if !ok || len(reply) != 1 {
		return nil, fmt.Errorf("query answered %T", result)
	}
	return reply[0], nil
}

func (s *ogmiosLedgerState) ProtocolParameters(
	ctx context.Context,
) (ogmios.ProtocolParameters, error) {
	reply, err := s.shelleyQuery(
		ctx, &olocalstatequery.ShelleyCurrentProtocolParamsQuery{},
	)
	if err != nil {
		return ogmios.ProtocolParameters{}, err
	}
	params, ok := reply.(lcommon.ProtocolParameters)
	if !ok {
		return ogmios.ProtocolParameters{}, fmt.Errorf(
			"protocol parameters query answered %T", reply,
		)
	}
	return ogmiosProtocolParameters(params)
}

func (s *ogmiosLedgerState) TreasuryAndReserves(
	ctx context.Context,
) (ogmios.TreasuryAndReserves, error) {
	reply, err := s.shelleyQuery(
		ctx, &olocalstatequery.ShelleyAccountStateQuery{},
	)
	if err != nil {
		return ogmios.TreasuryAndReserves{}, err
	}
	pots, ok := reply.(olocalstatequery.AccountState)
	if !ok {
		return ogmios.TreasuryAndReserves{}, fmt.Errorf(
			"account state query answered %T", reply,
		)
	}
	return ogmios.TreasuryAndReserves{
		Treasury: big.NewInt(pots.Treasury),
		Reserves: big.NewInt(pots.Reserves),
	}, nil
}

func (s *ogmiosLedgerState) Nonces(ctx context.Context) (ogmios.Nonces, error) {
	if _, err := s.shelleyEra(ctx); err != nil {
		return ogmios.Nonces{}, err
	}
	result, err := s.query(ctx, &ledger.ChainDepNoncesQuery{})
	if err != nil {
		return ogmios.Nonces{}, err
	}
	nonces, ok := result.(ledger.ChainDepNonces)
	if !ok {
		return ogmios.Nonces{}, fmt.Errorf("nonces query answered %T", result)
	}
	return ogmios.Nonces{
		Epoch:                 ogmiosNonce(nonces.Epoch),
		Candidate:             ogmiosNonce(nonces.Candidate),
		Evolving:              ogmiosNonce(nonces.Evolving),
		LastEpochLastAncestor: ogmiosNonce(nonces.LastEpochLastAncestor),
	}, nil
}

// ogmiosNonce writes a nonce as Ogmios does: "neutral" or the hex digest.
func ogmiosNonce(nonce lcommon.Nonce) string {
	if nonce.Type == lcommon.NonceTypeNeutral {
		return "neutral"
	}
	return hex.EncodeToString(nonce.Value[:])
}

func (s *ogmiosLedgerState) LiveStakeDistribution(
	ctx context.Context,
) ([]ogmios.PoolStake, error) {
	reply, err := s.shelleyQuery(
		ctx, &olocalstatequery.ShelleyPoolDistr2Query{},
	)
	if err != nil {
		return nil, err
	}
	fields, ok := reply.([]any)
	if !ok || len(fields) < 1 {
		return nil, fmt.Errorf("pool distribution query answered %T", reply)
	}
	// The ledger hands the pools over already encoded, so they are read the
	// way a client reads them.
	encoded, err := cbor.Encode(fields[0])
	if err != nil {
		return nil, fmt.Errorf("encode pool distribution: %w", err)
	}
	var pools map[lcommon.PoolId]olocalstatequery.PoolDistr2IndividualStake
	if _, err := cbor.Decode(encoded, &pools); err != nil {
		return nil, fmt.Errorf("decode pool distribution: %w", err)
	}
	stakes := make([]ogmios.PoolStake, 0, len(pools))
	for id, pool := range pools {
		if pool.StakeFraction == nil || pool.StakeFraction.Rat == nil {
			return nil, fmt.Errorf("pool %s has no stake fraction", id)
		}
		stakes = append(stakes, ogmios.PoolStake{
			PoolID: id.String(),
			Stake:  new(big.Rat).Set(pool.StakeFraction.Rat),
			VRF:    hex.EncodeToString(pool.VrfHash[:]),
		})
	}
	sort.Slice(stakes, func(i, j int) bool {
		return stakes[i].PoolID < stakes[j].PoolID
	})
	return stakes, nil
}

func (s *ogmiosLedgerState) ProjectedRewards(
	ctx context.Context,
	request ogmios.ProjectedRewardsRequest,
) ([]ogmios.ProjectedReward, error) {
	era, err := s.shelleyEra(ctx)
	if err != nil {
		return nil, err
	}
	keys := make([]olocalstatequery.NonMyopicMemberRewardsKey, 0,
		len(request.Stake)+len(request.Credentials))
	for _, stake := range request.Stake {
		keys = append(keys, olocalstatequery.NewNonMyopicCoinKey(stake))
	}
	for _, credential := range request.Credentials {
		tag := uint64(0)
		if credential.Script {
			tag = 1
		}
		keys = append(keys, olocalstatequery.NewNonMyopicCredentialKey(
			olocalstatequery.StakeCredential{
				Tag:   tag,
				Bytes: lcommon.NewBlake2b224(credential.Hash[:]),
			},
		))
	}
	stakes, err := nonMyopicStakes(keys)
	if err != nil {
		return nil, err
	}
	reply, err := s.shelleyQueryInEra(
		ctx, era,
		&olocalstatequery.ShelleyNonMyopicMemberRewardsQuery{Stakes: stakes},
	)
	if err != nil {
		return nil, err
	}
	rewards, ok := reply.(olocalstatequery.NonMyopicMemberRewardsResult)
	if !ok {
		return nil, fmt.Errorf(
			"non-myopic member rewards query answered %T", reply,
		)
	}
	type entry struct {
		reward ogmios.ProjectedReward
		keyed  bool
	}
	entries := make([]entry, 0, len(rewards))
	for key, byPool := range rewards {
		e := entry{reward: ogmios.ProjectedReward{
			Pools: make(map[string]uint64, len(byPool)),
		}}
		if key.IsCredential {
			e.reward.Key = hex.EncodeToString(key.Credential.Bytes[:])
			e.keyed = key.Credential.Tag == 0
		} else {
			e.reward.Key = strconv.FormatUint(key.Coin, 10)
		}
		for pool, lovelace := range byPool {
			e.reward.Pools[lcommon.PoolId(pool).String()] = lovelace
		}
		entries = append(entries, e)
	}
	// A hash asked as both a key and a script gives two entries under one
	// name. The ledger orders a script credential before a key credential,
	// and Ogmios writes its map in that order, so a client reading the reply
	// keeps the key's rewards. Keep the same order so the last one wins here
	// too, rather than whichever the map iteration happened to visit last.
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].reward.Key != entries[j].reward.Key {
			return entries[i].reward.Key < entries[j].reward.Key
		}
		return !entries[i].keyed && entries[j].keyed
	})
	projected := make([]ogmios.ProjectedReward, len(entries))
	for i, e := range entries {
		projected[i] = e.reward
	}
	return projected, nil
}

// nonMyopicStakes is the set the non-myopic rewards query carries. The ledger
// takes its members sorted and without duplicates.
func nonMyopicStakes(
	keys []olocalstatequery.NonMyopicMemberRewardsKey,
) (cbor.SetType[cbor.RawMessage], error) {
	sort.Slice(
		keys,
		func(i, j int) bool { return keys[i].Compare(keys[j]) < 0 },
	)
	members := make([]cbor.RawMessage, 0, len(keys))
	for i, key := range keys {
		if i > 0 && key.Compare(keys[i-1]) == 0 {
			continue
		}
		encoded, err := key.MarshalCBOR()
		if err != nil {
			return cbor.SetType[cbor.RawMessage]{}, err
		}
		members = append(members, encoded)
	}
	return cbor.NewSetType(members, false), nil
}

var errPParamsInvalid = errors.New("invalid protocol parameters")

// ogmiosProtocolParameters writes the parameters of any era in the Ogmios
// shape of that era.
func ogmiosProtocolParameters(
	params lcommon.ProtocolParameters,
) (ogmios.ProtocolParameters, error) {
	switch p := params.(type) {
	case *shelley.ShelleyProtocolParameters:
		if p == nil {
			break
		}
		return ogmiosShelleyParameters(
			p.MinFeeA, p.MinFeeB, p.MaxBlockBodySize, p.MaxTxSize,
			p.MaxBlockHeaderSize, p.KeyDeposit, p.PoolDeposit, p.MaxEpoch,
			p.NOpt, p.A0, p.Rho, p.Tau, p.Decentralization, p.ExtraEntropy,
			p.ProtocolMajor, p.ProtocolMinor, p.MinUtxoValue, p.MinPoolCost,
		)
	case *mary.MaryProtocolParameters:
		if p == nil {
			break
		}
		return ogmiosShelleyParameters(
			p.MinFeeA, p.MinFeeB, p.MaxBlockBodySize, p.MaxTxSize,
			p.MaxBlockHeaderSize, p.KeyDeposit, p.PoolDeposit, p.MaxEpoch,
			p.NOpt, p.A0, p.Rho, p.Tau, p.Decentralization, p.ExtraEntropy,
			p.ProtocolMajor, p.ProtocolMinor, p.MinUtxoValue, p.MinPoolCost,
		)
	case *alonzo.AlonzoProtocolParameters:
		if p == nil {
			break
		}
		return ogmiosAlonzoParameters(p)
	case *babbage.BabbageProtocolParameters:
		if p == nil {
			break
		}
		return ogmiosBabbageParameters(p)
	case *conway.ConwayProtocolParameters:
		if p == nil {
			break
		}
		return ogmiosConwayParameters(p)
	case *dijkstra.DijkstraProtocolParameters:
		if p == nil {
			break
		}
		return ogmiosDijkstraParameters(p)
	}
	return ogmios.ProtocolParameters{}, fmt.Errorf(
		"%w: no Ogmios form for %T", errPParamsInvalid, params,
	)
}

func ratioOf(name string, r *cbor.Rat) (*ogmios.Ratio, error) {
	if r == nil || r.Rat == nil {
		return nil, fmt.Errorf("%w: %s is missing", errPParamsInvalid, name)
	}
	return ogmios.NewRatio(r.Rat), nil
}

// ratioFields reads several named ratios, stopping at the first one missing.
type ratioFields struct{ err error }

func (f *ratioFields) get(name string, r *cbor.Rat) *ogmios.Ratio {
	if f.err != nil {
		return nil
	}
	out, err := ratioOf(name, r)
	f.err = err
	return out
}

func (f *ratioFields) value(name string, r cbor.Rat) *ogmios.Ratio {
	return f.get(name, &r)
}

func ogmiosExtraEntropy(nonce lcommon.Nonce) *string {
	out := ogmiosNonce(nonce)
	return &out
}

// ogmiosShelleyParameters is the form shared by Shelley, Allegra and Mary,
// whose parameter sets are the same.
func ogmiosShelleyParameters(
	minFeeA, minFeeB, maxBlockBodySize, maxTxSize, maxBlockHeaderSize,
	keyDeposit, poolDeposit, maxEpoch, nOpt uint,
	a0, rho, tau, decentralization *cbor.Rat,
	extraEntropy lcommon.Nonce,
	major, minor, minUtxoValue uint,
	minPoolCost uint64,
) (ogmios.ProtocolParameters, error) {
	var f ratioFields
	out := ogmios.ProtocolParameters{
		MinFeeCoefficient:             uint64(minFeeA),
		MinFeeConstant:                ogmios.NewLovelace(uint64(minFeeB)),
		MinUtxoDepositCoefficient:     0,
		MinUtxoDepositConstant:        ogmios.NewLovelace(uint64(minUtxoValue)),
		MaxBlockBodySize:              ogmios.Bytes(maxBlockBodySize),
		MaxBlockHeaderSize:            ogmios.Bytes(maxBlockHeaderSize),
		MaxTransactionSize:            ogmios.Bytes(maxTxSize),
		StakeCredentialDeposit:        ogmios.NewLovelace(uint64(keyDeposit)),
		StakePoolDeposit:              ogmios.NewLovelace(uint64(poolDeposit)),
		StakePoolRetirementEpochBound: uint64(maxEpoch),
		StakePoolPledgeInfluence:      f.get("a0", a0),
		MinStakePoolCost:              ogmios.NewLovelace(minPoolCost),
		DesiredNumberOfStakePools:     uint64(nOpt),
		FederatedBlockProductionRatio: f.get(
			"decentralization",
			decentralization,
		),
		MonetaryExpansion: f.get("rho", rho),
		TreasuryExpansion: f.get("tau", tau),
		ExtraEntropy:      ogmiosExtraEntropy(extraEntropy),
		Version: ogmios.ProtocolVersion{
			Major: uint64(major), Minor: uint64(minor),
		},
	}
	return out, f.err
}

// plutusLanguages names the Plutus versions by their cost model key.
var plutusLanguages = map[uint]string{
	0: "plutus:v1",
	1: "plutus:v2",
	2: "plutus:v3",
	3: "plutus:v4",
}

func ogmiosCostModels(models map[uint][]int64) (map[string][]int64, error) {
	if len(models) == 0 {
		return nil, nil
	}
	out := make(map[string][]int64, len(models))
	for language, costs := range models {
		name, ok := plutusLanguages[language]
		if !ok {
			return nil, fmt.Errorf(
				"%w: cost model for unknown language %d",
				errPParamsInvalid, language,
			)
		}
		out[name] = costs
	}
	return out, nil
}

func ogmiosExUnits(units lcommon.ExUnits) (*ogmios.ExecutionUnits, error) {
	if units.Memory < 0 || units.Steps < 0 {
		return nil, fmt.Errorf(
			"%w: negative execution units",
			errPParamsInvalid,
		)
	}
	return &ogmios.ExecutionUnits{
		Memory: uint64(units.Memory),
		CPU:    uint64(units.Steps),
	}, nil
}

func ogmiosPrices(
	prices lcommon.ExUnitPrice,
) (*ogmios.ScriptExecutionPrices, error) {
	var f ratioFields
	out := &ogmios.ScriptExecutionPrices{
		Memory: f.get("memory price", prices.MemPrice),
		CPU:    f.get("step price", prices.StepPrice),
	}
	return out, f.err
}

// plutusParameters are the parameters Alonzo introduced and every later era
// keeps.
type plutusParameters struct {
	costModels           map[uint][]int64
	prices               lcommon.ExUnitPrice
	maxTxExUnits         lcommon.ExUnits
	maxBlockExUnits      lcommon.ExUnits
	maxValueSize         uint
	collateralPercentage uint
	maxCollateralInputs  uint
}

func (p plutusParameters) fill(out *ogmios.ProtocolParameters) error {
	var err error
	if out.PlutusCostModels, err = ogmiosCostModels(p.costModels); err != nil {
		return err
	}
	if out.ScriptExecutionPrices, err = ogmiosPrices(p.prices); err != nil {
		return err
	}
	if out.MaxExecutionUnitsPerTransaction, err = ogmiosExUnits(p.maxTxExUnits); err != nil {
		return err
	}
	if out.MaxExecutionUnitsPerBlock, err = ogmiosExUnits(p.maxBlockExUnits); err != nil {
		return err
	}
	valueSize := ogmios.Bytes(p.maxValueSize)
	collateral := uint64(p.collateralPercentage)
	inputs := uint64(p.maxCollateralInputs)
	out.MaxValueSize = &valueSize
	out.CollateralPercentage = &collateral
	out.MaxCollateralInputs = &inputs
	return nil
}

func ogmiosAlonzoParameters(
	p *alonzo.AlonzoProtocolParameters,
) (ogmios.ProtocolParameters, error) {
	out, err := ogmiosShelleyParameters(
		p.MinFeeA, p.MinFeeB, p.MaxBlockBodySize, p.MaxTxSize,
		p.MaxBlockHeaderSize, p.KeyDeposit, p.PoolDeposit, p.MaxEpoch,
		p.NOpt, p.A0, p.Rho, p.Tau, p.Decentralization, p.ExtraEntropy,
		p.ProtocolMajor, p.ProtocolMinor, 0, p.MinPoolCost,
	)
	if err != nil {
		return out, err
	}
	// The ledger prices a UTxO by the word and Ogmios by the byte; a word is
	// eight bytes and the division is the integer one.
	out.MinUtxoDepositCoefficient = p.AdaPerUtxoByte / 8
	err = plutusParameters{
		p.CostModels, p.ExecutionCosts, p.MaxTxExUnits, p.MaxBlockExUnits,
		p.MaxValueSize, p.CollateralPercentage, p.MaxCollateralInputs,
	}.fill(&out)
	return out, err
}

// ogmiosPostShelleyParameters is the form of Babbage and later, which no
// longer carry a federation ratio or extra entropy.
func ogmiosPostShelleyParameters(
	minFeeA, minFeeB, maxBlockBodySize, maxTxSize, maxBlockHeaderSize,
	keyDeposit, poolDeposit, maxEpoch, nOpt uint,
	a0, rho, tau *cbor.Rat,
	major, minor uint,
	minPoolCost, coinsPerUtxoByte uint64,
	plutus plutusParameters,
) (ogmios.ProtocolParameters, error) {
	out, err := ogmiosShelleyParameters(
		minFeeA, minFeeB, maxBlockBodySize, maxTxSize, maxBlockHeaderSize,
		keyDeposit, poolDeposit, maxEpoch, nOpt, a0, rho, tau,
		// Never read: the fields they feed are cleared below.
		&cbor.Rat{Rat: new(big.Rat)}, lcommon.Nonce{}, major, minor, 0,
		minPoolCost,
	)
	if err != nil {
		return out, err
	}
	out.FederatedBlockProductionRatio = nil
	out.ExtraEntropy = nil
	out.MinUtxoDepositCoefficient = coinsPerUtxoByte
	err = plutus.fill(&out)
	return out, err
}

func ogmiosBabbageParameters(
	p *babbage.BabbageProtocolParameters,
) (ogmios.ProtocolParameters, error) {
	return ogmiosPostShelleyParameters(
		p.MinFeeA, p.MinFeeB, p.MaxBlockBodySize, p.MaxTxSize,
		p.MaxBlockHeaderSize, p.KeyDeposit, p.PoolDeposit, p.MaxEpoch,
		p.NOpt, p.A0, p.Rho, p.Tau, p.ProtocolMajor, p.ProtocolMinor,
		p.MinPoolCost, p.AdaPerUtxoByte,
		plutusParameters{
			p.CostModels, p.ExecutionCosts, p.MaxTxExUnits, p.MaxBlockExUnits,
			p.MaxValueSize, p.CollateralPercentage, p.MaxCollateralInputs,
		},
	)
}

// conwayMaxReferenceScriptsSize is the limit Conway fixes in the ledger rules
// rather than in a parameter, and the one Ogmios reports for it.
const conwayMaxReferenceScriptsSize = 204800

// conwayReferenceScriptRange is the tier size Conway fixes for the reference
// script fee, whose multiplier it fixes at 6/5.
const conwayReferenceScriptRange = 25600

func ogmiosConwayParameters(
	p *conway.ConwayProtocolParameters,
) (ogmios.ProtocolParameters, error) {
	out, err := ogmiosPostShelleyParameters(
		p.MinFeeA, p.MinFeeB, p.MaxBlockBodySize, p.MaxTxSize,
		p.MaxBlockHeaderSize, p.KeyDeposit, p.PoolDeposit, p.MaxEpoch,
		p.NOpt, p.A0, p.Rho, p.Tau,
		p.ProtocolVersion.Major, p.ProtocolVersion.Minor,
		p.MinPoolCost, p.AdaPerUtxoByte,
		plutusParameters{
			p.CostModels, p.ExecutionCosts, p.MaxTxExUnits, p.MaxBlockExUnits,
			p.MaxValueSize, p.CollateralPercentage, p.MaxCollateralInputs,
		},
	)
	if err != nil {
		return out, err
	}
	if p.MinFeeRefScriptCostPerByte == nil ||
		p.MinFeeRefScriptCostPerByte.Rat == nil {
		return out, fmt.Errorf(
			"%w: reference script fee is missing", errPParamsInvalid,
		)
	}
	out.MinFeeReferenceScripts = &ogmios.MinFeeReferenceScripts{
		Range:      conwayReferenceScriptRange,
		Base:       new(big.Rat).Set(p.MinFeeRefScriptCostPerByte.Rat),
		Multiplier: big.NewRat(6, 5),
	}
	maxScripts := ogmios.Bytes(conwayMaxReferenceScriptsSize)
	out.MaxReferenceScriptsSizePerTransaction = &maxScripts
	return out, fillGovernanceParameters(&out, p)
}

func ogmiosDijkstraParameters(
	p *dijkstra.DijkstraProtocolParameters,
) (ogmios.ProtocolParameters, error) {
	out, err := ogmiosConwayParameters(&p.ConwayProtocolParameters)
	if err != nil {
		return out, err
	}
	if p.RefScriptCostMultiplier == nil ||
		p.RefScriptCostMultiplier.Rat == nil {
		return out, fmt.Errorf(
			"%w: reference script multiplier is missing", errPParamsInvalid,
		)
	}
	out.MinFeeReferenceScripts.Range = uint64(p.RefScriptCostStride)
	out.MinFeeReferenceScripts.Multiplier = new(big.Rat).Set(
		p.RefScriptCostMultiplier.Rat,
	)
	perTx := ogmios.Bytes(p.MaxRefScriptSizePerTx)
	perBlock := ogmios.Bytes(p.MaxRefScriptSizePerBlock)
	out.MaxReferenceScriptsSizePerTransaction = &perTx
	out.MaxReferenceScriptsSizePerBlock = &perBlock
	if out.DijkstraParameters, err = ogmios.NewDijkstraParameters(p); err != nil {
		return out, fmt.Errorf("%w: %w", errPParamsInvalid, err)
	}
	return out, nil
}

func fillGovernanceParameters(
	out *ogmios.ProtocolParameters,
	p *conway.ConwayProtocolParameters,
) error {
	var f ratioFields
	pool := &ogmios.PoolVotingThresholds{}
	pool.NoConfidence = f.value(
		"pool no confidence",
		p.PoolVotingThresholds.MotionNoConfidence,
	)
	pool.ConstitutionalCommittee.Default = f.value(
		"pool committee",
		p.PoolVotingThresholds.CommitteeNormal,
	)
	pool.ConstitutionalCommittee.StateOfNoConfidence = f.value(
		"pool committee no confidence",
		p.PoolVotingThresholds.CommitteeNoConfidence,
	)
	pool.HardForkInitiation = f.value(
		"pool hard fork",
		p.PoolVotingThresholds.HardForkInitiation,
	)
	pool.ProtocolParametersUpdate.Security = f.value(
		"pool security",
		p.PoolVotingThresholds.PpSecurityGroup,
	)

	drep := &ogmios.DRepVotingThresholds{}
	t := p.DRepVotingThresholds
	drep.NoConfidence = f.value("drep no confidence", t.MotionNoConfidence)
	drep.ConstitutionalCommittee.Default = f.value(
		"drep committee",
		t.CommitteeNormal,
	)
	drep.ConstitutionalCommittee.StateOfNoConfidence = f.value(
		"drep committee no confidence",
		t.CommitteeNoConfidence,
	)
	drep.Constitution = f.value("drep constitution", t.UpdateToConstitution)
	drep.HardForkInitiation = f.value("drep hard fork", t.HardForkInitiation)
	drep.ProtocolParametersUpdate.Network = f.value(
		"drep network",
		t.PpNetworkGroup,
	)
	drep.ProtocolParametersUpdate.Economic = f.value(
		"drep economic",
		t.PpEconomicGroup,
	)
	drep.ProtocolParametersUpdate.Technical = f.value(
		"drep technical",
		t.PpTechnicalGroup,
	)
	drep.ProtocolParametersUpdate.Governance = f.value(
		"drep governance",
		t.PpGovGroup,
	)
	drep.TreasuryWithdrawals = f.value("drep treasury", t.TreasuryWithdrawal)
	if f.err != nil {
		return f.err
	}
	committeeMin := uint64(p.MinCommitteeSize)
	termLimit := p.CommitteeTermLimit
	lifetime := p.GovActionValidityPeriod
	actionDeposit := ogmios.NewLovelace(p.GovActionDeposit)
	drepDeposit := ogmios.NewLovelace(p.DRepDeposit)
	idle := p.DRepInactivityPeriod
	out.StakePoolVotingThresholds = pool
	out.DelegateRepresentativeVotingThresholds = drep
	out.ConstitutionalCommitteeMinSize = &committeeMin
	out.ConstitutionalCommitteeMaxTermLength = &termLimit
	out.GovernanceActionLifetime = &lifetime
	out.GovernanceActionDeposit = &actionDeposit
	out.DelegateRepresentativeDeposit = &drepDeposit
	out.DelegateRepresentativeMaxIdleTime = &idle
	return nil
}
