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
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strings"

	"github.com/btcsuite/btcd/btcutil/bech32"
)

// Ratio is an exact fraction. It is written as "numerator/denominator", never
// as a decimal.
type Ratio struct {
	Num *big.Int
	Den *big.Int
}

// NewRatio is the fraction r, in lowest terms.
func NewRatio(r *big.Rat) *Ratio {
	if r == nil {
		return nil
	}
	return &Ratio{
		Num: new(big.Int).Set(r.Num()),
		Den: new(big.Int).Set(r.Denom()),
	}
}

func (r Ratio) MarshalJSON() ([]byte, error) {
	if r.Num == nil || r.Den == nil {
		return nil, errors.New("incomplete ratio")
	}
	return json.Marshal(r.Num.String() + "/" + r.Den.String())
}

// Lovelace is an amount of ada, written as an ada-only value.
type Lovelace struct {
	Amount *big.Int
}

// NewLovelace is the amount n.
func NewLovelace(n uint64) Lovelace {
	return Lovelace{Amount: new(big.Int).SetUint64(n)}
}

func (l Lovelace) MarshalJSON() ([]byte, error) {
	if l.Amount == nil {
		return nil, errors.New("incomplete amount")
	}
	return json.Marshal(map[string]any{
		"ada": map[string]any{"lovelace": l.Amount},
	})
}

// Bytes is a size in bytes.
type Bytes uint64

func (b Bytes) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]uint64{"bytes": uint64(b)})
}

// ProtocolVersion is a protocol version.
type ProtocolVersion struct {
	Major uint64 `json:"major"`
	Minor uint64 `json:"minor"`
}

// ExecutionUnits is a budget of script execution.
type ExecutionUnits struct {
	Memory uint64 `json:"memory"`
	CPU    uint64 `json:"cpu"`
}

// ScriptExecutionPrices are the prices of script execution.
type ScriptExecutionPrices struct {
	Memory *Ratio `json:"memory"`
	CPU    *Ratio `json:"cpu"`
}

// MinFeeReferenceScripts is the fee charged for reference scripts. Ogmios
// writes Base and Multiplier as doubles.
type MinFeeReferenceScripts struct {
	Range      uint64
	Base       *big.Rat
	Multiplier *big.Rat
}

func (m MinFeeReferenceScripts) MarshalJSON() ([]byte, error) {
	if m.Base == nil || m.Multiplier == nil {
		return nil, errors.New("incomplete reference script fee")
	}
	return json.Marshal(map[string]any{
		"range":      m.Range,
		"base":       haskellDouble{m.Base},
		"multiplier": haskellDouble{m.Multiplier},
	})
}

// CommitteeThresholds are the thresholds for changing the constitutional
// committee.
type CommitteeThresholds struct {
	Default             *Ratio `json:"default"`
	StateOfNoConfidence *Ratio `json:"stateOfNoConfidence"`
}

// PoolVotingThresholds are the thresholds for stake pool votes.
type PoolVotingThresholds struct {
	NoConfidence             *Ratio              `json:"noConfidence"`
	ConstitutionalCommittee  CommitteeThresholds `json:"constitutionalCommittee"`
	HardForkInitiation       *Ratio              `json:"hardForkInitiation"`
	ProtocolParametersUpdate struct {
		Security *Ratio `json:"security"`
	} `json:"protocolParametersUpdate"`
}

// DRepVotingThresholds are the thresholds for delegate representative votes.
type DRepVotingThresholds struct {
	NoConfidence             *Ratio              `json:"noConfidence"`
	ConstitutionalCommittee  CommitteeThresholds `json:"constitutionalCommittee"`
	Constitution             *Ratio              `json:"constitution"`
	HardForkInitiation       *Ratio              `json:"hardForkInitiation"`
	ProtocolParametersUpdate struct {
		Network    *Ratio `json:"network"`
		Economic   *Ratio `json:"economic"`
		Technical  *Ratio `json:"technical"`
		Governance *Ratio `json:"governance"`
	} `json:"protocolParametersUpdate"`
	TreasuryWithdrawals *Ratio `json:"treasuryWithdrawals"`
}

// ProtocolParameters are the parameters in force in one era. A field an era
// does not define is nil, and is left out.
type ProtocolParameters struct {
	MinFeeCoefficient                      uint64                  `json:"minFeeCoefficient"`
	MinFeeConstant                         Lovelace                `json:"minFeeConstant"`
	MinFeeReferenceScripts                 *MinFeeReferenceScripts `json:"minFeeReferenceScripts,omitempty"`
	MinUtxoDepositCoefficient              uint64                  `json:"minUtxoDepositCoefficient"`
	MinUtxoDepositConstant                 Lovelace                `json:"minUtxoDepositConstant"`
	MaxBlockBodySize                       Bytes                   `json:"maxBlockBodySize"`
	MaxBlockHeaderSize                     Bytes                   `json:"maxBlockHeaderSize"`
	MaxTransactionSize                     Bytes                   `json:"maxTransactionSize"`
	MaxValueSize                           *Bytes                  `json:"maxValueSize,omitempty"`
	ExtraEntropy                           *string                 `json:"extraEntropy,omitempty"`
	StakeCredentialDeposit                 Lovelace                `json:"stakeCredentialDeposit"`
	StakePoolDeposit                       Lovelace                `json:"stakePoolDeposit"`
	StakePoolRetirementEpochBound          uint64                  `json:"stakePoolRetirementEpochBound"`
	StakePoolPledgeInfluence               *Ratio                  `json:"stakePoolPledgeInfluence"`
	MinStakePoolCost                       Lovelace                `json:"minStakePoolCost"`
	DesiredNumberOfStakePools              uint64                  `json:"desiredNumberOfStakePools"`
	FederatedBlockProductionRatio          *Ratio                  `json:"federatedBlockProductionRatio,omitempty"`
	MonetaryExpansion                      *Ratio                  `json:"monetaryExpansion"`
	TreasuryExpansion                      *Ratio                  `json:"treasuryExpansion"`
	CollateralPercentage                   *uint64                 `json:"collateralPercentage,omitempty"`
	MaxCollateralInputs                    *uint64                 `json:"maxCollateralInputs,omitempty"`
	PlutusCostModels                       map[string][]int64      `json:"plutusCostModels,omitempty"`
	ScriptExecutionPrices                  *ScriptExecutionPrices  `json:"scriptExecutionPrices,omitempty"`
	MaxExecutionUnitsPerTransaction        *ExecutionUnits         `json:"maxExecutionUnitsPerTransaction,omitempty"`
	MaxExecutionUnitsPerBlock              *ExecutionUnits         `json:"maxExecutionUnitsPerBlock,omitempty"`
	MaxReferenceScriptsSizePerTransaction  *Bytes                  `json:"maxReferenceScriptsSizePerTransaction,omitempty"`
	MaxReferenceScriptsSizePerBlock        *Bytes                  `json:"maxReferenceScriptsSizePerBlock,omitempty"`
	StakePoolVotingThresholds              *PoolVotingThresholds   `json:"stakePoolVotingThresholds,omitempty"`
	DelegateRepresentativeVotingThresholds *DRepVotingThresholds   `json:"delegateRepresentativeVotingThresholds,omitempty"`
	ConstitutionalCommitteeMinSize         *uint64                 `json:"constitutionalCommitteeMinSize,omitempty"`
	ConstitutionalCommitteeMaxTermLength   *uint64                 `json:"constitutionalCommitteeMaxTermLength,omitempty"`
	GovernanceActionLifetime               *uint64                 `json:"governanceActionLifetime,omitempty"`
	GovernanceActionDeposit                *Lovelace               `json:"governanceActionDeposit,omitempty"`
	DelegateRepresentativeDeposit          *Lovelace               `json:"delegateRepresentativeDeposit,omitempty"`
	DelegateRepresentativeMaxIdleTime      *uint64                 `json:"delegateRepresentativeMaxIdleTime,omitempty"`
	Version                                ProtocolVersion         `json:"version"`
}

// TreasuryAndReserves are the balances of the two pots, in lovelace. Both are
// signed, as the ledger's are.
type TreasuryAndReserves struct {
	Treasury *big.Int
	Reserves *big.Int
}

// Nonces are the values that feed the leader election. Each is "neutral" or a
// hex digest.
type Nonces struct {
	Epoch                 string `json:"epochNonce"`
	Candidate             string `json:"candidateNonce"`
	Evolving              string `json:"evolvingNonce"`
	LastEpochLastAncestor string `json:"lastEpochLastAncestor"`
}

// PoolStake is one stake pool's share of the stake.
type PoolStake struct {
	// PoolID is the bech32 pool id.
	PoolID string
	Stake  *big.Rat
	// VRF is the hex hash of the pool's VRF key.
	VRF string
}

// StakeCredential is a stake key or script hash.
type StakeCredential struct {
	Script bool
	Hash   [28]byte
}

// ProjectedRewardsRequest names whose rewards are projected: the given
// amounts of stake, and the stake of the given credentials.
type ProjectedRewardsRequest struct {
	Stake       []uint64
	Credentials []StakeCredential
}

// ProjectedReward is the rewards one subject can expect from each pool.
type ProjectedReward struct {
	// Key is the amount in lovelace as a decimal for an amount of stake,
	// and the hex hash for a credential.
	Key string
	// Pools maps a bech32 pool id to the reward in lovelace.
	Pools map[string]uint64
}

func (l *ledgerState) protocolParameters(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "protocolParameters"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		return state.ProtocolParameters(ctx)
	})
}

func (l *ledgerState) treasuryAndReserves(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "treasuryAndReserves"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		pots, err := state.TreasuryAndReserves(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"treasury": map[string]any{
				"ada": map[string]any{"lovelace": pots.Treasury},
			},
			"reserves": map[string]any{
				"ada": map[string]any{"lovelace": pots.Reserves},
			},
		}, nil
	})
}

func (l *ledgerState) nonces(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "nonces"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		return state.Nonces(ctx)
	})
}

func (l *ledgerState) liveStakeDistribution(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "liveStakeDistribution"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		pools, err := state.LiveStakeDistribution(ctx)
		if err != nil {
			return nil, err
		}
		encoded := make(map[string]any, len(pools))
		for _, pool := range pools {
			encoded[pool.PoolID] = map[string]any{
				"stake": NewRatio(pool.Stake),
				"vrf":   pool.VRF,
			}
		}
		return encoded, nil
	})
}

func (l *ledgerState) projectedRewards(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	request, fault := decodeProjectedRewardsParams(raw)
	if fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		rewards, err := state.ProjectedRewards(ctx, request)
		if err != nil {
			return nil, err
		}
		encoded := make(map[string]any, len(rewards))
		for _, reward := range rewards {
			pools := make(map[string]any, len(reward.Pools))
			for pool, lovelace := range reward.Pools {
				pools[pool] = map[string]any{
					"ada": map[string]any{"lovelace": lovelace},
				}
			}
			encoded[reward.Key] = pools
		}
		return encoded, nil
	})
}

// decodeProjectedRewardsParams reads the stake amounts and credentials. Every
// field is optional, and so is the params object, as for Ogmios.
func decodeProjectedRewardsParams(
	raw json.RawMessage,
) (ProjectedRewardsRequest, *rpcError) {
	var request ProjectedRewardsRequest
	if len(raw) == 0 || string(raw) == "null" {
		return request, nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return request, paramsRejected(
			"Error in $.params: parsing projectedRewards failed, expected " +
				"Object, but encountered " + jsonKind(raw),
		)
	}
	if value, ok := params["stake"]; ok && string(value) != "null" {
		var amounts []json.RawMessage
		if json.Unmarshal(value, &amounts) != nil {
			return request, paramsRejected(
				"Error in $.params.stake: parsing [] failed, expected " +
					"Array, but encountered " + jsonKind(value),
			)
		}
		for _, amount := range amounts {
			lovelace, fault := decodeAdaOnly(amount)
			if fault != nil {
				return request, fault
			}
			request.Stake = append(request.Stake, lovelace)
		}
	}
	credentials, fault := decodeCredentialLists(params)
	if fault != nil {
		return request, fault
	}
	request.Credentials = credentials
	return request, nil
}

// decodeCredentialLists reads the scripts and then the keys lists Ogmios
// accepts wherever a query names stake credentials. Both are optional.
func decodeCredentialLists(
	params map[string]json.RawMessage,
) ([]StakeCredential, *rpcError) {
	var credentials []StakeCredential
	for _, field := range []struct {
		name   string
		script bool
	}{{"scripts", true}, {"keys", false}} {
		value, ok := params[field.name]
		if !ok || string(value) == "null" {
			continue
		}
		var items []json.RawMessage
		if json.Unmarshal(value, &items) != nil {
			return nil, paramsRejected(
				"Error in $.params." + field.name + ": parsing [] failed, " +
					"expected Array, but encountered " + jsonKind(value),
			)
		}
		// Ogmios reads each list into a set of JSON values before decoding
		// its members, so the first member it rejects is the first in
		// Aeson's Value order.
		slices.SortStableFunc(items, compareJSON)
		for _, item := range items {
			var text string
			if jsonKind(item) != "String" || json.Unmarshal(item, &text) != nil {
				return nil, paramsRejected(
					"Error in $.params: parsing StakingCredential failed, " +
						"expected String, but encountered " + jsonKind(item),
				)
			}
			credential, err := decodeStakeCredential(text, field.script)
			if err != nil {
				return nil, paramsRejected(
					"Error in $.params: " + err.Error(),
				)
			}
			credentials = append(credentials, credential)
		}
	}
	return credentials, nil
}

// decodeAdaOnly reads an amount written as {"ada":{"lovelace":N}}, with the
// failures Ogmios words for a value that is not one.
func decodeAdaOnly(raw json.RawMessage) (uint64, *rpcError) {
	var value map[string]json.RawMessage
	if json.Unmarshal(raw, &value) != nil || value == nil {
		return 0, paramsRejected(
			"Error in $.params: parsing Lovelace failed, expected Object, " +
				"but encountered " + jsonKind(raw),
		)
	}
	ada, ok := value["ada"]
	var inner map[string]json.RawMessage
	if !ok || json.Unmarshal(ada, &inner) != nil || inner == nil {
		return 0, paramsRejected(
			"Error in $.params: key \"ada\" not found",
		)
	}
	lovelace, ok := inner["lovelace"]
	if !ok {
		return 0, paramsRejected(
			"Error in $.params.ada: key \"lovelace\" not found",
		)
	}
	// json.Number also takes a quoted string or null, which Ogmios refuses
	// as not a Number, so look at the token itself first.
	token := strings.TrimLeft(string(lovelace), " \t\r\n")
	decoder := json.NewDecoder(strings.NewReader(token))
	decoder.UseNumber()
	var number json.Number
	if token != "" &&
		(token[0] == '-' || (token[0] >= '0' && token[0] <= '9')) &&
		decoder.Decode(&number) == nil {
		if n, ok := word64Of(number.String()); ok {
			return n, nil
		}
		if f, err := number.Float64(); err == nil {
			return 0, paramsRejected(
				"Error in $.params.lovelace: parsing Word64 failed, " +
					"value is either floating or will cause over or " +
					"underflow " + showDouble(f),
			)
		}
	}
	return 0, paramsRejected(
		"Error in $.params.lovelace: parsing Word64 failed, expected " +
			"Number, but encountered " + jsonKind(lovelace),
	)
}

// credentialError is the message Ogmios gives for a credential it cannot read,
// which is a sentence and not an error string.
type credentialError string

func (e credentialError) Error() string { return string(e) }

const credentialHelp = "Unable to decode credential. It must be either a " +
	"base16-encoded stake key hash, stake script hash or a bech32-encoded " +
	"stake address, stake key hash or script hash with one of the following " +
	"respective prefixes: stake, stake_vkh or script"

// decodeStakeCredential reads a credential as Ogmios does. A bare hash is a
// script when it came from the scripts list and a key otherwise; the bech32
// forms say which they are.
func decodeStakeCredential(text string, script bool) (StakeCredential, error) {
	var credential StakeCredential
	if hash, err := hex.DecodeString(text); err == nil {
		if len(hash) != len(credential.Hash) {
			return credential, credentialError(credentialHelp)
		}
		credential.Script = script
		copy(credential.Hash[:], hash)
		return credential, nil
	}
	hrp, data, err := bech32.DecodeNoLimit(text)
	if err != nil {
		return credential, credentialError(credentialHelp)
	}
	payload, err := bech32.ConvertBits(data, 5, 8, false)
	if err != nil {
		return credential, credentialError(credentialHelp)
	}
	switch hrp {
	case "stake", "stake_test":
		// A stake address is a header byte and the credential's hash. The
		// header's fifth bit says the credential is a script.
		if len(payload) != 1+len(credential.Hash) ||
			payload[0]&0xe0 != 0xe0 {
			return credential, errors.New("invalid stake address")
		}
		credential.Script = payload[0]&0x10 != 0
		copy(credential.Hash[:], payload[1:])
	case "stake_vkh", "script":
		if len(payload) != len(credential.Hash) {
			return credential, credentialError(credentialHelp)
		}
		credential.Script = hrp == "script"
		copy(credential.Hash[:], payload)
	default:
		return credential, credentialError(credentialHelp)
	}
	return credential, nil
}

// showDouble writes f as Haskell shows a Double, as the Ogmios failure for an
// out of range amount reports it.
func showDouble(f float64) string {
	text, err := haskellDouble{new(big.Rat).SetFloat64(f)}.MarshalJSON()
	if err != nil {
		return "?"
	}
	return string(text)
}
