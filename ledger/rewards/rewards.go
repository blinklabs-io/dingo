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

// Package rewards implements the Shelley stake-pool reward calculation.
//
// The formulas mirror cardano-ledger's Cardano.Ledger.Shelley.Rewards module,
// Amaru's summary rewards implementation, and the Cardano Foundation calculator
// rewards calculator. Keep all arithmetic rational until the exact floor points
// used by the ledger specification.
package rewards

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"sort"
)

const CredentialHashSize = 28

var (
	ErrInvalidCredentialHash = errors.New("invalid credential hash")
	ErrInvalidPoolHash       = errors.New("invalid pool hash")
	ErrInvalidParameters     = errors.New("invalid reward parameters")
	ErrRewardAmountOverflow  = errors.New("reward amount overflow")
	// ErrNegativeLeaderReward reports a reward update that carries a negative
	// leader reward it cannot apply: one owed to a registered reward account,
	// which cardano-ledger's compactCoinOrError rejects when the update is
	// applied, or one larger than the treasury it is charged to.
	ErrNegativeLeaderReward = errors.New("negative leader reward")
)

// Credential identifies a stake credential. Tag 0 is a key hash and tag 1 is a
// script hash, matching Dingo's metadata schema.
type Credential struct {
	Hash [CredentialHashSize]byte
	Tag  uint8
}

func NewCredential(tag uint8, hash []byte) (Credential, error) {
	if len(hash) != CredentialHashSize {
		return Credential{}, fmt.Errorf(
			"%w: got %d bytes, want %d",
			ErrInvalidCredentialHash,
			len(hash),
			CredentialHashSize,
		)
	}
	if tag > 1 {
		return Credential{}, fmt.Errorf("invalid credential tag %d", tag)
	}
	var ret Credential
	ret.Tag = tag
	copy(ret.Hash[:], hash)
	return ret, nil
}

func (c Credential) Key() string {
	return string([]byte{c.Tag}) + string(c.Hash[:])
}

// compareCredentials orders credentials as their Key strings compare: by tag,
// then hash bytes. It does not allocate, unlike comparing Key values.
func compareCredentials(a, b Credential) int {
	if a.Tag != b.Tag {
		return cmp.Compare(a.Tag, b.Tag)
	}
	return bytes.Compare(a.Hash[:], b.Hash[:])
}

// sortDelegatorsByCredential orders delegators by credential.
func sortDelegatorsByCredential(delegators []Delegator) {
	sort.Slice(delegators, func(i, j int) bool {
		return compareCredentials(
			delegators[i].Credential, delegators[j].Credential,
		) < 0
	})
}

// PoolID identifies a stake pool by key hash.
type PoolID [CredentialHashSize]byte

func NewPoolID(hash []byte) (PoolID, error) {
	if len(hash) != CredentialHashSize {
		return PoolID{}, fmt.Errorf(
			"%w: got %d bytes, want %d",
			ErrInvalidPoolHash,
			len(hash),
			CredentialHashSize,
		)
	}
	var ret PoolID
	copy(ret[:], hash)
	return ret, nil
}

func (p PoolID) String() string {
	return hex.EncodeToString(p[:])
}

func sortPoolsByID(pools []Pool) {
	// Fixed-width hex encodings have the same order as the raw bytes.
	sort.Slice(pools, func(i, j int) bool {
		return bytes.Compare(pools[i].ID[:], pools[j].ID[:]) < 0
	})
}

// Parameters contains the protocol and network parameters used for one reward
// calculation.
type Parameters struct {
	// MonetaryExpansion is rho.
	MonetaryExpansion *big.Rat
	// TreasuryExpansion is tau.
	TreasuryExpansion *big.Rat
	// Decentralization is d.
	Decentralization *big.Rat
	// PledgeInfluence is a0.
	PledgeInfluence *big.Rat
	// ActiveSlotsCoeff is f.
	ActiveSlotsCoeff *big.Rat
	// OptimalPoolCount is nOpt/k.
	OptimalPoolCount uint64
	// EpochLength is the network epoch length in slots.
	EpochLength uint64
	// MaxLovelaceSupply is maxLL. It is used with reserves to compute total
	// circulating stake, matching cardano-ledger and Amaru.
	MaxLovelaceSupply uint64
	// ProtocolMajorVersion gates ledger reward behavior that changed across
	// hard forks. In particular, Babbage/Vasil (major > 6) forgoes the early
	// reward prefilter; final unregistered rewards are still routed away from
	// spendable accounts at application time.
	ProtocolMajorVersion uint64
	// MinPoolMargin is the CIP-23 minimum pool margin (minimum variable fee).
	// When non-nil, a pool's effective margin in the reward split is
	// max(pool.Margin, MinPoolMargin), so a pool registered below the floor is
	// paid out as if it registered at the floor. It is the greater of the
	// enacted parameter of a reward round at protocol major version 12 or later
	// and the operator-configured minPoolMargin (Dijkstra and later); nil
	// (neither applies) reproduces the pre-CIP-23 split byte-for-byte. Must be
	// in [0, 1] when set.
	MinPoolMargin *big.Rat
	// MinPoolCost is the enacted minimum pool cost (minimum fixed fee). A
	// pool's effective cost in the reward split is max(pool.Cost, MinPoolCost).
	// Zero (before protocol major version 12) leaves every declared cost
	// unchanged.
	MinPoolCost uint64
	// PledgeLeverageEnabled turns on the CIP-50 pledge-leverage cap. It is a
	// consensus-affecting feature gate that defaults off; enable it only on a
	// network where every node also enables it.
	PledgeLeverageEnabled bool
	// PledgeLeverage is L, the maximum ratio of total stake to pledge before a
	// pool's reward-eligible stake plateaus. It is used only when
	// PledgeLeverageEnabled is true and must be non-negative.
	PledgeLeverage *big.Rat
	// FullPotRewardsEnabled turns on CIP-0163 full-pot reward distribution: the
	// entire available reward pot is apportioned across pools that earned a base
	// reward (largest-remainder scaling of each pool's base reward), instead of
	// returning the saturation/pledge/performance residual to reserves. It is a
	// consensus-affecting feature gate that defaults off; enable it only on a
	// network where every node also enables it. When off, Calculate is
	// byte-for-byte identical to the pre-CIP-0163 calculation.
	FullPotRewardsEnabled bool
}

// pledgeLeverageCap returns L for the CIP-50 pledge-leverage cap when the
// feature is enabled, or nil when it is disabled (the pre-CIP-50 formula).
func (p Parameters) pledgeLeverageCap() *big.Rat {
	if !p.PledgeLeverageEnabled {
		return nil
	}
	return p.PledgeLeverage
}

// Pots captures the pot values available at the start of reward calculation.
type Pots struct {
	Reserves uint64
	Treasury uint64
	Fees     uint64
}

type Snapshot struct {
	Pools            []Pool
	TotalActiveStake uint64
	// ExcludedActiveStake is the portion of TotalActiveStake belonging to
	// pools the caller excluded from Pools for degraded registration data.
	// A tracked value, including zero, makes validateSnapshot check Pools'
	// summed stake against TotalActiveStake exactly; nil means the caller
	// cannot say how much, if any, was excluded, so only the legacy
	// non-exceeding bound applies.
	ExcludedActiveStake *uint64
	// TotalBlocks is the performance epoch's block count for a snapshot that
	// carries no pools, such as the empty snapshot a Byron-derived round runs
	// on. Pools' own counts take precedence when there are any.
	TotalBlocks uint64
}

type Pool struct {
	ID                      PoolID
	RewardAccount           Credential
	Margin                  *big.Rat
	Pledge                  uint64
	Cost                    uint64
	DelegatedStake          uint64
	OwnerStake              uint64
	BlocksProduced          uint64
	TotalBlocks             uint64
	RewardAccountRegistered bool
	RewardAccountEligible   bool
	Delegators              []Delegator
	Owners                  map[Credential]struct{}
}

type Delegator struct {
	Credential Credential
	Stake      uint64
	Registered bool
	Eligible   bool
}

type Result struct {
	UpdatedPots      Pots
	PoolRewards      []PoolReward
	AccountRewards   []AccountReward
	Efficiency       *big.Rat
	Incentives       uint64
	TotalRewardPot   uint64
	TreasuryTax      uint64
	AvailableRewards uint64
	EffectiveRewards uint64
	Undistributed    uint64
	Unspendable      uint64
	// NegativeLeaderRewards lists every negative leader reward in the update,
	// in pool order. AccountRewards never carries them.
	NegativeLeaderRewards []NegativeLeaderReward
	// UnspendableDeficit is the summed magnitude of the negative leader
	// rewards owed to unregistered reward accounts. Like Unspendable it goes to
	// the treasury, with the opposite sign: UpdatedPots.Treasury is reduced by
	// it and Undistributed, returned to reserves, grows by it.
	UnspendableDeficit uint64
	TotalCirculation   uint64
	TotalBlocks        uint64
	// ExpectedBlocks is the ledger-specified integer expectation represented
	// as a rational for compatibility with the existing result contract.
	ExpectedBlocks *big.Rat
	pendingRewards []pendingReward
	poolAccounted  []uint64
}

type PoolReward struct {
	PoolID              PoolID
	ApparentPerformance *big.Rat
	OptimalReward       uint64
	PoolReward          uint64
	LeaderReward        uint64
	MemberRewardTotal   uint64
	OwnerStake          uint64
	Undistributed       uint64
	Unspendable         uint64
	// LeaderRewardDeficit is the magnitude of the pool's leader reward when
	// that reward is negative, which happens when maxPool' is negative (CIP-50
	// with a small L and a positive a0). OptimalReward, PoolReward and
	// LeaderReward are then zero and no member is paid.
	LeaderRewardDeficit uint64
}

// NegativeLeaderReward is a negative leader reward owed to a pool's reward
// account. Amount is its magnitude. Spendable reports whether the reward
// account is registered, in which case the update cannot be applied.
type NegativeLeaderReward struct {
	PoolID     PoolID
	Credential Credential
	Amount     uint64
	Spendable  bool
}

// NegativeLeaderRewardError returns an ErrNegativeLeaderReward error naming the
// first negative leader reward owed to a registered reward account, or nil when
// there is none. cardano-ledger fails on such a reward when it applies the
// update (aggregateCompactRewards rejects a negative Coin), so a caller applying
// this result must stop rather than apply it.
func NegativeLeaderRewardError(negative []NegativeLeaderReward) error {
	for _, reward := range negative {
		if !reward.Spendable {
			continue
		}
		return fmt.Errorf(
			"%w: pool %s leader reward -%d is owed to registered reward account %x",
			ErrNegativeLeaderReward,
			reward.PoolID.String(),
			reward.Amount,
			reward.Credential.Hash,
		)
	}
	return nil
}

type AccountReward struct {
	Credential Credential
	PoolID     PoolID
	Amount     uint64
	Type       RewardType
	Spendable  bool
}

type RewardType string

const (
	RewardTypeLeader RewardType = "leader"
	RewardTypeMember RewardType = "member"
)

// Calculate computes rewards for a completed epoch. The returned UpdatedPots
// reflects the reward calculation alone: reserves lose incentives and regain
// rewards not paid or sent to treasury, treasury receives the tax and
// unspendable rewards less UnspendableDeficit, and fees are cleared. A result
// with a negative leader reward owed to a registered account cannot be applied.
func Calculate(
	pots Pots,
	snapshot Snapshot,
	params Parameters,
) (*Result, error) {
	if err := validateParameters(params); err != nil {
		return nil, err
	}
	if err := validateSnapshot(snapshot); err != nil {
		return nil, err
	}
	if pots.Reserves > params.MaxLovelaceSupply {
		return nil, fmt.Errorf(
			"%w: reserves %d exceed max supply %d",
			ErrInvalidParameters,
			pots.Reserves,
			params.MaxLovelaceSupply,
		)
	}

	totalBlocks, err := totalBlocks(snapshot.Pools)
	if err != nil {
		return nil, err
	}
	if len(snapshot.Pools) == 0 {
		totalBlocks = snapshot.TotalBlocks
	}
	expectedBlocks := expectedBlocks(params)
	if expectedBlocks.Sign() == 0 &&
		params.Decentralization.Cmp(new(big.Rat).SetFrac64(4, 5)) < 0 {
		return nil, fmt.Errorf(
			"%w: expected blocks is zero",
			ErrInvalidParameters,
		)
	}
	efficiency := Efficiency(
		totalBlocks,
		params,
	)
	incentives, err := floorMulChecked(
		minRat(oneRat(), efficiency),
		params.MonetaryExpansion,
		uintRat(pots.Reserves),
	)
	if err != nil {
		return nil, fmt.Errorf("calculate incentives: %w", err)
	}
	totalRewardPot, overflow := addUint64(incentives, pots.Fees)
	if overflow {
		return nil, fmt.Errorf("%w: reward pot overflow", ErrInvalidParameters)
	}
	treasuryTax, err := floorMulChecked(
		params.TreasuryExpansion,
		uintRat(totalRewardPot),
	)
	if err != nil {
		return nil, fmt.Errorf("calculate treasury tax: %w", err)
	}
	availableRewards := totalRewardPot - treasuryTax
	treasuryAfterTax, overflow := addUint64(pots.Treasury, treasuryTax)
	if overflow {
		return nil, fmt.Errorf(
			"%w: treasury tax overflow",
			ErrInvalidParameters,
		)
	}

	totalCirculation := params.MaxLovelaceSupply - pots.Reserves

	result := &Result{
		UpdatedPots: Pots{
			Reserves: pots.Reserves - incentives,
			Treasury: treasuryAfterTax,
			Fees:     0,
		},
		Incentives:       incentives,
		TotalRewardPot:   totalRewardPot,
		TreasuryTax:      treasuryTax,
		AvailableRewards: availableRewards,
		Efficiency:       efficiency,
		TotalCirculation: totalCirculation,
		TotalBlocks:      totalBlocks,
		ExpectedBlocks:   expectedBlocks,
	}

	if availableRewards == 0 ||
		snapshot.TotalActiveStake == 0 ||
		totalCirculation == 0 {
		result.Undistributed = availableRewards
		if err := result.addUndistributedToReserves(); err != nil {
			return nil, err
		}
		return result, nil
	}

	pools := append([]Pool(nil), snapshot.Pools...)
	sortPoolsByID(pools)
	factors := prepareOptimalPoolRewardFactors(
		availableRewards, params.OptimalPoolCount, params.PledgeInfluence,
		totalCirculation,
	)

	// Pass 1: compute each pool's base reward B_i (the pre-CIP-0163 pool
	// reward) in canonical pool-ID order, accumulating the base totals used by
	// the CIP-0163 full-pot apportionment below.
	poolRewards := make([]PoolReward, len(pools))
	baseTotals := make([]uint64, len(pools))
	var optimalWork optimalPoolRewardWorkspace
	for i, pool := range pools {
		poolReward, err := calculatePoolRewardsWithFactors(
			pool,
			availableRewards,
			snapshot.TotalActiveStake,
			totalCirculation,
			totalBlocks,
			params,
			factors,
			&optimalWork,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"calculate reward for pool %s: %w",
				pool.ID.String(),
				err,
			)
		}
		poolRewards[i] = poolReward
		baseTotals[i] = poolReward.PoolReward
	}

	// CIP-0163: when full-pot distribution is enabled, scale the base rewards
	// up with the largest-remainder method so the per-pool totals sum to the
	// entire available pot R, then re-derive each pool's leader reward from its
	// scaled total. When no pool earned a base reward (W == 0) ApportionFullPot
	// returns the base totals unchanged, so the whole pot falls through to
	// reserves via the reconciliation below, matching the disabled path. The
	// leader/member split reuses the same checked helpers as the disabled path,
	// so the two paths cannot drift.
	if params.FullPotRewardsEnabled {
		scaled := ApportionFullPot(baseTotals, availableRewards)
		var leaderWork leaderRewardWorkspace
		for i := range poolRewards {
			if scaled[i] == poolRewards[i].PoolReward {
				continue
			}
			poolRewards[i].PoolReward = scaled[i]
			leader, err := leaderRewardCheckedWithWorkspace(
				scaled[i],
				params.effectiveCost(pools[i].Cost),
				params.effectiveMargin(pools[i].Margin),
				pools[i].OwnerStake,
				pools[i].DelegatedStake,
				&leaderWork,
			)
			if err != nil {
				return nil, fmt.Errorf(
					"calculate leader reward for pool %s: %w",
					pools[i].ID.String(),
					err,
				)
			}
			poolRewards[i].LeaderReward = leader
		}
	}

	// Pass 2: credit each pool's leader and member rewards from its (possibly
	// scaled) pool total, in the same order as the disabled path.
	for i, pool := range pools {
		poolReward := poolRewards[i]
		result.PoolRewards = append(result.PoolRewards, poolReward)
		result.poolAccounted = append(result.poolAccounted, 0)

		if poolReward.LeaderRewardDeficit > 0 &&
			params.rewardPassesPrefilter(pool.RewardAccountRegistered) {
			if err := result.addNegativeLeaderReward(pool, poolReward); err != nil {
				return nil, err
			}
		}
		if poolReward.LeaderReward > 0 &&
			params.rewardPassesPrefilter(pool.RewardAccountRegistered) {
			reward := AccountReward{
				Credential: pool.RewardAccount,
				PoolID:     pool.ID,
				Amount:     poolReward.LeaderReward,
				Type:       RewardTypeLeader,
				Spendable:  pool.RewardAccountEligible,
			}
			if err := result.addReward(params, reward); err != nil {
				return nil, err
			}
		}

		delegators := append([]Delegator(nil), pool.Delegators...)
		sortDelegatorsByCredential(delegators)
		var calculator memberRewardCalculator
		calculatorReady := false
		for _, delegator := range delegators {
			if _, owner := pool.Owners[delegator.Credential]; owner {
				continue
			}
			if !calculatorReady {
				calculator = memberRewardCalculator{
					poolReward: poolReward.PoolReward,
					cost:       params.effectiveCost(pool.Cost),
					margin:     params.effectiveMargin(pool.Margin),
					poolStake:  pool.DelegatedStake,
				}
				calculatorReady = true
			}
			amount, err := calculator.reward(delegator.Stake)
			if err != nil {
				return nil, fmt.Errorf(
					"calculate member reward for pool %s: %w",
					pool.ID.String(),
					err,
				)
			}
			if amount == 0 {
				continue
			}
			if params.rewardPassesPrefilter(delegator.Registered) {
				reward := AccountReward{
					Credential: delegator.Credential,
					PoolID:     pool.ID,
					Amount:     amount,
					Type:       RewardTypeMember,
					Spendable:  delegator.Eligible,
				}
				if err := result.addReward(params, reward); err != nil {
					return nil, err
				}
			}
		}
	}

	if err := result.finalizeRewards(params); err != nil {
		return nil, err
	}

	for i := range result.PoolRewards {
		poolReward := result.PoolRewards[i]
		accounted := result.poolAccounted[i]
		if accounted < poolReward.PoolReward {
			poolReward.Undistributed = poolReward.PoolReward - accounted
		}
		result.PoolRewards[i] = poolReward
	}

	credited, overflow := addUint64(
		result.EffectiveRewards,
		result.Unspendable,
	)
	if overflow {
		return nil, fmt.Errorf(
			"%w: rewards exceed available pot",
			ErrInvalidParameters,
		)
	}
	undistributed, err := UndistributedRewards(
		result.AvailableRewards,
		credited,
		result.UnspendableDeficit,
	)
	if err != nil {
		return nil, err
	}
	result.Undistributed = undistributed
	if err := result.addUndistributedToReserves(); err != nil {
		return nil, err
	}
	if err := result.addUnspendableToTreasury(); err != nil {
		return nil, err
	}
	return result, nil
}

// UndistributedRewards returns the part of the available reward pot that goes
// back to reserves: completeRupd's deltaR2 = R - sum(rewards), where the sum
// counts the credited amount (spendable and unspendable rewards) less the
// magnitude of the negative leader rewards owed to unregistered accounts.
// Negative leader rewards owed to registered accounts are excluded because the
// update carrying them is never applied.
func UndistributedRewards(
	availableRewards uint64,
	credited uint64,
	unspendableDeficit uint64,
) (uint64, error) {
	if credited < unspendableDeficit {
		ret, overflow := addUint64(
			availableRewards,
			unspendableDeficit-credited,
		)
		if overflow {
			return 0, fmt.Errorf(
				"%w: reserve refund overflow",
				ErrInvalidParameters,
			)
		}
		return ret, nil
	}
	accounted := credited - unspendableDeficit
	if accounted > availableRewards {
		return 0, fmt.Errorf(
			"%w: rewards exceed available pot",
			ErrInvalidParameters,
		)
	}
	return availableRewards - accounted, nil
}

// SubtractUnspendableDeficit charges the negative leader rewards owed to
// unregistered reward accounts to the treasury, as applyRUpdFiltered does by
// adding frTotalUnregistered to it. The reference would leave a negative
// treasury where the charge exceeds it; that is refused instead.
func SubtractUnspendableDeficit(treasury uint64, deficit uint64) (uint64, error) {
	if deficit > treasury {
		return 0, fmt.Errorf(
			"%w: unregistered negative leader rewards %d exceed treasury %d",
			ErrNegativeLeaderReward,
			deficit,
			treasury,
		)
	}
	return treasury - deficit, nil
}

// addNegativeLeaderReward records a negative leader reward. collectLRs adds a
// pool's leader reward whatever its sign; one owed to an unregistered account
// reaches the treasury with the rest of frTotalUnregistered. Only CIP-50
// produces one, and CIP-50 exists only in Dijkstra, where rewards are
// aggregated, so Shelley's one-reward-per-credential selection never sees it.
func (r *Result) addNegativeLeaderReward(
	pool Pool,
	poolReward PoolReward,
) error {
	r.NegativeLeaderRewards = append(r.NegativeLeaderRewards, NegativeLeaderReward{
		PoolID:     pool.ID,
		Credential: pool.RewardAccount,
		Amount:     poolReward.LeaderRewardDeficit,
		Spendable:  pool.RewardAccountEligible,
	})
	if pool.RewardAccountEligible {
		return nil
	}
	deficit, overflow := addUint64(
		r.UnspendableDeficit,
		poolReward.LeaderRewardDeficit,
	)
	if overflow {
		return fmt.Errorf(
			"%w: unregistered negative leader reward overflow",
			ErrInvalidParameters,
		)
	}
	r.UnspendableDeficit = deficit
	return nil
}

type pendingReward struct {
	reward    AccountReward
	poolIndex int
}

func (r *Result) addReward(params Parameters, reward AccountReward) error {
	poolIndex := len(r.PoolRewards) - 1
	if params.aggregateRewards() {
		return r.applyReward(reward, poolIndex)
	}
	r.pendingRewards = append(r.pendingRewards, pendingReward{
		reward:    reward,
		poolIndex: poolIndex,
	})
	return nil
}

func (r *Result) finalizeRewards(params Parameters) error {
	if params.aggregateRewards() {
		return nil
	}
	if len(r.pendingRewards) == 0 {
		return nil
	}
	selected := make(map[string]pendingReward, len(r.pendingRewards))
	for _, pending := range r.pendingRewards {
		key := pending.reward.Credential.Key()
		if current, ok := selected[key]; !ok ||
			rewardComesBefore(pending.reward, current.reward) {
			selected[key] = pending
		}
	}
	delivered := make([]pendingReward, 0, len(selected))
	for _, pending := range selected {
		delivered = append(delivered, pending)
	}
	sort.Slice(delivered, func(i, j int) bool {
		return pendingRewardComesBefore(delivered[i], delivered[j])
	})
	for _, pending := range delivered {
		if err := r.applyReward(pending.reward, pending.poolIndex); err != nil {
			return err
		}
	}
	r.pendingRewards = nil
	return nil
}

func (r *Result) applyReward(reward AccountReward, poolIndex int) error {
	r.AccountRewards = append(r.AccountRewards, reward)
	if poolIndex >= 0 && poolIndex < len(r.poolAccounted) {
		accounted, overflow := addUint64(
			r.poolAccounted[poolIndex],
			reward.Amount,
		)
		if overflow {
			return fmt.Errorf(
				"%w: pool accounted reward overflow",
				ErrInvalidParameters,
			)
		}
		r.poolAccounted[poolIndex] = accounted
		if reward.Type == RewardTypeMember {
			memberTotal, overflow := addUint64(
				r.PoolRewards[poolIndex].MemberRewardTotal,
				reward.Amount,
			)
			if overflow {
				return fmt.Errorf(
					"%w: pool member reward overflow",
					ErrInvalidParameters,
				)
			}
			r.PoolRewards[poolIndex].MemberRewardTotal = memberTotal
		}
	}
	if reward.Spendable {
		effective, overflow := addUint64(r.EffectiveRewards, reward.Amount)
		if overflow {
			return fmt.Errorf(
				"%w: effective reward overflow",
				ErrInvalidParameters,
			)
		}
		r.EffectiveRewards = effective
		return nil
	}
	unspendable, overflow := addUint64(r.Unspendable, reward.Amount)
	if overflow {
		return fmt.Errorf(
			"%w: unspendable reward overflow",
			ErrInvalidParameters,
		)
	}
	r.Unspendable = unspendable
	if poolIndex >= 0 && poolIndex < len(r.PoolRewards) {
		poolUnspendable, overflow := addUint64(
			r.PoolRewards[poolIndex].Unspendable,
			reward.Amount,
		)
		if overflow {
			return fmt.Errorf(
				"%w: pool unspendable reward overflow",
				ErrInvalidParameters,
			)
		}
		r.PoolRewards[poolIndex].Unspendable = poolUnspendable
	}
	return nil
}

func (r *Result) addUndistributedToReserves() error {
	reserves, overflow := addUint64(r.UpdatedPots.Reserves, r.Undistributed)
	if overflow {
		return fmt.Errorf("%w: reserve refund overflow", ErrInvalidParameters)
	}
	r.UpdatedPots.Reserves = reserves
	return nil
}

func (r *Result) addUnspendableToTreasury() error {
	treasury, overflow := addUint64(r.UpdatedPots.Treasury, r.Unspendable)
	if overflow {
		return fmt.Errorf(
			"%w: unspendable treasury overflow",
			ErrInvalidParameters,
		)
	}
	treasury, err := SubtractUnspendableDeficit(treasury, r.UnspendableDeficit)
	if err != nil {
		return err
	}
	r.UpdatedPots.Treasury = treasury
	return nil
}

func pendingRewardComesBefore(a, b pendingReward) bool {
	if rewardComesBefore(a.reward, b.reward) {
		return true
	}
	if rewardComesBefore(b.reward, a.reward) {
		return false
	}
	return compareCredentials(a.reward.Credential, b.reward.Credential) < 0
}

func rewardComesBefore(a, b AccountReward) bool {
	if a.Type != b.Type {
		return rewardTypeOrder(a.Type) < rewardTypeOrder(b.Type)
	}
	return string(a.PoolID[:]) < string(b.PoolID[:])
}

func rewardTypeOrder(t RewardType) int {
	switch t {
	case RewardTypeLeader:
		return 0
	case RewardTypeMember:
		return 1
	default:
		return 2
	}
}

func (params Parameters) forgoRewardPrefilter() bool {
	return params.ProtocolMajorVersion > 6
}

// RequiresRewardPrefilter reports whether this protocol version still uses the
// pre-Babbage reward calculation prefilter.
func (params Parameters) RequiresRewardPrefilter() bool {
	return !params.forgoRewardPrefilter()
}

func (params Parameters) rewardPassesPrefilter(registered bool) bool {
	return params.forgoRewardPrefilter() || registered
}

// SupportsPerPoolMemberRewards reports whether ApplyPoolMemberRewards can
// split this round pool by pool. Before Allegra a credential that earns from
// several pools is paid only once, which needs the whole pool set at once.
func (params Parameters) SupportsPerPoolMemberRewards() bool {
	return params.aggregateRewards()
}

func (params Parameters) aggregateRewards() bool {
	return params.ProtocolMajorVersion >= 3
}

// Validate checks that the reward parameters are structurally usable before
// they are applied to a reward update.
func (params Parameters) Validate() error {
	return validateParameters(params)
}

// validateRatParameter checks a single rational protocol parameter. unit bounds
// it to the [0,1] interval and positive rejects a zero value. It returns an
// ErrInvalidParameters error so callers can convert malformed snapshot/config
// data into an error instead of dereferencing a nil *big.Rat.
func validateRatParameter(
	name string,
	rat *big.Rat,
	unit, positive bool,
) error {
	if rat == nil {
		return fmt.Errorf("%w: missing %s", ErrInvalidParameters, name)
	}
	if rat.Sign() < 0 {
		return fmt.Errorf("%w: negative %s", ErrInvalidParameters, name)
	}
	if positive && rat.Sign() == 0 {
		return fmt.Errorf("%w: %s is zero", ErrInvalidParameters, name)
	}
	if unit && rat.Cmp(oneRat()) > 0 {
		return fmt.Errorf("%w: %s greater than one", ErrInvalidParameters, name)
	}
	return nil
}

// validateMinPoolMargin enforces that a set CIP-23 MinPoolMargin lies in [0, 1].
// It is a no-op when MinPoolMargin is nil, so parameters built with the zero
// value are unaffected.
func validateMinPoolMargin(params Parameters) error {
	if params.MinPoolMargin == nil {
		return nil
	}
	if params.MinPoolMargin.Sign() < 0 ||
		params.MinPoolMargin.Cmp(oneRat()) > 0 {
		return fmt.Errorf(
			"%w: min pool margin %s outside [0,1]",
			ErrInvalidParameters,
			params.MinPoolMargin.RatString(),
		)
	}
	return nil
}

func validateParameters(params Parameters) error {
	for _, field := range []struct {
		name     string
		rat      *big.Rat
		unit     bool
		positive bool
	}{
		{name: "monetary expansion", rat: params.MonetaryExpansion, unit: true},
		{name: "treasury expansion", rat: params.TreasuryExpansion, unit: true},
		{name: "decentralization", rat: params.Decentralization, unit: true},
		{name: "pledge influence", rat: params.PledgeInfluence},
		{
			name:     "active slot coeff",
			rat:      params.ActiveSlotsCoeff,
			unit:     true,
			positive: true,
		},
	} {
		if err := validateRatParameter(
			field.name,
			field.rat,
			field.unit,
			field.positive,
		); err != nil {
			return err
		}
	}
	if params.OptimalPoolCount == 0 {
		return fmt.Errorf(
			"%w: optimal pool count is zero",
			ErrInvalidParameters,
		)
	}
	if params.EpochLength == 0 {
		return fmt.Errorf("%w: epoch length is zero", ErrInvalidParameters)
	}
	if err := validateMinPoolMargin(params); err != nil {
		return err
	}
	return validatePledgeLeverage(params)
}

// validatePledgeLeverage enforces the CIP-50 constraint that, when the
// pledge-leverage feature is enabled, L is supplied and non-negative. It
// is a no-op when the feature is disabled. Both Calculate (via
// validateParameters) and CalculatePoolReward (via validatePoolRewardParameters)
// run it, since a nil L reaching optimalPoolRewardChecked while enabled would
// otherwise be silently ignored.
func validatePledgeLeverage(params Parameters) error {
	if !params.PledgeLeverageEnabled {
		return nil
	}
	if params.PledgeLeverage == nil {
		return fmt.Errorf(
			"%w: pledge leverage enabled without a value",
			ErrInvalidParameters,
		)
	}
	if params.PledgeLeverage.Sign() < 0 {
		return fmt.Errorf(
			"%w: pledge leverage %s is negative",
			ErrInvalidParameters,
			params.PledgeLeverage.RatString(),
		)
	}
	return nil
}

// validatePoolRewardParameters checks the subset of parameters that
// calculatePoolRewards dereferences: decentralization (bounded to [0,1]) and
// pledge influence (non-negative). CalculatePoolReward runs it before the
// arithmetic so malformed pool-reward parameters become an error instead of a
// nil-pointer panic in apparentPerformance/optimalPoolRewardChecked.
func validatePoolRewardParameters(params Parameters) error {
	if err := validateRatParameter(
		"decentralization",
		params.Decentralization,
		true,
		false,
	); err != nil {
		return err
	}
	if err := validatePledgeLeverage(params); err != nil {
		return err
	}
	if err := validateRatParameter(
		"pledge influence",
		params.PledgeInfluence,
		false,
		false,
	); err != nil {
		return err
	}
	return validateMinPoolMargin(params)
}

func validateSnapshot(snapshot Snapshot) error {
	seenPools := make(map[PoolID]struct{}, len(snapshot.Pools))
	// Every pool contributes its reward account plus its delegators, so the
	// total bounds the map size and it never needs to grow.
	expectedCredentials := len(snapshot.Pools)
	for i := range snapshot.Pools {
		expectedCredentials += len(snapshot.Pools[i].Delegators)
	}
	seenCredentials := make(
		map[Credential]snapshotCredentialState,
		expectedCredentials,
	)
	var totalDelegated uint64
	for _, pool := range snapshot.Pools {
		if _, ok := seenPools[pool.ID]; ok {
			return fmt.Errorf(
				"%w: duplicate pool %s in reward snapshot",
				ErrInvalidParameters,
				pool.ID.String(),
			)
		}
		seenPools[pool.ID] = struct{}{}
		if err := validateCredential(
			pool.RewardAccount,
			fmt.Sprintf("pool %s reward account", pool.ID.String()),
		); err != nil {
			return err
		}
		rewardAccountState, err := checkSnapshotCredentialEligibility(
			seenCredentials,
			pool.RewardAccount,
			pool.RewardAccountEligible,
		)
		if err != nil {
			return err
		}
		seenCredentials[pool.RewardAccount] = rewardAccountState
		if pool.Margin != nil {
			if pool.Margin.Sign() < 0 || pool.Margin.Cmp(oneRat()) > 0 {
				return fmt.Errorf(
					"%w: pool %s margin outside [0,1]",
					ErrInvalidParameters,
					pool.ID.String(),
				)
			}
		}
		if pool.OwnerStake > pool.DelegatedStake {
			return fmt.Errorf(
				"%w: pool %s owner stake %d exceeds delegated stake %d",
				ErrInvalidParameters,
				pool.ID.String(),
				pool.OwnerStake,
				pool.DelegatedStake,
			)
		}
		if err := validatePoolDelegators(pool); err != nil {
			return err
		}
		var computedOwnerStake uint64
		for owner := range pool.Owners {
			if owner.Tag != 0 {
				return fmt.Errorf(
					"%w: pool %s owner %x has non-key credential tag %d",
					ErrInvalidParameters,
					pool.ID.String(),
					owner.Hash,
					owner.Tag,
				)
			}
			ownerStake, found := poolDelegatorStake(pool.Delegators, owner)
			if !found {
				return fmt.Errorf(
					"%w: pool %s owner %x is not a delegator",
					ErrInvalidParameters,
					pool.ID.String(),
					owner.Hash,
				)
			}
			var overflow bool
			computedOwnerStake, overflow = addUint64(
				computedOwnerStake,
				ownerStake,
			)
			if overflow {
				return fmt.Errorf(
					"%w: pool %s owner stake overflow",
					ErrInvalidParameters,
					pool.ID.String(),
				)
			}
		}
		if computedOwnerStake != pool.OwnerStake {
			return fmt.Errorf(
				"%w: pool %s computed owner stake %d does not match owner stake %d",
				ErrInvalidParameters,
				pool.ID.String(),
				computedOwnerStake,
				pool.OwnerStake,
			)
		}
		for _, delegator := range pool.Delegators {
			key := delegator.Credential
			state, err := checkSnapshotCredentialEligibility(
				seenCredentials,
				delegator.Credential,
				delegator.Eligible,
			)
			if err != nil {
				return err
			}
			if state.delegatorPresent {
				return fmt.Errorf(
					"%w: duplicate delegator %x in pools %s and %s",
					ErrInvalidParameters,
					delegator.Credential.Hash,
					state.delegatorPool.String(),
					pool.ID.String(),
				)
			}
			state.delegatorPresent = true
			state.delegatorPool = pool.ID
			seenCredentials[key] = state
		}
		var overflow bool
		totalDelegated, overflow = addUint64(
			totalDelegated,
			pool.DelegatedStake,
		)
		if overflow {
			return fmt.Errorf(
				"%w: total delegated stake overflow",
				ErrInvalidParameters,
			)
		}
	}
	// TotalActiveStake is the sigma_a denominator: the stake of every
	// registered credential with a delegation, whether or not the pool it
	// delegates to is present in Pools. A pool the caller could not resolve
	// carries no reward but keeps contributing its delegators' stake to that
	// denominator (cardano-ledger ssTotalActiveStake), so the pools passed
	// here may sum to less than it. When the caller tracks exactly how much
	// (ExcludedActiveStake non-nil), the sums must add up to the
	// total precisely, catching a pool set reduced by any amount rather than
	// only a resolvable pool's worth; otherwise only the legacy bound of not
	// summing to more applies, since the caller cannot say how much, if any,
	// was excluded.
	if snapshot.ExcludedActiveStake == nil {
		if totalDelegated > snapshot.TotalActiveStake {
			return fmt.Errorf(
				"%w: total delegated stake %d exceeds active stake %d",
				ErrInvalidParameters,
				totalDelegated,
				snapshot.TotalActiveStake,
			)
		}
		return nil
	}
	total, overflow := addUint64(totalDelegated, *snapshot.ExcludedActiveStake)
	if overflow {
		return fmt.Errorf(
			"%w: total delegated stake plus excluded active stake overflow",
			ErrInvalidParameters,
		)
	}
	if total != snapshot.TotalActiveStake {
		return fmt.Errorf(
			"%w: total delegated stake %d does not match active stake %d",
			ErrInvalidParameters,
			totalDelegated,
			snapshot.TotalActiveStake,
		)
	}
	return nil
}

type snapshotCredentialState struct {
	eligible         bool
	delegatorPresent bool
	delegatorPool    PoolID
}

func checkSnapshotCredentialEligibility(
	seen map[Credential]snapshotCredentialState,
	credential Credential,
	eligible bool,
) (snapshotCredentialState, error) {
	state, ok := seen[credential]
	if ok && state.eligible != eligible {
		return snapshotCredentialState{}, fmt.Errorf(
			"%w: credential %x has conflicting reward eligibility",
			ErrInvalidParameters,
			credential.Hash,
		)
	}
	state.eligible = eligible
	return state, nil
}

func poolDelegatorStake(
	delegators []Delegator,
	credential Credential,
) (uint64, bool) {
	for _, delegator := range delegators {
		if delegator.Credential == credential {
			return delegator.Stake, true
		}
	}
	return 0, false
}

func validateCredential(credential Credential, label string) error {
	if credential.Tag > 1 {
		return fmt.Errorf(
			"%w: %s has invalid credential tag %d",
			ErrInvalidParameters,
			label,
			credential.Tag,
		)
	}
	return nil
}

func validatePoolDelegators(pool Pool) error {
	if len(pool.Delegators) == 0 {
		return nil
	}
	seenDelegators := make(map[Credential]struct{}, len(pool.Delegators))
	var totalDelegatorStake uint64
	for _, delegator := range pool.Delegators {
		if delegator.Credential.Tag > 1 {
			return fmt.Errorf(
				"%w: pool %s delegator has invalid credential tag %d",
				ErrInvalidParameters,
				pool.ID.String(),
				delegator.Credential.Tag,
			)
		}
		key := delegator.Credential
		if _, ok := seenDelegators[key]; ok {
			return fmt.Errorf(
				"%w: duplicate delegator %x in pool %s",
				ErrInvalidParameters,
				delegator.Credential.Hash,
				pool.ID.String(),
			)
		}
		seenDelegators[key] = struct{}{}
		var overflow bool
		totalDelegatorStake, overflow = addUint64(
			totalDelegatorStake,
			delegator.Stake,
		)
		if overflow {
			return fmt.Errorf(
				"%w: pool %s delegated stake overflow",
				ErrInvalidParameters,
				pool.ID.String(),
			)
		}
	}
	if totalDelegatorStake > pool.DelegatedStake {
		return fmt.Errorf(
			"%w: pool %s delegator stake %d exceeds delegated stake %d",
			ErrInvalidParameters,
			pool.ID.String(),
			totalDelegatorStake,
			pool.DelegatedStake,
		)
	}
	return nil
}

func calculatePoolRewards(
	pool Pool,
	availableRewards uint64,
	totalActiveStake uint64,
	totalCirculation uint64,
	totalBlocks uint64,
	params Parameters,
) (PoolReward, error) {
	return calculatePoolRewardsWithFactors(
		pool, availableRewards, totalActiveStake, totalCirculation,
		totalBlocks, params, nil, nil,
	)
}

func calculatePoolRewardsWithFactors(
	pool Pool,
	availableRewards uint64,
	totalActiveStake uint64,
	totalCirculation uint64,
	totalBlocks uint64,
	params Parameters,
	factors *optimalPoolRewardFactors,
	optimalWork *optimalPoolRewardWorkspace,
) (PoolReward, error) {
	ret := PoolReward{
		PoolID:     pool.ID,
		OwnerStake: pool.OwnerStake,
	}
	if pool.DelegatedStake == 0 ||
		pool.Pledge > pool.OwnerStake {
		return ret, nil
	}
	// mkPoolRewardInfo (Cardano.Ledger.Shelley.Rewards.hs) returns Left,
	// excluding the pool from reward construction entirely, when the pool made
	// no blocks this epoch. apparentPerformance alone does not encode that: it
	// returns 1 once d >= 4/5 regardless of blocksProduced, matching
	// mkApparentPerformance exactly, so without this guard a zero-block pool
	// would be credited the pool's optimalReward instead of nothing.
	if pool.BlocksProduced == 0 {
		return ret, nil
	}

	ret.ApparentPerformance = apparentPerformance(
		params.Decentralization,
		pool.DelegatedStake,
		totalActiveStake,
		pool.BlocksProduced,
		totalBlocks,
	)
	var optimalReward *big.Int
	if factors == nil {
		optimalReward = optimalPoolRewardChecked(
			availableRewards, params.OptimalPoolCount, params.PledgeInfluence,
			pool.DelegatedStake, pool.Pledge, totalCirculation,
			params.pledgeLeverageCap(),
		)
	} else {
		optimalReward = optimalPoolRewardCheckedWithFactors(
			factors, params.PledgeInfluence, pool.DelegatedStake,
			pool.Pledge, totalCirculation, params.pledgeLeverageCap(),
			optimalWork,
		)
	}
	if optimalReward.Sign() < 0 {
		// mkPoolRewardInfo keeps a negative maxP: poolR = floor(appPerf *
		// maxP), and calcStakePoolOperatorReward returns poolR itself since
		// poolR <= cost, so the whole negative pot is the leader's and
		// calcStakePoolMemberReward pays every member nothing.
		poolReward := floorRat(new(big.Rat).Mul(
			ret.ApparentPerformance,
			new(big.Rat).SetInt(optimalReward),
		))
		deficit := poolReward.Neg(poolReward)
		if !deficit.IsUint64() {
			return PoolReward{}, fmt.Errorf(
				"%w: negative pool reward -%s",
				ErrRewardAmountOverflow,
				deficit.String(),
			)
		}
		ret.LeaderRewardDeficit = deficit.Uint64()
		return ret, nil
	}
	if !optimalReward.IsUint64() {
		return PoolReward{}, fmt.Errorf(
			"%w: floor %s",
			ErrRewardAmountOverflow,
			optimalReward.String(),
		)
	}
	ret.OptimalReward = optimalReward.Uint64()
	poolReward, err := floorMulChecked(
		ret.ApparentPerformance,
		uintRat(ret.OptimalReward),
	)
	if err != nil {
		return PoolReward{}, err
	}
	ret.PoolReward = poolReward
	leader, err := leaderRewardChecked(
		ret.PoolReward,
		params.effectiveCost(pool.Cost),
		params.effectiveMargin(pool.Margin),
		pool.OwnerStake,
		pool.DelegatedStake,
	)
	if err != nil {
		return PoolReward{}, err
	}
	ret.LeaderReward = leader
	return ret, nil
}

// CalculatePoolReward re-derives a single pool's BASE reward fields
// (OptimalReward, PoolReward, LeaderReward, ApparentPerformance) from frozen
// snapshot inputs using the same arithmetic Calculate applies per pool. It lets
// callers validate persisted pool reward outputs against the inputs instead of
// trusting the stored values. Member distribution (MemberRewardTotal,
// Undistributed) is not derived here because it depends on per-delegator
// eligibility, not the pool-level reward that leader and member payouts are
// computed from.
//
// The returned PoolReward is always the base (pre-CIP-0163) reward: it is a
// single-pool computation and has no visibility into the pool set, so it cannot
// know the full-pot apportionment. When Parameters.FullPotRewardsEnabled is set,
// Calculate scales these base rewards across the whole pot, so its persisted
// PoolReward/LeaderReward differ from this function's output. A caller
// validating full-pot outputs must first collect every pool's base PoolReward
// from this function, apply ApportionFullPot to obtain each pool's scaled total,
// and then re-derive the leader split from that scaled total with LeaderRewardWithParameters
// (this is exactly what PrecomputedRewardPoolRewardsMatchInputs does).
//
// It validates the pool-reward parameters it dereferences (Decentralization and
// PledgeInfluence) before computing, so malformed snapshot/config data yields an
// ErrInvalidParameters error rather than a nil-pointer panic.
func CalculatePoolReward(
	pool Pool,
	availableRewards uint64,
	totalActiveStake uint64,
	totalCirculation uint64,
	totalBlocks uint64,
	params Parameters,
) (PoolReward, error) {
	if err := validatePoolRewardParameters(params); err != nil {
		return PoolReward{}, err
	}
	return calculatePoolRewards(
		pool,
		availableRewards,
		totalActiveStake,
		totalCirculation,
		totalBlocks,
		params,
	)
}

// ApportionFullPot implements the CIP-0163 full-pot distribution: it scales each
// pool's base reward B_i up so the per-pool totals sum to the entire available
// reward pot R exactly, using the largest-remainder (Hamilton) method on
// integer lovelace. baseRewards holds each pool's B_i in the caller's canonical
// pool ordering (Calculate sorts pools by ID ascending; the precompute verifier
// sorts by key hash ascending, which is the same order). availableRewards is R.
//
// f_pool_exact(i) = B_i * R / W, where W = sum(B_i). Each pool receives
// floor(B_i * R / W); the D = R - sum(floor) leftover lovelace go to the D pools
// with the largest remainders (B_i * R) mod W, ties broken by ascending index
// (i.e. ascending pool ID, matching the caller's sort). All arithmetic is
// big.Int, so there is no floating point and no intermediate overflow; the
// result sums to exactly R.
//
// If W == 0 (no pool earned a base reward) it returns a copy of baseRewards
// unchanged and leaves the residual for the caller to return to reserves; the
// caller is expected to guard this case explicitly.
func ApportionFullPot(baseRewards []uint64, availableRewards uint64) []uint64 {
	scaled := make([]uint64, len(baseRewards))
	var w, base big.Int
	for _, b := range baseRewards {
		base.SetUint64(b)
		w.Add(&w, &base)
	}
	if w.Sign() == 0 {
		copy(scaled, baseRewards)
		return scaled
	}
	var r, prod, q, allocated big.Int
	r.SetUint64(availableRewards)
	remainders := make([]big.Int, len(baseRewards))
	for i, b := range baseRewards {
		// prod = B_i * R; q = floor(prod / W); rem = prod mod W.
		base.SetUint64(b)
		prod.Mul(&base, &r)
		q.QuoRem(&prod, &w, &remainders[i])
		// q <= B_i*R/W <= R (B_i <= W), so it fits uint64.
		scaled[i] = q.Uint64()
		allocated.Add(&allocated, &q)
	}
	// D = R - sum(floor); 0 <= D <= number of pools with B_i > 0.
	var d big.Int
	d.Sub(&r, &allocated)
	if d.Sign() <= 0 {
		return scaled
	}
	order := make([]int, len(baseRewards))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool {
		ia, ib := order[a], order[b]
		if cmp := remainders[ia].Cmp(&remainders[ib]); cmp != 0 {
			// Larger remainder first.
			return cmp > 0
		}
		// Tie-break by ascending index (ascending pool ID).
		return ia < ib
	})
	extra := int(d.Int64())
	for k := 0; k < extra && k < len(order); k++ {
		scaled[order[k]]++
	}
	return scaled
}

func expectedBlocks(params Parameters) *big.Rat {
	nonObftSlots := new(big.Rat).Sub(oneRat(), params.Decentralization)
	expected := new(big.Rat).Mul(
		new(big.Rat).Mul(nonObftSlots, params.ActiveSlotsCoeff),
		uintRat(params.EpochLength),
	)
	return new(big.Rat).SetInt(
		new(big.Int).Quo(expected.Num(), expected.Denom()),
	)
}

func rewardEfficiency(
	totalBlocks uint64,
	expectedBlocks *big.Rat,
	decentralization *big.Rat,
) *big.Rat {
	if decentralization.Cmp(new(big.Rat).SetFrac64(4, 5)) >= 0 {
		return oneRat()
	}
	if expectedBlocks == nil || expectedBlocks.Sign() == 0 {
		return oneRat()
	}
	return new(big.Rat).Quo(
		uintRat(totalBlocks),
		expectedBlocks,
	)
}

// Efficiency returns the network reward efficiency for the observed total
// block count and reward parameters. It is also used when logging a previously
// computed reward application from its persisted inputs.
func Efficiency(totalBlocks uint64, params Parameters) *big.Rat {
	return rewardEfficiency(
		totalBlocks,
		expectedBlocks(params),
		params.Decentralization,
	)
}

func totalBlocks(pools []Pool) (uint64, error) {
	var ret uint64
	explicit := false
	for _, pool := range pools {
		if pool.TotalBlocks == 0 {
			continue
		}
		if explicit && pool.TotalBlocks != ret {
			return 0, fmt.Errorf(
				"%w: inconsistent total blocks %d and %d",
				ErrInvalidParameters,
				ret,
				pool.TotalBlocks,
			)
		}
		explicit = true
		if pool.TotalBlocks > ret {
			ret = pool.TotalBlocks
		}
	}
	if explicit {
		return ret, nil
	}
	for _, pool := range pools {
		var overflow bool
		ret, overflow = addUint64(ret, pool.BlocksProduced)
		if overflow {
			return 0, fmt.Errorf(
				"%w: total blocks overflow",
				ErrInvalidParameters,
			)
		}
	}
	return ret, nil
}

// apparentPerformance implements mkApparentPerformance from cardano-ledger.
func apparentPerformance(
	d *big.Rat,
	poolStake uint64,
	activeStake uint64,
	blocksProduced uint64,
	totalBlocks uint64,
) *big.Rat {
	if poolStake == 0 || activeStake == 0 {
		return new(big.Rat)
	}
	if d.Cmp(new(big.Rat).SetFrac64(4, 5)) >= 0 {
		return oneRat()
	}
	blocksDenom := totalBlocks
	if blocksDenom == 0 {
		blocksDenom = 1
	}
	beta := new(big.Rat).SetFrac(
		new(big.Int).SetUint64(blocksProduced),
		new(big.Int).SetUint64(blocksDenom),
	)
	sigma := new(big.Rat).SetFrac(
		new(big.Int).SetUint64(poolStake),
		new(big.Int).SetUint64(activeStake),
	)
	return new(big.Rat).Quo(beta, sigma)
}

// optimalPoolRewardChecked implements maxPool' from cardano-ledger
// (Cardano.Ledger.State.SnapShots), including its floor toward negative
// infinity. The result is negative only under CIP-50; see LeaderRewardDeficit.
func optimalPoolRewardChecked(
	availableRewards uint64,
	optimalPoolCount uint64,
	a0 *big.Rat,
	poolStake uint64,
	pledge uint64,
	totalStake uint64,
	pledgeLeverage *big.Rat,
) *big.Int {
	return optimalPoolRewardCheckedWithFactors(
		prepareOptimalPoolRewardFactors(
			availableRewards, optimalPoolCount, a0, totalStake,
		),
		a0, poolStake, pledge, totalStake, pledgeLeverage, nil,
	)
}

type optimalPoolRewardFactors struct {
	z0   big.Rat
	left big.Rat
}

// An optimalPoolRewardWorkspace belongs to one sequential reward calculation.
type optimalPoolRewardWorkspace struct {
	stakeInt, pledgeInt, totalInt          big.Int
	sigma, pledgeRatio, leverageCap        big.Rat
	inner, scratch, numerator, denominator big.Int
}

func prepareOptimalPoolRewardFactors(
	availableRewards, optimalPoolCount uint64,
	a0 *big.Rat,
	totalStake uint64,
) *optimalPoolRewardFactors {
	if totalStake == 0 || optimalPoolCount == 0 {
		return nil
	}
	factors := new(optimalPoolRewardFactors)
	factors.z0.SetFrac(
		big.NewInt(1),
		new(big.Int).SetUint64(optimalPoolCount),
	)
	factors.left.Quo(
		uintRat(availableRewards),
		new(big.Rat).Add(oneRat(), a0),
	)
	return factors
}

func optimalPoolRewardCheckedWithFactors(
	factors *optimalPoolRewardFactors,
	a0 *big.Rat,
	poolStake uint64,
	pledge uint64,
	totalStake uint64,
	pledgeLeverage *big.Rat,
	work *optimalPoolRewardWorkspace,
) *big.Int {
	if factors == nil {
		return new(big.Int)
	}
	z0 := &factors.z0
	var localWork optimalPoolRewardWorkspace
	if work == nil {
		work = &localWork
	}
	work.stakeInt.SetUint64(poolStake)
	work.pledgeInt.SetUint64(pledge)
	work.totalInt.SetUint64(totalStake)
	work.sigma.SetFrac(&work.stakeInt, &work.totalInt)
	work.pledgeRatio.SetFrac(&work.pledgeInt, &work.totalInt)
	s := &work.sigma
	if s.Cmp(z0) > 0 {
		s = z0
	}
	// CIP-50: when pledgeLeverage (L) is set, a pool's reward-eligible stake is
	// additionally capped at L*p (the pledge fraction times L), so sigma' =
	// min(sigma, z0, L*p). A zero-pledge pool then has sigma' = 0 and earns no
	// rewards. L never caps p', so a subunit L can push sigma' below p' and make
	// the pledge-influence term negative; with a0 > 0 and L = 0 (or any L below
	// about a0*p'/z0) the whole product is negative, and so is the result.
	if pledgeLeverage != nil {
		work.leverageCap.Mul(pledgeLeverage, &work.pledgeRatio)
		if work.leverageCap.Cmp(s) < 0 {
			s = &work.leverageCap
		}
	}
	p := &work.pledgeRatio
	if p.Cmp(z0) > 0 {
		p = z0
	}

	// With z0 = 1/k, right = s + a0*k*p*(s-p+k*p*s).
	// Keep one common denominator and divide only after multiplying by left;
	// reducing each intermediate fraction creates most of this path's work.
	sn, sd := s.Num(), s.Denom()
	pn, pd := p.Num(), p.Denom()
	k := z0.Denom()
	a, b := a0.Num(), a0.Denom()
	work.inner.Mul(sn, pd)
	work.scratch.Mul(pn, sd)
	work.inner.Sub(&work.inner, &work.scratch)
	work.scratch.Mul(k, pn)
	work.scratch.Mul(&work.scratch, sn)
	work.inner.Add(&work.inner, &work.scratch)

	work.numerator.Mul(sn, b)
	work.numerator.Mul(&work.numerator, pd)
	work.numerator.Mul(&work.numerator, pd)
	work.scratch.Mul(pn, a)
	work.scratch.Mul(&work.scratch, k)
	work.scratch.Mul(&work.scratch, &work.inner)
	work.numerator.Add(&work.numerator, &work.scratch)

	work.denominator.Mul(b, sd)
	work.denominator.Mul(&work.denominator, pd)
	work.denominator.Mul(&work.denominator, pd)
	work.numerator.Mul(&work.numerator, factors.left.Num())
	work.denominator.Mul(&work.denominator, factors.left.Denom())
	return new(big.Int).Div(&work.numerator, &work.denominator)
}

func leaderRewardChecked(
	poolReward uint64,
	cost uint64,
	margin *big.Rat,
	ownerStake uint64,
	poolStake uint64,
) (uint64, error) {
	var work leaderRewardWorkspace
	return leaderRewardCheckedWithWorkspace(
		poolReward, cost, margin, ownerStake, poolStake, &work,
	)
}

// A leaderRewardWorkspace belongs to one sequential pool-reward pass.
type leaderRewardWorkspace struct {
	owner, pool, numerator, denominator, temp big.Int
}

func leaderRewardCheckedWithWorkspace(
	poolReward uint64,
	cost uint64,
	margin *big.Rat,
	ownerStake uint64,
	poolStake uint64,
	work *leaderRewardWorkspace,
) (uint64, error) {
	if poolReward <= cost {
		return poolReward, nil
	}
	if poolStake == 0 {
		return poolReward, nil
	}
	// Combine margin + (1-margin)*owner/pool before flooring the variable
	// reward; flooring either term separately changes the payout.
	work.owner.SetUint64(ownerStake)
	work.pool.SetUint64(poolStake)
	work.numerator.Mul(margin.Num(), &work.pool)
	work.temp.Sub(margin.Denom(), margin.Num())
	work.temp.Mul(&work.temp, &work.owner)
	work.numerator.Add(&work.numerator, &work.temp)
	var marginReward uint64
	if work.numerator.Sign() > 0 {
		work.temp.SetUint64(poolReward - cost)
		work.numerator.Mul(&work.numerator, &work.temp)
		work.denominator.Mul(margin.Denom(), &work.pool)
		work.temp.Quo(&work.numerator, &work.denominator)
		if !work.temp.IsUint64() {
			return 0, fmt.Errorf(
				"%w: floor %s",
				ErrRewardAmountOverflow,
				work.temp.String(),
			)
		}
		marginReward = work.temp.Uint64()
	}
	ret, overflow := addUint64(cost, marginReward)
	if overflow {
		return 0, fmt.Errorf(
			"%w: leader reward overflow",
			ErrRewardAmountOverflow,
		)
	}
	return ret, nil
}

// MemberRewardWithParameters computes a member reward using the same effective
// pool cost and margin as Calculate. In particular, it applies the minimum pool
// cost and margin from params when set. Callers that validate rewards produced
// by Calculate must use this form so their arithmetic cannot drift from the
// authoritative reward split.
func MemberRewardWithParameters(
	poolReward uint64,
	cost uint64,
	margin *big.Rat,
	memberStake uint64,
	poolStake uint64,
	params Parameters,
) (uint64, error) {
	return memberRewardChecked(
		poolReward,
		params.effectiveCost(cost),
		params.effectiveMargin(margin),
		memberStake,
		poolStake,
	)
}

// LeaderRewardWithParameters computes a leader reward using the same effective
// pool cost and margin as Calculate, applying the minimum pool cost and margin
// from params when set. It is the leader-side sibling of MemberRewardWithParameters.
// Under CIP-0163 full-pot distribution the pool total is the apportioned reward
// rather than the base reward, so the precompute-reuse validator computes the
// leader split from the scaled total using the effective cost and margin when
// both the pool minima and full-pot distribution are active.
func LeaderRewardWithParameters(
	poolReward uint64,
	cost uint64,
	margin *big.Rat,
	ownerStake uint64,
	poolStake uint64,
	params Parameters,
) (uint64, error) {
	return leaderRewardChecked(
		poolReward,
		params.effectiveCost(cost),
		params.effectiveMargin(margin),
		ownerStake,
		poolStake,
	)
}

func memberRewardChecked(
	poolReward uint64,
	cost uint64,
	margin *big.Rat,
	memberStake uint64,
	poolStake uint64,
) (uint64, error) {
	if poolReward <= cost || poolStake == 0 || memberStake == 0 {
		return 0, nil
	}
	var marginComplement, numerator, denominator, stake, totalStake big.Int
	marginComplement.Sub(margin.Denom(), margin.Num())
	if marginComplement.Sign() <= 0 {
		return 0, nil
	}
	numerator.SetUint64(poolReward - cost)
	numerator.Mul(&numerator, &marginComplement)
	stake.SetUint64(memberStake)
	numerator.Mul(&numerator, &stake)
	totalStake.SetUint64(poolStake)
	denominator.Mul(margin.Denom(), &totalStake)
	numerator.Quo(&numerator, &denominator)
	if !numerator.IsUint64() {
		return 0, fmt.Errorf(
			"%w: floor %s",
			ErrRewardAmountOverflow,
			numerator.String(),
		)
	}
	return numerator.Uint64(), nil
}

// memberRewardCalculator reuses exact integer factors and scratch space across
// one pool's members. A calculator belongs to one sequential reward split.
type memberRewardCalculator struct {
	poolReward  uint64
	cost        uint64
	margin      *big.Rat
	poolStake   uint64
	prepared    bool
	noShare     bool
	fastBase    uint64
	fastDenom   uint64
	base        big.Int
	denominator big.Int
	stake       big.Int
	product     big.Int
	quotient    big.Int
}

func (c *memberRewardCalculator) reward(memberStake uint64) (uint64, error) {
	if c.poolReward <= c.cost || c.poolStake == 0 || memberStake == 0 {
		return 0, nil
	}
	if !c.prepared {
		c.prepare()
	}
	if c.noShare {
		return 0, nil
	}
	if c.fastDenom != 0 {
		hi, lo := bits.Mul64(c.fastBase, memberStake)
		if hi < c.fastDenom {
			quotient, _ := bits.Div64(hi, lo, c.fastDenom)
			return quotient, nil
		}
		// The quotient exceeds uint64; retain the exact error amount below.
	}
	c.stake.SetUint64(memberStake)
	c.product.Mul(&c.base, &c.stake)
	c.quotient.Quo(&c.product, &c.denominator)
	if !c.quotient.IsUint64() {
		return 0, fmt.Errorf(
			"%w: floor %s",
			ErrRewardAmountOverflow,
			c.quotient.String(),
		)
	}
	return c.quotient.Uint64(), nil
}

func (c *memberRewardCalculator) prepare() {
	c.prepared = true
	var complement, totalStake big.Int
	complement.Sub(c.margin.Denom(), c.margin.Num())
	if complement.Sign() <= 0 {
		c.noShare = true
		return
	}
	c.base.SetUint64(c.poolReward - c.cost)
	c.base.Mul(&c.base, &complement)
	totalStake.SetUint64(c.poolStake)
	c.denominator.Mul(c.margin.Denom(), &totalStake)
	if c.base.IsUint64() && c.denominator.IsUint64() {
		c.fastBase = c.base.Uint64()
		c.fastDenom = c.denominator.Uint64()
	}
}

func normalizedMargin(margin *big.Rat) *big.Rat {
	if margin == nil {
		return new(big.Rat)
	}
	return new(big.Rat).Set(margin)
}

func floorMulChecked(values ...*big.Rat) (uint64, error) {
	acc := oneRat()
	for _, value := range values {
		if value == nil || value.Sign() <= 0 {
			return 0, nil
		}
		acc.Mul(acc, value)
	}
	return floorRatChecked(acc)
}

// floorRat is Haskell's floor on a Rational: it rounds toward negative
// infinity. big.Int.Div is Euclidean, which matches floor for the positive
// denominator a big.Rat always has; Quo would truncate toward zero.
func floorRat(value *big.Rat) *big.Int {
	return new(big.Int).Div(value.Num(), value.Denom())
}

func floorRatChecked(value *big.Rat) (uint64, error) {
	if value == nil || value.Sign() <= 0 {
		return 0, nil
	}
	num := new(big.Int).Set(value.Num())
	den := value.Denom()
	q := new(big.Int).Quo(num, den)
	if !q.IsUint64() {
		return 0, fmt.Errorf(
			"%w: floor %s",
			ErrRewardAmountOverflow,
			q.String(),
		)
	}
	return q.Uint64(), nil
}

func minRat(a, b *big.Rat) *big.Rat {
	if a.Cmp(b) <= 0 {
		return new(big.Rat).Set(a)
	}
	return new(big.Rat).Set(b)
}

func maxRat(a, b *big.Rat) *big.Rat {
	if a.Cmp(b) >= 0 {
		return new(big.Rat).Set(a)
	}
	return new(big.Rat).Set(b)
}

// effectiveMargin returns the pool margin used in the reward split, applying the
// CIP-23 minimum pool margin floor when set: max(normalizedMargin(margin),
// MinPoolMargin). When MinPoolMargin is nil (feature off or pre-Dijkstra) it
// returns normalizedMargin(margin) unchanged, so the split is byte-for-byte the
// pre-CIP-23 calculation. A nil pool margin is treated as 0.
func (p Parameters) effectiveMargin(margin *big.Rat) *big.Rat {
	m := normalizedMargin(margin)
	if p.MinPoolMargin == nil {
		return m
	}
	return maxRat(m, p.MinPoolMargin)
}

// effectiveCost returns the pool cost used in the reward split:
// max(cost, MinPoolCost). With MinPoolCost zero it returns cost unchanged.
func (p Parameters) effectiveCost(cost uint64) uint64 {
	return max(cost, p.MinPoolCost)
}

func uintRat(v uint64) *big.Rat {
	return new(big.Rat).SetInt(new(big.Int).SetUint64(v))
}

func oneRat() *big.Rat {
	return new(big.Rat).SetInt64(1)
}

func addUint64(a, b uint64) (uint64, bool) {
	if a > math.MaxUint64-b {
		return 0, true
	}
	return a + b, false
}
