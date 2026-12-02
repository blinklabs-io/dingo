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

package snapshot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// Calculator calculates stake distribution from the current ledger state.
type Calculator struct {
	db     ledgerdb.LedgerDB
	logger *slog.Logger
}

// NewCalculator creates a new stake calculator. A nil logger discards.
func NewCalculator(db ledgerdb.LedgerDB, logger *slog.Logger) *Calculator {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Calculator{db: db, logger: logger}
}

// StakeDistribution represents the stake distribution at a point in time.
// Uses ledger types for interoperability between database and ledger layers.
type StakeDistribution struct {
	StakeInputs    []StakeInput
	Slot           uint64                         // Slot at which distribution was captured
	PoolStakes     map[lcommon.PoolKeyHash]uint64 // pool key hash -> total stake
	DelegatorCount map[lcommon.PoolKeyHash]uint64 // pool key hash -> delegator count
	TotalStake     uint64                         // Sum of all pool stakes
	TotalPools     uint64                         // Number of active pools
	// TotalActiveStake is the reward calculation's sigma_a denominator: the
	// stake of every registered credential holding a delegation at Slot,
	// including credentials whose pool is no longer in the active pool set.
	// cardano-ledger derives ssTotalActiveStake that way (mkSnapShot over
	// resolveInstantStake, which never consults the stake-pool set), so it is
	// not the same quantity as TotalStake, which sums the active pools'
	// buckets and is the leader-election total. Deriving the denominator from
	// TotalStake instead shrinks it by the stake behind every absent pool,
	// which raises sigma_a for every surviving pool and under-credits every
	// reward on the node by that share -- uniformly, silently, and invisibly
	// to a check that compares the pool rows against it, because both sides
	// are short by the same amount.
	TotalActiveStake uint64

	// Incremental is set when StakeInputs lists only the credentials the
	// capture re-read, not every credential; see IncrementalStakeInputs.
	Incremental *IncrementalStakeInputs
	// liveSnapPoint marks a distribution read from the live rows at the SNAP
	// point, the only read whose stored inputs can serve as the base of the
	// next incremental capture.
	liveSnapPoint bool
	// pointerRefs lists the credentials whose stake included pointer stake,
	// which changes with no write to their live rows.
	pointerRefs []models.StakeCredentialRef
	// fullReason says why a snap-point read covered every credential.
	fullReason string
}

// IncrementalStakeInputs describes a distribution whose PoolStakes,
// DelegatorCount and totals cover every credential but whose StakeInputs hold
// only the stake inputs of Candidates: the credentials whose input may differ
// from the one stored for BaseEpoch. Every other credential keeps the stored
// input.
type IncrementalStakeInputs struct {
	BaseEpoch  uint64
	Candidates []models.StakeCredentialRef
	// Owners lists the credentials of the pool owners, whose stored inputs
	// the owner flag can change without a write to their live rows. It is
	// set while the reward inputs are built.
	Owners []models.StakeCredentialRef
	// RewardStakes and RewardDelegators are the reward-input view of each
	// pool: its stake and the number of its credentials holding a positive
	// stake, for the pools that have any.
	RewardStakes     map[lcommon.PoolKeyHash]uint64
	RewardDelegators map[lcommon.PoolKeyHash]uint64
}

// stakeFetchPools returns the pool set a snapshot's stake must be fetched for:
// the active pools, whose buckets become reward_pool_input, unioned with every
// pool that still carries a delegation. The union exists only to make
// TotalActiveStake credential-first; membership of active decides which pools
// get buckets, so widening the fetch changes no pool's reward. An empty
// delegated key is no delegation; any other wrong length fails, because
// dropping it would shrink TotalActiveStake by that pool's delegated stake.
func stakeFetchPools(
	active []lcommon.PoolKeyHash,
	delegated [][]byte,
) ([][]byte, map[lcommon.PoolKeyHash]struct{}, error) {
	activeSet := make(map[lcommon.PoolKeyHash]struct{}, len(active))
	fetch := make([][]byte, 0, len(active)+len(delegated))
	seen := make(map[lcommon.PoolKeyHash]struct{}, len(active)+len(delegated))
	for _, poolHash := range active {
		activeSet[poolHash] = struct{}{}
		if _, ok := seen[poolHash]; ok {
			continue
		}
		seen[poolHash] = struct{}{}
		fetch = append(fetch, append([]byte(nil), poolHash[:]...))
	}
	for _, hashBytes := range delegated {
		if len(hashBytes) == 0 {
			continue
		}
		hash, err := lcommon.NewBlake2b224Checked(hashBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("delegated pool key: %w", err)
		}
		poolHash := lcommon.PoolKeyHash(hash)
		if _, ok := seen[poolHash]; ok {
			continue
		}
		seen[poolHash] = struct{}{}
		fetch = append(fetch, append([]byte(nil), poolHash[:]...))
	}
	return fetch, activeSet, nil
}

// StakeInput is a per-stake-credential snapshot input owned by the snapshot
// package. Persistence code converts it to database reward-state rows.
type StakeInput struct {
	PoolKeyHash   []byte
	CredentialTag uint8
	StakingKey    []byte
	Stake         uint64
	Registered    bool
}

// CalculateStakeDistribution calculates the stake distribution at a given slot.
// Pool selection and stake totals are both slot-aware. Reward input rows are
// only available from the live epoch-boundary path, so this public historical
// query returns pool totals and delegator counts without per-credential inputs.
func (c *Calculator) CalculateStakeDistribution(
	ctx context.Context,
	slot uint64,
) (dist *StakeDistribution, err error) {
	// Read-only transaction so the entire calculation observes a
	// consistent database snapshot.
	txn := c.db.Begin(ctx, false)
	defer func() {
		if commitErr := txn.Commit(); commitErr != nil {
			if err != nil {
				// Calculation failed; join cleanup error for diagnostics.
				c.logger.Warn(
					"read-only transaction cleanup failed after calculation error",
					"cleanup_error",
					commitErr,
					"calculation_error",
					err,
				)
				err = errors.Join(err, commitErr)
			} else {
				// Calculation succeeded but cleanup failed; surface it.
				c.logger.Warn(
					"read-only transaction cleanup failed",
					"error", commitErr,
				)
				err = commitErr
			}
		}
	}()

	// Public historical query path: the CIP-0163 inactivity gate is a
	// consensus concern applied only by the snapshot manager, which supplies a
	// nonzero expiryEpoch. This query keeps expiryEpoch == 0 (gate off), and
	// boundarySlot == 0 so it stays a plain "stake at slot" reconstruction with
	// no epoch-boundary reward semantics.
	dist, err = c.calculateHistoricalStakeDistributionInTxn(
		ctx,
		txn,
		slot,
		0,
		0,
		0,
		nil,
	)
	return dist, err
}

// CalculateStakeDistributionInTxn is CalculateStakeDistribution for a caller
// that already holds an open transaction and needs this calculation to
// observe the exact same database snapshot as the rest of its own work,
// rather than whatever is current when a fresh transaction is opened here.
// Same plain "stake at slot" semantics: no epoch-boundary reward inputs, no
// CIP-0163 inactivity gate.
func (c *Calculator) CalculateStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
) (*StakeDistribution, error) {
	return c.calculateHistoricalStakeDistributionInTxn(
		ctx,
		txn,
		slot,
		0,
		0,
		0,
		nil,
	)
}

// CalculateStakeDistributionWithInputsInTxn reconstructs current stake and
// the per-credential rows from the same transaction. The wallet ranking
// queries need those rows to resolve a credential key and pool-owner stake.
func (c *Calculator) CalculateStakeDistributionWithInputsInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
) (*StakeDistribution, error) {
	return c.calculateHistoricalBoundaryStakeDistributionInTxn(
		ctx,
		txn,
		slot,
		0,
		0,
		0,
		nil,
	)
}

// boundaryRewardSlot validates the epoch-boundary reward cut before it reaches
// SQL. SNAP reward semantics are defined only for the mark snapshot's own
// boundary, whose snapshot slot is exactly one before the boundary slot (see
// captureEpochBoundarySnapshot in ledger/chainsync.go). Anything else — genesis
// and post-Mithril seeding, which reconstruct at an epoch start slot rather than
// one before it — gets 0, i.e. the plain "stake at slot" reconstruction.
func boundaryRewardSlot(slot, boundarySlot uint64) uint64 {
	if boundarySlot > 0 && boundarySlot == slot+1 {
		return boundarySlot
	}
	return 0
}

// calculateStakeDistributionInTxn computes an epoch-boundary snapshot from the
// transactionally maintained live reward-stake aggregate. The authoritative
// rollover hook calls this at the SNAP point, before any new-epoch block is
// applied, so the live rows are already the exact slot state and avoid a
// genesis-to-slot certificate and UTxO reconstruction.
//
// boundarySlot is the mark snapshot's boundary (slot+1); pass 0 for a call
// that is not reconstructing an epoch boundary. It is threaded to the pointer
// stake overlay's era gate exactly as calculateHistoricalBoundaryStakeDistributionInTxn's
// is -- see pointerStakeCounted -- so this path and the historical fallback
// agree at the era cutover, not only away from it.
func (c *Calculator) calculateStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
) (*StakeDistribution, error) {
	dist, err := c.calculateLiveStakeDistributionInTxn(
		ctx, txn, slot, boundarySlot, expiryEpoch,
	)
	if err != nil {
		return nil, err
	}
	if _, err := rewardStakeDistribution(dist); err != nil {
		return nil, fmt.Errorf("validate reward stake inputs: %w", err)
	}

	return dist, nil
}

// calculateBoundaryStakeDistributionInTxn uses the fast live aggregate while
// the transaction tip is at or before slot. A delayed fallback whose tip has
// already passed the boundary retains the historical reconstruction needed for
// slot accuracy.
//
// boundarySlot is the mark snapshot's boundary (slot+1); pass 0 for a capture
// that is not reconstructing an epoch boundary. See boundaryRewardSlot.
//
// Both halves — the leader-election pool totals and the per-credential reward
// basis — come from the same historical reconstruction, for the same
// (slot, boundarySlot), and are cross-checked against each other.
func (c *Calculator) calculateBoundaryStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	inactivityPeriod uint64,
) (*StakeDistribution, error) {
	tip, err := c.db.GetTip(txn)
	if err != nil {
		return nil, fmt.Errorf("get snapshot transaction tip: %w", err)
	}
	// An all-zero tip is "no persisted tip", not proof that the live aggregate
	// represents slot. Fall back to history in that ambiguous bootstrap/test
	// state.
	hasTip := tip.BlockNumber > 0 || len(tip.Point.Hash) > 0
	if hasTip && tip.Point.Slot <= slot {
		return c.calculateStakeDistributionInTxn(
			ctx, txn, slot, boundarySlot, expiryEpoch,
		)
	}
	return c.calculateHistoricalBoundaryStakeDistributionInTxn(
		ctx, txn, slot, boundarySlot, expiryEpoch, inactivityPeriod, nil,
	)
}

// calculateHistoricalBoundaryStakeDistributionInTxn always reconstructs the
// requested boundary from historical metadata. The persist half of
// authoritative epoch capture runs after POOLREAP and governance enactment;
// its live aggregate already includes those post-SNAP credits even when the
// transaction tip is still at or before the snapshot slot.
func (c *Calculator) calculateHistoricalBoundaryStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	inactivityPeriod uint64,
	incomingEraID *uint,
) (*StakeDistribution, error) {
	rewardSlot := boundaryRewardSlot(slot, boundarySlot)
	dist, err := c.calculateHistoricalStakeDistributionInTxn(
		ctx, txn, slot, rewardSlot, expiryEpoch, inactivityPeriod,
		incomingEraID,
	)
	if err != nil {
		return nil, err
	}
	stakeInputs, totalActiveStake, err := c.rewardStakeInputsInTxn(
		ctx, txn, slot, rewardSlot, expiryEpoch, inactivityPeriod,
		incomingEraID,
	)
	if err != nil {
		return nil, fmt.Errorf("calculate reward stake inputs: %w", err)
	}
	dist.StakeInputs = stakeInputs
	dist.TotalActiveStake = totalActiveStake
	// Cross-check the two halves against each other. Both were built from one
	// reconstruction, so a mismatch means the pool totals and the reward basis
	// genuinely disagree — the class of corruption that later surfaces as a
	// "reward stake input total mismatch" crash during reward application.
	if err := validateRewardStakeInputTotals(dist); err != nil {
		return nil, fmt.Errorf(
			"epoch-boundary fallback stake inputs disagree with pool totals: %w",
			err,
		)
	}
	if _, err := rewardStakeDistribution(dist); err != nil {
		return nil, fmt.Errorf("validate reward stake inputs: %w", err)
	}
	return dist, nil
}

func (c *Calculator) calculateLiveStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
) (*StakeDistribution, error) {
	return c.calculateAdjustedLiveStakeDistributionInTxn(
		ctx, txn, slot, boundarySlot, expiryEpoch, nil,
	)
}

// calculateAdjustedLiveStakeDistributionInTxn is the live SNAP-point read
// with adjust applied to the per-credential rows before they are summed.
func (c *Calculator) calculateAdjustedLiveStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	adjust func(
		[]*models.RewardStakeInput,
	) ([]*models.RewardStakeInput, error),
) (*StakeDistribution, error) {
	dist := &StakeDistribution{
		Slot:           slot,
		PoolStakes:     make(map[lcommon.PoolKeyHash]uint64),
		DelegatorCount: make(map[lcommon.PoolKeyHash]uint64),
	}
	ldb := c.db
	pools, err := c.getActivePoolsAtBoundary(
		ctx,
		ldb,
		txn,
		slot,
		boundarySlot,
	)
	if err != nil {
		return nil, fmt.Errorf("get active pools: %w", err)
	}
	// Fetch the stake of every delegated credential, not only those whose pool
	// is still active, so TotalActiveStake is the ledger's credential-first
	// sigma_a denominator. Only activePools gets buckets below.
	delegatedPools, err := ldb.GetDelegatedPoolKeyHashes(txn)
	if err != nil {
		return nil, fmt.Errorf("get delegated pools: %w", err)
	}
	poolKeyHashBytes, activePools, err := stakeFetchPools(
		pools,
		delegatedPools,
	)
	if err != nil {
		return nil, err
	}
	for poolHash := range activePools {
		dist.PoolStakes[poolHash] = 0
	}
	if len(poolKeyHashBytes) == 0 {
		return dist, nil
	}
	rawInputs, err := ldb.GetLiveStakeInputsForPools(
		poolKeyHashBytes, expiryEpoch, txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get live stake inputs: %w", err)
	}
	// reward_live_stake never carries pointer-derived UTxO stake (see
	// database/plugin/metadata/sqlstore/pointer_stake.go): a registration or
	// de-registration anywhere can change which credential an existing
	// pointer output belongs to, which an incrementally maintained aggregate
	// keyed on (credential_tag, staking_key) cannot express without reacting
	// to every certificate event out of band. Add it back from the same
	// slot-evaluated resolution the historical fallback uses, so this path
	// and calculateHistoricalBoundaryStakeDistributionInTxn agree for the
	// same (slot, boundarySlot) -- including at the era cutover, since both
	// now resolve pointerStakeCounted from the same two arguments.
	pointerInputs, err := ldb.GetPointerStakeInputsForPools(
		poolKeyHashBytes, slot, boundarySlot, expiryEpoch, txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get pointer stake inputs: %w", err)
	}
	rawInputs, err = mergePointerStakeInputs(rawInputs, pointerInputs)
	if err != nil {
		return nil, err
	}
	if adjust != nil {
		rawInputs, err = adjust(rawInputs)
		if err != nil {
			return nil, err
		}
	}
	inputs, err := rewardStakeInputsFromRows(rawInputs)
	if err != nil {
		return nil, err
	}
	dist.StakeInputs = make([]StakeInput, 0, len(inputs))
	for _, input := range inputs {
		var poolHash lcommon.PoolKeyHash
		copy(poolHash[:], input.PoolKeyHash)
		stake := uint64(input.Stake)
		active := false
		if _, ok := activePools[poolHash]; ok {
			active = true
			dist.DelegatorCount[poolHash]++
			if dist.PoolStakes[poolHash] > ^uint64(0)-stake {
				return nil, fmt.Errorf(
					"delegated stake overflow for pool %x", poolHash[:],
				)
			}
			dist.PoolStakes[poolHash] += stake
			if dist.TotalStake > ^uint64(0)-stake {
				return nil, errors.New("total active stake overflow")
			}
			dist.TotalStake += stake
		}
		if dist.TotalActiveStake > ^uint64(0)-stake {
			return nil, errors.New("total delegated stake overflow")
		}
		dist.TotalActiveStake += stake
		if !active {
			continue
		}
		if stake > 0 {
			dist.StakeInputs = append(dist.StakeInputs, StakeInput{
				PoolKeyHash:   input.PoolKeyHash,
				CredentialTag: input.CredentialTag,
				StakingKey:    input.StakingKey,
				Stake:         stake,
				Registered:    input.Registered,
			})
		}
	}
	dist.TotalPools = uint64(len(dist.PoolStakes))
	return dist, nil
}

func (c *Calculator) calculateHistoricalStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	inactivityPeriod uint64,
	incomingEraID *uint,
) (*StakeDistribution, error) {
	dist := &StakeDistribution{
		Slot:           slot,
		PoolStakes:     make(map[lcommon.PoolKeyHash]uint64),
		DelegatorCount: make(map[lcommon.PoolKeyHash]uint64),
	}

	err := c.calculateFromHistoricalStake(
		ctx, txn, slot, boundarySlot, expiryEpoch, inactivityPeriod,
		incomingEraID, dist,
	)
	if err != nil {
		return nil, fmt.Errorf("calculate from historical stake: %w", err)
	}

	// Count total pools
	dist.TotalPools = uint64(len(dist.PoolStakes))

	return dist, nil
}

// rewardStakeInputsInTxn returns per-credential reward inputs reconstructed at
// slot from the same historical CTE as the leader-election pool totals in
// calculateHistoricalStakeDistributionInTxn — with or without the CIP-0163 gate
// — so both halves agree by construction instead of mixing a historical total
// with the live reward aggregate.
func (c *Calculator) rewardStakeInputsInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	inactivityPeriod uint64,
	incomingEraID *uint,
) ([]StakeInput, uint64, error) {
	ldb := c.db
	// Get all active pools at the given slot.
	// Returns types.ErrNoEpochData (wrapped) if epoch data is not yet synced.
	pools, err := c.getActivePoolsAtBoundary(
		ctx,
		ldb,
		txn,
		slot,
		boundarySlot,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get active pools: %w", err)
	}

	// Reconstruct the stake of every delegated credential, not only those
	// whose pool is still active, so the returned total is the ledger's
	// credential-first sigma_a denominator. Only credentials of
	// an active pool are returned as inputs, so no pool's reward changes.
	delegatedPools, err := ldb.GetEpochBoundaryDelegatedPoolKeyHashes(
		slot, boundarySlot, txn,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get delegated pools: %w", err)
	}
	poolKeyHashBytes, activePools, err := stakeFetchPools(
		pools,
		delegatedPools,
	)
	if err != nil {
		return nil, 0, err
	}

	// If no pools found, return empty distribution (not an error)
	if len(poolKeyHashBytes) == 0 {
		return nil, 0, nil
	}

	fetchPools := make([]lcommon.PoolKeyHash, 0, len(poolKeyHashBytes))
	for _, hashBytes := range poolKeyHashBytes {
		var poolHash lcommon.PoolKeyHash
		copy(poolHash[:], hashBytes)
		fetchPools = append(fetchPools, poolHash)
	}

	// Batch fetch reward credential inputs for all pools in a single query.
	stakeMap, err := c.getBatchPoolsDelegatedStake(
		ctx,
		ldb,
		txn,
		fetchPools,
		slot,
		boundarySlot,
		expiryEpoch,
		inactivityPeriod,
		incomingEraID,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get batch reward stake inputs: %w", err)
	}
	inputs := make([]StakeInput, 0, len(stakeMap.inputs))
	var totalActiveStake uint64
	for _, input := range stakeMap.inputs {
		if totalActiveStake > ^uint64(0)-input.Stake {
			return nil, 0, errors.New("total active stake overflow")
		}
		totalActiveStake += input.Stake
		var poolHash lcommon.PoolKeyHash
		copy(poolHash[:], input.PoolKeyHash)
		if _, ok := activePools[poolHash]; !ok {
			continue
		}
		inputs = append(inputs, input)
	}
	return inputs, totalActiveStake, nil
}

// calculateFromHistoricalStake computes slot-accurate pool totals without
// reading the live reward aggregate.
func (c *Calculator) calculateFromHistoricalStake(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	inactivityPeriod uint64,
	incomingEraID *uint,
	dist *StakeDistribution,
) error {
	ldb := c.db
	pools, err := c.getActivePoolsAtBoundary(
		ctx,
		ldb,
		txn,
		slot,
		boundarySlot,
	)
	if err != nil {
		return fmt.Errorf("get active pools: %w", err)
	}
	if len(pools) == 0 {
		return nil
	}

	stakeMap, delegatorMap, err := c.getBatchPoolsHistoricalStake(
		ctx,
		ldb,
		txn,
		pools,
		slot,
		boundarySlot,
		expiryEpoch,
		inactivityPeriod,
		incomingEraID,
	)
	if err != nil {
		return fmt.Errorf("get batch pools historical stake: %w", err)
	}

	for _, poolHash := range pools {
		delegators := delegatorMap[poolHash]
		stake := stakeMap[poolHash]
		dist.PoolStakes[poolHash] = stake
		if delegators > 0 {
			if dist.TotalStake > ^uint64(0)-stake {
				return errors.New("total active stake overflow")
			}
			dist.DelegatorCount[poolHash] = delegators
			dist.TotalStake += stake
		}
	}

	return nil
}

// getActivePoolsAtBoundary resolves pool retirement at the era's SNAP point.
// A pool is active if it has a registration with added_slot <= slot and either
// no retirement or retirement.epoch > epoch at slot.
func (c *Calculator) getActivePoolsAtBoundary(
	_ context.Context,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
	slot uint64,
	boundarySlot uint64,
) ([]lcommon.PoolKeyHash, error) {
	// Query active pool key hashes at the given slot from the metadata store
	poolKeyHashBytes, err := meta.GetEpochBoundaryActivePoolKeyHashes(
		slot,
		boundarySlot,
		metaTxn,
	)
	if err != nil {
		return nil, fmt.Errorf("get active pool key hashes at slot: %w", err)
	}

	// Convert [][]byte to []lcommon.PoolKeyHash
	pools := make([]lcommon.PoolKeyHash, 0, len(poolKeyHashBytes))
	for _, hashBytes := range poolKeyHashBytes {
		poolHash, err := lcommon.NewBlake2b224Checked(hashBytes)
		if err != nil {
			return nil, fmt.Errorf("active pool key at slot %d: %w", slot, err)
		}
		pools = append(pools, lcommon.PoolKeyHash(poolHash))
	}

	return pools, nil
}

// getBatchPoolsDelegatedStake returns historical per-credential reward stake
// for all pools. The fallback path reconstructs both these inputs and the
// leader-election totals at slot so they agree even when live account state has
// advanced beyond the boundary.
func (c *Calculator) getBatchPoolsDelegatedStake(
	_ context.Context,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
	pools []lcommon.PoolKeyHash,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	inactivityPeriod uint64,
	incomingEraID *uint,
) (*rewardStakeAggregation, error) {
	// Initialize result maps
	stakeMap := &rewardStakeAggregation{
		values: make(map[lcommon.PoolKeyHash]uint64, len(pools)),
	}

	if len(pools) == 0 {
		return stakeMap, nil
	}

	// Convert pool key hashes to [][]byte for the metadata store query
	poolKeyHashBytes := make([][]byte, len(pools))
	for i, poolHash := range pools {
		hashCopy := make([]byte, 28)
		copy(hashCopy, poolHash[:])
		poolKeyHashBytes[i] = hashCopy
	}

	// The reward basis is reconstructed from the same CTE as the leader-election
	// pool totals, for the same (slot, boundarySlot), with or without the
	// CIP-0163 gate, so the two halves of the fallback snapshot agree by
	// construction.
	//
	// The gate-off path used to read the live reward aggregate instead, which has
	// no slot predicate at all, so a fallback capture paired slot-accurate pool
	// totals with post-boundary live per-credential stake and nothing compared
	// the two.
	rawInputs, err := meta.GetEpochBoundaryRewardStakeInputsForPools(
		poolKeyHashBytes,
		slot,
		boundarySlot,
		incomingEraID,
		expiryEpoch,
		inactivityPeriod,
		metaTxn,
	)
	if err != nil {
		return nil, fmt.Errorf("get reward stake inputs: %w", err)
	}
	inputs, err := rewardStakeInputsFromRows(rawInputs)
	if err != nil {
		return nil, err
	}
	for _, input := range inputs {
		var poolHash lcommon.PoolKeyHash
		copy(poolHash[:], input.PoolKeyHash)
		stake := uint64(input.Stake)
		if stake == 0 {
			continue
		}
		if stakeMap.values[poolHash] > ^uint64(0)-stake {
			return nil, fmt.Errorf(
				"delegated stake overflow for pool %x",
				poolHash[:],
			)
		}
		stakeMap.inputs = append(stakeMap.inputs, StakeInput{
			PoolKeyHash:   append([]byte(nil), input.PoolKeyHash...),
			CredentialTag: input.CredentialTag,
			StakingKey:    append([]byte(nil), input.StakingKey...),
			Stake:         stake,
			Registered:    input.Registered,
		})
		stakeMap.values[poolHash] += stake
	}

	return stakeMap, nil
}

func (c *Calculator) getBatchPoolsHistoricalStake(
	_ context.Context,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
	pools []lcommon.PoolKeyHash,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	inactivityPeriod uint64,
	incomingEraID *uint,
) (map[lcommon.PoolKeyHash]uint64, map[lcommon.PoolKeyHash]uint64, error) {
	stakeMap := make(map[lcommon.PoolKeyHash]uint64, len(pools))
	delegatorMap := make(map[lcommon.PoolKeyHash]uint64, len(pools))
	if len(pools) == 0 {
		return stakeMap, delegatorMap, nil
	}

	poolKeyHashBytes := make([][]byte, len(pools))
	for i, poolHash := range pools {
		hashCopy := make([]byte, len(poolHash))
		copy(hashCopy, poolHash[:])
		poolKeyHashBytes[i] = hashCopy
	}

	stakes, delegators, err := meta.GetEpochBoundaryStakeByPools(
		poolKeyHashBytes,
		slot,
		boundarySlot,
		incomingEraID,
		expiryEpoch,
		inactivityPeriod,
		metaTxn,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("get stake by pools at slot: %w", err)
	}

	for _, poolHash := range pools {
		stakeMap[poolHash] = stakes[string(poolHash[:])]
		delegatorMap[poolHash] = delegators[string(poolHash[:])]
	}

	return stakeMap, delegatorMap, nil
}

type rewardStakeAggregation struct {
	inputs []StakeInput
	values map[lcommon.PoolKeyHash]uint64
}

// mergePointerStakeInputs adds pointer-derived stake onto the live rows
// GetLiveStakeInputsForPools returned, one credential at a time.
//
// This has to be additive rather than a second row headed for
// dedupeStakeInputs: dedupeStakeInputs keeps the greatest of two rows sharing a
// credential, on the theory that duplicates are the same value reaching it
// twice (the reward_live_stake seeding bug its own doc describes). A pointer
// overlay row is not a duplicate of the live row -- it is the portion of the
// same credential's stake the live aggregate cannot see -- so picking the
// greater of the two would silently discard whichever happened to be smaller.
//
// A credential a pointer resolves to is, by construction, registered and
// currently delegated to the pool GetPointerStakeInputsForPools reports (it
// requires an active_delegation match at the same slot GetLiveStakeInputsForPools
// was evaluated at), so it is expected to already have a live row from the
// account/reward_live_stake side; the pointer amount is added to it. The
// fallback branch that appends a new row instead of erroring exists only for
// an inconsistent database (a live row missing for a credential the
// certificate history says is delegated) -- it keeps the pointer stake from
// being silently dropped rather than papering over the inconsistency.
func mergePointerStakeInputs(
	rawInputs []*models.RewardStakeInput,
	pointerInputs []*models.RewardStakeInput,
) ([]*models.RewardStakeInput, error) {
	if len(pointerInputs) == 0 {
		return rawInputs, nil
	}
	key := func(tag uint8, stakingKey []byte) string {
		return string([]byte{tag}) + string(stakingKey)
	}
	index := make(map[string]*models.RewardStakeInput, len(rawInputs))
	for _, in := range rawInputs {
		if in == nil {
			continue
		}
		k := key(in.CredentialTag, in.StakingKey)
		if existing, ok := index[k]; ok &&
			!outranksForDedupe(in, existing) {
			continue
		}
		index[k] = in
	}
	merged := append([]*models.RewardStakeInput(nil), rawInputs...)
	for _, p := range pointerInputs {
		if p == nil {
			continue
		}
		k := key(p.CredentialTag, p.StakingKey)
		if existing, ok := index[k]; ok {
			if uint64(existing.Stake) > ^uint64(0)-uint64(p.Stake) {
				return nil, fmt.Errorf(
					"pointer stake overlay overflow for credential %d:%x",
					p.CredentialTag,
					p.StakingKey,
				)
			}
			existing.Stake += p.Stake
			continue
		}
		clone := *p
		index[k] = &clone
		merged = append(merged, &clone)
	}
	return merged, nil
}

// outranksForDedupe reports whether a would be kept over b by
// dedupeStakeInputs, for two rows that already share a credential: pool first,
// then stake, then registration state.
//
// A legacy database can carry duplicate reward_live_stake rows for one
// credential -- the shape dedupeStakeInputs exists for. The pointer overlay has
// to be added to the duplicate that survives that deduplication, or the
// aggregate keeps a different row and the pointer stake is silently dropped.
// Adding stake cannot change which row wins: pool is compared before stake, and
// where the pools are equal the overlay only raises the stake of the row that
// was already winning.
func outranksForDedupe(a, b *models.RewardStakeInput) bool {
	if c := bytes.Compare(a.PoolKeyHash, b.PoolKeyHash); c != 0 {
		return c > 0
	}
	if a.Stake != b.Stake {
		return a.Stake > b.Stake
	}
	return a.Registered && !b.Registered
}

// rewardStakeInputsFromRows converts and canonically deduplicates reward rows
// before they are aggregated. The canonical ordering makes the selected row
// independent of SQL backend order and pool-query chunking.
//
// reward_live_stake is unique on (credential_tag, staking_key), so a credential
// cannot legitimately contribute stake under two pools. Duplicate rows do occur
// though — most concretely, a duplicate reward_live_stake credential row seeded
// before idx_reward_live_stake_cred was unique made the per-credential stake
// inputs disagree with the per-pool aggregate and crashed reward application at
// an epoch rollover.
//
// rewardStakeDistribution already collapsed duplicates, but only into a
// throwaway copy used for validation, so nothing downstream was protected: the
// duplicate still reached PoolStakes, DelegatorCount, TotalStake, and from there
// PoolStakeSnapshot and EpochSummary. Deduping here, ahead of aggregation, makes
// the protection real and keeps the two dedupe rules identical (same key, same
// last-wins tie-break) so rewardStakeDistribution stays a no-op validator.
func rewardStakeInputsFromRows(
	rows []*models.RewardStakeInput,
) ([]StakeInput, error) {
	inputs := make([]StakeInput, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			return nil, errors.New("nil reward stake input")
		}
		if len(row.PoolKeyHash) != len(lcommon.PoolKeyHash{}) {
			return nil, fmt.Errorf(
				"invalid reward stake input pool key length %d",
				len(row.PoolKeyHash),
			)
		}
		if len(row.StakingKey) != len(lcommon.PoolKeyHash{}) {
			return nil, fmt.Errorf(
				"invalid reward stake input credential length %d",
				len(row.StakingKey),
			)
		}
		if row.CredentialTag > 1 {
			return nil, fmt.Errorf(
				"invalid reward stake input credential tag %d",
				row.CredentialTag,
			)
		}
		inputs = append(inputs, StakeInput{
			PoolKeyHash:   append([]byte(nil), row.PoolKeyHash...),
			CredentialTag: row.CredentialTag,
			StakingKey:    append([]byte(nil), row.StakingKey...),
			Stake:         uint64(row.Stake), Registered: row.Registered,
		})
	}
	return dedupeStakeInputs(inputs), nil
}

// dedupeStakeInputs selects the lexicographically greatest complete row for a
// duplicate credential after sorting by credential, pool, stake, and
// registration state. This explicit tie-break prevents backend/chunk order
// from changing consensus-critical leader stake snapshots.
func dedupeStakeInputs(inputs []StakeInput) []StakeInput {
	canonical := append([]StakeInput(nil), inputs...)
	sort.Slice(canonical, func(i, j int) bool {
		a, b := canonical[i], canonical[j]
		if a.CredentialTag != b.CredentialTag {
			return a.CredentialTag < b.CredentialTag
		}
		if c := bytes.Compare(a.StakingKey, b.StakingKey); c != 0 {
			return c < 0
		}
		if c := bytes.Compare(a.PoolKeyHash, b.PoolKeyHash); c != 0 {
			return c < 0
		}
		if a.Stake != b.Stake {
			return a.Stake < b.Stake
		}
		return !a.Registered && b.Registered
	})
	seen := make(map[string]int, len(canonical))
	result := make([]StakeInput, 0, len(canonical))
	for _, input := range canonical {
		key := string([]byte{input.CredentialTag}) + string(input.StakingKey)
		if idx, ok := seen[key]; ok {
			result[idx] = input
			continue
		}
		seen[key] = len(result)
		result = append(result, input)
	}
	return result
}
