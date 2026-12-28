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
	"context"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// An incremental capture reads the per-pool totals the store maintains as
// writes apply and the stake inputs of the credentials that changed since the
// stored set it measures against, instead of every credential. It stores
// exactly what the full read stores. A capture that cannot be measured against
// a stored set (the first, one after a rollback or a bulk rewrite, one under
// the inactivity gate, one whose inputs are staged for a later write, one
// against a store that keeps no such totals) reads
// every credential, and says why.

// errIncrementalUnavailable reports a capture that has to read every
// credential.
var errIncrementalUnavailable = errors.New("incremental stake capture unavailable")

type poolAggregate struct {
	stake      uint64
	delegators uint64
	funded     uint64
}

// calculateSnapPointStakeDistributionInTxn is the SNAP-point live read of the
// mark snapshot of epoch. It reads the changes since the previous capture
// when it can and every credential otherwise; either way it starts a capture
// the manager finalizes once the stored set is written.
func (c *Calculator) calculateSnapPointStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	epoch uint64,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	incomingEraID *uint,
) (*StakeDistribution, error) {
	capture, ok := c.db.(ledgerdb.RewardStakeCapture)
	if !ok {
		dist, err := c.calculateStakeDistributionForEraInTxn(
			ctx, txn, slot, boundarySlot, expiryEpoch, incomingEraID,
		)
		if dist != nil {
			dist.fullReason = "the ledger database keeps no stake capture"
		}
		return dist, err
	}
	base, err := capture.BeginRewardStakeCapture(epoch, expiryEpoch, txn)
	if err != nil {
		return nil, fmt.Errorf("begin stake capture: %w", err)
	}
	reason := "no usable previous capture"
	if base != nil {
		dist, why := c.incrementalSnapPointInTxn(
			ctx, txn, capture, base, epoch, slot, boundarySlot, expiryEpoch, incomingEraID,
		)
		if dist != nil {
			return dist, nil
		}
		reason = why
	}
	dist, err := c.calculateStakeDistributionForEraInTxn(
		ctx, txn, slot, boundarySlot, expiryEpoch, incomingEraID,
	)
	if err != nil {
		return nil, err
	}
	dist.liveSnapPoint = true
	dist.fullReason = reason
	return dist, nil
}

// incrementalSnapPointInTxn is the incremental read of a capture that began
// from base, under the CIP-0163 gate expiryEpoch (zero for off). It returns
// nil, and why the capture must read every credential, when the read is
// unavailable.
func (c *Calculator) incrementalSnapPointInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	capture ledgerdb.RewardStakeCapture,
	base *models.RewardStakeCaptureBase,
	epoch uint64,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	incomingEraID *uint,
) (*StakeDistribution, string) {
	dist, err := c.incrementalLiveStakeDistributionInTxn(
		ctx, txn, capture, base, slot, boundarySlot, expiryEpoch, incomingEraID,
	)
	if err == nil {
		dist.liveSnapPoint = true
		return dist, ""
	}
	if !errors.Is(err, errIncrementalUnavailable) {
		c.logger.Warn(
			"incremental stake capture failed; reading every credential",
			"component", "snapshot",
			"epoch", epoch,
			"error", err,
		)
	}
	return nil, err.Error()
}

func (c *Calculator) incrementalLiveStakeDistributionInTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
	capture ledgerdb.RewardStakeCapture,
	base *models.RewardStakeCaptureBase,
	slot uint64,
	boundarySlot uint64,
	expiryEpoch uint64,
	incomingEraID *uint,
) (*StakeDistribution, error) {
	active, err := c.getActivePoolsAtBoundary(ctx, c.db, txn, slot, boundarySlot)
	if err != nil {
		return nil, fmt.Errorf("get active pools: %w", err)
	}
	activeSet := make(map[lcommon.PoolKeyHash]struct{}, len(active))
	for _, pool := range active {
		activeSet[pool] = struct{}{}
	}
	previous, err := c.db.GetRewardPoolInputs(base.BaseEpoch, txn)
	if err != nil {
		return nil, fmt.Errorf("get previous reward pool inputs: %w", err)
	}
	if len(previous) == 0 {
		return nil, fmt.Errorf(
			"%w: no reward pool inputs of the base epoch", errIncrementalUnavailable,
		)
	}
	previousSet := make(map[lcommon.PoolKeyHash]struct{}, len(previous))
	for _, input := range previous {
		hash, err := lcommon.NewBlake2b224Checked(input.PoolKeyHash)
		if err != nil {
			return nil, fmt.Errorf("previous reward pool input key: %w", err)
		}
		previousSet[lcommon.PoolKeyHash(hash)] = struct{}{}
	}

	aggregates := make(map[lcommon.PoolKeyHash]*poolAggregate, len(base.Pools))
	delegated := make([][]byte, 0, len(base.Pools))
	for _, pool := range base.Pools {
		hash, err := lcommon.NewBlake2b224Checked(pool.PoolKeyHash)
		if err != nil {
			return nil, fmt.Errorf("delegated pool key: %w", err)
		}
		aggregates[lcommon.PoolKeyHash(hash)] = &poolAggregate{
			stake:      pool.Stake,
			delegators: pool.Delegators,
			funded:     pool.Funded,
		}
		delegated = append(delegated, pool.PoolKeyHash)
	}

	// Delegators can re-enter the reward inputs when an active pool's
	// registration is repaired, even though the pool never left the mark
	// snapshot and none of its delegators changed. Get pointer inputs below
	// even when a pool has no stake in the live aggregates.
	var changedPools [][]byte
	for pool, aggregate := range aggregates {
		_, active := activeSet[pool]
		_, hadInputs := previousSet[pool]
		if (active && !hadInputs && aggregate.stake > 0) || (!active && hadInputs) {
			changedPools = append(changedPools, append([]byte(nil), pool[:]...))
		}
	}
	changedPoolRefs, err := capture.GetLivePoolDelegators(changedPools, txn)
	if err != nil {
		return nil, fmt.Errorf("get delegators of changed pools: %w", err)
	}

	fetch, _, err := stakeFetchPools(active, delegated)
	if err != nil {
		return nil, err
	}
	var pointerInputs []*models.RewardStakeInput
	if incomingEraID == nil || models.PointerStakeCountedInEra(*incomingEraID) {
		pointerInputs, err = c.db.GetPointerStakeInputsForPools(
			fetch, slot, boundarySlot, expiryEpoch, txn,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("get pointer stake inputs: %w", err)
	}

	candidates := make([]models.StakeCredentialRef, 0, len(base.Dirty))
	seen := make(map[string]struct{}, len(base.Dirty))
	add := func(ref models.StakeCredentialRef) {
		key := ref.MapKey()
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		candidates = append(candidates, ref)
	}
	for _, ref := range base.Dirty {
		add(ref)
	}
	for _, ref := range changedPoolRefs {
		add(ref)
	}
	pointerRefs := make([]models.StakeCredentialRef, 0, len(pointerInputs))
	for _, input := range pointerInputs {
		if input == nil {
			continue
		}
		ref := models.NewStakeCredentialRef(input.CredentialTag, input.StakingKey)
		pointerRefs = append(pointerRefs, ref)
		add(ref)
	}

	rows, err := capture.GetLiveStakeInputsForCredentials(
		candidates, expiryEpoch, txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get live stake inputs: %w", err)
	}
	rowByKey := make(map[string]*models.RewardStakeInput, len(rows)+len(pointerInputs))
	for _, row := range rows {
		rowByKey[models.NewStakeCredentialRef(
			row.CredentialTag, row.StakingKey,
		).MapKey()] = row
	}

	// Pointer stake is added to the credential's input, as
	// mergePointerStakeInputs does, and to the pool the input names.
	aggregateOf := func(pool []byte) (*poolAggregate, error) {
		hash, err := lcommon.NewBlake2b224Checked(pool)
		if err != nil {
			return nil, fmt.Errorf("reward stake input pool key: %w", err)
		}
		key := lcommon.PoolKeyHash(hash)
		if aggregates[key] == nil {
			aggregates[key] = &poolAggregate{}
		}
		return aggregates[key], nil
	}
	for _, pointer := range pointerInputs {
		if pointer == nil {
			continue
		}
		key := models.NewStakeCredentialRef(
			pointer.CredentialTag, pointer.StakingKey,
		).MapKey()
		row, exists := rowByKey[key]
		if !exists {
			clone := *pointer
			row = &clone
			row.Stake = 0
			rowByKey[key] = row
		}
		aggregate, err := aggregateOf(row.PoolKeyHash)
		if err != nil {
			return nil, err
		}
		if !exists {
			aggregate.delegators++
		}
		if row.Stake > ^types.Uint64(0)-pointer.Stake ||
			aggregate.stake > ^uint64(0)-uint64(pointer.Stake) {
			return nil, fmt.Errorf(
				"pointer stake overlay overflow for credential %d:%x",
				pointer.CredentialTag, pointer.StakingKey,
			)
		}
		if row.Stake == 0 && pointer.Stake > 0 {
			aggregate.funded++
		}
		row.Stake += pointer.Stake
		aggregate.stake += uint64(pointer.Stake)
	}

	dist := &StakeDistribution{
		Slot:           slot,
		PoolStakes:     make(map[lcommon.PoolKeyHash]uint64),
		DelegatorCount: make(map[lcommon.PoolKeyHash]uint64),
		Incremental: &IncrementalStakeInputs{
			BaseEpoch:        base.BaseEpoch,
			Candidates:       candidates,
			RewardStakes:     make(map[lcommon.PoolKeyHash]uint64),
			RewardDelegators: make(map[lcommon.PoolKeyHash]uint64),
		},
		pointerRefs: pointerRefs,
	}
	for pool := range activeSet {
		dist.PoolStakes[pool] = 0
	}
	for pool, aggregate := range aggregates {
		if dist.TotalActiveStake > ^uint64(0)-aggregate.stake {
			return nil, errors.New("total delegated stake overflow")
		}
		dist.TotalActiveStake += aggregate.stake
		if _, ok := activeSet[pool]; !ok {
			continue
		}
		dist.PoolStakes[pool] = aggregate.stake
		if aggregate.delegators > 0 {
			dist.DelegatorCount[pool] = aggregate.delegators
		}
		if dist.TotalStake > ^uint64(0)-aggregate.stake {
			return nil, errors.New("total active stake overflow")
		}
		dist.TotalStake += aggregate.stake
		if aggregate.stake > 0 {
			dist.Incremental.RewardStakes[pool] = aggregate.stake
			dist.Incremental.RewardDelegators[pool] = aggregate.funded
		}
	}
	dist.TotalPools = uint64(len(dist.PoolStakes))

	live := make([]*models.RewardStakeInput, 0, len(rowByKey))
	for _, row := range rowByKey {
		var pool lcommon.PoolKeyHash
		if len(row.PoolKeyHash) == len(pool) {
			copy(pool[:], row.PoolKeyHash)
			if _, ok := activeSet[pool]; !ok {
				continue
			}
		}
		live = append(live, row)
	}
	inputs, err := rewardStakeInputsFromRows(live)
	if err != nil {
		return nil, err
	}
	dist.StakeInputs = make([]StakeInput, 0, len(inputs))
	for _, input := range inputs {
		if input.Stake > 0 {
			dist.StakeInputs = append(dist.StakeInputs, input)
		}
	}
	if _, err := rewardStakeDistribution(dist); err != nil {
		return nil, fmt.Errorf("validate reward stake inputs: %w", err)
	}
	return dist, nil
}

// incrementalRewardStakeDistribution is rewardStakeDistribution for a
// distribution whose inputs are partial: the pool totals are the maintained
// ones, not sums of the inputs.
func incrementalRewardStakeDistribution(
	dist *StakeDistribution,
	inputs []StakeInput,
) (*StakeDistribution, error) {
	reward := &StakeDistribution{
		Slot:             dist.Slot,
		StakeInputs:      inputs,
		PoolStakes:       make(map[lcommon.PoolKeyHash]uint64, len(dist.Incremental.RewardStakes)),
		DelegatorCount:   make(map[lcommon.PoolKeyHash]uint64, len(dist.Incremental.RewardStakes)),
		TotalActiveStake: dist.TotalActiveStake,
		Incremental:      dist.Incremental,
	}
	for pool, stake := range dist.Incremental.RewardStakes {
		if reward.TotalStake > ^uint64(0)-stake {
			return nil, errors.New("total active stake overflow")
		}
		reward.PoolStakes[pool] = stake
		reward.DelegatorCount[pool] = dist.Incremental.RewardDelegators[pool]
		reward.TotalStake += stake
	}
	reward.TotalPools = uint64(len(reward.PoolStakes))
	return reward, nil
}

// withOwnerStakeInputs returns dist with the stored stake input of each pool
// owner that is not already among its candidates added to its inputs, and
// records the owners in dist.Incremental.Owners: an owner's input differs from
// the stored one only in its owner flag when nothing changed its live row, and
// the flag follows the pool registration, which the live rows do not record.
func withOwnerStakeInputs(
	dist *StakeDistribution,
	ownerSets map[string]map[string]struct{},
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
) (*StakeDistribution, error) {
	capture, ok := meta.(ledgerdb.RewardStakeCapture)
	if !ok {
		return nil, errors.New("incremental stake inputs need a stake capture store")
	}
	have := make(map[string]struct{}, len(dist.Incremental.Candidates))
	for _, ref := range dist.Incremental.Candidates {
		have[ref.MapKey()] = struct{}{}
	}
	var owned, missing []models.StakeCredentialRef
	seen := map[string]struct{}{}
	for poolKey, owners := range ownerSets {
		var pool lcommon.PoolKeyHash
		if len(poolKey) != len(pool) {
			continue
		}
		copy(pool[:], poolKey)
		if _, ok := dist.PoolStakes[pool]; !ok {
			continue
		}
		for owner := range owners {
			if _, ok := seen[owner]; ok {
				continue
			}
			seen[owner] = struct{}{}
			ref := models.NewStakeCredentialRef(owner[0], []byte(owner[1:]))
			owned = append(owned, ref)
			if _, ok := have[owner]; !ok {
				missing = append(missing, ref)
			}
		}
	}
	dist.Incremental.Owners = owned
	out := *dist
	out.StakeInputs = append([]StakeInput(nil), dist.StakeInputs...)
	if len(missing) == 0 {
		return &out, nil
	}
	rows, err := capture.GetOpenRewardStakeInputs(missing, metaTxn)
	if err != nil {
		return nil, fmt.Errorf("get stored owner stake inputs: %w", err)
	}
	for _, row := range rows {
		var pool lcommon.PoolKeyHash
		if len(row.PoolKeyHash) != len(pool) {
			return nil, fmt.Errorf(
				"invalid stored stake input pool key length %d",
				len(row.PoolKeyHash),
			)
		}
		copy(pool[:], row.PoolKeyHash)
		if _, ok := dist.PoolStakes[pool]; !ok {
			continue
		}
		out.StakeInputs = append(out.StakeInputs, StakeInput{
			PoolKeyHash:   row.PoolKeyHash,
			CredentialTag: row.CredentialTag,
			StakingKey:    row.StakingKey,
			Stake:         uint64(row.Stake),
			Registered:    row.Registered,
		})
	}
	return &out, nil
}

// noteStakeCaptureRead logs a snap-point read of every credential.
func (m *Manager) noteStakeCaptureRead(
	epoch uint64,
	dist *StakeDistribution,
) {
	if dist == nil || dist.Incremental != nil {
		return
	}
	m.logger.Info(
		"epoch-boundary stake capture read every credential",
		"component", "snapshot",
		"epoch", epoch,
		"reason", dist.fullReason,
	)
}

// stakeCaptureBase is what FinalizeRewardStakeCapture takes besides the epoch.
type stakeCaptureBase struct {
	valid  bool
	sticky []models.StakeCredentialRef
}

func finalizeStakeCapture(
	db ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	epoch uint64,
	base *stakeCaptureBase,
) error {
	capture, ok := db.(ledgerdb.RewardStakeCapture)
	if !ok {
		return nil
	}
	if err := capture.FinalizeRewardStakeCapture(
		epoch, base.valid, base.sticky, txn,
	); err != nil {
		return fmt.Errorf("finalize stake capture: %w", err)
	}
	return nil
}

// finishStakeCapture makes the stored inputs of a boundary captured from the
// live SNAP-point read the base of the next incremental capture. A capture
// stored from any other read leaves the base unusable. With the inputs
// deferred, the base is finalized by their write instead.
func (m *Manager) finishStakeCapture(
	txn ledgerdb.Txn,
	evt event.EpochTransitionEvent,
	dist *StakeDistribution,
	deferStakeInputs bool,
) error {
	if dist == nil || !dist.liveSnapPoint {
		return nil
	}
	base := &stakeCaptureBase{valid: true, sticky: dist.pointerRefs}
	if deferStakeInputs {
		m.mu.Lock()
		if m.deferredStakeInputs != nil && m.deferredStakeInputs.txn == txn {
			m.deferredStakeInputs.finalize = base
		}
		m.mu.Unlock()
		return nil
	}
	return finalizeStakeCapture(m.db, txn, evt.NewEpoch, base)
}
