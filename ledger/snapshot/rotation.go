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
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"sort"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

var errRewardInputEpochUnavailable = errors.New(
	"reward input epoch metadata unavailable",
)

// PoolRegistrationSnapshotWindow selects the pool registration state frozen
// by SNAP: the registrations in effect in the ended epoch. Future parameters
// are adopted after SNAP in every era. Through Conway POOLREAP adopts them
// after SNAP and then reaps, so a reaped pool uses its future parameters. In
// Dijkstra POOLREAP runs before SNAP and POOLUPDATE adopts them after it, so a
// reaped pool also uses the registration this window selects.
func PoolRegistrationSnapshotWindow(
	evt event.EpochTransitionEvent,
	previousEpochStartSlot uint64,
) (uint64, uint64) {
	return poolRegistrationSnapshotWindow(evt, previousEpochStartSlot)
}

func poolRegistrationSnapshotWindow(
	evt event.EpochTransitionEvent,
	previousEpochStartSlot uint64,
) (uint64, uint64) {
	return previousEpochStartSlot, evt.PreviousEpoch
}

// saveSnapshot saves a stake distribution as a snapshot of the given type.
//
// resolveAutoVote controls whether the CIP-1694 reward-account auto-vote is
// computed against the live Pool/Account tables and frozen onto the snapshot
// rows.
//
// persistRewardInputs controls whether the live reward aggregate is copied into
// RewardSnapshot/Reward*Input rows for stake reward calculation.
//
// Both gates MUST be true only when the caller knows that live state matches the
// target epoch boundary (e.g. the normal epoch-transition call at the boundary
// moment, or a fresh genesis bootstrap). For historical seed writes — most
// notably the post-Mithril epoch-0 / N-1 / N-2 rows — pass false: those rows
// represent older boundaries than the live state. Resolving auto-votes would
// silently freeze today's delegation map onto a historical snapshot, and
// persisting reward inputs would make the reward calculator consume synthetic
// current-state rows as if they were exact historical inputs. Historical rows
// with unresolved auto-vote are tallied as PoolRewardAccountAutoVoteNone.
func (m *Manager) saveSnapshot(
	ctx context.Context,
	epoch uint64,
	snapshotType string,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	resolveAutoVote bool,
	persistRewardInputs bool,
) error {
	_ = ctx
	txn := m.db.Begin(ctx, true) // read-write transaction
	defer func() { _ = txn.Rollback() }()

	if err := m.saveSnapshotInTxn(
		ctx,
		epoch,
		snapshotType,
		distribution,
		evt,
		resolveAutoVote,
		persistRewardInputs,
		txn,
	); err != nil {
		return err
	}
	return txn.Commit()
}

func (m *Manager) saveSnapshotInTxn(
	ctx context.Context,
	epoch uint64,
	snapshotType string,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	resolveAutoVote bool,
	persistRewardInputs bool,
	txn ledgerdb.Txn,
) error {
	return m.saveSnapshotInTxnDeferring(
		ctx,
		epoch, snapshotType, distribution, evt, resolveAutoVote,
		persistRewardInputs, false, txn,
	)
}

// saveSnapshotInTxnDeferring is saveSnapshotInTxn that, with
// deferStakeInputs, stages the reward_stake_input rows for
// TakeDeferredRewardStakeInputs instead of writing them.
func (m *Manager) saveSnapshotInTxnDeferring(
	ctx context.Context,
	epoch uint64,
	snapshotType string,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	resolveAutoVote bool,
	persistRewardInputs bool,
	deferStakeInputs bool,
	txn ledgerdb.Txn,
) error {
	prepared, err := m.prepareSnapshot(
		ctx,
		epoch, snapshotType, distribution, evt, resolveAutoVote,
		persistRewardInputs, txn,
	)
	if err != nil {
		return err
	}
	return m.writePreparedSnapshot(
		prepared, deferStakeInputs, txn,
	)
}

// preparedSnapshot is a snapshot whose rows and reward inputs were built by
// reads through one transaction, ready to be written through another.
type preparedSnapshot struct {
	epoch        uint64
	snapshotType string
	distribution *StakeDistribution
	evt          event.EpochTransitionEvent
	bundle       *rewardStateBundle
	snapshots    []*models.PoolStakeSnapshot
	summary      *models.EpochSummary
}

// prepareSnapshot does every read saving a snapshot needs, through txn.
func (m *Manager) prepareSnapshot(
	ctx context.Context,
	epoch uint64,
	snapshotType string,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	resolveAutoVote bool,
	persistRewardInputs bool,
	txn ledgerdb.Txn,
) (*preparedSnapshot, error) {
	ldb := m.db
	prepared := &preparedSnapshot{
		epoch:        epoch,
		snapshotType: snapshotType,
		distribution: distribution,
		evt:          evt,
	}
	if persistRewardInputs {
		bundle, err := m.buildRewardStateInputs(
			epoch, snapshotType, distribution, evt, ldb, txn,
		)
		if err != nil {
			return nil, fmt.Errorf("build reward state inputs: %w", err)
		}
		prepared.bundle = bundle
	}
	snapshots := make(
		[]*models.PoolStakeSnapshot,
		0,
		len(distribution.PoolStakes),
	)
	leiosKeys, err := m.snapshotLeiosKeys(
		epoch,
		distribution,
		evt,
		ldb,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf("resolve snapshot Leios keys: %w", err)
	}
	for poolKeyHash, stake := range distribution.PoolStakes {
		delegators := distribution.DelegatorCount[poolKeyHash]
		leiosKey := leiosKeys[string(poolKeyHash[:])]
		var leiosKeyPublic, leiosKeyPossessionProof []byte
		if leiosKey.key != nil {
			leiosKeyPublic = append([]byte(nil), leiosKey.key.PublicKey...)
			leiosKeyPossessionProof = append(
				[]byte(nil), leiosKey.key.PossessionProof...,
			)
		}
		snapshots = append(snapshots, &models.PoolStakeSnapshot{
			Epoch:                     epoch,
			SnapshotType:              snapshotType,
			PoolKeyHash:               poolKeyHash[:], // Convert [28]byte to []byte
			TotalStake:                types.Uint64(stake),
			DelegatorCount:            delegators,
			CapturedSlot:              distribution.Slot,
			LeiosKeyPublic:            leiosKeyPublic,
			LeiosKeyPossessionProof:   leiosKeyPossessionProof,
			LeiosKeyRegistrationEpoch: leiosKey.registrationEpoch,
			CalculationVersion:        models.RewardStakeCalculationVersion,
		})
	}
	if resolveAutoVote {
		if err := m.resolveRewardAccountAutoVotes(
			ctx, snapshots, distribution, evt, evt.IncomingEraID, txn,
		); err != nil {
			return nil, err
		}
	}
	prepared.snapshots = snapshots
	prepared.summary = &models.EpochSummary{
		Epoch:            epoch,
		TotalActiveStake: types.Uint64(distribution.TotalStake),
		TotalPoolCount:   distribution.TotalPools,
		TotalDelegators:  sumDelegators(distribution.DelegatorCount),
		EpochNonce:       evt.EpochNonce,
		BoundarySlot:     evt.BoundarySlot,
		SnapshotReady:    true,
	}
	return prepared, nil
}

// resolveRewardAccountAutoVotes freezes the reward-account auto-votes of the
// mark rows built from distribution. Through Conway the default votes are
// frozen after POOLREAP adopted the waiting re-registrations, so each pool
// votes by its latest registration. Dijkstra freezes them at SNAP, before
// POOLUPDATE adopts those (Dijkstra/Rules/Epoch.hs), so each pool votes by the
// registration in effect in the ended epoch.
func (m *Manager) resolveRewardAccountAutoVotes(
	ctx context.Context,
	rows []*models.PoolStakeSnapshot,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	incomingEraID *uint,
	txn ledgerdb.Txn,
) error {
	rewardAccounts, err := m.rewardAccountsBeforePoolUpdate(
		distribution, evt, incomingEraID, txn,
	)
	if err != nil {
		return fmt.Errorf("resolve snapshot reward accounts: %w", err)
	}
	if err := m.db.ResolvePoolRewardAccountAutoVotes(
		ctx, rows, rewardAccounts, txn,
	); err != nil {
		return fmt.Errorf("resolve reward-account auto-votes: %w", err)
	}
	return nil
}

// rewardAccountsBeforePoolUpdate returns the reward account each pool of
// distribution had in the epoch evt ends, keyed by pool key hash, when
// Dijkstra rules run at the boundary, and nil otherwise. A pool with no
// registration in the window, which an import can leave, is absent.
//
// incomingEraID is the era whose rules run at the boundary. When it is nil the
// era comes from the new epoch's row, which the persist phase follows. A
// genesis or post-Mithril seed crosses no boundary and has no ended epoch.
func (m *Manager) rewardAccountsBeforePoolUpdate(
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	incomingEraID *uint,
	txn ledgerdb.Txn,
) (map[string]models.StakeCredentialRef, error) {
	if evt.BoundarySlot == 0 || len(distribution.PoolStakes) == 0 {
		return nil, nil
	}
	if incomingEraID == nil {
		newEpoch, err := m.db.GetEpoch(evt.NewEpoch, txn)
		if err != nil {
			return nil, fmt.Errorf("get new epoch %d: %w", evt.NewEpoch, err)
		}
		if newEpoch == nil {
			return nil, nil
		}
		incomingEraID = &newEpoch.EraId
	}
	if *incomingEraID < dijkstra.EraIdDijkstra {
		return nil, nil
	}
	endedEpoch, err := m.db.GetEpoch(evt.PreviousEpoch, txn)
	if err != nil {
		return nil, fmt.Errorf(
			"get ended epoch %d: %w", evt.PreviousEpoch, err,
		)
	}
	if endedEpoch == nil {
		return nil, fmt.Errorf("ended epoch %d not found", evt.PreviousEpoch)
	}
	poolKeys := make([]lcommon.PoolKeyHash, 0, len(distribution.PoolStakes))
	for poolKey := range distribution.PoolStakes {
		poolKeys = append(poolKeys, poolKey)
	}
	registrationStartSlot, registrationEpoch := poolRegistrationSnapshotWindow(
		evt,
		endedEpoch.StartSlot,
	)
	registrations, err := m.db.GetPoolRegistrationsEffectiveForEpoch(
		poolKeys,
		registrationStartSlot,
		registrationEpoch,
		distribution.Slot,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf("get pool registrations: %w", err)
	}
	ret := make(map[string]models.StakeCredentialRef, len(registrations))
	for _, registration := range registrations {
		ret[string(registration.PoolKeyHash)] = models.StakeCredentialRef{
			Tag: registration.RewardAccountCredentialTag,
			Key: registration.RewardAccount,
		}
	}
	return ret, nil
}

// writePreparedSnapshot writes a prepared snapshot through txn.
func (m *Manager) writePreparedSnapshot(
	prepared *preparedSnapshot,
	deferStakeInputs bool,
	txn ledgerdb.Txn,
) error {
	ldb := m.db
	epoch := prepared.epoch
	snapshotType := prepared.snapshotType
	bundle := prepared.bundle
	if bundle != nil {
		bundle.snapshot.Authoritative = true
		if err := ldb.SaveRewardSnapshot(bundle.snapshot, txn); err != nil {
			return fmt.Errorf("save reward snapshot: %w", err)
		}
	}

	if err := ldb.DeletePoolStakeSnapshotsForEpoch(
		epoch, snapshotType, txn,
	); err != nil {
		return fmt.Errorf("replace pool snapshots: delete prior set: %w", err)
	}
	if err := ldb.SavePoolStakeSnapshots(prepared.snapshots, txn); err != nil {
		return fmt.Errorf("save pool snapshots: %w", err)
	}
	if err := ldb.SaveEpochSummary(prepared.summary, txn); err != nil {
		return fmt.Errorf("save epoch summary: %w", err)
	}

	if bundle != nil {
		if err := m.saveRewardStateInputRows(
			epoch, bundle, deferStakeInputs, ldb, txn,
		); err != nil {
			return fmt.Errorf("save reward state inputs: %w", err)
		}
		if deferStakeInputs {
			m.mu.Lock()
			m.deferredStakeInputs = &DeferredRewardStakeInputs{
				db:           ldb,
				txn:          txn,
				epoch:        epoch,
				capturedSlot: bundle.snapshot.CapturedSlot,
				boundarySlot: bundle.snapshot.BoundarySlot,
				inputs:       bundle.stakeInputs,
				incremental:  bundle.incremental,
			}
			m.mu.Unlock()
		}
	}

	return nil
}

// snapshotLeiosKeys resolves the pool parameters that were effective during
// the epoch ending at this SNAP boundary. A registration submitted during the
// ended epoch is still a future parameter until POOLREAP, so reading the live
// pool row (or simply the latest registration at distribution.Slot) would
// freeze a key one epoch too early. This is the same historical selection used
// by buildRewardStateInputs for the rest of the snapshotted pool parameters.
//
// Missing legacy epoch metadata or an imported registration with only a
// synthetic import slot leaves the key's age unknown. Preserve the key bytes
// from the registration selected for the snapshot, but do not invent an
// effective epoch; key lookup will keep it ineligible until its TTL can be
// established. Never fall back to current pool state, which would make an old
// snapshot resolve differently after a key rotation.
type snapshottedLeiosKey struct {
	key               *lcommon.LeiosKey
	registrationEpoch *uint64
}

func (m *Manager) snapshotLeiosKeys(
	snapshotEpoch uint64,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
) (map[string]snapshottedLeiosKey, error) {
	ret := make(map[string]snapshottedLeiosKey)
	if distribution == nil || len(distribution.PoolStakes) == 0 {
		return ret, nil
	}
	endedEpoch, err := meta.GetEpoch(evt.PreviousEpoch, metaTxn)
	if err != nil {
		return nil, fmt.Errorf(
			"get ended epoch %d: %w", evt.PreviousEpoch, err,
		)
	}
	if endedEpoch == nil {
		return ret, nil
	}
	poolKeys := make([]lcommon.PoolKeyHash, 0, len(distribution.PoolStakes))
	for poolKey := range distribution.PoolStakes {
		poolKeys = append(poolKeys, poolKey)
	}
	registrationStartSlot, registrationEpoch := poolRegistrationSnapshotWindow(
		evt,
		endedEpoch.StartSlot,
	)
	registrations, err := meta.GetPoolRegistrationsEffectiveForEpoch(
		poolKeys,
		registrationStartSlot,
		registrationEpoch,
		distribution.Slot,
		metaTxn,
	)
	if err != nil {
		return nil, err
	}
	epochs, err := meta.GetEpochs(metaTxn)
	if err != nil {
		return nil, fmt.Errorf("load epochs for Leios key age: %w", err)
	}
	for _, registration := range registrations {
		// A key imported from a snapshot has no proof; see GetLeiosKeys.
		if len(registration.LeiosKeyPublic) == 0 {
			continue
		}
		registrationEpoch, ageKnown := uint64(0), false
		if registration.LeiosKeyRegistrationEpoch != nil {
			registrationEpoch = *registration.LeiosKeyRegistrationEpoch
			ageKnown = true
		} else if !registration.LeiosKeyRegistrationAgeUnknown {
			registrationEpoch, ageKnown = epochForSlot(
				epochs,
				registration.AddedSlot,
			)
		}
		var effectiveEpoch *uint64
		if ageKnown && registrationEpoch != ^uint64(0) {
			if registration.LeiosKeyRegistrationEpoch == nil {
				registrationEpoch++ // on-chain pool parameters take effect after POOLREAP
			}
			if registrationEpoch > snapshotEpoch {
				continue
			}
			effectiveEpoch = &registrationEpoch
		}
		ret[string(registration.PoolKeyHash)] = snapshottedLeiosKey{
			key: &lcommon.LeiosKey{
				PublicKey: append(
					[]byte(nil), registration.LeiosKeyPublic...,
				),
				PossessionProof: append(
					[]byte(nil), registration.LeiosKeyPossessionProof...,
				),
			},
			registrationEpoch: effectiveEpoch,
		}
	}
	return ret, nil
}

func epochForSlot(epochs []models.Epoch, slot uint64) (uint64, bool) {
	index := sort.Search(len(epochs), func(i int) bool {
		return epochs[i].StartSlot > slot
	})
	if index == 0 {
		return 0, false
	}
	return epochs[index-1].EpochId, true
}

// rewardStateBundle is the fully computed reward-state capture for one epoch
// boundary, held in memory so saveSnapshotInTxn can write its reward_snapshot
// marker first (for consistent lock ordering) and the input rows afterward.
type rewardStateBundle struct {
	snapshot    *models.RewardSnapshot
	poolInputs  []*models.RewardPoolInput
	stakeInputs []*models.RewardStakeInput
	// incremental is set when stakeInputs holds only the candidates' inputs.
	incremental *incrementalBundle
}

// incrementalBundle is what saving a partial stakeInputs needs besides it.
type incrementalBundle struct {
	candidates    []models.StakeCredentialRef
	excludedPools [][]byte
}

// buildRewardStateInputs computes the reward-state bundle without writing any
// row. It returns (nil, nil) when reward inputs must be skipped for this epoch
// because the ended-epoch metadata is not yet available.
//
// rewardInputs hard-errors per pool on missing/legacy/corrupt registration data
// (see rewardInputPoolError). A single pool with stale registration data must
// not wedge epoch-boundary snapshot capture for every other pool, so degraded
// pools are excluded from the reward-input distribution (and only from it —
// PoolStakeSnapshot and EpochSummary still reflect the true observed stake).
// TotalPoolCount and TotalDelegators describe that reduced reward-input set, so
// they still count exactly the rows written to reward_pool_input.
//
// TotalActiveStake does not. It is the reward calculation's sigma_a
// denominator, the Go equivalent of ssTotalActiveStake in cardano-ledger, which
// sums the stake of every registered credential that has a delegation
// (Cardano.Ledger.State.SnapShots.mkSnapShot over
// Cardano.Ledger.State.Stake.resolveInstantStake) independently of which pools
// appear in ssStakePoolsSnapShot. Deriving it from a reduced distribution
// instead shrinks that denominator, which raises sigma_a for every surviving
// pool, lowers its apparent performance, and under-credits every member and
// leader reward on the node — a divergence proportional to the missing stake's
// share of active stake.
//
// There are two ways stake goes missing, and they need different repairs. A
// pool excluded here for degraded registration data is still in the
// distribution, so the difference is measurable and is recorded as
// ExcludedActiveStake. A credential whose pool has left the active pool set is
// not: enumerating the distribution from that set never fetched it, so both the
// pool rows and a total summed from them are short by the same amount and no
// check comparing the two can see it. The denominator is therefore taken from
// the calculator's credential-first count (rewardTotalActiveStake over
// StakeDistribution.TotalActiveStake), not from the pool buckets, and both
// kinds of exclusion land in ExcludedActiveStake. Reward calculation checks the
// reward_pool_input rows sum to exactly TotalActiveStake minus that when it is
// set; a snapshot captured before that tracking existed (nil) falls back to
// checking the rows sum to no more than it.
func (m *Manager) buildRewardStateInputs(
	epoch uint64,
	snapshotType string,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
) (*rewardStateBundle, error) {
	rewardDistribution, err := rewardStakeDistribution(distribution)
	if err != nil {
		return nil, err
	}
	poolInputs, stakeInputs, effective, err := m.rewardInputsSkippingDegradedPools(
		epoch,
		rewardDistribution,
		evt,
		meta,
		metaTxn,
	)
	if err != nil {
		if errors.Is(err, errRewardInputEpochUnavailable) {
			m.logger.Warn(
				"skipping reward inputs without ended-epoch metadata",
				"component", "snapshot",
				"epoch", epoch,
			)
			return nil, nil
		}
		return nil, err
	}

	var incremental *incrementalBundle
	if effective.Incremental != nil {
		incremental = &incrementalBundle{
			candidates: append(
				append(
					[]models.StakeCredentialRef(nil),
					effective.Incremental.Candidates...,
				),
				effective.Incremental.Owners...,
			),
		}
		for poolKey := range rewardDistribution.PoolStakes {
			if _, ok := effective.PoolStakes[poolKey]; !ok {
				incremental.excludedPools = append(
					incremental.excludedPools,
					append([]byte(nil), poolKey[:]...),
				)
			}
		}
	}

	totalActiveStake := rewardTotalActiveStake(rewardDistribution)
	// The full reward-stake distribution's sum minus the post-exclusion
	// distribution's sum is exactly the stake degraded-pool exclusion removed
	// from reward_pool_input. Persisting it lets reward calculation verify
	// the input rows sum to precisely totalActiveStake minus this value
	// instead of only checking they do not exceed it; without
	// it, a proportionally reduced (rather than merely incomplete) input set
	// would pass the same non-exceeding bound silently.
	excludedActiveStake := types.Uint64(
		totalActiveStake - sumPoolStakes(effective.PoolStakes),
	)

	return &rewardStateBundle{
		snapshot: &models.RewardSnapshot{
			Epoch:               epoch,
			SnapshotType:        snapshotType,
			TotalActiveStake:    types.Uint64(totalActiveStake),
			ExcludedActiveStake: &excludedActiveStake,
			TotalPoolCount:      uint64(len(effective.PoolStakes)),
			TotalDelegators:     sumDelegators(effective.DelegatorCount),
			CapturedSlot:        distribution.Slot,
			BoundarySlot:        evt.BoundarySlot,
			EpochNonce:          evt.EpochNonce,
			ProtocolVersion:     evt.ProtocolVersion,
			CalculationVersion:  models.RewardStakeCalculationVersion,
		},
		poolInputs:  poolInputs,
		stakeInputs: stakeInputs,
		incremental: incremental,
	}, nil
}

// rewardStakeDistribution derives reward pool totals solely from the
// RewardLiveStake credential inputs attached to dist. The caller's PoolStakes
// and aggregate fields remain the canonical leader-election distribution.
func rewardStakeDistribution(
	dist *StakeDistribution,
) (*StakeDistribution, error) {
	if dist == nil {
		return nil, errors.New("missing stake distribution")
	}
	for _, input := range dist.StakeInputs {
		if len(input.PoolKeyHash) != len(lcommon.PoolKeyHash{}) {
			return nil, fmt.Errorf(
				"invalid reward stake input pool key length %d",
				len(input.PoolKeyHash),
			)
		}
		if len(input.StakingKey) != len(lcommon.PoolKeyHash{}) {
			return nil, fmt.Errorf(
				"invalid reward stake input credential length %d",
				len(input.StakingKey),
			)
		}
		if input.CredentialTag > 1 {
			return nil, fmt.Errorf(
				"invalid reward stake input credential tag %d",
				input.CredentialTag,
			)
		}
	}
	deduped := dedupeStakeInputs(dist.StakeInputs)
	if dist.Incremental != nil {
		return incrementalRewardStakeDistribution(dist, deduped)
	}
	reward := &StakeDistribution{
		Slot:           dist.Slot,
		StakeInputs:    deduped,
		PoolStakes:     make(map[lcommon.PoolKeyHash]uint64),
		DelegatorCount: make(map[lcommon.PoolKeyHash]uint64),
		// Carried, not recomputed: StakeInputs holds only the credentials of
		// pools that are still active, so it cannot express the denominator.
		// The calculator summed every delegated credential.
		TotalActiveStake: dist.TotalActiveStake,
	}
	for _, input := range reward.StakeInputs {
		if input.Stake == 0 {
			continue
		}
		var poolKey lcommon.PoolKeyHash
		copy(poolKey[:], input.PoolKeyHash)
		current := reward.PoolStakes[poolKey]
		if current > ^uint64(0)-input.Stake {
			return nil, fmt.Errorf(
				"delegated stake overflow for pool %x",
				poolKey[:],
			)
		}
		if reward.TotalStake > ^uint64(0)-input.Stake {
			return nil, errors.New("total active stake overflow")
		}
		reward.PoolStakes[poolKey] = current + input.Stake
		reward.DelegatorCount[poolKey]++
		reward.TotalStake += input.Stake
	}
	reward.TotalPools = uint64(len(reward.PoolStakes))
	return reward, nil
}

// saveRewardStateInputRows replaces the per-pool and per-credential reward input
// rows for an epoch whose reward_snapshot marker has already been written.
func (m *Manager) saveRewardStateInputRows(
	epoch uint64,
	bundle *rewardStateBundle,
	deferStakeInputs bool,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
) error {
	if err := meta.DeleteRewardOutputsForEpoch(epoch, metaTxn); err != nil {
		return fmt.Errorf("replace reward outputs: %w", err)
	}
	if err := meta.DeleteRewardInputsForEpoch(epoch, metaTxn); err != nil {
		return fmt.Errorf("replace reward inputs: %w", err)
	}

	if err := meta.SaveRewardPoolInputs(bundle.poolInputs, metaTxn); err != nil {
		return fmt.Errorf("save reward pool inputs: %w", err)
	}
	if deferStakeInputs {
		return nil
	}
	return saveStakeInputRows(
		meta, metaTxn, epoch,
		bundle.snapshot.CapturedSlot, bundle.snapshot.BoundarySlot,
		bundle.stakeInputs, bundle.incremental,
	)
}

// saveStakeInputRows stores the per-credential stake inputs of epoch: as a
// delta over the latest stored set when incremental is set, as the whole set
// otherwise.
func saveStakeInputRows(
	meta ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	epoch uint64,
	capturedSlot uint64,
	boundarySlot uint64,
	inputs []*models.RewardStakeInput,
	incremental *incrementalBundle,
) error {
	if incremental != nil {
		capture, ok := meta.(ledgerdb.RewardStakeCapture)
		if !ok {
			return errors.New("incremental stake inputs need a stake capture store")
		}
		if err := capture.SaveRewardStakeInputDelta(
			epoch,
			capturedSlot,
			boundarySlot,
			inputs,
			incremental.candidates,
			incremental.excludedPools,
			txn,
		); err != nil {
			return fmt.Errorf("save reward stake inputs: %w", err)
		}
		return nil
	}
	if err := meta.SaveRewardStakeInputSet(epoch, inputs, txn); err != nil {
		return fmt.Errorf("save reward stake inputs: %w", err)
	}
	return nil
}

// rewardInputsSkippingDegradedPools calls rewardInputs and, when it fails
// because exactly one pool has missing or invalid registration data (a
// rewardInputPoolError — unresolvable registration, malformed reward
// account, malformed credential tag, missing margin, or a malformed owner
// key hash), excludes that single pool from a working copy of the stake
// distribution, logs a warning, and retries. Real Cardano reward semantics
// resolve active reward stake from registered, delegated credentials alone
// (resolveActiveInstantStakeCredentials in cardano-ledger never consults the
// stake-pool set), so a pool with no resolvable registration does not shrink
// the active reward stake: its delegators keep contributing to the sigma_a
// denominator, and the pool itself simply does not participate in pool
// reward distribution for the epoch since its own registration data cannot
// be used to compute one; its delegators are not otherwise penalized. Any
// other error (for example a totals mismatch within the stake distribution
// itself, or a missing ended-epoch row) is a genuine data-integrity problem
// unrelated to pool registration quality and is returned unchanged so the
// caller still hard-fails on it.
//
// The returned distribution is the one actually consumed to build
// poolInputs/stakeInputs, so its TotalPoolCount and TotalDelegators are safe
// to use for RewardSnapshot. TotalActiveStake is not derived from this
// returned, post-exclusion distribution, nor from any pool-bucket sum:
// buildRewardStateInputs takes it from the pre-exclusion rewardDistribution's
// credential-first count, so both a degraded pool's delegators and those of a
// pool no longer in the active set keep contributing to the sigma_a
// denominator.
func (m *Manager) rewardInputsSkippingDegradedPools(
	epoch uint64,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
) ([]*models.RewardPoolInput, []*models.RewardStakeInput, *StakeDistribution, error) {
	working := cloneStakeDistributionForRewardInputs(distribution)
	for {
		poolInputs, stakeInputs, err := m.rewardInputs(
			epoch,
			working,
			evt,
			meta,
			metaTxn,
		)
		if err == nil {
			return poolInputs, stakeInputs, working, nil
		}
		var poolErr *rewardInputPoolError
		if !errors.As(err, &poolErr) {
			return nil, nil, nil, err
		}
		if !excludeRewardInputPool(working, poolErr.poolKeyHash) {
			// Removing the reported pool made no progress (already
			// absent, or a malformed key length); surface the original
			// error instead of looping forever.
			return nil, nil, nil, err
		}
		m.logger.Warn(
			"skipping pool from reward inputs: missing or invalid pool registration data",
			"component",
			"snapshot",
			"epoch",
			epoch,
			"pool_key_hash",
			hex.EncodeToString(poolErr.poolKeyHash),
			"reason",
			err,
		)
	}
}

// rewardInputPoolError identifies the single pool responsible for a
// rewardInputs failure so a caller can exclude just that pool (and its
// delegators) from reward participation instead of aborting the whole
// epoch-boundary snapshot for every pool. Its Error() text is unchanged
// from a plain error so direct callers (including tests asserting on
// rewardInputs's returned error) see the exact same message as before.
type rewardInputPoolError struct {
	poolKeyHash []byte
	msg         string
}

func (e *rewardInputPoolError) Error() string { return e.msg }

// cloneStakeDistributionForRewardInputs returns a copy of dist whose
// pool/stake maps and slice are independent of the original, so pools can be
// excluded from it without mutating the distribution used for
// PoolStakeSnapshot/EpochSummary, which must keep reflecting the true
// observed stake regardless of pool-registration data quality.
func cloneStakeDistributionForRewardInputs(
	dist *StakeDistribution,
) *StakeDistribution {
	clone := &StakeDistribution{
		Slot: dist.Slot,
		PoolStakes: make(
			map[lcommon.PoolKeyHash]uint64,
			len(dist.PoolStakes),
		),
		DelegatorCount: make(
			map[lcommon.PoolKeyHash]uint64,
			len(dist.DelegatorCount),
		),
		StakeInputs: append([]StakeInput(nil), dist.StakeInputs...),
		TotalStake:  dist.TotalStake,
		TotalPools:  dist.TotalPools,
	}
	if dist.Incremental != nil {
		inc := *dist.Incremental
		inc.Candidates = append(
			[]models.StakeCredentialRef(nil), inc.Candidates...,
		)
		clone.Incremental = &inc
	}
	maps.Copy(clone.PoolStakes, dist.PoolStakes)
	maps.Copy(clone.DelegatorCount, dist.DelegatorCount)
	return clone
}

// excludeRewardInputPool removes a single pool, and its delegators' stake
// inputs, from a reward-input working copy of a stake distribution. It
// reports whether the pool was present (and so removal made progress); a
// caller can use a false return to avoid looping forever on a pool it can
// no longer locate.
func excludeRewardInputPool(dist *StakeDistribution, poolKeyHash []byte) bool {
	var poolKey lcommon.PoolKeyHash
	if len(poolKeyHash) != len(poolKey) {
		return false
	}
	copy(poolKey[:], poolKeyHash)
	if _, ok := dist.PoolStakes[poolKey]; !ok {
		return false
	}
	delete(dist.PoolStakes, poolKey)
	delete(dist.DelegatorCount, poolKey)
	if dist.TotalPools > 0 {
		dist.TotalPools--
	}
	filtered := make([]StakeInput, 0, len(dist.StakeInputs))
	for _, input := range dist.StakeInputs {
		if bytes.Equal(input.PoolKeyHash, poolKey[:]) {
			continue
		}
		filtered = append(filtered, input)
	}
	dist.StakeInputs = filtered
	dist.TotalStake = sumPoolStakes(dist.PoolStakes)
	return true
}

// rewardTotalActiveStake returns the sigma_a denominator for a reward-stake
// distribution: the stake of every delegated credential the calculator saw,
// which includes credentials whose pool has left the active set and is
// therefore never a key in PoolStakes.
//
// The pool-bucket sum is the floor, not the answer. It is used only when the
// distribution carries no credential-first total -- a value built outside the
// calculator, or one restored from a capture predating this field -- where it
// is the best available lower bound and matches the earlier behaviour rather
// than under-reporting the denominator to zero.
func rewardTotalActiveStake(dist *StakeDistribution) uint64 {
	bucketed := sumPoolStakes(dist.PoolStakes)
	if dist.TotalActiveStake > bucketed {
		return dist.TotalActiveStake
	}
	return bucketed
}

// sumPoolStakes totals all pool stakes, mirroring sumDelegators. Recomputed
// directly from the map (rather than tracked incrementally) so it cannot
// drift from dist.PoolStakes after pools are excluded.
func sumPoolStakes(stakes map[lcommon.PoolKeyHash]uint64) uint64 {
	var total uint64
	for _, stake := range stakes {
		total += stake
	}
	return total
}

func (m *Manager) rewardInputs(
	epoch uint64,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
) ([]*models.RewardPoolInput, []*models.RewardStakeInput, error) {
	if err := validateRewardStakeInputTotals(distribution); err != nil {
		return nil, nil, err
	}
	if len(distribution.PoolStakes) == 0 {
		return nil, nil, nil
	}

	poolKeys := make([]lcommon.PoolKeyHash, 0, len(distribution.PoolStakes))
	for poolKey := range distribution.PoolStakes {
		poolKeys = append(poolKeys, poolKey)
	}
	blockCounts, totalBlocks, err := rewardPoolBlockCounts(
		meta,
		metaTxn,
		poolKeys,
		evt,
	)
	if err != nil {
		return nil, nil, err
	}
	endedEpoch, err := meta.GetEpoch(evt.PreviousEpoch, metaTxn)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"get ended epoch %d for reward inputs: %w",
			evt.PreviousEpoch, err,
		)
	}
	if endedEpoch == nil {
		return nil, nil, fmt.Errorf(
			"%w: ended epoch %d not found for reward inputs",
			errRewardInputEpochUnavailable,
			evt.PreviousEpoch,
		)
	}
	registrationStartSlot, registrationEpoch := poolRegistrationSnapshotWindow(
		evt,
		endedEpoch.StartSlot,
	)
	registrations, err := meta.GetPoolRegistrationsEffectiveForEpoch(
		poolKeys,
		registrationStartSlot,
		registrationEpoch,
		distribution.Slot,
		metaTxn,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"get reward input pool registrations: %w",
			err,
		)
	}
	registrationByHash := make(
		map[string]models.PoolRegistration,
		len(registrations),
	)
	for _, registration := range registrations {
		registrationByHash[string(registration.PoolKeyHash)] = registration
	}
	ownerSets, err := rewardOwnerSets(registrationByHash)
	if err != nil {
		return nil, nil, err
	}
	inputDistribution := distribution
	if distribution.Incremental != nil {
		inputDistribution, err = withOwnerStakeInputs(
			distribution, ownerSets, meta, metaTxn,
		)
		if err != nil {
			return nil, nil, err
		}
	}
	stakeInputs, ownerStakeByPool := rewardStakeInputs(
		epoch,
		inputDistribution,
		evt,
		ownerSets,
	)

	inputs := make([]*models.RewardPoolInput, 0, len(distribution.PoolStakes))
	for poolKey, stake := range distribution.PoolStakes {
		poolKeyHash := make([]byte, len(poolKey))
		copy(poolKeyHash, poolKey[:])
		input := &models.RewardPoolInput{
			Epoch:          epoch,
			PoolKeyHash:    poolKeyHash,
			DelegatedStake: types.Uint64(stake),
			OwnerStake:     types.Uint64(ownerStakeByPool[string(poolKey[:])]),
			DelegatorCount: distribution.DelegatorCount[poolKey],
			CapturedSlot:   distribution.Slot,
			BoundarySlot:   evt.BoundarySlot,
		}
		if totalBlocks != nil {
			input.TotalBlocksInEpoch = new(*totalBlocks)
		}
		if blockCounts != nil {
			input.BlocksProduced = new(blockCounts[string(poolKey[:])])
		}
		registration, ok := registrationByHash[string(poolKey[:])]
		if !ok {
			return nil, nil, &rewardInputPoolError{
				poolKeyHash: append([]byte(nil), poolKey[:]...),
				msg: fmt.Sprintf(
					"missing pool registration while saving reward inputs: epoch=%d snapshot_slot=%d pool_key_hash=%s",
					epoch,
					distribution.Slot,
					hex.EncodeToString(poolKey[:]),
				),
			}
		}
		if len(registration.RewardAccount) != len(lcommon.PoolKeyHash{}) {
			return nil, nil, &rewardInputPoolError{
				poolKeyHash: append([]byte(nil), poolKey[:]...),
				msg: fmt.Sprintf(
					"invalid reward account length while saving reward inputs: epoch=%d snapshot_slot=%d pool_key_hash=%s length=%d",
					epoch,
					distribution.Slot,
					hex.EncodeToString(poolKey[:]),
					len(registration.RewardAccount),
				),
			}
		}
		if registration.RewardAccountCredentialTag > 1 {
			return nil, nil, &rewardInputPoolError{
				poolKeyHash: append([]byte(nil), poolKey[:]...),
				msg: fmt.Sprintf(
					"invalid reward account credential tag while saving reward inputs: epoch=%d snapshot_slot=%d pool_key_hash=%s tag=%d",
					epoch,
					distribution.Slot,
					hex.EncodeToString(poolKey[:]),
					registration.RewardAccountCredentialTag,
				),
			}
		}
		if registration.Margin == nil || registration.Margin.Rat == nil {
			return nil, nil, &rewardInputPoolError{
				poolKeyHash: append([]byte(nil), poolKey[:]...),
				msg: fmt.Sprintf(
					"missing pool margin while saving reward inputs: epoch=%d snapshot_slot=%d pool_key_hash=%s",
					epoch,
					distribution.Slot,
					hex.EncodeToString(poolKey[:]),
				),
			}
		}
		input.Pledge = registration.Pledge
		input.Cost = registration.Cost
		input.Margin = cloneRat(registration.Margin)
		input.RewardAccount = append(
			[]byte(nil),
			registration.RewardAccount...,
		)
		input.RewardAccountCredentialTag = registration.RewardAccountCredentialTag
		inputs = append(inputs, input)
	}
	return inputs, stakeInputs, nil
}

func rewardPoolBlockCounts(
	meta ledgerdb.LedgerDB,
	metaTxn ledgerdb.Txn,
	poolKeys []lcommon.PoolKeyHash,
	evt event.EpochTransitionEvent,
) (map[string]uint64, *uint64, error) {
	if evt.BoundarySlot == 0 {
		return nil, nil, nil
	}
	epoch, err := meta.GetEpoch(evt.PreviousEpoch, metaTxn)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"get previous epoch for reward performance: %w",
			err,
		)
	}
	if epoch == nil || epoch.LengthInSlots == 0 {
		return nil, nil, nil
	}

	startSlot := epoch.StartSlot
	endSlot := startSlot + uint64(epoch.LengthInSlots) - 1
	boundaryEndSlot := evt.BoundarySlot - 1
	if boundaryEndSlot < endSlot {
		endSlot = boundaryEndSlot
	}
	if endSlot < startSlot {
		return nil, nil, nil
	}

	// The observed counts of an epoch the Mithril anchor falls in cover only
	// the blocks above it; the snapshot's own counts supply the rest. When the
	// epoch is covered by neither, the counts stay NULL rather than recording
	// the tail as a smaller epoch.
	counts, total, known, err := meta.CountEpochPoolBlocks(
		evt.PreviousEpoch,
		poolKeys,
		startSlot,
		endSlot,
		metaTxn,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"count reward pool blocks in epoch %d: %w",
			evt.PreviousEpoch,
			err,
		)
	}
	if !known {
		return nil, nil, nil
	}
	return counts, &total, nil
}

func validateRewardStakeInputTotals(distribution *StakeDistribution) error {
	if distribution == nil {
		return errors.New("missing stake distribution")
	}
	if distribution.Incremental != nil {
		// The inputs are not the whole set, so they cannot sum to the pool
		// totals; the totals come from the maintained per-pool stake.
		return nil
	}
	stakeByPool := make(
		map[lcommon.PoolKeyHash]uint64,
		len(distribution.PoolStakes),
	)
	for _, input := range distribution.StakeInputs {
		if len(input.PoolKeyHash) != len(lcommon.PoolKeyHash{}) {
			return fmt.Errorf(
				"invalid reward stake input pool key length %d",
				len(input.PoolKeyHash),
			)
		}
		if len(input.StakingKey) != len(lcommon.PoolKeyHash{}) {
			return fmt.Errorf(
				"invalid reward stake input credential length %d",
				len(input.StakingKey),
			)
		}
		if input.CredentialTag > 1 {
			return fmt.Errorf(
				"invalid reward stake input credential tag %d",
				input.CredentialTag,
			)
		}
		if input.Stake == 0 {
			continue
		}
		var poolKey lcommon.PoolKeyHash
		copy(poolKey[:], input.PoolKeyHash)
		current := stakeByPool[poolKey]
		if current > ^uint64(0)-input.Stake {
			return fmt.Errorf(
				"reward stake input total overflow for pool %s",
				hex.EncodeToString(poolKey[:]),
			)
		}
		stakeByPool[poolKey] = current + input.Stake
	}
	for poolKey, expected := range distribution.PoolStakes {
		actual := stakeByPool[poolKey]
		if actual != expected {
			return fmt.Errorf(
				"reward stake input total mismatch for pool %s: inputs=%d pool=%d",
				hex.EncodeToString(poolKey[:]),
				actual,
				expected,
			)
		}
		delete(stakeByPool, poolKey)
	}
	for poolKey, actual := range stakeByPool {
		if actual != 0 {
			return fmt.Errorf(
				"reward stake inputs contain unknown pool %s with stake %d",
				hex.EncodeToString(poolKey[:]),
				actual,
			)
		}
	}
	return nil
}

func rewardOwnerSets(
	registrations map[string]models.PoolRegistration,
) (map[string]map[string]struct{}, error) {
	ret := make(map[string]map[string]struct{}, len(registrations))
	for poolKey, registration := range registrations {
		owners := make(map[string]struct{}, len(registration.Owners))
		for _, owner := range registration.Owners {
			if len(owner.KeyHash) != len(lcommon.PoolKeyHash{}) {
				return nil, &rewardInputPoolError{
					poolKeyHash: append(
						[]byte(nil),
						registration.PoolKeyHash...),
					msg: fmt.Sprintf(
						"invalid pool owner key hash length while saving reward inputs: pool_key_hash=%s length=%d",
						hex.EncodeToString(registration.PoolKeyHash),
						len(owner.KeyHash),
					),
				}
			}
			owners[models.NewStakeCredentialRef(0, owner.KeyHash).MapKey()] = struct{}{}
		}
		ret[poolKey] = owners
	}
	return ret, nil
}

func rewardStakeInputs(
	epoch uint64,
	distribution *StakeDistribution,
	evt event.EpochTransitionEvent,
	ownerSets map[string]map[string]struct{},
) ([]*models.RewardStakeInput, map[string]uint64) {
	ret := make(
		[]*models.RewardStakeInput,
		0,
		len(distribution.StakeInputs),
	)
	ownerStakeByPool := make(map[string]uint64, len(distribution.PoolStakes))
	for _, input := range distribution.StakeInputs {
		row := &models.RewardStakeInput{
			Epoch:         epoch,
			PoolKeyHash:   append([]byte(nil), input.PoolKeyHash...),
			CredentialTag: input.CredentialTag,
			StakingKey:    append([]byte(nil), input.StakingKey...),
			Stake:         types.Uint64(input.Stake),
			Registered:    input.Registered,
			CapturedSlot:  distribution.Slot,
			BoundarySlot:  evt.BoundarySlot,
		}
		owners := ownerSets[string(row.PoolKeyHash)]
		if _, ok := owners[models.NewStakeCredentialRef(
			row.CredentialTag,
			row.StakingKey,
		).MapKey()]; ok {
			row.Owner = true
			ownerStakeByPool[string(row.PoolKeyHash)] += uint64(row.Stake)
		}
		ret = append(ret, row)
	}
	return ret, ownerStakeByPool
}

func cloneRat(r *types.Rat) *types.Rat {
	if r == nil || r.Rat == nil {
		return nil
	}
	return &types.Rat{Rat: new(big.Rat).Set(r.Rat)}
}

// rotateSnapshots promotes Mark→Set→Go for the new epoch.
func (m *Manager) rotateSnapshots(ctx context.Context, newEpoch uint64) {
	_ = ctx
	// In practice, we store snapshots with their epoch and type.
	// The active stake distribution for epoch N is the Mark snapshot
	// captured at the epoch boundary. Historical Set/Go-equivalent data is
	// addressed by older epoch numbers rather than by copying rows between
	// snapshot types.

	goEpoch := uint64(0)
	setEpoch := uint64(0)
	if newEpoch > 1 {
		goEpoch = newEpoch - 2
	}
	if newEpoch > 0 {
		setEpoch = newEpoch - 1
	}

	m.logger.Debug(
		"snapshot rotation conceptual",
		"component", "snapshot",
		"epoch", newEpoch,
		"go_epoch", goEpoch,
		"set_epoch", setEpoch,
	)
}

// poolSnapshotRetentionMaxDepth bounds how many epochs of pool_stake_snapshot
// rows the deferred-header retention pin may ever hold below the
// current epoch. It is a safety backstop far larger than any legitimate
// deferred-header gap (a header awaiting apply needs a snapshot within a few
// epochs of the apply cursor, and the retention guard additionally evicts
// deferred headers the cursor has already passed), so in normal operation it
// never binds; it exists only so a permanently-stuck deferred header cannot pin
// ~1.3M rows/epoch on mainnet without limit. Retention never drops below the
// default currentEpoch-3 window regardless.
const poolSnapshotRetentionMaxDepth = ledgerdb.PoolSnapshotRetentionBackstopEpochs

// RewardStateRetainedFrom returns the first epoch whose pool stake snapshots
// and reward state cleanupOldSnapshots keeps once the boundary into
// currentEpoch is processed. Rows of every epoch at or above it are still
// held; rows below it may be gone.
func RewardStateRetainedFrom(currentEpoch uint64) uint64 {
	if currentEpoch < 3 {
		return 0
	}
	return currentEpoch - 3
}

// cleanupOldSnapshots removes snapshots older than needed for the rotation and
// delayed reward models. We keep 4 epochs of per-pool and per-credential rows:
// current, current-1, current-2 for Go, and current-3 so reward calculation can
// be replayed after a rollback across the boundary where those rewards were
// applied. It prunes the same way in every storage mode.
//
// reward_stake_input scales with delegator count (~1.3M rows/epoch on mainnet)
// and is not needed once the epoch it snapshots has finished replaying, so it
// is pruned to that 4-epoch window, together with the account reward outputs.
// Through the ledger's staging LedgerDB the same prune also drops the live
// set's derived reward rows, the pool outputs and precompute cursors. Reward
// history older than the window is API data, which the IndexerDB derives and
// holds.
//
// epoch_summary is deliberately NOT pruned. It is a single small row per epoch
// (aggregate stake/pool/delegator totals plus the epoch nonce and boundary
// slot), so retaining the full history costs one row per epoch, and pruning it
// would make a legitimately captured boundary indistinguishable from one that
// was never captured.
func (m *Manager) cleanupOldSnapshots(
	ctx context.Context,
	currentEpoch uint64,
) error {
	_ = ctx
	if currentEpoch < 3 {
		return nil // Not enough history to clean
	}

	deleteBeforeEpoch := RewardStateRetainedFrom(currentEpoch)

	// Pool-stake snapshots may still be needed below the default window by a
	// queued/deferred header that validates leader eligibility against an
	// older epoch's mark snapshot. Pruning them out from under
	// such a header makes leaderEligibilityStake read the missing rows as a
	// zero-stake "pool absent" answer, which the reference node never
	// intended. So pool-snapshot pruning runs THROUGH the retention guard: the
	// guard holds the deferred-header set stable across both the retention
	// floor selection and this delete+commit, so no header can be admitted
	// between the floor read and the prune and lose its snapshot. Only the
	// pool-snapshot boundary moves; reward-state retention keeps the unchanged
	// currentEpoch-3 window (deferred header validation reads pool stake, never
	// reward rows), and runs in a separate transaction outside the guard to
	// keep the locked section tight.
	//
	// prunePoolSnapshots deletes AND commits below the boundary the guard
	// hands back (its own transaction), so the rows are actually gone before
	// the guard releases the deferred-header lock.
	prunePoolSnapshots := func(before uint64) error {
		if before < deleteBeforeEpoch {
			m.logger.Info(
				"retaining historical pool stake snapshots for deferred header validation",
				"component",
				"snapshot",
				"current_epoch",
				currentEpoch,
				"default_before_epoch",
				deleteBeforeEpoch,
				"pinned_before_epoch",
				before,
			)
		}
		poolTxn := m.db.Begin(ctx, true)
		defer func() { _ = poolTxn.Rollback() }()
		if err := m.db.DeletePoolStakeSnapshotsBeforeEpoch(
			before,
			poolTxn,
		); err != nil {
			return fmt.Errorf("cleanup pool snapshots: %w", err)
		}
		return poolTxn.Commit()
	}
	// minPoolSnapshotDeleteBefore is the hard backstop on how far the retention
	// pin can lower pruning: retain at most poolSnapshotRetentionMaxDepth epochs
	// of pool snapshots so an unresolvable deferred header cannot pin them
	// without bound. It never rises above the default
	// window (a header needing a within-window snapshot is unaffected), and the
	// guard clamps the pinned boundary up to it.
	minPoolSnapshotDeleteBefore := uint64(0)
	if currentEpoch > poolSnapshotRetentionMaxDepth {
		minPoolSnapshotDeleteBefore = currentEpoch - poolSnapshotRetentionMaxDepth
	}
	if minPoolSnapshotDeleteBefore > deleteBeforeEpoch {
		minPoolSnapshotDeleteBefore = deleteBeforeEpoch
	}
	if guard := m.poolSnapshotRetentionGuard(); guard != nil {
		if err := guard(
			deleteBeforeEpoch,
			minPoolSnapshotDeleteBefore,
			prunePoolSnapshots,
		); err != nil {
			return err
		}
	} else if err := prunePoolSnapshots(deleteBeforeEpoch); err != nil {
		return err
	}

	// Reward-state pruning: unchanged currentEpoch-3 window, outside the
	// retention guard and outside any transaction of this function's own.
	// A SQL store prunes in bounded batches, each committed on its own, so
	// the write connection is free for block application between them; a
	// single enclosing transaction would hold it for the whole prune, which
	// on mainnet is minutes. The live UTxO set deletes the rows a prefix at
	// a time outside the ledger's apply lock before the staged prune applies.
	ldb := m.db

	if err := ldb.DeleteRewardStateBeforeEpoch(
		ctx,
		deleteBeforeEpoch,
		nil,
	); err != nil {
		return fmt.Errorf("cleanup reward state: %w", err)
	}

	m.logger.Debug(
		"cleaned up old snapshots",
		"component", "snapshot",
		"before_epoch", deleteBeforeEpoch,
	)

	return nil
}

// sumDelegators totals all delegator counts.
func sumDelegators(counts map[lcommon.PoolKeyHash]uint64) uint64 {
	var total uint64
	for _, count := range counts {
		total += count
	}
	return total
}
