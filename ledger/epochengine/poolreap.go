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

package epochengine

import (
	"context"
	"encoding/hex"
	"fmt"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/dingo/ledger/snapshot"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ApplyPoolRetirements applies the Shelley-era POOLREAP transition at an epoch
// boundary, embedded in the Conway EPOCH rule before governance enactment and
// treasury accounting (cardano-ledger Conway Epoch.hs). A pool retirement
// certificate names the epoch at which the pool retires; its deposit is not
// refunded in the submitting transaction but at the boundary into that epoch.
//
// For each pool whose effective retirement epoch is newEpoch, the deposit
// recorded with its active registration is refunded to the pool's reward
// account when that account is registered and active; otherwise the deposit is
// added to the treasury. This reuses the governance refund helpers so deposit
// returns follow identical registered-vs-unclaimed accounting.
//
// eraID is the era whose rules run at this boundary: after any era hop at it,
// not the era the ended epoch began in. From the Dijkstra era the reap also
// removes the retiring pools' votes from the proposals open in the ended epoch
// (Dijkstra/Rules/PoolReap.hs); earlier eras leave proposals untouched.
//
// Through Conway the reward account comes from the pool's latest registration,
// because the reap first adopts the re-registrations waiting for the boundary
// (Shelley/Rules/PoolReap.hs). The Dijkstra reap leaves those to POOLUPDATE,
// which runs after SNAP, so it comes from the registration in effect in the
// ended epoch (Dijkstra/Rules/PoolReap.hs).
//
// The amount is the latest registration's persisted held deposit
// (`pool_registration.deposit_held`), not what the current protocol parameters
// would charge. cardano-ledger charges a pool deposit only for a registration
// of a pool that is not already registered, so a re-registration carries the
// earlier registration's held amount forward and a poolDeposit parameter change
// after the registration that paid neither mints nor burns the difference at
// this boundary. A registration made after the pool's retirement was reaped is
// a first registration again and pays the deposit in force at its own slot.
//
// Removal from active pool state is not a separate write: dingo derives the
// active pool set from the latest registration/retirement certificates
// (GetActivePoolKeyHashesAtSlot excludes pools once retirement.epoch <=
// epochAtSlot), so once the boundary into newEpoch is crossed the pool is no
// longer active. Keeping the certificate rows — rather than deleting pool
// state — is what makes the transition rollback-safe: the reward-account
// credits (AccountRewardDelta journal) and treasury writes (NetworkState) are
// slot-keyed and reverted by the normal rollback path, after which re-applying
// the boundary re-derives the same refunds.
func (e *Engine) ApplyPoolRetirements(ctx context.Context,
	txn ledgerdb.Txn,
	newEpoch uint64,
	boundarySlot uint64,
	eraID uint,
) error {
	if err := e.ApplyPoolReapRefunds(
		ctx, txn, newEpoch, boundarySlot, eraID,
	); err != nil {
		return err
	}
	e.host.StagePoolBoundary(
		txn,
		newEpoch,
		boundarySlot,
	) //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
	return nil
}

// ApplyPoolReapRefunds refunds the deposits of the pools retiring at
// newEpoch and clears their delegations. From the Dijkstra era (eraID, the era
// whose rules run at the boundary) the refund goes to the reward account in
// effect in the ended epoch, and the pools' stake pool votes on the proposals
// open in that epoch are soft-deleted at boundarySlot.
func (e *Engine) ApplyPoolReapRefunds(ctx context.Context,
	txn ledgerdb.Txn,
	newEpoch uint64,
	boundarySlot uint64,
	eraID uint,
) error {
	refunds, err := e.ledgerDB().GetPoolsRetiringAtEpoch(
		ctx,
		newEpoch, boundarySlot, txn,
	)
	if err != nil {
		return fmt.Errorf(
			"get pools retiring at epoch %d: %w", newEpoch, err,
		)
	}
	if len(refunds) == 0 {
		return nil
	}
	if eraID >= eras.DijkstraEraDesc.Id {
		if err := e.refundActiveRewardAccounts(
			txn, refunds, newEpoch, boundarySlot,
		); err != nil {
			return fmt.Errorf("resolve retiring pool reward accounts: %w", err)
		}
	}
	for _, refund := range refunds {
		deposit := uint64(refund.DepositHeld)
		// The reward account on a pool registration is the 28-byte stake
		// credential hash, the same form AddAccountReward looks up.
		credited, err := governance.CreditRegisteredRewardAccountAfterSnapshot(
			ctx,
			e.ledgerDB(),
			txn,
			refund.RewardAccountCredentialTag,
			refund.RewardAccount,
			deposit,
			boundarySlot,
			// The reaped pool's key hash is the per-event credit
			// discriminator: distinct pools refunding the same reward
			// account in one epoch stay separate rows, and re-applying the
			// boundary re-derives the same refund idempotently.
			refund.PoolKeyHash,
		)
		if err != nil {
			return fmt.Errorf(
				"refund pool %x deposit: %w",
				refund.PoolKeyHash, err,
			)
		}
		if !credited {
			if err := governance.AddUnclaimedToTreasury(
				e.ledgerDB(),
				txn,
				deposit,
				boundarySlot,
			); err != nil {
				return fmt.Errorf(
					"return unclaimed pool %x deposit to treasury: %w",
					refund.PoolKeyHash, err,
				)
			}
		}
		// The delegation half of POOLREAP. cardano-ledger domain-restricts
		// the delegation map by the reaped pools, so no account is left
		// delegated to a pool that no longer exists. Deriving the active pool
		// set from certificates hides the omission while the pool stays gone,
		// and surfaces it the moment the same pool re-registers: the stale
		// rows rejoin the pool distribution, the node's total active stake
		// exceeds the network's, and every other pool's VRF leader threshold
		// comes out too small.
		if err := e.ledgerDB().ClearDelegationsToRetiredPool(
			refund.PoolKeyHash,
			boundarySlot,
			txn,
		); err != nil {
			return fmt.Errorf(
				"clear delegations to retired pool %x: %w",
				refund.PoolKeyHash, err,
			)
		}
		e.config.Logger.Debug(
			"applied pool retirement deposit refund",
			"pool", hex.EncodeToString(refund.PoolKeyHash),
			"epoch", newEpoch,
			"deposit", deposit,
			"credited_reward_account", credited,
			"component", "ledger",
		)
	}
	if eraID >= eras.DijkstraEraDesc.Id {
		// Dijkstra POOLREAP also removes the retiring pools from the stake
		// pool votes of every proposal (Dijkstra/Rules/PoolReap.hs). RATIFY
		// at this boundary still evaluates proposals active in the ended
		// epoch, so that epoch selects them, as governance.ProcessEpoch does.
		// The votes are soft-deleted at the boundary slot, so a rollback below
		// it restores them. Earlier eras keep them: Shelley POOLREAP leaves
		// proposals untouched.
		retired := make([][]byte, len(refunds))
		for i, refund := range refunds {
			retired[i] = refund.PoolKeyHash
		}
		if _, err := e.ledgerDB().DeleteGovernanceVotesForPools(
			ctx, retired, newEpoch-1, boundarySlot, txn,
		); err != nil {
			return fmt.Errorf("delete votes of retired pools: %w", err)
		}
	}
	return nil
}

// refundActiveRewardAccounts points each refund at the reward account of the
// pool's registration in effect in the epoch that ends at boundarySlot, which
// a re-registration submitted during that epoch does not change.
//
// A retiring pool always has one. Its latest registration precedes the
// boundary, so it is in the window or before it; an earlier retirement that
// already took effect hides the ones before it, but then the pool could only
// retire again after registering in the window. A missing registration is
// therefore corrupt state, and the deposit is not sent to a guessed account.
func (e *Engine) refundActiveRewardAccounts(
	txn ledgerdb.Txn,
	refunds []models.PoolRetirementRefund,
	newEpoch uint64,
	boundarySlot uint64,
) error {
	if newEpoch == 0 || boundarySlot == 0 {
		return fmt.Errorf(
			"no epoch ends at the boundary into epoch %d at slot %d",
			newEpoch, boundarySlot,
		)
	}
	endedEpoch, err := e.ledgerDB().GetEpoch(newEpoch-1, txn)
	if err != nil {
		return fmt.Errorf("get ended epoch %d: %w", newEpoch-1, err)
	}
	if endedEpoch == nil {
		return fmt.Errorf("ended epoch %d not found", newEpoch-1)
	}
	poolKeys := make([]lcommon.PoolKeyHash, 0, len(refunds))
	for _, refund := range refunds {
		poolKey, err := lcommon.NewBlake2b224Checked(refund.PoolKeyHash)
		if err != nil {
			return fmt.Errorf("retiring pool key hash: %w", err)
		}
		poolKeys = append(poolKeys, lcommon.PoolKeyHash(poolKey))
	}
	registrationStartSlot, registrationEpoch := snapshot.PoolRegistrationSnapshotWindow(
		event.EpochTransitionEvent{
			PreviousEpoch: newEpoch - 1,
			NewEpoch:      newEpoch,
			BoundarySlot:  boundarySlot,
			SnapshotSlot:  boundarySlot - 1,
		},
		endedEpoch.StartSlot,
	)
	registrations, err := e.ledgerDB().GetPoolRegistrationsEffectiveForEpoch(
		poolKeys,
		registrationStartSlot,
		registrationEpoch,
		boundarySlot-1,
		txn,
	)
	if err != nil {
		return fmt.Errorf("get pool registrations: %w", err)
	}
	active := make(map[string]*models.PoolRegistration, len(registrations))
	for i := range registrations {
		active[string(registrations[i].PoolKeyHash)] = &registrations[i]
	}
	for i := range refunds {
		registration := active[string(refunds[i].PoolKeyHash)]
		if registration == nil {
			return fmt.Errorf(
				"retiring pool %x has no registration in effect in epoch %d",
				refunds[i].PoolKeyHash, newEpoch-1,
			)
		}
		refunds[i].RewardAccount = registration.RewardAccount
		refunds[i].RewardAccountCredentialTag = registration.RewardAccountCredentialTag
	}
	return nil
}
