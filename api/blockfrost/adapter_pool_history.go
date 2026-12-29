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
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"strconv"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// knownPool resolves a pool identifier to its key hash and reports
// models.ErrPoolNotFound for a pool the node has never seen register.
func (a *NodeAdapter) knownPool(
	ctx context.Context,
	poolID string,
) ([]byte, *models.Pool, error) {
	poolKeyHash, err := parsePoolID(poolID)
	if err != nil {
		return nil, nil, err
	}
	txn := a.db().Transaction(ctx, false)
	defer txn.Release()
	pool, err := a.registeredPool(poolKeyHash, txn)
	if err != nil {
		return nil, nil, err
	}
	return poolKeyHash, pool, nil
}

// registeredPool is knownPool in the caller's transaction.
func (a *NodeAdapter) registeredPool(
	poolKeyHash []byte,
	txn *database.Txn,
) (*models.Pool, error) {
	pool, err := a.db().Metadata().GetPool(
		lcommon.PoolKeyHash(poolKeyHash), true, txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf("get pool %x: %w", poolKeyHash, err)
	}
	if pool == nil {
		return nil, fmt.Errorf(
			"pool %x: %w", poolKeyHash, models.ErrPoolNotFound,
		)
	}
	return pool, nil
}

// PoolsRetired returns the pools whose retirement has taken effect.
func (a *NodeAdapter) PoolsRetired(
	ctx context.Context,
	params PaginationParams,
) ([]PoolRetiringInfo, int, error) {
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	current, err := a.currentEpochNumberAt(txn)
	if err != nil {
		return nil, 0, err
	}
	offset, ok := paginationOffset(params)
	if !ok {
		return []PoolRetiringInfo{}, 0, nil
	}
	rows, total, err := db.Metadata().GetRetiredPoolsPage(
		current, params.Count, offset,
		params.Order == PaginationOrderDesc, txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get retired pools: %w", err)
	}
	ret := make([]PoolRetiringInfo, 0, len(rows))
	for _, row := range rows {
		poolID, err := poolIDString(row.PoolKeyHash)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, PoolRetiringInfo{PoolID: poolID, Epoch: row.Epoch})
	}
	return ret, total, nil
}

// PoolHistory returns a pool's per-epoch stake, size, blocks and rewards.
// The snapshot labelled E is the distribution active in epoch E+1, so a row
// reports epoch E+1 and only snapshots whose epoch has begun are listed.
func (a *NodeAdapter) PoolHistory(
	ctx context.Context,
	poolID string,
	params PaginationParams,
) ([]PoolHistoryInfo, int, error) {
	poolKeyHash, _, err := a.knownPool(ctx, poolID)
	if err != nil {
		return nil, 0, err
	}
	current, err := a.currentEpochNumber()
	if err != nil {
		return nil, 0, err
	}
	offset, ok := paginationOffset(params)
	if !ok {
		return []PoolHistoryInfo{}, 0, nil
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	rows, total, err := db.Metadata().GetPoolHistory(
		poolKeyHash, current, params.Count, offset, params.Order,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get pool history: %w", err)
	}
	ret := make([]PoolHistoryInfo, 0, len(rows))
	for _, row := range rows {
		epoch := row.Epoch + 1
		epochRow, err := a.ledgerState.EpochInfo(epoch)
		if err != nil {
			return nil, 0, fmt.Errorf("get epoch %d: %w", epoch, err)
		}
		endSlot := epochRow.StartSlot + uint64(epochRow.LengthInSlots) - 1
		counts, total, err := db.Metadata().CountPoolBlocksInSlotRange(
			[]lcommon.PoolKeyHash{lcommon.PoolKeyHash(poolKeyHash)},
			epochRow.StartSlot, endSlot, txn.Metadata(),
		)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"count pool blocks in epoch %d: %w",
				epoch,
				err,
			)
		}
		// Blocks at or below a bootstrap anchor are not observed; they come
		// from the snapshot's imported counts, or are unknown.
		counts, _, known, err := database.MergeImportedPoolBlockCounts(
			db.Metadata(), txn.Metadata(), epoch, epochRow.StartSlot,
			counts, total,
		)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"merge imported pool blocks in epoch %d: %w",
				epoch,
				err,
			)
		}
		if !known {
			return nil, 0, fmt.Errorf(
				"blocks of epoch %d: %w", epoch, ErrHistoryNotRetained,
			)
		}
		if !row.TotalActiveStakeKnown {
			return nil, 0, fmt.Errorf(
				"active stake of epoch %d: %w", epoch, ErrHistoryNotRetained,
			)
		}
		var rewards, fees uint64
		if row.RewardsCalculated {
			if row.PoolMargin == nil {
				return nil, 0, fmt.Errorf(
					"pool parameters of epoch %d rewards: %w",
					epoch, ErrHistoryNotRetained,
				)
			}
			rewards = row.Rewards
			fees = poolOperatorFees(rewards, row.PoolCost, row.PoolMargin)
		}
		activeSize := 0.0
		if row.TotalActiveStake > 0 {
			activeSize = stakeRatio(row.Stake, 1, row.TotalActiveStake)
		}
		delegators, err := a.poolEpochDelegators(
			txn, row.Epoch, epoch, poolKeyHash, row.DelegatorCount,
		)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, PoolHistoryInfo{
			Epoch:           epoch,
			Blocks:          saturatingInt(counts[string(poolKeyHash)]),
			ActiveStake:     strconv.FormatUint(row.Stake, 10),
			ActiveSize:      activeSize,
			DelegatorsCount: delegators,
			Rewards:         strconv.FormatUint(rewards, 10),
			Fees:            strconv.FormatUint(fees, 10),
		})
	}
	return ret, total, nil
}

// poolEpochDelegators counts a pool's delegators in the distribution with
// snapshot label, active in epoch, as Blockfrost does: the registered
// delegations holding stake, the rows /epochs/{epoch}/stakes/{pool_id} lists.
// snapshotCount, the snapshot's own count, also covers delegators holding
// nothing, which the ledger needs to keep such a pool at zero stake, so it
// only shows whether there is anything to count.
func (a *NodeAdapter) poolEpochDelegators(
	txn *database.Txn,
	label uint64,
	epoch uint64,
	poolKeyHash []byte,
	snapshotCount uint64,
) (uint64, error) {
	if snapshotCount == 0 {
		return 0, nil
	}
	incomplete, err := a.rewardStakeInputsIncomplete(txn, label, label+1)
	if err != nil {
		return 0, fmt.Errorf("check epoch %d stakes: %w", epoch, err)
	}
	if incomplete {
		return 0, fmt.Errorf(
			"stake distribution of epoch %d: %w", epoch, ErrHistoryNotRetained,
		)
	}
	meta := a.db().Metadata()
	// An offset past every row returns the count without reading a page.
	_, total, err := meta.GetEpochStakes(
		label, poolKeyHash, 1, math.MaxInt, txn.Metadata(),
	)
	if err != nil {
		return 0, fmt.Errorf("count epoch %d delegators: %w", epoch, err)
	}
	if total > 0 {
		return uint64(total), nil
	}
	if err := a.checkStakeHistoryRetained(
		meta, label, epoch, txn.Metadata(),
	); err != nil {
		return 0, err
	}
	return 0, nil
}

// poolOperatorFees is the operator's share of a pool's epoch rewards as
// Blockfrost reports it: the fixed cost plus the margin of the remainder,
// rounded down, and never more than the rewards themselves. It differs from
// the ledger leader reward, which also pays the owners' member share.
func poolOperatorFees(rewards, cost uint64, margin *big.Rat) uint64 {
	if rewards <= cost {
		return rewards
	}
	share := new(big.Rat).Mul(new(big.Rat).SetUint64(rewards-cost), margin)
	// share is non-negative, so truncating division is the floor.
	extra := new(big.Int).Quo(share.Num(), share.Denom())
	if !extra.IsUint64() || extra.Uint64() > rewards-cost {
		return rewards
	}
	return cost + extra.Uint64()
}

// PoolRelays returns the relays of the pool's latest registration.
func (a *NodeAdapter) PoolRelays(
	ctx context.Context,
	poolID string,
) ([]PoolRelayInfo, error) {
	_, pool, err := a.knownPool(ctx, poolID)
	if err != nil {
		return nil, err
	}
	ret := []PoolRelayInfo{}
	if len(pool.Registration) == 0 {
		return ret, nil
	}
	for _, relay := range pool.Registration[0].Relays {
		info := PoolRelayInfo{Port: int(relay.Port)}
		if relay.Ipv4 != nil {
			info.IPv4 = relay.Ipv4.String()
		}
		if relay.Ipv6 != nil {
			info.IPv6 = relay.Ipv6.String()
		}
		if relay.Hostname != "" {
			// A multi-host relay names an SRV record and carries no port; a
			// row stored before relay types were recorded is told apart by
			// that missing port.
			srv := relay.Port == 0
			if relay.Type != nil {
				srv = *relay.Type == lcommon.PoolRelayTypeMultiHostName
			}
			if srv {
				info.DNSSrv = relay.Hostname
			} else {
				info.DNS = relay.Hostname
			}
		}
		ret = append(ret, info)
	}
	return ret, nil
}

// PoolDelegators returns the registered delegators of a pool.
func (a *NodeAdapter) PoolDelegators(
	ctx context.Context,
	poolID string,
	params PaginationParams,
) ([]PoolDelegatorInfo, int, error) {
	poolKeyHash, _, err := a.knownPool(ctx, poolID)
	if err != nil {
		return nil, 0, err
	}
	offset, ok := paginationOffset(params)
	if !ok {
		return []PoolDelegatorInfo{}, 0, nil
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	rows, total, err := db.Metadata().GetPoolDelegators(
		poolKeyHash, params.Count, offset, params.Order, txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get pool delegators: %w", err)
	}
	ret := make([]PoolDelegatorInfo, 0, len(rows))
	for _, row := range rows {
		address, err := a.stakeAddressFromTag(row.CredentialTag, row.StakingKey)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, PoolDelegatorInfo{
			Address:   address,
			LiveStake: strconv.FormatUint(row.Stake, 10),
		})
	}
	return ret, total, nil
}

// PoolBlocks returns the hashes of the blocks a pool minted.
func (a *NodeAdapter) PoolBlocks(
	ctx context.Context,
	poolID string,
	params PaginationParams,
) ([]string, int, error) {
	poolKeyHash, _, err := a.knownPool(ctx, poolID)
	if err != nil {
		return nil, 0, err
	}
	offset, ok := paginationOffset(params)
	if !ok {
		return []string{}, 0, nil
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	tip, err := a.dataTip()
	if err != nil {
		return nil, 0, err
	}
	if err := checkPoolBlockHistoryRetained(
		db, txn, 0, tip.Point.Slot,
	); err != nil {
		return nil, 0, fmt.Errorf("pool blocks: %w", err)
	}
	hashes, total, err := db.Metadata().GetPoolBlockHashesInSlotRange(
		poolKeyHash, 0, noSlotUpperBound, params.Count, offset, params.Order,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get pool blocks: %w", err)
	}
	return hexHashes(hashes), total, nil
}

// PoolUpdates returns a pool's registration and retirement certificates.
func (a *NodeAdapter) PoolUpdates(
	ctx context.Context,
	poolID string,
	params PaginationParams,
) ([]PoolUpdateInfo, int, error) {
	poolKeyHash, _, err := a.knownPool(ctx, poolID)
	if err != nil {
		return nil, 0, err
	}
	offset, ok := paginationOffset(params)
	if !ok {
		return []PoolUpdateInfo{}, 0, nil
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	events, total, err := db.Metadata().GetPoolCertificateEvents(
		poolKeyHash, params.Count, offset, params.Order, txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get pool updates: %w", err)
	}
	ret := make([]PoolUpdateInfo, 0, len(events))
	for _, event := range events {
		ret = append(ret, PoolUpdateInfo{
			TxHash:    hex.EncodeToString(event.TxHash),
			CertIndex: int(event.CertIndex),
			Action:    event.Action,
		})
	}
	return ret, total, nil
}
