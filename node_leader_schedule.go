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

package dingo

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/ledger/leader"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ErrLeaderScheduleUnavailable reports that the node cannot serve persisted
// leader schedules: it is not a block producer, its leader scheduler has not
// started, or a lifecycle operation holds its components.
var ErrLeaderScheduleUnavailable = errors.New("leader schedule unavailable")

// ErrLeaderScheduleNotFound reports that no local pool has a persisted leader
// schedule for the requested epoch.
var ErrLeaderScheduleNotFound = errors.New("no persisted leader schedule")

// PersistedLeaderSchedules returns the persisted leader schedule records of
// this node's producer pools for epoch, or for the ledger's current epoch
// when epoch is nil, one per pool that has a record, primary pool first. It
// reads only what the leader scheduler already persisted and never computes
// a schedule.
func (n *Node) PersistedLeaderSchedules(
	epoch *uint64,
) ([]json.RawMessage, error) {
	if !n.config.blockProducer {
		return nil, fmt.Errorf(
			"%w: node is not a block producer",
			ErrLeaderScheduleUnavailable,
		)
	}
	release, err := n.tryLifecycleGates()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLeaderScheduleUnavailable, err)
	}
	ref := n.leaderSchedulerRef.Load()
	db := n.db
	ls := n.wallClockLedger.Load()
	release()
	switch {
	case ref == nil || ref.scheduler == nil:
		return nil, fmt.Errorf(
			"%w: leader scheduler is not running",
			ErrLeaderScheduleUnavailable,
		)
	case db == nil:
		return nil, fmt.Errorf(
			"%w: database is not open",
			ErrLeaderScheduleUnavailable,
		)
	}
	store := leader.NewChainStateScheduleStore(db)
	var targetEpoch uint64
	if epoch != nil {
		targetEpoch = *epoch
	} else {
		if ls == nil {
			return nil, fmt.Errorf(
				"%w: ledger is not started",
				ErrLeaderScheduleUnavailable,
			)
		}
		targetEpoch = ls.CurrentEpoch()
	}
	pools, err := n.localProducerPools()
	if err != nil {
		return nil, err
	}
	records := make([]json.RawMessage, 0, len(pools))
	for _, pool := range pools {
		schedule, err := store.LoadSchedule(targetEpoch, pool)
		if err != nil {
			return nil, err
		}
		if schedule == nil {
			continue
		}
		record, err := leader.MarshalScheduleRecord(schedule)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf(
			"%w for epoch %d",
			ErrLeaderScheduleNotFound,
			targetEpoch,
		)
	}
	return records, nil
}

// localProducerPools lists the pools this node forges for: the primary pool,
// whose credentials the node holds, then the other pools in configuration
// order.
func (n *Node) localProducerPools() ([]lcommon.PoolKeyHash, error) {
	creds := n.blockProducerCreds.Load()
	if creds == nil {
		return nil, fmt.Errorf(
			"%w: block producer credentials are not loaded",
			ErrLeaderScheduleUnavailable,
		)
	}
	primary := creds.GetPoolID()
	pools := []lcommon.PoolKeyHash{lcommon.PoolKeyHash(primary)}
	n.multiPool.mu.Lock()
	defer n.multiPool.mu.Unlock()
	for _, pp := range n.multiPool.producers {
		poolID, err := lcommon.NewPoolIdFromBech32(pp.poolID)
		if err != nil {
			return nil, fmt.Errorf("pool %s: %w", pp.poolID, err)
		}
		pools = append(pools, lcommon.PoolKeyHash(poolID))
	}
	return pools, nil
}
