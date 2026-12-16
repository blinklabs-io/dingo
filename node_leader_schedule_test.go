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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/ledger/leader"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPersistedLeaderSchedulesUnavailable(t *testing.T) {
	t.Parallel()

	relay := &Node{config: NewConfig()}
	_, err := relay.PersistedLeaderSchedules(nil)
	require.ErrorIs(t, err, ErrLeaderScheduleUnavailable)

	// A block producer whose scheduler has not started yet.
	producer := &Node{config: NewConfig(WithBlockProducer(true))}
	_, err = producer.PersistedLeaderSchedules(nil)
	require.ErrorIs(t, err, ErrLeaderScheduleUnavailable)
}

func TestPersistedLeaderSchedulesReadsEveryLocalPool(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)

	n := &Node{config: NewConfig(WithBlockProducer(true)), db: db}
	n.setLeaderElection(&restoreCountingScheduler{})
	// Empty credentials carry the zero pool ID, which is the primary pool
	// here.
	n.blockProducerCreds.Store(&forging.PoolCredentials{})
	var primary, second, third lcommon.PoolKeyHash
	for i := range second {
		second[i] = 2
		third[i] = 3
	}
	n.multiPool.producers = []*poolProducer{
		{index: 1, poolID: lcommon.PoolId(second).String()},
		{index: 2, poolID: lcommon.PoolId(third).String()},
	}

	store := leader.NewChainStateScheduleStore(db)
	for _, schedule := range []*leader.Schedule{
		scheduleWithSlots(7, primary, 100, 105),
		scheduleWithSlots(7, third),
		scheduleWithSlots(8, second, 200),
	} {
		require.NoError(t, store.SaveSchedule(schedule))
	}

	epoch := uint64(7)
	records, err := n.PersistedLeaderSchedules(&epoch)
	require.NoError(t, err)
	require.Len(t, records, 2)
	got := decodeScheduleRecords(t, records)
	assert.Equal(
		t,
		"00000000000000000000000000000000000000000000000000000000",
		got[0].PoolID,
	)
	assert.Equal(t, []uint64{100, 105}, got[0].LeaderSlots)
	assert.Equal(
		t,
		"03030303030303030303030303030303030303030303030303030303",
		got[1].PoolID,
	)
	assert.NotNil(t, got[1].LeaderSlots)
	assert.Empty(t, got[1].LeaderSlots)

	epoch = 9
	_, err = n.PersistedLeaderSchedules(&epoch)
	require.ErrorIs(t, err, ErrLeaderScheduleNotFound)

	// The current epoch comes from the started ledger, which this node
	// does not have.
	_, err = n.PersistedLeaderSchedules(nil)
	require.ErrorIs(t, err, ErrLeaderScheduleUnavailable)
}

type persistedScheduleRecord struct {
	Epoch       uint64   `json:"epoch"`
	PoolID      string   `json:"pool_id"`
	LeaderSlots []uint64 `json:"leader_slots"`
}

func decodeScheduleRecords(
	t *testing.T,
	records []json.RawMessage,
) []persistedScheduleRecord {
	t.Helper()
	out := make([]persistedScheduleRecord, 0, len(records))
	for _, raw := range records {
		var record persistedScheduleRecord
		require.NoError(t, json.Unmarshal(raw, &record))
		out = append(out, record)
	}
	return out
}

func scheduleWithSlots(
	epoch uint64,
	pool lcommon.PoolKeyHash,
	slots ...uint64,
) *leader.Schedule {
	schedule := leader.NewSchedule(epoch, pool, 10, 100, []byte{0x01})
	for _, slot := range slots {
		schedule.AddLeaderSlot(slot)
	}
	return schedule
}
