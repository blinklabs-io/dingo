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

package leader

import (
	"fmt"
	"testing"

	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockSyncStateStore struct {
	values map[string]string
	getErr error
	setErr error
}

func newMockSyncStateStore() *mockSyncStateStore {
	return &mockSyncStateStore{
		values: make(map[string]string),
	}
}

func (m *mockSyncStateStore) ChainStateValue(key string) (string, error) {
	if m.getErr != nil {
		return "", m.getErr
	}
	return m.values[key], nil
}

func (m *mockSyncStateStore) SetChainStateSynced(key, value string) error {
	if m.setErr != nil {
		return m.setErr
	}
	m.values[key] = value
	return nil
}

func TestSyncStateScheduleStoreRoundTrip(t *testing.T) {
	t.Parallel()
	poolId := lcommon.PoolKeyHash{}
	copy(poolId[:], []byte("testpool1234567890123"))

	backingStore := newMockSyncStateStore()
	store := NewChainStateScheduleStore(backingStore)

	schedule := NewSchedule(42, poolId, 1000, 10000, electionTestNonce)
	schedule.AddLeaderSlot(420)
	schedule.AddLeaderSlot(424)
	schedule.EpochStartSlot = 420
	schedule.EpochSlotCount = 10
	schedule.EraID = 6
	schedule.DistributionCommitment = []byte("full-distribution")

	err := store.SaveSchedule(schedule)
	require.NoError(t, err)

	loaded, err := store.LoadSchedule(42, poolId)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	assert.Equal(t, ScheduleFormatVersion, loaded.FormatVersion)
	assert.Equal(t, nodeconsensus.PraosIdentity, loaded.ConsensusIdentity)
	assert.Equal(t, schedule.Epoch, loaded.Epoch)
	assert.Equal(t, schedule.PoolId, loaded.PoolId)
	assert.Equal(t, schedule.PoolStake, loaded.PoolStake)
	assert.Equal(t, schedule.TotalStake, loaded.TotalStake)
	assert.Equal(t, schedule.EpochNonce, loaded.EpochNonce)
	assert.Equal(t, schedule.EpochStartSlot, loaded.EpochStartSlot)
	assert.Equal(t, schedule.EpochSlotCount, loaded.EpochSlotCount)
	assert.Equal(t, schedule.EraID, loaded.EraID)
	assert.Equal(t, schedule.DistributionCommitment, loaded.DistributionCommitment)
	assert.Equal(
		t,
		schedule.LeaderSlotsSnapshot(),
		loaded.LeaderSlotsSnapshot(),
	)
}

// TestSyncStateScheduleStoreLoadsZeroFormatVersionFromOldRecord verifies
// the upgrade path: a payload written by a build that predates
// FormatVersion has no "format_version" field. JSON decodes the missing
// field as 0, which validatePersistedSchedule rejects as "version
// mismatch" and forces a recompute on first run after upgrade.
func TestSyncStateScheduleStoreLoadsZeroFormatVersionFromOldRecord(
	t *testing.T,
) {
	t.Parallel()
	poolId := lcommon.PoolKeyHash{}
	copy(poolId[:], []byte("testpool1234567890123"))

	backingStore := newMockSyncStateStore()
	key := chainStateScheduleKey(42, poolId)
	// Hand-rolled legacy payload: no format_version key.
	backingStore.values[key] = `{"epoch":42,"pool_id":"` +
		hexEncode(poolId[:]) + `","pool_stake":1,"total_stake":1,` +
		`"epoch_nonce":"","leader_slots":[1]}`

	store := NewChainStateScheduleStore(backingStore)
	loaded, err := store.LoadSchedule(42, poolId)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	assert.Equal(t, 0, loaded.FormatVersion,
		"missing format_version must decode to 0 so validation rejects it")
	assert.Empty(t, loaded.ConsensusIdentity,
		"an identity the record never carried must not default to Praos")
}

func TestSyncStateScheduleStoreKeepsMissingIdentityOnCurrentFormat(
	t *testing.T,
) {
	t.Parallel()
	poolId := lcommon.PoolKeyHash{}
	copy(poolId[:], []byte("testpool1234567890123"))

	backingStore := newMockSyncStateStore()
	backingStore.values[chainStateScheduleKey(42, poolId)] =
		fmt.Sprintf(
			`{"format_version":%d,"epoch":42,"pool_id":"%s",`+
				`"pool_stake":1,"total_stake":1,"epoch_nonce":"",`+
				`"leader_slots":[1]}`,
			ScheduleFormatVersion,
			hexEncode(poolId[:]),
		)

	loaded, err := NewChainStateScheduleStore(backingStore).
		LoadSchedule(42, poolId)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	assert.Equal(t, ScheduleFormatVersion, loaded.FormatVersion)
	assert.Empty(t, loaded.ConsensusIdentity,
		"the election must see no identity so it recomputes the schedule")
}

// TestSyncStateScheduleStoreSortsUnsortedRecord verifies that a persisted
// payload whose leader_slots are out of order is re-sorted on load, so
// IsLeaderForSlot's binary search stays correct even against a tampered or
// legacy record.
func TestSyncStateScheduleStoreSortsUnsortedRecord(t *testing.T) {
	t.Parallel()
	poolId := lcommon.PoolKeyHash{}
	copy(poolId[:], []byte("testpool1234567890123"))

	backingStore := newMockSyncStateStore()
	key := chainStateScheduleKey(42, poolId)
	backingStore.values[key] = `{"format_version":1,"epoch":42,"pool_id":"` +
		hexEncode(poolId[:]) + `","pool_stake":1,"total_stake":1,` +
		`"epoch_nonce":"","leader_slots":[300,100,200,50]}`

	store := NewChainStateScheduleStore(backingStore)
	loaded, err := store.LoadSchedule(42, poolId)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	assert.Equal(
		t,
		[]uint64{50, 100, 200, 300},
		loaded.LeaderSlotsSnapshot(),
		"persisted leader slots must be sorted ascending on load",
	)
	// Binary search must find every slot regardless of stored order.
	for _, slot := range []uint64{50, 100, 200, 300} {
		assert.True(t, loaded.IsLeaderForSlot(slot))
	}
	assert.False(t, loaded.IsLeaderForSlot(150))
}

func hexEncode(b []byte) string {
	const hexChars = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = hexChars[v>>4]
		out[i*2+1] = hexChars[v&0x0f]
	}
	return string(out)
}

// TestMarshalScheduleRecordMatchesPersistedRecord checks the endpoint form
// is the persisted record, with an empty schedule's leader_slots an array
// where the stored record has null.
func TestMarshalScheduleRecordMatchesPersistedRecord(t *testing.T) {
	t.Parallel()
	poolId := lcommon.PoolKeyHash{}
	copy(poolId[:], []byte("testpool1234567890123"))

	backingStore := newMockSyncStateStore()
	store := NewChainStateScheduleStore(backingStore)

	schedule := NewSchedule(42, poolId, 1000, 10000, electionTestNonce)
	schedule.AddLeaderSlot(420)
	schedule.EpochStartSlot = 420
	schedule.EpochSlotCount = 10
	schedule.EraID = 6
	require.NoError(t, store.SaveSchedule(schedule))

	got, err := MarshalScheduleRecord(schedule)
	require.NoError(t, err)
	assert.JSONEq(
		t,
		backingStore.values[chainStateScheduleKey(42, poolId)],
		string(got),
	)

	empty := NewSchedule(43, poolId, 1000, 10000, electionTestNonce)
	require.NoError(t, store.SaveSchedule(empty))
	assert.Contains(
		t,
		backingStore.values[chainStateScheduleKey(43, poolId)],
		`"leader_slots":null`,
	)
	got, err = MarshalScheduleRecord(empty)
	require.NoError(t, err)
	assert.Contains(t, string(got), `"leader_slots":[]`)

	_, err = MarshalScheduleRecord(nil)
	require.Error(t, err)
}
