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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// chainStateStore is the block store's chain state, where the schedules are
// kept beside the blocks they lead.
type chainStateStore interface {
	ChainStateValue(name string) (string, error)
	SetChainStateSynced(name, value string) error
}

type chainStateScheduleRecord struct {
	FormatVersion          int      `json:"format_version"`
	ConsensusIdentity      string   `json:"consensus_identity,omitempty"`
	Epoch                  uint64   `json:"epoch"`
	PoolID                 string   `json:"pool_id"`
	PoolStake              uint64   `json:"pool_stake"`
	TotalStake             uint64   `json:"total_stake"`
	EpochNonce             string   `json:"epoch_nonce"`
	EpochStartSlot         uint64   `json:"epoch_start_slot"`
	EpochSlotCount         uint64   `json:"epoch_slot_count"`
	EraID                  uint     `json:"era_id"`
	DistributionCommitment string   `json:"distribution_commitment,omitempty"`
	LeaderSlots            []uint64 `json:"leader_slots"`
}

// chainStateScheduleStore persists schedules in the block store's chain state.
type chainStateScheduleStore struct {
	store chainStateStore
}

// NewChainStateScheduleStore creates a ScheduleStore backed by the block
// store's chain state.
func NewChainStateScheduleStore(store chainStateStore) ScheduleStore {
	if store == nil {
		return nil
	}
	return &chainStateScheduleStore{store: store}
}

// LoadSchedule returns a previously persisted leader schedule, if present.
func (s *chainStateScheduleStore) LoadSchedule(
	epoch uint64,
	poolId lcommon.PoolKeyHash,
) (*Schedule, error) {
	if s == nil || s.store == nil {
		return nil, nil
	}
	key := chainStateScheduleKey(epoch, poolId)
	raw, err := s.store.ChainStateValue(key)
	if err != nil {
		return nil, fmt.Errorf("load schedule %q: %w", key, err)
	}
	if raw == "" {
		return nil, nil
	}

	var record chainStateScheduleRecord
	if err := json.Unmarshal([]byte(raw), &record); err != nil {
		return nil, fmt.Errorf("decode schedule %q: %w", key, err)
	}
	if record.Epoch != epoch {
		return nil, fmt.Errorf(
			"schedule %q epoch mismatch: got %d want %d",
			key,
			record.Epoch,
			epoch,
		)
	}
	expectedPoolID := hex.EncodeToString(poolId[:])
	if record.PoolID != expectedPoolID {
		return nil, fmt.Errorf(
			"schedule %q pool mismatch: got %s want %s",
			key,
			record.PoolID,
			expectedPoolID,
		)
	}
	epochNonce, err := hex.DecodeString(record.EpochNonce)
	if err != nil {
		return nil, fmt.Errorf("decode epoch nonce for %q: %w", key, err)
	}
	schedule := NewSchedule(
		record.Epoch,
		poolId,
		record.PoolStake,
		record.TotalStake,
		epochNonce,
	)
	// Assigned even when empty: NewSchedule's Praos default must not stand in
	// for an identity the record never carried, or a current-format record
	// without one would be reused as if Praos had computed it.
	schedule.ConsensusIdentity = record.ConsensusIdentity
	// Carry the persisted format version through so validatePersistedSchedule
	// can reject schedules written by builds with an incompatible compute
	// path (missing field decodes to 0 ≠ ScheduleFormatVersion).
	schedule.FormatVersion = record.FormatVersion
	schedule.EpochStartSlot = record.EpochStartSlot
	schedule.EpochSlotCount = record.EpochSlotCount
	schedule.EraID = record.EraID
	if record.DistributionCommitment != "" {
		schedule.DistributionCommitment, err = hex.DecodeString(
			record.DistributionCommitment,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"decode distribution commitment for %q: %w",
				key,
				err,
			)
		}
	}
	for _, slot := range record.LeaderSlots {
		schedule.AddLeaderSlot(slot)
	}
	// IsLeaderForSlot relies on LeaderSlots being ascending-sorted for its
	// binary search. Persisted records written by CalculateSchedule already
	// satisfy this, but sort defensively so a tampered or legacy unsorted
	// payload can never silently break leader lookups.
	slices.Sort(schedule.LeaderSlots)
	return schedule, nil
}

// SaveSchedule persists a computed leader schedule.
func (s *chainStateScheduleStore) SaveSchedule(schedule *Schedule) error {
	if s == nil || s.store == nil || schedule == nil {
		return nil
	}
	payload, err := json.Marshal(scheduleRecord(schedule))
	if err != nil {
		return fmt.Errorf(
			"encode leader schedule for epoch %d: %w",
			schedule.Epoch,
			err,
		)
	}
	key := chainStateScheduleKey(schedule.Epoch, schedule.PoolId)
	if err := s.store.SetChainStateSynced(key, string(payload)); err != nil {
		return fmt.Errorf("save schedule %q: %w", key, err)
	}
	return nil
}

// MarshalScheduleRecord encodes a schedule in the JSON form SaveSchedule
// persists, except that leader_slots is always an array: a schedule with no
// leader slots is stored as null, which readers of the record should not
// have to special-case.
func MarshalScheduleRecord(schedule *Schedule) (json.RawMessage, error) {
	if schedule == nil {
		return nil, errors.New("nil leader schedule")
	}
	record := scheduleRecord(schedule)
	if record.LeaderSlots == nil {
		record.LeaderSlots = []uint64{}
	}
	return json.Marshal(record)
}

func scheduleRecord(schedule *Schedule) chainStateScheduleRecord {
	return chainStateScheduleRecord{
		FormatVersion:     schedule.FormatVersion,
		ConsensusIdentity: schedule.ConsensusIdentity,
		Epoch:             schedule.Epoch,
		PoolID:            hex.EncodeToString(schedule.PoolId[:]),
		PoolStake:         schedule.PoolStake,
		TotalStake:        schedule.TotalStake,
		EpochNonce:        hex.EncodeToString(schedule.EpochNonce),
		EpochStartSlot:    schedule.EpochStartSlot,
		EpochSlotCount:    schedule.EpochSlotCount,
		EraID:             schedule.EraID,
		DistributionCommitment: hex.EncodeToString(
			schedule.DistributionCommitment,
		),
		LeaderSlots: schedule.LeaderSlotsSnapshot(),
	}
}

func chainStateScheduleKey(
	epoch uint64,
	poolId lcommon.PoolKeyHash,
) string {
	return fmt.Sprintf(
		"%s%s:%d",
		types.LeaderScheduleChainStatePrefix,
		hex.EncodeToString(poolId[:]),
		epoch,
	)
}
