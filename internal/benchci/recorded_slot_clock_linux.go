//go:build linux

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

package benchci

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// RecordedSlotClock binds queried calendar geometry to the acquired chain
// point, daemon generation, epoch/era and source journal record. It remains
// separate from measured absolute UTC synchronization quality.
type RecordedSlotClock struct {
	ReferenceSource          string            `json:"reference_source"`
	ReferenceJournalSequence uint64            `json:"reference_journal_sequence"`
	Source                   string            `json:"source"`
	Generation               uint64            `json:"generation"`
	JournalSequence          uint64            `json:"journal_sequence"`
	Phase                    string            `json:"phase"`
	Point                    pcommon.Point     `json:"point"`
	Epoch                    uint64            `json:"epoch,string"`
	Era                      uint64            `json:"era"`
	Schedule                 SlotClockSchedule `json:"schedule"`
}

func (n *resourceNodeCapture) observeSlotClock(row experiment.Record) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(row.Data, &fields); err != nil {
		return err
	}
	if _, present := fields["slot_clock"]; !present {
		return nil
	}
	if err := requiredResourceFields(row.Data, "point", "epoch", "era", "slot_clock"); err != nil {
		return err
	}
	var data struct {
		Point pcommon.Point              `json:"point"`
		Epoch uint64                     `json:"epoch"`
		Era   uint64                     `json:"era"`
		Clock experiment.LedgerClockWire `json:"slot_clock"`
	}
	if err := json.Unmarshal(row.Data, &data); err != nil {
		return err
	}
	if n.result.Identity.PID == 0 || row.Session != n.plan.Process.Generation ||
		len(data.Point.Hash) != 32 &&
			(len(data.Point.Hash) != 0 || data.Point.Slot != 0) {
		return errors.New(
			"slot clock lacks its acquired point or declared daemon generation",
		)
	}
	if row.Kind == "epoch.clock_horizon" && !n.plan.Endpoint.IsReference {
		return errors.New("independent clock horizon has no reference node")
	}
	if row.Kind == "epoch.baseline" {
		for _, previous := range n.result.SlotClocks {
			if previous.Phase == row.Kind {
				return errors.New("duplicate baseline ledger clock")
			}
		}
	}
	schedule, err := DecodeSlotClock(data.Clock)
	if err != nil {
		return err
	}
	boundary, err := schedule.SlotStart(data.Point.Slot)
	if err != nil {
		return err
	}
	if n.plan.Endpoint.IsReference && boundary.SummaryIndex != data.Era {
		return errors.New("acquired era contradicts its slot-clock history")
	}
	era := schedule.Eras[boundary.SummaryIndex]
	epoch := era.BeginEpoch + (data.Point.Slot-era.BeginSlot)/era.EpochLength
	if epoch != data.Epoch {
		return errors.New("acquired epoch contradicts its slot-clock history")
	}
	if len(n.result.SlotClocks) > 0 &&
		schedule.SystemStartPicoseconds != n.result.SlotClocks[0].Schedule.SystemStartPicoseconds {
		return errors.New(
			"ledger clock system start changed within one daemon generation",
		)
	}
	n.result.SlotClocks = append(
		n.result.SlotClocks,
		RecordedSlotClock{
			Source:          row.Source,
			Generation:      row.Session,
			JournalSequence: row.Sequence,
			Phase:           row.Kind,
			Point:           data.Point,
			Epoch:           data.Epoch,
			Era:             data.Era,
			Schedule:        *schedule,
		},
	)
	return nil
}

// Dingo omits eras with no epoch rows. Native summary position therefore is
// not an era ID. Require the independent reference acquisition at the same
// full point to bind the era label, and compare the entire overlapping native
// calendar geometry rather than inventing omitted zero-duration eras.
func verifyRecordedClockCorrespondence(nodes []NodeResources) error {
	for i := range nodes {
		node := &nodes[i]
		if node.Implementation != "dingo" {
			continue
		}
		for j := range node.SlotClocks {
			clock := &node.SlotClocks[j]
			matched := false
			for _, reference := range nodes {
				if reference.Implementation != "reference" {
					continue
				}
				for _, other := range reference.SlotClocks {
					if clock.Point.Slot != other.Point.Slot ||
						!bytes.Equal(clock.Point.Hash, other.Point.Hash) {
						continue
					}
					if clock.Epoch != other.Epoch || clock.Era != other.Era {
						return errors.New(
							"native and reference acquired era/epoch differ at the same full point",
						)
					}
					if err := matchClockGeometry(clock.Schedule, other.Schedule); err != nil {
						return err
					}
					clock.ReferenceSource, clock.ReferenceJournalSequence = other.Source, other.JournalSequence
					matched = true
				}
			}
			if !matched {
				return fmt.Errorf(
					"native clock %s/%d lacks an independent reference acquisition at its full point",
					clock.Source,
					clock.JournalSequence,
				)
			}
		}
	}
	return nil
}

func matchClockGeometry(native, reference SlotClockSchedule) error {
	if native.SystemStartPicoseconds != reference.SystemStartPicoseconds {
		return errors.New("native and reference clock system starts differ")
	}
	for _, era := range native.Eras {
		if era.EndSlot != nil && *era.EndSlot == era.BeginSlot {
			continue
		}
		slots := []uint64{era.BeginSlot}
		if era.EndSlot != nil {
			slots = append(slots, *era.EndSlot-1)
		}
		for _, other := range reference.Eras {
			if other.BeginSlot > era.BeginSlot &&
				(era.EndSlot == nil || other.BeginSlot < *era.EndSlot) {
				slots = append(slots, other.BeginSlot-1, other.BeginSlot)
			}
		}
		for _, slot := range slots {
			a, err := native.SlotStart(slot)
			if err != nil {
				return err
			}
			b, err := reference.SlotStart(slot)
			if err != nil {
				return errors.New(
					"native clock extends beyond the independent reference horizon",
				)
			}
			nativeEra, referenceEra := native.Eras[a.SummaryIndex], reference.Eras[b.SummaryIndex]
			nativeEpoch := nativeEra.BeginEpoch + (slot-nativeEra.BeginSlot)/nativeEra.EpochLength
			referenceEpoch := referenceEra.BeginEpoch + (slot-referenceEra.BeginSlot)/referenceEra.EpochLength
			if nativeEpoch != referenceEpoch || !a.Earliest.Equal(b.Earliest) ||
				!a.Latest.Equal(b.Latest) ||
				native.Eras[a.SummaryIndex].SlotLengthMS != reference.Eras[b.SummaryIndex].SlotLengthMS ||
				native.Eras[a.SummaryIndex].EpochLength != reference.Eras[b.SummaryIndex].EpochLength {
				return errors.New(
					"native and reference era clock geometry differ",
				)
			}
		}
		if era.EndSlot == nil {
			last := reference.Eras[len(reference.Eras)-1]
			if last.EndSlot != nil {
				return errors.New(
					"unbounded native clock has a finite reference horizon",
				)
			}
		}
	}
	return nil
}
