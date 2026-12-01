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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// SnapshotPoint is the full ledger position captured by the local writer.
type SnapshotPoint struct {
	Slot   uint64 `json:"slot"`
	Number uint64 `json:"number"`
	Hash   string `json:"hash"`
}

// NativeSnapshot retains all local attempts, including failure and cancellation.
// Finalized counts only actual durable local completion; upload and catalog
// results cannot change it. Observation retains the source clock for later
// qualified window selection, independently of collector receipt time.
type NativeSnapshot struct {
	Observation experiment.NativeObservation `json:"observation"`
	Trigger     string                       `json:"trigger"`
	Outcome     string                       `json:"outcome"`
	Finalized   bool                         `json:"finalized"`
	DurationNS  int64                        `json:"duration_ns"`
	Point       *SnapshotPoint               `json:"point"`
}

func nativeValue(attrs map[string]json.RawMessage, key string, into any) error {
	if len(attrs[key]) == 0 || bytes.Equal(attrs[key], []byte("null")) {
		return fmt.Errorf("native observation lacks %s", key)
	}
	if err := json.Unmarshal(attrs[key], into); err != nil {
		return fmt.Errorf("native observation attribute %s: %w", key, err)
	}
	return nil
}

func nativeUnsignedValue(
	attrs map[string]json.RawMessage,
	key string,
) (uint64, error) {
	var text string
	if err := nativeValue(attrs, key, &text); err != nil {
		return 0, err
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil || strconv.FormatUint(value, 10) != text {
		return 0, fmt.Errorf("invalid unsigned native value %s", key)
	}
	return value, nil
}

// ReduceNativeSnapshot requires both native timing evidence and the writer's
// explicit local duration. A successful asynchronous request is not a snapshot.
func ReduceNativeSnapshot(
	observation experiment.NativeObservation,
) (NativeSnapshot, error) {
	var result NativeSnapshot
	if observation.Name != "snapshot.local" || observation.Source == "" ||
		observation.Sequence == 0 {
		return result, errors.New("invalid native local snapshot identity")
	}
	attrs := observation.Attributes
	var trigger, outcome string
	var finalized, tipKnown bool
	var reportedDuration int64
	for _, field := range []struct {
		key  string
		into any
	}{
		{"snapshot.trigger", &trigger},
		{"snapshot.outcome", &outcome},
		{"snapshot.finalized", &finalized},
		{"snapshot.tip_known", &tipKnown},
		{"snapshot.duration_ns", &reportedDuration},
	} {
		if err := nativeValue(attrs, field.key, field.into); err != nil {
			return result, err
		}
	}
	if trigger == "" ||
		(outcome != "completed" && outcome != "failed" && outcome != "cancelled") ||
		finalized != (outcome == "completed") {
		return result, errors.New("inconsistent native local snapshot outcome")
	}
	duration, err := observation.Clock.DurationNS()
	if err != nil {
		return result, err
	}
	if reportedDuration < 0 || reportedDuration != duration {
		return result, errors.New(
			"snapshot duration differs from its native interval",
		)
	}
	result = NativeSnapshot{
		Observation: observation,
		Trigger:     trigger,
		Outcome:     outcome,
		Finalized:   finalized,
		DurationNS:  duration,
	}
	if tipKnown {
		var point SnapshotPoint
		point.Slot, err = nativeUnsignedValue(attrs, "snapshot.tip_slot")
		if err != nil {
			return NativeSnapshot{}, err
		}
		point.Number, err = nativeUnsignedValue(
			attrs,
			"snapshot.tip_block_number",
		)
		if err != nil {
			return NativeSnapshot{}, err
		}
		if err = nativeValue(attrs, "snapshot.tip_hash", &point.Hash); err != nil {
			return NativeSnapshot{}, err
		}
		hash, hashErr := hex.DecodeString(point.Hash)
		if hashErr != nil ||
			len(hash) != 32 &&
				(point.Hash != "" || point.Slot != 0 || point.Number != 0) {
			return NativeSnapshot{}, errors.New(
				"invalid full snapshot ledger point",
			)
		}
		result.Point = &point
	} else {
		for _, key := range []string{"snapshot.tip_slot", "snapshot.tip_block_number", "snapshot.tip_hash"} {
			if _, exists := attrs[key]; exists {
				return NativeSnapshot{}, errors.New("unknown snapshot tip contains borrowed point fields")
			}
		}
	}
	return result, nil
}
