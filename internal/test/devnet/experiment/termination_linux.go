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

package experiment

import (
	"errors"
	"math/big"
)

// ChainTermination ends a managed measurement when every eligible node's
// selected chain reaches one absolute slot or block target.
type ChainTermination struct {
	SlotSynced  *uint64 `json:"slot_synced,omitempty"`
	BlockSynced *uint64 `json:"block_synced,omitempty"`
}

// Validate requires exactly one non-zero selected-chain target.
func (t ChainTermination) Validate() error {
	if (t.SlotSynced == nil) == (t.BlockSynced == nil) {
		return errors.New("chain termination requires exactly one slot or block target")
	}
	if t.SlotSynced != nil && *t.SlotSynced == 0 ||
		t.BlockSynced != nil && *t.BlockSynced == 0 {
		return errors.New("chain termination target must be positive")
	}
	return nil
}

// Equal reports whether two declarations select the same condition.
func (t ChainTermination) Equal(other ChainTermination) bool {
	return optionalUint64Equal(t.SlotSynced, other.SlotSynced) &&
		optionalUint64Equal(t.BlockSynced, other.BlockSynced)
}

// ChainTermination resolves and validates the selected-chain lifecycle
// declaration retained from the pinned IO profile.
func (p IOProfileResolution) ChainTermination() (*ChainTermination, error) {
	slotTarget := p.Lifecycle.ShutdownOnSlotSynced
	blockTarget := p.Lifecycle.ShutdownOnBlockSynced
	if slotTarget != nil && blockTarget != nil {
		return nil, errors.New("IO profile declares multiple node shutdown targets")
	}
	switch {
	case slotTarget != nil:
		if p.Genesis.SlotDurationNS <= 0 || *slotTarget == 0 {
			return nil, errors.New("IO profile slot shutdown target is invalid")
		}
		shutdown := new(big.Int).Mul(
			new(big.Int).SetUint64(*slotTarget),
			big.NewInt(p.Genesis.SlotDurationNS),
		)
		if !shutdown.IsInt64() {
			return nil, errors.New("IO profile slot shutdown target is invalid")
		}
		shutdownNS := shutdown.Int64()
		if p.Lifecycle.ShutdownTimeNS == nil ||
			*p.Lifecycle.ShutdownTimeNS != shutdownNS ||
			p.Lifecycle.GeneratorDurationNS > shutdownNS {
			return nil, errors.New(
				"IO profile slot shutdown time contradicts its selected-chain target",
			)
		}
		return &ChainTermination{SlotSynced: slotTarget}, nil
	case blockTarget != nil:
		if *blockTarget == 0 || p.Lifecycle.ShutdownTimeNS != nil {
			return nil, errors.New(
				"IO profile block shutdown target has an invalid wall-clock shutdown time",
			)
		}
		return &ChainTermination{BlockSynced: blockTarget}, nil
	case p.Lifecycle.ShutdownTimeNS != nil:
		return nil, errors.New(
			"IO profile shutdown time lacks a selected-chain target",
		)
	default:
		return nil, nil
	}
}
