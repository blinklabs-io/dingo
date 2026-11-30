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

package forging

import (
	"context"

	sdkcardano "github.com/blinklabs-io/dingo/sdk/cardano"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	"github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// forgedBlockPayload wraps a forged block with the exact bytes the forger
// signed. The block's own retained encoding is empty when it was assembled
// rather than decoded, and re-encoding it is not guaranteed to reproduce the
// signed bytes, so the payload never encodes the native value itself.
func forgedBlockPayload(block ledger.Block, blockCbor []byte) sdkchain.Block {
	return sdkchain.NewNativePayload(
		sdkcardano.NewBlock(block).View(),
		block,
		func() ([]byte, error) { return blockCbor, nil },
	)
}

type consensusLeaderChecker struct {
	role sdkchain.Consensus
}

func (c consensusLeaderChecker) ShouldProduceBlock(slot uint64) bool {
	return c.role.ShouldProduceBlock(slot)
}

func (c consensusLeaderChecker) NextLeaderSlot(fromSlot uint64) (uint64, bool) {
	return c.role.NextLeaderSlot(fromSlot)
}

// ObserveSlot forwards to a role that observes slots, so wrapping a role keeps
// the missed-leader-slot accounting a bare LeaderChecker would receive.
func (c consensusLeaderChecker) ObserveSlot(slot uint64) {
	if observer, ok := c.role.(SlotObserver); ok {
		observer.ObserveSlot(slot)
	}
}

type consensusBlockValidator struct {
	role sdkchain.Consensus
}

func (c consensusBlockValidator) ValidateForgedBlock(
	ctx context.Context,
	block ledger.Block,
	blockCbor []byte,
) error {
	return c.role.ValidateForgedBlock(ctx, forgedBlockPayload(block, blockCbor))
}

type networkBlockBroadcaster struct {
	role sdkchain.Network
}

func (n networkBlockBroadcaster) AddBlock(
	ctx context.Context,
	block ledger.Block,
	blockCbor []byte,
) error {
	return n.role.Broadcast(ctx, forgedBlockPayload(block, blockCbor))
}

// appliedTip returns the ledger-applied tip from one snapshot: from the ledger
// role when one is configured, and otherwise from the slot clock.
func (f *BlockForger) appliedTip() ocommon.Point {
	if f.ledgerRole == nil {
		return f.slotClock.ChainTip()
	}
	tip := f.ledgerRole.Tip()
	return ocommon.Point{Slot: tip.Point.Slot, Hash: tip.Point.Hash}
}
