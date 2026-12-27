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

package ledger

import (
	"context"
	"time"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// forkSwitchHoldMax bounds how long a fork switch keeps local readers off the
// ledger. A switch whose blocks the ledger never applies then exposes the state
// it reached rather than stalling every reader.
const forkSwitchHoldMax = 3 * time.Second

// forkSwitchHold keeps local readers off the ledger while a fork switch rewinds
// it to the fork's ancestor and applies the fork's blocks. The rewind and the
// application are separate commits, so a reader between them would see the
// ancestor, which the reference node's atomic chain switch never shows.
type forkSwitchHold struct {
	// prior is the applied tip before the rewind, the tip VisibleTip reports
	// until the hold ends.
	prior ochainsync.Tip
	// targetSlot is the slot of the fork's last block. The hold ends when the
	// ledger publishes a tip at or past it.
	targetSlot uint64
	// installed is closed once the fork's blocks are on the primary chain,
	// or the switch failed to put them there.
	installed chan struct{}
	// done is closed when the hold ends.
	done  chan struct{}
	timer *time.Timer
}

// beginForkSwitchHold holds local readers until the ledger publishes a tip at
// or past targetSlot, the switch ends the hold itself, or forkSwitchHoldMax
// passes. It must be called before the rewind commits. It returns nil, holding
// nothing, when the applied tip is not past ancestorSlot: the rewind then does
// not move the ledger back, and readers already see no more than the ancestor.
func (ls *LedgerState) beginForkSwitchHold(
	ancestorSlot uint64,
	targetSlot uint64,
) *forkSwitchHold {
	tip := ls.loadTipSnapshot()
	if tip == nil || tip.currentTip.Point.Slot <= ancestorSlot {
		return nil
	}
	hold := &forkSwitchHold{
		prior:      cloneTip(tip.currentTip),
		targetSlot: targetSlot,
		installed:  make(chan struct{}),
		done:       make(chan struct{}),
	}
	maxHold := ls.forkSwitchHoldMax
	if maxHold <= 0 {
		maxHold = forkSwitchHoldMax
	}
	ls.forkSwitchMu.Lock()
	previous := ls.endForkSwitchHoldLocked(nil)
	ls.forkSwitch = hold
	ls.forkSwitchSeq.Add(1)
	hold.timer = time.AfterFunc(maxHold, func() {
		ls.endForkSwitchHold(hold)
	})
	ls.forkSwitchMu.Unlock()
	if previous {
		ls.notifyTxValidationSettled()
	}
	return hold
}

// forkSwitchInstalled records that the switch held by hold has put the fork's
// blocks on the primary chain, or failed to.
func (ls *LedgerState) forkSwitchInstalled(hold *forkSwitchHold) {
	if hold == nil {
		return
	}
	ls.forkSwitchMu.Lock()
	defer ls.forkSwitchMu.Unlock()
	if ls.forkSwitch == hold {
		closeOnce(hold.installed)
	}
}

// endForkSwitchHold ends hold if it is still active, and wakes the validation
// sessions it kept from committing. A nil hold ends nothing.
func (ls *LedgerState) endForkSwitchHold(hold *forkSwitchHold) {
	if hold == nil {
		return
	}
	ls.forkSwitchMu.Lock()
	ended := ls.endForkSwitchHoldLocked(hold)
	ls.forkSwitchMu.Unlock()
	if ended {
		ls.notifyTxValidationSettled()
	}
}

// endAnyForkSwitchHold ends whichever hold is active. A rollback calls it
// before changing the chain: the switch it supersedes may never reach its
// target.
func (ls *LedgerState) endAnyForkSwitchHold() {
	ls.forkSwitchMu.Lock()
	ended := ls.endForkSwitchHoldLocked(nil)
	ls.forkSwitchMu.Unlock()
	if ended {
		ls.notifyTxValidationSettled()
	}
}

// endForkSwitchHoldAt ends the active hold once tip reaches its target. The
// publisher calls it after storing tip and before notifying waiters, so a
// woken waiter finds the hold over.
func (ls *LedgerState) endForkSwitchHoldAt(tip ochainsync.Tip) {
	ls.forkSwitchMu.Lock()
	defer ls.forkSwitchMu.Unlock()
	if hold := ls.forkSwitch; hold != nil &&
		tip.Point.Slot >= hold.targetSlot {
		ls.endForkSwitchHoldLocked(hold)
	}
}

// endForkSwitchHoldLocked is endForkSwitchHold with forkSwitchMu held. It
// reports whether a hold ended.
func (ls *LedgerState) endForkSwitchHoldLocked(hold *forkSwitchHold) bool {
	active := ls.forkSwitch
	if active == nil || (hold != nil && hold != active) {
		return false
	}
	ls.forkSwitch = nil
	ls.forkSwitchSeq.Add(1)
	if active.timer != nil {
		active.timer.Stop()
	}
	closeOnce(active.installed)
	close(active.done)
	return true
}

func closeOnce(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// activeForkSwitchHold returns the active hold, or nil, and the hold sequence
// it was read at.
func (ls *LedgerState) activeForkSwitchHold() (*forkSwitchHold, uint64) {
	ls.forkSwitchMu.Lock()
	defer ls.forkSwitchMu.Unlock()
	return ls.forkSwitch, ls.forkSwitchSeq.Load()
}

// awaitForkSwitch waits until no fork switch holds readers, and returns the
// hold sequence to pass to forkSwitchSince once the reader's snapshot is open.
func (ls *LedgerState) awaitForkSwitch(ctx context.Context) (uint64, error) {
	for {
		hold, seq := ls.activeForkSwitchHold()
		if hold == nil {
			return seq, nil
		}
		select {
		case <-hold.done:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// forkSwitchSince reports whether a fork switch began or ended after
// awaitForkSwitch returned seq. A snapshot opened in that interval may hold
// the fork's ancestor, so the reader reopens it.
func (ls *LedgerState) forkSwitchSince(seq uint64) bool {
	return ls.forkSwitchSeq.Load() != seq
}

// forkSwitchHeld reports whether a fork switch holds readers.
func (ls *LedgerState) forkSwitchHeld() bool {
	hold, _ := ls.activeForkSwitchHold()
	return hold != nil
}

// VisibleTip returns the applied tip local readers are shown. It is Tip,
// except while a fork switch rewinds the ledger to the fork's ancestor and
// applies the fork's blocks, when it is the tip from before the switch: a
// reader sees the old tip or the new one, never the ancestor between them.
func (ls *LedgerState) VisibleTip() ochainsync.Tip {
	if hold, _ := ls.activeForkSwitchHold(); hold != nil {
		return cloneTip(hold.prior)
	}
	return ls.Tip()
}

// AwaitForkSwitchChain waits until a fork switch in progress has put the
// fork's blocks on the primary chain, which it rewinds to the fork's ancestor
// first. It returns at once when no switch is in progress, and ctx's error if
// ctx ends first.
func (ls *LedgerState) AwaitForkSwitchChain(ctx context.Context) error {
	for {
		hold, _ := ls.activeForkSwitchHold()
		if hold == nil {
			return nil
		}
		select {
		case <-hold.installed:
			return nil
		case <-hold.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
