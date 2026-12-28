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
	// prior is the applied tip readers saw before the switch, the tip
	// VisibleTip reports until the hold ends, and priorConsensus the state
	// published with it.
	prior          ochainsync.Tip
	priorConsensus *consensusSnapshot
	// targetSlot is the slot of the fork's last block. Once rewound is set,
	// the hold ends when the ledger publishes a tip at or past it.
	targetSlot uint64
	// rewound is set once the rewind to the ancestor has committed. Before
	// it, the ledger can republish the prior tip, whose slot a fork of equal
	// or shorter slot span already reaches.
	rewound bool
	// done is closed when the hold ends.
	done  chan struct{}
	timer *time.Timer
}

// chainSwitch spans a fork switch from before it rewinds the primary chain to
// the fork's ancestor until it has put the fork's blocks on the chain, or
// failed to. Unlike a forkSwitchHold it is taken whatever the applied tip, so
// a chain follower never reports the ancestor as the chain's tip.
type chainSwitch struct {
	// done is closed when the switch ends.
	done chan struct{}
}

// beginChainSwitch marks a fork switch as about to rewind the primary chain.
// It must be called before the chain rollback commits, and the switch ended
// with endChainSwitch on every way out.
func (ls *LedgerState) beginChainSwitch() *chainSwitch {
	sw := &chainSwitch{done: make(chan struct{})}
	ls.forkSwitchMu.Lock()
	defer ls.forkSwitchMu.Unlock()
	if previous := ls.chainSwitch; previous != nil {
		close(previous.done)
	}
	ls.chainSwitch = sw
	ls.chainSwitchSeq.Add(1)
	return sw
}

// endChainSwitch ends sw if it is still the active switch. A nil sw ends
// nothing.
func (ls *LedgerState) endChainSwitch(sw *chainSwitch) {
	if sw == nil {
		return
	}
	ls.forkSwitchMu.Lock()
	defer ls.forkSwitchMu.Unlock()
	if ls.chainSwitch != sw {
		return
	}
	ls.chainSwitch = nil
	ls.chainSwitchSeq.Add(1)
	close(sw.done)
}

// beginForkSwitchHold holds local readers until the ledger, rewound to the
// ancestor, publishes a tip at or past targetSlot, the switch ends the hold
// itself, or forkSwitchHoldMax passes. It must be called once the chain
// rollback is accepted and before the ledger rewind commits. A hold still
// active is replaced, keeping the tip it shows readers. Without one, it
// returns nil, holding nothing, when the applied tip is not past
// ancestorSlot: the rewind then does not move the ledger back, and readers
// already see no more than the ancestor.
func (ls *LedgerState) beginForkSwitchHold(
	ancestorSlot uint64,
	targetSlot uint64,
) *forkSwitchHold {
	consensus, tip := ls.loadConsensusAndTipSnapshots()
	maxHold := ls.forkSwitchHoldMax
	if maxHold <= 0 {
		maxHold = forkSwitchHoldMax
	}
	ls.forkSwitchMu.Lock()
	hold := &forkSwitchHold{
		targetSlot: targetSlot,
		done:       make(chan struct{}),
	}
	if previous := ls.forkSwitch; previous != nil {
		hold.prior = previous.prior
		hold.priorConsensus = previous.priorConsensus
	} else if tip != nil && tip.currentTip.Point.Slot > ancestorSlot {
		hold.prior = cloneTip(tip.currentTip)
		hold.priorConsensus = consensus
	} else {
		ls.forkSwitchMu.Unlock()
		return nil
	}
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

// forkSwitchRewound records that the switch held by hold has committed its
// rewind to the fork's ancestor, so a tip at the fork's slot is now the fork's.
func (ls *LedgerState) forkSwitchRewound(hold *forkSwitchHold) {
	if hold == nil {
		return
	}
	ls.forkSwitchMu.Lock()
	defer ls.forkSwitchMu.Unlock()
	hold.rewound = true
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

// endAnyForkSwitchHold ends whichever hold is active. A rollback that is not a
// fork switch calls it once the chain rollback is accepted: the switch it
// supersedes may never reach its target.
func (ls *LedgerState) endAnyForkSwitchHold() {
	ls.forkSwitchMu.Lock()
	ended := ls.endForkSwitchHoldLocked(nil)
	ls.forkSwitchMu.Unlock()
	if ended {
		ls.notifyTxValidationSettled()
	}
}

// endForkSwitchHoldAt ends the active hold once its rewind has committed and
// tip reaches its target. The publisher calls it after storing tip and before
// notifying waiters, so a woken waiter finds the hold over.
func (ls *LedgerState) endForkSwitchHoldAt(tip ochainsync.Tip) {
	ls.forkSwitchMu.Lock()
	defer ls.forkSwitchMu.Unlock()
	if hold := ls.forkSwitch; hold != nil && hold.rewound &&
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
	close(active.done)
	return true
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
	for {
		hold, seq := ls.activeForkSwitchHold()
		if hold != nil {
			return cloneTip(hold.prior)
		}
		// The tip is read outside forkSwitchMu, which the publisher takes
		// under the ledger lock. A switch that began meanwhile may have
		// published its ancestor, so the read stands only if none did.
		tip := ls.Tip()
		if !ls.forkSwitchSince(seq) {
			return tip
		}
	}
}

// SettledTip returns the applied tip once no fork switch holds readers, so it
// is never a switch's ancestor. Unlike VisibleTip, it names a block on the
// chain. It returns ctx's error if ctx ends first.
func (ls *LedgerState) SettledTip(ctx context.Context) (ochainsync.Tip, error) {
	for {
		seq, err := ls.awaitForkSwitch(ctx)
		if err != nil {
			return ochainsync.Tip{}, err
		}
		tip := ls.Tip()
		if !ls.forkSwitchSince(seq) {
			return tip, nil
		}
	}
}

// visibleReportingState returns the consensus state and applied tip local
// readers are shown: during a fork switch, the pair published before it.
func (ls *LedgerState) visibleReportingState() (
	*consensusSnapshot,
	ochainsync.Tip,
) {
	for {
		hold, seq := ls.activeForkSwitchHold()
		if hold != nil && hold.priorConsensus != nil {
			return hold.priorConsensus, cloneTip(hold.prior)
		}
		consensus, tip := ls.loadStateSnapshots()
		if !ls.forkSwitchSince(seq) {
			return consensus, cloneTip(tip.currentTip)
		}
	}
}

// ForkSwitchPrimaryChainTip returns the primary chain's tip once no fork
// switch is between rewinding the chain to the fork's ancestor and putting the
// fork's blocks on it, so the tip is never that ancestor. It returns ctx's
// error if ctx ends first.
func (ls *LedgerState) ForkSwitchPrimaryChainTip(
	ctx context.Context,
) (ochainsync.Tip, error) {
	for {
		ls.forkSwitchMu.Lock()
		sw := ls.chainSwitch
		seq := ls.chainSwitchSeq.Load()
		ls.forkSwitchMu.Unlock()
		if sw != nil {
			select {
			case <-sw.done:
				continue
			case <-ctx.Done():
				return ochainsync.Tip{}, ctx.Err()
			}
		}
		// A switch begins before rewinding the chain, so a tip read while
		// the sequence stands is not a later switch's ancestor.
		tip := ls.PrimaryChainTip()
		if ls.chainSwitchSeq.Load() == seq {
			return tip, nil
		}
	}
}
