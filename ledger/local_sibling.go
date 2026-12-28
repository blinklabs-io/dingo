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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/internal/tracing"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ErrNotChainTipSibling reports a block offered to AdoptLocalForgedSibling
// that does not in fact compete with the current chain tip: it does not share
// the tip's parent, does not carry the tip's block number, or the chain has no
// resolvable predecessor to fork from. Such a block is never adopted, because
// the rollback that adoption performs is only ever one block deep and only
// ever to the block the two candidates already agree on.
var ErrNotChainTipSibling = errors.New(
	"block does not compete with the current chain tip",
)

func sameChainTip(a, b ochainsync.Tip) bool {
	return a.BlockNumber == b.BlockNumber && pointMatches(a.Point, b.Point)
}

// praosPrefersCandidateSibling reports whether an equal-length candidate beats
// the incumbent tip under the standard Praos rule: higher block number, then
// the reference implementation's opcert-issue-number and VRF tiebreakers when
// they are armed.
//
// It deliberately has no notion of whose block is whose. ComparePraosTips
// answers ChainEqual whenever no reference implementation rule applies -- an
// unarmed tiebreaker, an unresolvable select view, identical VRF -- and
// ChainEqual keeps the incumbent. A locally forged block therefore has to win
// on the same evidence a peer's block would need, and a tie leaves the chain
// exactly where it was.
func praosPrefersCandidateSibling(
	candidateTip, incumbentTip ochainsync.Tip,
	candidateView, incumbentView praos.PraosTiebreakerView,
) bool {
	return praos.ComparePraosTips(
		candidateTip,
		incumbentTip,
		candidateView,
		incumbentView,
	) == praos.ChainABetter
}

func consensusPrefersCandidateSibling(
	provider nodeconsensus.Provider,
	candidateTip, incumbentTip ochainsync.Tip,
	candidateView, incumbentView praos.PraosTiebreakerView,
) bool {
	if provider == nil {
		return praosPrefersCandidateSibling(
			candidateTip,
			incumbentTip,
			candidateView,
			incumbentView,
		)
	}
	return provider.CompareTips(
		candidateTip,
		incumbentTip,
		candidateView,
		incumbentView,
	) == praos.ChainABetter
}

func (ls *LedgerState) compareConsensusTips(
	tipA, tipB ochainsync.Tip,
	viewA, viewB praos.PraosTiebreakerView,
) praos.ChainComparisonResult {
	if ls.config.Consensus == nil {
		return praos.ComparePraosTips(tipA, tipB, viewA, viewB)
	}
	return ls.config.Consensus.CompareTips(tipA, tipB, viewA, viewB)
}

// AdoptLocalForgedSibling offers a locally forged block that competes with the
// current chain tip, rather than extending it, to chain selection.
//
// This is the local counterpart of what a peer-delivered competing block does
// today. When a peer sends a header that does not fit our tip, chainsync's
// tryResolveFork compares it against the local tip with
// praos.ComparePraosTips, and if it wins, fetches and validates the peer's
// suffix, then rolls the chain and ledger back to the common ancestor and
// adopts the peer's chain from there (finishForkCandidate). A block this
// node forges itself at a slot a rival already occupies is the same situation
// with the same arbitration, but it arrives through the forger rather than
// through a connection, so it cannot enter that path: tryResolveFork is keyed
// on a ChainsyncEvent, a peer connection, that peer's retained header history
// and a blockfetch restart, none of which exist here.
//
// What is shared is the decision and the mutation:
//
//   - The decision is praos.ComparePraosTips on the two tips and their select
//     views, the same comparison tryResolveFork makes, with no preference for
//     the local block. A candidate that does not strictly win is dropped.
//   - The mutation is rollbackChainAndStateDeferredDepthIf to the common parent
//     followed by the adoption of the winner, the same sequence
//     finishForkCandidate performs. It runs under chainsyncMutex, which is the
//     lock that path holds, so a rollback driven from the forge loop is
//     serialized against concurrent chainsync header handling exactly as one
//     driven from a peer is.
//
// The rollback is always exactly one block deep, to the block both candidates
// name as parent, and it is only reached after the candidate has been checked
// to be a genuine sibling of the tip.
//
// It reports whether the block was adopted. Losing chain selection is a normal
// outcome and returns (false, nil): the rival keeps the slot and the forged
// block is discarded undiffused.
func (ls *LedgerState) AdoptLocalForgedSibling(ctx context.Context,
	block gledger.Block,
) (adopted bool, retErr error) {
	if ls == nil || ls.chain == nil {
		return false, errors.New("ledger state unavailable")
	}
	if block == nil {
		return false, errors.New("proposed block is nil")
	}
	var observation trace.Span
	if tracing.Complete() {
		_, observation = tracing.StartHeader(
			ctx,
			tracing.StageRollback,
			"ledger.local_sibling",
			block,
		)
		defer func() {
			at := time.Now()
			observation.SetAttributes(
				attribute.Bool("selection.installed", adopted),
			)
			tracing.EndAt(observation, retErr, at)
		}()
	}
	// Registered before the mutex is taken so defer's LIFO order runs it
	// after the unlock: publishing under ls.chainsyncMutex deadlocks the
	// node. See pendingPublishes.
	var pending pendingPublishes
	defer pending.flush()
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()

	parent, incumbentTip, ok := ls.chain.TipPredecessor(ctx)
	if observation != nil {
		observation.SetAttributes(
			tipObservationAttrs("fork.old_tip", incumbentTip)...)
		observation.SetAttributes(
			attribute.String(
				"fork.ancestor.hash",
				hex.EncodeToString(parent.Hash),
			),
			tracing.Unsigned("fork.ancestor.slot", parent.Slot),
		)
	}
	if !ok {
		return false, fmt.Errorf(
			"%w: chain tip has no resolvable predecessor",
			ErrNotChainTipSibling,
		)
	}
	if err := validateLocalSibling(block, parent, incumbentTip); err != nil {
		return false, err
	}
	// Header admission also takes chainsyncMutex, so this coherent chain
	// snapshot remains authoritative through the rollback and replacement
	// below. A verified descendant of the incumbent is stronger evidence than
	// the locally forged sibling and must not be erased by replacing its parent.
	selectedTip, headerTip, _, _, err := ls.chain.TipRelationAndHeaderContext(
		ctx,
		incumbentTip.Point,
	)
	if err != nil {
		return false, fmt.Errorf("read sibling adoption frontier: %w", err)
	}
	if !sameChainTip(selectedTip, incumbentTip) {
		return false, fmt.Errorf(
			"%w: selected chain tip changed before sibling adoption",
			ErrNotChainTipSibling,
		)
	}
	if !sameChainTip(headerTip, selectedTip) {
		return false, fmt.Errorf(
			"%w: verified header frontier advanced beyond the incumbent",
			ErrNotChainTipSibling,
		)
	}
	// The applied ledger must be at the shared parent or at the rival.
	// The rollback path drains any in-flight apply, then either keeps
	// the parent state or rewinds the rival's committed changes.
	checkAppliedTip := func() error {
		appliedTip := ls.Tip()
		if pointMatches(appliedTip.Point, parent) ||
			sameChainTip(appliedTip, incumbentTip) {
			return nil
		}
		return fmt.Errorf(
			"%w: applied ledger tip %d.%x is neither the shared parent nor the rival",
			ErrNotChainTipSibling,
			appliedTip.Point.Slot,
			appliedTip.Point.Hash,
		)
	}
	if err := checkAppliedTip(); err != nil {
		return false, err
	}

	blockHash := block.Hash().Bytes()
	candidateTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(block.SlotNumber(), blockHash),
		BlockNumber: block.BlockNumber(),
	}
	candidateView, _ := praos.GetPraosTiebreakerView(block.Header())
	incumbentView := ls.localTipPraosView(ctx, incumbentTip)
	preferred := consensusPrefersCandidateSibling(
		ls.config.Consensus,
		candidateTip,
		incumbentTip,
		candidateView,
		incumbentView,
	)
	if observation != nil {
		observation.SetAttributes(
			attribute.Bool("selection.preferred", preferred),
		)
	}
	if !preferred {
		ls.config.Logger.Info(
			"locally forged block lost chain selection to the block already at the tip",
			"component", "ledger",
			"slot", block.SlotNumber(),
			"forged_hash", hex.EncodeToString(blockHash),
			"tip_hash", hex.EncodeToString(incumbentTip.Point.Hash),
			"block_number", block.BlockNumber(),
		)
		return false, nil
	}

	// Adoption is a one-block fork switch: readers and chain followers see
	// the rival or our block, never the parent between the two.
	var (
		hold *forkSwitchHold
		sw   *chainSwitch
	)
	if err := ls.rollbackChainAndStateForSwitch(ctx, parent, &pending, func() error {
		// Blockfetch can finish while the apply pipeline drains. Check the
		// compared tip again, under the chain mutation barrier, so the
		// rollback cannot remove a continuation of the rival.
		if !sameChainTip(ls.chain.Tip(), incumbentTip) ||
			!sameChainTip(ls.chain.HeaderTip(), incumbentTip) {
			return fmt.Errorf(
				"%w: selected block or verified header frontier changed before sibling rollback",
				ErrNotChainTipSibling,
			)
		}
		if err := checkAppliedTip(); err != nil {
			return err
		}
		sw = ls.beginChainSwitch()
		return nil
	}, func() {
		hold = ls.beginForkSwitchHold(parent.Slot, block.SlotNumber())
	}); err != nil {
		ls.endForkSwitchHold(hold)
		ls.endChainSwitch(sw)
		return false, fmt.Errorf(
			"roll back to fork point %x for locally forged sibling: %w",
			parent.Hash,
			err,
		)
	}
	ls.forkSwitchRewound(hold)
	_, err = ls.chain.AddLocalBlockDeferred(ctx, block)
	ls.endChainSwitch(sw)
	if err != nil {
		ls.endForkSwitchHold(hold)
		// The chain is now at the fork point with neither candidate on it.
		// That is recoverable -- chainsync re-offers the rival's header,
		// which no longer conflicts with our tip -- but it is not a state
		// to pass over quietly.
		ls.config.Logger.Error(
			"locally forged sibling could not be adopted after the fork-point rollback",
			"component", "ledger",
			"slot", block.SlotNumber(),
			"forged_hash", hex.EncodeToString(blockHash),
			"fork_point_slot", parent.Slot,
			"error", err,
		)
		return false, fmt.Errorf(
			"adopt locally forged sibling %x: %w",
			blockHash,
			err,
		)
	}
	ls.config.Logger.Info(
		"locally forged block won chain selection and replaced the block at the tip",
		"component", "ledger",
		"slot", block.SlotNumber(),
		"forged_hash", hex.EncodeToString(blockHash),
		"replaced_hash", hex.EncodeToString(incumbentTip.Point.Hash),
		"fork_point_slot", parent.Slot,
		"block_number", block.BlockNumber(),
	)
	if observation != nil {
		tracing.ObserveHeader(
			ctx,
			"block.selected",
			block,
			time.Now(),
			attribute.String("selection.validation", "caller"),
			attribute.String(
				"fork.id",
				observation.SpanContext().SpanID().String(),
			),
			attribute.String(
				"fork.ancestor.hash",
				hex.EncodeToString(parent.Hash),
			),
			tracing.Unsigned("fork.ancestor.slot", parent.Slot),
			tracing.Unsigned(
				"ledger.rollback_generation",
				ls.chainRollbackGeneration.Load(),
			),
		)
	}
	pending.drainChain(ls.chain)
	return true, nil
}

// validateLocalSibling checks that block genuinely competes with the tip:
// the tip's slot, the tip's parent, the tip's block number, and a slot strictly
// above the parent's. Only a block that satisfies all four can be adopted by
// rolling back exactly one block, and only such a block is an equal-length
// candidate for the Praos comparison that follows.
//
// Slot equality is the admission boundary for this path, not merely the
// forger's precondition. This is the equal-slot (EQ) case of
// mkCurrentBlockContext and nothing else: a same-block-number competitor at a
// different slot is an ordinary fork, which belongs to chainsync's fork
// resolution with its ancestor search and rollback-depth accounting, not to a
// one-block rollback driven from the forge loop. Enforcing it here keeps the
// ledger gate closed even if a future caller reaches it without the forger's
// own currentSlot == tipSlot check.
func validateLocalSibling(
	block gledger.Block,
	parent ocommon.Point,
	incumbentTip ochainsync.Tip,
) error {
	blockHash := block.Hash().Bytes()
	if bytes.Equal(blockHash, incumbentTip.Point.Hash) {
		return fmt.Errorf(
			"%w: block %x is already the chain tip",
			ErrNotChainTipSibling,
			blockHash,
		)
	}
	if !bytes.Equal(block.PrevHash().Bytes(), parent.Hash) {
		return fmt.Errorf(
			"%w: block parent %x is not the chain tip's parent %x",
			ErrNotChainTipSibling,
			block.PrevHash().Bytes(),
			parent.Hash,
		)
	}
	if block.BlockNumber() != incumbentTip.BlockNumber {
		return fmt.Errorf(
			"%w: block number %d is not the chain tip's %d",
			ErrNotChainTipSibling,
			block.BlockNumber(),
			incumbentTip.BlockNumber,
		)
	}
	if block.SlotNumber() <= parent.Slot {
		return fmt.Errorf(
			"%w: block slot %d does not follow parent slot %d",
			ErrNotChainTipSibling,
			block.SlotNumber(),
			parent.Slot,
		)
	}
	if block.SlotNumber() != incumbentTip.Point.Slot {
		return fmt.Errorf(
			"%w: block slot %d is not the chain tip's slot %d",
			ErrNotChainTipSibling,
			block.SlotNumber(),
			incumbentTip.Point.Slot,
		)
	}
	return nil
}
