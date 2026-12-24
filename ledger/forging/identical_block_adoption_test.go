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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// headerFrontierClock is a retryTestSlotClock whose crypto-verified header
// frontier can run ahead of the primary block tip, as it does between a
// peer's header being verified and its block being fetched.
type headerFrontierClock struct {
	*retryTestSlotClock
	header *ocommon.Point
}

func (c *headerFrontierClock) PrimaryChainTipRelationAndHeader(
	point ocommon.Point,
) (ochainsync.Tip, ochainsync.Tip, uint64, bool, error) {
	tip, header, depth, ancestor, err := c.retryTestSlotClock.PrimaryChainTipRelationAndHeader(
		point,
	)
	if c.header != nil {
		header = ochainsync.Tip{
			Point:       *c.header,
			BlockNumber: tip.BlockNumber + 1,
		}
	}
	return tip, header, depth, ancestor, err
}

// landing models a sibling producer's block for the slot reaching this node
// while its own copy is being validated or added: either the block lands on
// the primary chain, or only its verified header is queued ahead of it.
type landing struct {
	clock      *headerFrontierClock
	hash       []byte
	headerOnly bool
}

func (l landing) land(slot uint64) {
	point := ocommon.Point{Slot: slot, Hash: l.hash}
	if l.headerOnly {
		l.clock.header = &point
		return
	}
	l.clock.primaryTipExplicit = true
	l.clock.primaryTipSlot = slot
	l.clock.primaryTipHash = l.hash
}

// tipLandingBroadcaster lands the sibling's block, then refuses this
// producer's add because the chain no longer admits it.
type tipLandingBroadcaster struct {
	landing
	err error
}

func (b *tipLandingBroadcaster) AddBlock(
	_ context.Context,
	block ledger.Block,
	_ []byte,
) error {
	b.land(block.SlotNumber())
	return b.err
}

// tipLandingValidator lands the sibling's block while self-validation runs,
// so validation cannot reach a verdict against the state it started from.
type tipLandingValidator struct {
	landing
}

func (v *tipLandingValidator) ValidateForgedBlock(
	_ context.Context,
	block ledger.Block,
	_ []byte,
) error {
	v.land(block.SlotNumber())
	return fmt.Errorf("%w: applied tip moved", ErrForgedBlockStateChanged)
}

// ruleFailingLandingValidator lands the sibling's block, then judges this
// producer's copy invalid against the parent state. The sibling's copy has
// the same bytes, so it is invalid too.
type ruleFailingLandingValidator struct {
	landing
}

func (v *ruleFailingLandingValidator) ValidateForgedBlock(
	_ context.Context,
	block ledger.Block,
	_ []byte,
) error {
	v.land(block.SlotNumber())
	return errors.New("transaction input not found")
}

type identicalBlockCase struct {
	name       string
	landHash   []byte
	headerOnly bool
	unshared   bool
	wantMissed float64
	// selectionAborts is how many builds abort on a chain move before one
	// completes, so the slot holds a selection fallback result.
	selectionAborts int
}

func identicalBlockCases(block ledger.Block) []identicalBlockCase {
	return []identicalBlockCase{
		{
			name:     "identical block at the tip",
			landHash: block.Hash().Bytes(),
		},
		{
			name:       "identical header queued ahead of the tip",
			landHash:   block.Hash().Bytes(),
			headerOnly: true,
		},
		{
			name:       "rival block at the tip",
			landHash:   testHash32(0xa1),
			wantMissed: 1,
		},
		{
			name:       "rival header queued ahead of the tip",
			landHash:   testHash32(0xa1),
			headerOnly: true,
			wantMissed: 1,
		},
		{
			name:       "identical block at the tip without a shared KES signer",
			landHash:   block.Hash().Bytes(),
			unshared:   true,
			wantMissed: 1,
		},
	}
}

func newIdenticalBlockForger(
	t *testing.T,
	block *forgerTestBlock,
	tc identicalBlockCase,
	logs *bytes.Buffer,
	configure func(*ForgerConfig, landing),
) *BlockForger {
	t.Helper()
	clock := &headerFrontierClock{retryTestSlotClock: &retryTestSlotClock{
		currentSlot:       10,
		chainTipSlot:      9,
		slotsPerKESPeriod: 100,
		slotEnd:           retryTestNow.Add(2 * time.Second),
		upstreamLive:      true,
	}}
	land := landing{clock: clock, hash: tc.landHash, headerOnly: tc.headerOnly}
	forger := newRetryForger(
		t,
		clock.retryTestSlotClock,
		&retryTestBuilder{
			block:     block,
			cbor:      block.cbor,
			failCount: tc.selectionAborts,
			err:       errTxValidationSnapshotChanged,
		},
		&forgerTestBroadcaster{},
		func(cfg *ForgerConfig) {
			cfg.SlotClock = clock
			cfg.SharedKESSigner = !tc.unshared
			cfg.Logger = slog.New(slog.NewJSONHandler(logs, nil))
			configure(cfg, land)
		},
	)
	pinForgeClock(forger)
	return forger
}

func requireIdenticalBlockOutcome(
	t *testing.T,
	forger *BlockForger,
	tc identicalBlockCase,
	logs *bytes.Buffer,
) {
	t.Helper()
	require.Equal(t, tc.wantMissed, testutil.ToFloat64(
		forger.metrics.forgeMissedLeaderSlots,
	), "dingo_forge_missed_leader_slots_total")
	require.Equal(t, tc.wantMissed, testutil.ToFloat64(
		forger.metrics.forgeCouldNot,
	), "could_not_forge")
	require.Zero(t, testutil.ToFloat64(forger.metrics.forgeAdopted))
	if tc.wantMissed == 0 {
		require.Contains(t, logs.String(),
			`"outcome":"`+forgeTimingOutcomeSharedKESYielded+`"`)
	} else {
		require.NotContains(t, logs.String(), forgeTimingOutcomeSharedKESYielded)
	}
}

func TestForgeAddRefusedForIdenticalBlockAtTipIsNotMissed(t *testing.T) {
	t.Parallel()

	block := newForgerTestBlock(10, 2)
	for _, tc := range identicalBlockCases(block) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			forger := newIdenticalBlockForger(t, block, tc, &logs,
				func(cfg *ForgerConfig, land landing) {
					cfg.BlockBroadcaster = &tipLandingBroadcaster{
						landing: land,
						err:     errors.New("chain rejected proposed block"),
					}
				},
			)

			err := forger.checkAndForgeProduction(t.Context())

			requireIdenticalBlockOutcome(t, forger, tc, &logs)
			if tc.wantMissed == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestForgeValidationInterruptedByIdenticalBlockIsNotMissed(t *testing.T) {
	t.Parallel()

	block := newForgerTestBlock(10, 2)
	for _, tc := range identicalBlockCases(block) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			broadcaster := &forgerTestBroadcaster{}
			forger := newIdenticalBlockForger(t, block, tc, &logs,
				func(cfg *ForgerConfig, land landing) {
					cfg.BlockBroadcaster = broadcaster
					cfg.BlockValidator = &tipLandingValidator{landing: land}
				},
			)

			err := forger.checkAndForgeProduction(t.Context())

			require.NoError(t, err)
			require.Zero(t, broadcaster.calls, "dropped block was added")
			requireIdenticalBlockOutcome(t, forger, tc, &logs)
		})
	}
}

// TestForgeRetriedIdenticalBlockCountsNoSelectionFallback covers a slot whose
// selection was retried before its block was refused: a yield to the identical
// block on the chain is counted on no selection fallback result, as with any
// other shared-KES yield, while a rival block still counts the slot lost.
func TestForgeRetriedIdenticalBlockCountsNoSelectionFallback(t *testing.T) {
	t.Parallel()

	block := newForgerTestBlock(10, 2)
	for _, route := range []struct {
		name      string
		configure func(*ForgerConfig, landing)
	}{
		{
			name: "add refused",
			configure: func(cfg *ForgerConfig, land landing) {
				cfg.BlockBroadcaster = &tipLandingBroadcaster{
					landing: land,
					err:     errors.New("chain rejected proposed block"),
				}
			},
		},
		{
			name: "validation interrupted",
			configure: func(cfg *ForgerConfig, land landing) {
				cfg.BlockValidator = &tipLandingValidator{landing: land}
			},
		},
	} {
		for _, tc := range identicalBlockCases(block) {
			tc.selectionAborts = 1
			t.Run(route.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				var logs bytes.Buffer
				forger := newIdenticalBlockForger(t, block, tc, &logs,
					route.configure,
				)

				_ = forger.checkAndForgeProduction(t.Context())

				requireIdenticalBlockOutcome(t, forger, tc, &logs)
				if tc.wantMissed == 0 {
					requireNoFallbackCounted(t, forger)
					return
				}
				require.Equal(t, float64(1), testutil.ToFloat64(
					forger.metrics.forgeSelectionFallback.WithLabelValues(
						forgeSelectionResultLost,
					),
				), "a slot taken by a rival block is lost")
			})
		}
	}
}

// TestForgeSelfValidationVerdictIsMissedDespiteIdenticalBlock covers a block
// self-validation judged invalid against its parent: the identical copy at the
// tip or the header frontier carries the same invalid body, so the slot is a
// failed forge and is counted missed.
func TestForgeSelfValidationVerdictIsMissedDespiteIdenticalBlock(t *testing.T) {
	t.Parallel()

	block := newForgerTestBlock(10, 2)
	for _, tc := range identicalBlockCases(block) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.wantMissed = 1
			var logs bytes.Buffer
			broadcaster := &forgerTestBroadcaster{}
			forger := newIdenticalBlockForger(t, block, tc, &logs,
				func(cfg *ForgerConfig, land landing) {
					cfg.BlockBroadcaster = broadcaster
					cfg.BlockValidator = &ruleFailingLandingValidator{
						landing: land,
					}
				},
			)

			err := forger.checkAndForgeProduction(t.Context())

			require.Error(t, err)
			require.Zero(t, broadcaster.calls, "invalid block was added")
			requireIdenticalBlockOutcome(t, forger, tc, &logs)
			require.Equal(t, float64(1), testutil.ToFloat64(
				forger.metrics.forgeValidationFailed,
			), "self-validation failure")
		})
	}
}

func TestForgeSiblingAdoptionRefusedForIdenticalTipIsNotMissed(t *testing.T) {
	t.Parallel()

	block := newForgerTestBlock(10, altTestRivalBlockNumber)
	for _, tc := range []struct {
		name       string
		tipHash    []byte
		unshared   bool
		wantMissed float64
	}{
		{
			name:    "identical block at the tip",
			tipHash: block.Hash().Bytes(),
		},
		{
			name:       "rival block at the tip",
			tipHash:    testHash32(0xa1),
			wantMissed: 1,
		},
		{
			name:       "identical block at the tip without a shared KES signer",
			tipHash:    block.Hash().Bytes(),
			unshared:   true,
			wantMissed: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adopter := &forgerTestSiblingAdopter{
				err: errors.New("block is already the chain tip"),
			}
			forger := newAlternativeTestForger(
				t,
				forgerTestSlotClock{
					currentSlot:       10,
					chainTipSlot:      10,
					chainTipHash:      tc.tipHash,
					slotsPerKESPeriod: 100,
					upstreamActive:    true,
				},
				&forgerCountingLeader{},
				&forgerTestBuilder{block: block, cbor: []byte{0x01}},
				&forgerTestBroadcaster{},
				&fenceTestStore{},
				newAltTestChainContext(10),
				adopter,
			)
			forger.sharedKESSigner = !tc.unshared

			err := forger.checkAndForgeProduction(t.Context())

			require.Equal(t, 1, adopter.calls)
			require.Equal(t, tc.wantMissed, testutil.ToFloat64(
				forger.metrics.forgeMissedLeaderSlots,
			), "dingo_forge_missed_leader_slots_total")
			require.Equal(t, tc.wantMissed, testutil.ToFloat64(
				forger.metrics.forgeCouldNot,
			), "could_not_forge")
			if tc.wantMissed == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
