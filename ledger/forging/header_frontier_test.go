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
	"testing"
	"time"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// inFlightHeaderClock is a caught-up node (applied tip = primary tip at slot
// 9, block 9) whose verified header queue holds a peer block described by
// headerSlot/headerBlock, with the leader slot at 12.
func inFlightHeaderClock(headerSlot, headerBlock uint64) *retryTestSlotClock {
	applied := bytes.Repeat([]byte{0xAA}, 32)
	clock := applyBacklogClock(12, 9, applied, time.Now().Add(2*time.Second))
	clock.headerTipSet = true
	clock.headerTip = ochainsync.Tip{
		Point: ocommon.Point{
			Slot: headerSlot,
			Hash: bytes.Repeat([]byte{0xBB}, 32),
		},
		BlockNumber: headerBlock,
	}
	return clock
}

// TestForgeExtendsSelectedChainWhileOnePeerBlockIsInFlight pins that a peer
// header one block past the selected chain, whose body has not been applied,
// does not forfeit the leader slot: the reference node forges on its current
// selection and leaves the short fork to chain selection.
func TestForgeExtendsSelectedChainWhileOnePeerBlockIsInFlight(t *testing.T) {
	t.Parallel()
	block := newForgerTestBlock(12, 10)
	clock := inFlightHeaderClock(11, 10)
	builder := &retryTestBuilder{block: block, cbor: block.cbor}
	broadcaster := &forgerTestBroadcaster{}
	forger := newRetryForger(t, clock, builder, broadcaster)

	require.NoError(t, forger.checkAndForgeProduction(context.Background()))
	require.Equal(t, 1, builder.calls, "one block in flight must not skip the slot")
	require.Equal(t, 1, broadcaster.calls)
	requireStaleTipSkips(t, forger, map[string]float64{})
}

// TestForgeRefusesWhenHeaderFrontierIsPastOneBlock keeps the protection for a
// node that is behind the network: a header frontier more than one block past
// the selected chain, or at a slot not yet reached, still refuses.
func TestForgeRefusesWhenHeaderFrontierIsPastOneBlock(t *testing.T) {
	t.Parallel()
	cases := map[string]*retryTestSlotClock{
		"two blocks ahead": inFlightHeaderClock(11, 11),
		"slot not reached": inFlightHeaderClock(13, 10),
		"far ahead":        inFlightHeaderClock(11, 25),
	}
	for name, clock := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			block := newForgerTestBlock(12, 10)
			builder := &retryTestBuilder{block: block, cbor: block.cbor}
			broadcaster := &forgerTestBroadcaster{}
			forger := newRetryForger(t, clock, builder, broadcaster)

			require.NoError(t, forger.checkAndForgeProduction(context.Background()))
			require.Equal(t, 0, builder.calls)
			require.Equal(t, 0, broadcaster.calls)
			requireStaleTipSkips(t, forger, map[string]float64{
				forgeStaleTipReasonHeaderFrontier: 1,
			})
		})
	}
}

// headerFrontierChainTip is a chain tip whose signing snapshot carries a
// separate verified-header frontier, as the production chain does.
type headerFrontierChainTip struct {
	tip       ochainsync.Tip
	headerTip ochainsync.Tip
}

func (m *headerFrontierChainTip) Tip() ochainsync.Tip { return m.tip }

func (m *headerFrontierChainTip) WithTipAndHeader(
	fn func(ochainsync.Tip, ochainsync.Tip) error,
) error {
	return fn(m.tip, m.headerTip)
}

// TestBuildBlockHeaderFrontierAtSigning pins the
// signing-time frontier check against the same rule as the entry gate: one
// admitted header past the selected tip is signed over, a second is not.
func TestBuildBlockHeaderFrontierAtSigning(t *testing.T) {
	t.Parallel()
	tip := ochainsync.Tip{
		Point:       ocommon.Point{Slot: 1000, Hash: testHash32(0xAA)},
		BlockNumber: 100,
	}
	header := func(slot, blockNumber uint64) ochainsync.Tip {
		return ochainsync.Tip{
			Point:       ocommon.Point{Slot: slot, Hash: testHash32(0xBB)},
			BlockNumber: blockNumber,
		}
	}
	cases := []struct {
		name      string
		headerTip ochainsync.Tip
		wantErr   bool
	}{
		{"frontier equals tip", tip, false},
		{"one block in flight", header(1001, 101), false},
		{"one block in flight at the forged slot", header(1003, 101), false},
		{"two blocks in flight", header(1002, 102), true},
		{"header slot past the forged slot", header(1004, 101), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			builder := newBlockContextTestBuilder(t, tip)
			builder.chainTip = &headerFrontierChainTip{
				tip:       tip,
				headerTip: tc.headerTip,
			}
			block, _, err := builder.BuildBlock(t.Context(), 1003, 0)
			if tc.wantErr {
				require.ErrorIs(t, err, errParentChangedDuringBuild)
				require.Nil(t, block)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, block)
		})
	}
}
