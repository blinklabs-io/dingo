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

package chainselection

import (
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"

	"github.com/stretchr/testify/require"
)

// feedEqualHeightDenserChallenger forks incumbent and challenger after a
// common block at slot 10. Incumbent reaches height 100 with one block in the
// 60-slot Genesis window after the fork, and challenger reaches height 99 with
// two. The final challenger block, delivered by each test, brings it to height
// 100 with three. Their Praos comparison is then equal because no equal-length
// tiebreak is armed.
func feedEqualHeightDenserChallenger(
	cs *ChainSelector,
	incumbent, challenger ouroboros.ConnectionId,
) {
	cs.UpdatePeerTip(incumbent, tip(97, 10, "common-97"), nil)
	cs.UpdatePeerTip(incumbent, tip(98, 20, "inc-98"), nil)
	cs.UpdatePeerTip(incumbent, tip(99, 71, "inc-99"), nil)
	cs.UpdatePeerTip(incumbent, tip(100, 72, "inc-100"), nil)
	cs.UpdatePeerTip(challenger, tip(97, 10, "common-97"), nil)
	cs.UpdatePeerTip(challenger, tip(98, 30, "ch-98"), nil)
	cs.UpdatePeerTip(challenger, tip(99, 40, "ch-99"), nil)
}

func TestGenesisDenserEqualHeightChallengerReplacesIncumbent(t *testing.T) {
	t.Parallel()

	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: 20,
	})
	incumbent := newTestConnectionId(1)
	challenger := newTestConnectionId(2)

	feedEqualHeightDenserChallenger(cs, incumbent, challenger)
	require.Equal(t, incumbent, *cs.GetBestPeer())
	cs.UpdatePeerTip(challenger, tip(100, 50, "ch-100"), nil)

	require.NotNil(t, cs.GetBestPeer())
	require.Equal(t, challenger, *cs.GetBestPeer(),
		"a denser equal-height fork must replace the sparser incumbent")
}

func TestGenesisDenserChallengerReleasesCatchUpPin(t *testing.T) {
	t.Parallel()

	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: 20,
	})
	incumbent := newTestConnectionId(1)
	challenger := newTestConnectionId(2)

	cs.SetLocalTip(tip(50, 50, "b50"))
	feedEqualHeightDenserChallenger(cs, incumbent, challenger)
	require.Equal(t, incumbent, *cs.GetBestPeer())
	cs.UpdatePeerTip(challenger, tip(100, 50, "ch-100"), nil)

	require.NotNil(t, cs.GetBestPeer())
	require.Equal(
		t,
		challenger,
		*cs.GetBestPeer(),
		"the anti-flap pin must not hold a sparser incumbent against a denser fork",
	)
}

func TestPraosEqualHeightDenserChallengerKeepsIncumbent(t *testing.T) {
	t.Parallel()

	cs := NewChainSelector(ChainSelectorConfig{SecurityParam: 20})
	incumbent := newTestConnectionId(1)
	challenger := newTestConnectionId(2)

	cs.SetLocalTip(tip(50, 50, "b50"))
	feedEqualHeightDenserChallenger(cs, incumbent, challenger)
	cs.UpdatePeerTip(challenger, tip(100, 50, "ch-100"), nil)

	require.NotNil(t, cs.GetBestPeer())
	require.Equal(t, incumbent, *cs.GetBestPeer(),
		"outside Genesis, density must not displace an equal-height incumbent")
}

// TestGenesisSameCanonicalChainLeadKeepsIncumbent covers two peers on one
// chain that advertise the same tip. The challenger's delivery lead makes it
// denser in its own window and pushes the incumbent's tip out of its retained
// history, but it is not a different chain.
func TestGenesisSameCanonicalChainLeadKeepsIncumbent(t *testing.T) {
	t.Parallel()

	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: 20,
	})
	incumbent := newTestConnectionId(1)
	challenger := newTestConnectionId(2)
	advertised := tip(500, 600500, "canonical-tip")

	cs.SetLocalTip(deliveredFrontier(100))
	deliver := func(conn ouroboros.ConnectionId, from, to uint64) {
		for block := from; block <= to; block++ {
			require.True(t, cs.updatePeerTipObserved(
				conn,
				advertised,
				deliveredFrontier(block),
				nil,
			))
		}
	}
	deliver(incumbent, 100, 110)
	require.Equal(t, incumbent, *cs.GetBestPeer())
	deliver(challenger, 100, 140)

	require.NotNil(t, cs.GetBestPeer())
	require.Equal(t, incumbent, *cs.GetBestPeer(),
		"a same-chain delivery lead is not a denser fork")
}

// TestGenesisDenserForkWithCopiedTipReplacesIncumbent covers two peers that
// advertise the same tip while their delivered histories fork. The shared
// advertisement does not make them one chain, so the denser challenger wins on
// density.
func TestGenesisDenserForkWithCopiedTipReplacesIncumbent(t *testing.T) {
	t.Parallel()

	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: 20,
	})
	incumbent := newTestConnectionId(1)
	challenger := newTestConnectionId(2)
	advertised := tip(100, 80, "advertised-tip")

	cs.SetLocalTip(tip(50, 50, "b50"))
	deliver := func(conn ouroboros.ConnectionId, observed ...ochainsync.Tip) {
		for _, o := range observed {
			require.True(t, cs.updatePeerTipObserved(conn, advertised, o, nil))
		}
	}
	deliver(incumbent,
		tip(97, 10, "common-97"),
		tip(98, 20, "inc-98"),
		tip(99, 71, "inc-99"),
		tip(100, 72, "inc-100"),
	)
	deliver(challenger,
		tip(97, 10, "common-97"),
		tip(98, 20, "ch-98"),
		tip(99, 40, "ch-99"),
	)
	require.Equal(t, incumbent, *cs.GetBestPeer())
	deliver(challenger, tip(100, 50, "ch-100"))

	require.NotNil(t, cs.GetBestPeer())
	require.Equal(t, challenger, *cs.GetBestPeer(),
		"a copied advertisement must not hide a denser fork")
}

func TestObservedHistoriesConflict(t *testing.T) {
	t.Parallel()

	history := func(points ...ochainsync.Tip) *PeerChainTip {
		p := &PeerChainTip{}
		for _, point := range points {
			p.recordObservedTipHistory(point, 21)
		}
		return p
	}
	incumbent := history(tip(99, 99, "inc-99"), tip(100, 102, "inc-100"))

	require.True(t, observedHistoriesConflict(
		incumbent,
		history(tip(98, 98, "ch-98"), tip(99, 99, "ch-99"), tip(100, 101, "ch-100")),
	), "different blocks at shared slot 99 are a conflict")
	require.False(t, observedHistoriesConflict(
		incumbent,
		history(tip(98, 98, "a"), tip(99, 99, "inc-99"), tip(100, 101, "b")),
	), "agreement at every shared slot is not a conflict")
	require.False(t, observedHistoriesConflict(
		incumbent,
		history(tip(97, 97, "a"), tip(98, 98, "b"), tip(101, 101, "c")),
	), "histories with no shared slot hold no evidence")
	require.False(t, observedHistoriesConflict(incumbent, nil))
}

// TestGenesisTrailingSameChainPeerKeepsIncumbent covers a peer that trails the
// incumbent on the same chain by more than k blocks and advertises its own,
// different tip. The chain is denser in the trailing peer's own window than in
// the incumbent's, but from the fork point between the two retained histories
// the trailing peer has no blocks at all, so it is not a denser fork.
func TestGenesisTrailingSameChainPeerKeepsIncumbent(t *testing.T) {
	t.Parallel()

	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: 20,
	})
	incumbent := newTestConnectionId(1)
	challenger := newTestConnectionId(2)
	// Blocks 1-10 are 15 slots apart and blocks 11-40 are 25 apart, so the
	// 60-slot Genesis window holds four blocks ending at block 10 and three
	// ending at block 40.
	block := func(n uint64) ochainsync.Tip {
		slot := 15 * n
		if n > 10 {
			slot = 150 + 25*(n-10)
		}
		return tip(n, slot, "blk-"+itoa(n))
	}

	cs.SetLocalTip(block(5))
	for n := uint64(1); n <= 40; n++ {
		cs.UpdatePeerTip(incumbent, block(n), nil)
	}
	require.Equal(t, incumbent, *cs.GetBestPeer())
	for n := uint64(1); n <= 10; n++ {
		cs.UpdatePeerTip(challenger, block(n), nil)
	}

	require.NotNil(t, cs.GetBestPeer())
	require.Equal(t, incumbent, *cs.GetBestPeer(),
		"a trailing peer on the same chain is not a denser fork")
}
