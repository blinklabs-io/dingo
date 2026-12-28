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
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A slot battle leaves the local chain on the preferred block B. The active
// peer, still mid-reorganisation from the losing block A, rolls back to the
// common ancestor one block below B. The peer offers a chain no longer than
// ours, so Praos never shrinks the selected chain for it: the rollback must
// not be applied, otherwise a header replayed for A extends the shortened
// chain and the node follows the losing block.
func TestHandleEventChainsyncRollbackKeepsPreferredForkTip(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		// peerTip returns the tip the peer advertises with the rollback.
		peerTip func(f *behindPeerFixture) ochainsync.Tip
	}{
		{
			name: "peer still on the losing block at the same height",
			peerTip: func(f *behindPeerFixture) ochainsync.Tip {
				local := f.tipAtDepth(0)
				return ochainsync.Tip{
					Point: ocommon.NewPoint(
						local.Point.Slot,
						testHashBytes("losing-block-a"),
					),
					BlockNumber: local.BlockNumber,
				}
			},
		},
		{
			name: "peer already on the preferred block",
			peerTip: func(f *behindPeerFixture) ochainsync.Tip {
				return f.tipAtDepth(0)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newBehindPeerFixture(t)
			localTip := f.ls.chain.Tip()
			localHeaderTip := f.ls.chain.HeaderTip()

			// The common ancestor is one block below the preferred tip,
			// well inside the security parameter.
			err := f.ls.handleEventChainsyncRollback(
				ChainsyncEvent{
					ConnectionId: f.connId,
					Point:        f.pointAtDepth(1),
					Tip:          tc.peerTip(f),
				},
				nil,
			)
			require.NoError(t, err)

			assert.Equal(
				t,
				localTip,
				f.ls.chain.Tip(),
				"a peer offering no longer a chain must not shrink ours",
			)
			assert.Equal(t, localHeaderTip, f.ls.chain.HeaderTip())
			assert.Equal(t, SyncingChainsyncState, f.ls.chainsyncState)
			f.requireNoResyncEvent(t)
		})
	}
}

// A peer advertising a longer chain does not get its rollback applied either:
// the selected chain and the applied ledger stay put until the peer's suffix
// is a fork candidate that beat our tip and validated, so a rollback alone
// never exposes committed state to an unvalidated chain.
func TestHandleEventChainsyncRollbackKeepsChainForLongerPeer(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()
	localHeaderTip := f.ls.chain.HeaderTip()
	appliedTip := f.ls.currentTip

	err := f.ls.handleEventChainsyncRollback(
		ChainsyncEvent{
			ConnectionId: f.connId,
			Point:        f.pointAtDepth(1),
			Tip: ochainsync.Tip{
				Point: ocommon.NewPoint(
					localTip.Point.Slot+10,
					testHashBytes("longer-competing-chain-tip"),
				),
				BlockNumber: localTip.BlockNumber + 1,
			},
		},
		nil,
	)
	require.NoError(t, err)

	assert.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"a rollback toward an unvalidated longer chain must not shrink ours",
	)
	assert.Equal(t, localHeaderTip, f.ls.chain.HeaderTip())
	assert.Equal(
		t,
		appliedTip,
		f.ls.currentTip,
		"the applied ledger must not roll back before the candidate validates",
	)
	f.requireNoResyncEvent(t)
}

// Control: a rollback deeper than a fork resolution can cross before the
// header mismatch limit still applies to a longer peer, since keeping the
// chain would only end in a resync.
func TestHandleEventChainsyncRollbackDeepStillAppliedForLongerPeer(
	t *testing.T,
) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	require.NoError(
		t,
		f.ls.config.ChainManager.SetLedger(
			testSecurityParamLedger{securityParam: behindPeerChainLength},
		),
	)
	local := f.tipAtDepth(0)
	const depth = headerMismatchResyncThreshold - 1

	err := f.ls.handleEventChainsyncRollback(
		ChainsyncEvent{
			ConnectionId: f.connId,
			Point:        f.pointAtDepth(depth),
			Tip: ochainsync.Tip{
				Point: ocommon.NewPoint(
					local.Point.Slot+10,
					testHashBytes("longer-competing-chain-tip"),
				),
				BlockNumber: local.BlockNumber + 1,
			},
		},
		nil,
	)
	require.NoError(t, err)

	assert.Equal(
		t,
		f.pointAtDepth(depth),
		f.ls.chain.Tip().Point,
		"a rollback too deep for fork resolution must still be applied",
	)
}

// Queued headers extend the header tip past the applied tip, but a header
// mismatch clears them and resolves the fork against the applied tip. The
// depth a rollback must be shallow enough for is therefore measured from the
// applied tip: a depth-1 rollback toward a longer peer keeps the chain however
// many headers are queued.
func TestHandleEventChainsyncRollbackQueuedHeadersKeepChainForLongerPeer(
	t *testing.T,
) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()
	queuedHash := localTip.Point.Hash
	queuedNumber := localTip.BlockNumber
	queuedSlot := localTip.Point.Slot
	for range headerMismatchResyncThreshold {
		hash := testHashBytes(fmt.Sprintf("queued-header-%d", queuedNumber))
		header := mockHeader{
			hash:        lcommon.NewBlake2b256(hash),
			prevHash:    lcommon.NewBlake2b256(queuedHash),
			blockNumber: queuedNumber + 1,
			slot:        queuedSlot + 10,
		}
		require.NoError(
			t,
			f.ls.chain.AddBlockHeader(t.Context(), header),
		)
		queuedHash, queuedNumber, queuedSlot = hash, header.blockNumber, header.slot
	}
	headerTip := f.ls.chain.HeaderTip()
	require.Equal(t, localTip, f.ls.chain.Tip())
	require.Equal(
		t,
		localTip.BlockNumber+headerMismatchResyncThreshold,
		headerTip.BlockNumber,
	)

	err := f.ls.handleEventChainsyncRollback(
		ChainsyncEvent{
			ConnectionId: f.connId,
			Point:        f.pointAtDepth(1),
			Tip: ochainsync.Tip{
				Point: ocommon.NewPoint(
					headerTip.Point.Slot+10,
					testHashBytes("longer-competing-chain-tip"),
				),
				BlockNumber: headerTip.BlockNumber + 1,
			},
		},
		nil,
	)
	require.NoError(t, err)

	assert.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"queued headers must not make a depth-1 rollback look too deep to defer",
	)
	f.requireNoResyncEvent(t)
}

// Deferring a rollback leaves the connection's header mismatch count in place,
// and the first header of the peer's replacement chain that does not yet beat
// our tip adds to it. A depth-1 rollback toward a longer peer is therefore
// deferred only while the mismatches already held leave room for it under the
// resync limit; otherwise the first tying header would resync the connection
// with the chain still unshortened.
func TestHandleEventChainsyncRollbackCountsHeldMismatchesForLongerPeer(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		held     int
		deferred bool
	}{
		{"no held mismatches", 0, true},
		{"room for the rollback", headerMismatchResyncThreshold - 3, true},
		{"no room for the rollback", headerMismatchResyncThreshold - 2, false},
		{"one mismatch from resync", headerMismatchResyncThreshold - 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newBehindPeerFixture(t)
			localTip := f.ls.chain.Tip()
			f.ls.headerMismatchMu.Lock()
			f.ls.headerMismatchCounts = map[string]int{
				connIdKey(f.connId): tc.held,
			}
			f.ls.headerMismatchMu.Unlock()

			err := f.ls.handleEventChainsyncRollback(
				ChainsyncEvent{
					ConnectionId: f.connId,
					Point:        f.pointAtDepth(1),
					Tip: ochainsync.Tip{
						Point: ocommon.NewPoint(
							localTip.Point.Slot+10,
							testHashBytes("longer-competing-chain-tip"),
						),
						BlockNumber: localTip.BlockNumber + 1,
					},
				},
				nil,
			)
			require.NoError(t, err)

			if tc.deferred {
				assert.Equal(t, localTip, f.ls.chain.Tip())
				return
			}
			assert.Equal(
				t,
				f.pointAtDepth(1),
				f.ls.chain.Tip().Point,
				"a rollback the held mismatches leave no room to defer "+
					"must be applied",
			)
		})
	}
}

// The whole revert through the chainsync event path: the active peer, already
// streaming, rolls back to the common ancestor while its tip is the losing
// block A, then sends A. The local chain stays on the preferred block. The
// re-intersect case covers the deferred opening rollback, which is applied
// when the first header (A) leaves our chain at the intersection.
func TestChainsyncLosingHeaderAfterPeerRollbackKeepsPreferredFork(
	t *testing.T,
) {
	t.Parallel()

	for _, reintersect := range []bool{false, true} {
		name := "streaming session"
		if reintersect {
			name = "re-intersected session"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newBehindPeerFixture(t)
			localTip := f.ls.chain.Tip()
			localHeaderTip := f.ls.chain.HeaderTip()
			ancestor := f.tipAtDepth(1)
			losingHash := testHashBytes("losing-block-a")
			losingTip := ochainsync.Tip{
				Point: ocommon.NewPoint(
					localTip.Point.Slot,
					losingHash,
				),
				BlockNumber: localTip.BlockNumber,
			}

			// The peer has already delivered our preferred tip.
			f.sendHeader(1, "")
			require.Equal(t, localTip, f.ls.chain.Tip())
			if reintersect {
				f.sendChainsync(ChainsyncEvent{SessionReopened: true})
			}

			f.sendChainsync(ChainsyncEvent{
				Rollback: true,
				Point:    ancestor.Point,
				Tip:      losingTip,
			})
			f.sendChainsync(ChainsyncEvent{
				Point: losingTip.Point,
				Tip:   losingTip,
				BlockHeader: mockHeader{
					hash:        lcommon.NewBlake2b256(losingHash),
					prevHash:    lcommon.NewBlake2b256(ancestor.Point.Hash),
					blockNumber: losingTip.BlockNumber,
					slot:        losingTip.Point.Slot,
				},
				BlockNumber: losingTip.BlockNumber,
				// Ingress verified the header against the current
				// consensus generation, so fork resolution judges it.
				HeaderCryptoVerificationGeneration: f.ls.
					loadConsensusSnapshot().generation,
			})

			assert.Equal(
				t,
				localTip,
				f.ls.chain.Tip(),
				"the losing block must not replace the preferred tip",
			)
			assert.Equal(t, localHeaderTip, f.ls.chain.HeaderTip())
			assert.Empty(t, f.ls.chainsyncOpeningRollbacks)
		})
	}
}

// A peer merely behind us on our own chain, within the security parameter,
// rolls back on its own chain. Its tip is a prefix of ours, so the rollback
// must not shrink our chain.
func TestHandleEventChainsyncRollbackKeepsTipForPeerBehindWithinK(
	t *testing.T,
) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()

	err := f.ls.handleEventChainsyncRollback(
		ChainsyncEvent{
			ConnectionId: f.connId,
			Point:        f.pointAtDepth(3),
			Tip:          f.tipAtDepth(2),
		},
		nil,
	)
	require.NoError(t, err)

	assert.Equal(t, localTip, f.ls.chain.Tip())
	assert.Equal(t, SyncingChainsyncState, f.ls.chainsyncState)
	f.requireNoResyncEvent(t)
}

// After the skipped rollback the peer extends the losing block A with A2,
// which is longer than our chain. Fork resolution must still find the fork
// at the common ancestor through the peer's header history and fetch the
// bodies of A and A2.
func TestChainsyncLongerForkAfterSkippedRollbackStillResolves(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	type rangeRequest struct{ start, end ocommon.Point }
	requests := make(chan rangeRequest, 4)
	f.ls.config.BlockfetchRequestRangeFunc = func(
		_ ouroboros.ConnectionId,
		start, end ocommon.Point,
	) (uint64, error) {
		requests <- rangeRequest{start: start, end: end}
		return 1, nil
	}
	localTip := f.ls.chain.Tip()
	ancestor := f.tipAtDepth(1)
	losingHash := testHashBytes("losing-block-a")
	losing := mockHeader{
		hash:        lcommon.NewBlake2b256(losingHash),
		prevHash:    lcommon.NewBlake2b256(ancestor.Point.Hash),
		blockNumber: localTip.BlockNumber,
		slot:        localTip.Point.Slot,
	}
	losingTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(losing.slot, losingHash),
		BlockNumber: losing.blockNumber,
	}
	extendedHash := testHashBytes("losing-block-a-extended")
	extended := mockHeader{
		hash:        lcommon.NewBlake2b256(extendedHash),
		prevHash:    losing.hash,
		blockNumber: localTip.BlockNumber + 1,
		slot:        localTip.Point.Slot + 10,
	}
	extendedTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(extended.slot, extendedHash),
		BlockNumber: extended.blockNumber,
	}

	generation := f.ls.loadConsensusSnapshot().generation

	f.sendHeader(1, "")
	f.sendChainsync(ChainsyncEvent{
		Rollback: true,
		Point:    ancestor.Point,
		Tip:      losingTip,
	})
	f.sendChainsync(ChainsyncEvent{
		Point:       losingTip.Point,
		Tip:         losingTip,
		BlockHeader: losing,
		BlockNumber: losing.blockNumber,
		// Ingress verified the header's crypto against this consensus
		// generation, which authorizes its producer for fork resolution.
		HeaderCryptoVerificationGeneration: generation,
	})
	require.Equal(t, localTip, f.ls.chain.Tip())
	require.Empty(t, requests)

	f.sendChainsync(ChainsyncEvent{
		Point:       extendedTip.Point,
		Tip:         extendedTip,
		BlockHeader: extended,
		BlockNumber: extended.blockNumber,

		HeaderCryptoVerificationGeneration: generation,
	})

	select {
	case req := <-requests:
		assert.Equal(t, losingTip.Point, req.start)
		assert.Equal(t, extendedTip.Point, req.end)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("a longer fork must start a candidate body fetch")
	}
	f.requireNoResyncEvent(t)
}

// competingTip is a tip on a block our chain does not hold, blockDelta blocks
// longer (or, when negative, shorter) than the local tip.
func (f *behindPeerFixture) competingTip(blockDelta int) ochainsync.Tip {
	local := f.tipAtDepth(0)
	return ochainsync.Tip{
		Point: ocommon.NewPoint(
			local.Point.Slot+uint64(max(blockDelta, 0))*10,
			testHashBytes("competing-fork-tip"),
		),
		BlockNumber: uint64(int(local.BlockNumber) + blockDelta),
	}
}

// A peer on a competing chain that is not longer than ours, forking further
// back than the security parameter, is not a chain we would switch to. Its
// rollback only moves its own candidate: the local chain stays, and no resync
// (which would deny the peer) is requested, however often it repeats.
func TestHandleEventChainsyncRollbackPastKKeepsLocalChain(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		blockDelta int
	}{
		{name: "shorter competing chain", blockDelta: -3},
		{name: "competing chain of equal length", blockDelta: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newBehindPeerFixture(t)
			localTip := f.ls.chain.Tip()
			localHeaderTip := f.ls.chain.HeaderTip()
			evt := ChainsyncEvent{
				ConnectionId: f.connId,
				Point:        f.pointAtDepth(12),
				Tip:          f.competingTip(tc.blockDelta),
			}

			require.NoError(t, f.ls.handleEventChainsyncRollback(evt, nil))
			f.requireNoResyncEvent(t)
			for attempt := range rollbackLoopThreshold {
				require.NoErrorf(
					t,
					f.ls.handleEventChainsyncRollback(evt, nil),
					"attempt %d",
					attempt,
				)
			}

			assert.Equal(t, localTip, f.ls.chain.Tip())
			assert.Equal(t, localHeaderTip, f.ls.chain.HeaderTip())
			assert.Equal(t, SyncingChainsyncState, f.ls.chainsyncState)
			f.requireNoResyncEvent(t)
			assert.Empty(t, f.ls.unrecoverableRollbacks)
		})
	}
}

// After its over-K rollback is ignored, the peer extends its competing chain
// past ours. That is a chain we would switch to but cannot, so the security
// parameter refuses it and the peer is rejected. Both the streaming rollback
// and the one that opens a session go through this.
func TestChainsyncPeerForkPastKIsRefusedOnceLonger(t *testing.T) {
	t.Parallel()

	const forkDepth = 12
	for _, reintersect := range []bool{false, true} {
		name := "streaming session"
		if reintersect {
			name = "re-intersected session"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newBehindPeerFixture(t)
			localTip := f.ls.chain.Tip()
			ancestor := f.tipAtDepth(forkDepth)
			generation := f.ls.loadConsensusSnapshot().generation
			parentHash := ancestor.Point.Hash
			sendForkHeader := func(n int) {
				hash := testHashBytes(fmt.Sprintf("past-k-fork-%d", n))
				header := mockHeader{
					hash:        lcommon.NewBlake2b256(hash),
					prevHash:    lcommon.NewBlake2b256(parentHash),
					blockNumber: ancestor.BlockNumber + uint64(n),
					slot:        ancestor.Point.Slot + uint64(n)*10,
				}
				parentHash = hash
				point := ocommon.NewPoint(header.slot, hash)
				f.sendChainsync(ChainsyncEvent{
					Point: point,
					Tip: ochainsync.Tip{
						Point:       point,
						BlockNumber: header.blockNumber,
					},
					BlockHeader: header,
					BlockNumber: header.blockNumber,

					HeaderCryptoVerificationGeneration: generation,
				})
			}

			if reintersect {
				f.sendChainsync(ChainsyncEvent{SessionReopened: true})
			} else {
				f.sendHeader(1, "")
			}
			f.sendChainsync(ChainsyncEvent{
				Rollback: true,
				Point:    ancestor.Point,
				Tip:      f.competingTip(-3),
			})
			// The fork up to one block short of our length.
			for n := 1; n < forkDepth; n++ {
				sendForkHeader(n)
			}
			require.Equal(t, localTip, f.ls.chain.Tip())
			f.requireNoResyncEvent(t)

			// Equal length, then one block longer.
			sendForkHeader(forkDepth)
			sendForkHeader(forkDepth + 1)

			e := testutil.RequireReceive(
				t,
				f.resyncCh,
				testutil.AsyncWait,
				"a longer fork past K must be refused",
			)
			assert.Equal(
				t,
				event.ChainsyncResyncReasonForkResolutionExceedsK,
				e.Reason,
			)
			assert.Equal(t, localTip, f.ls.chain.Tip())
		})
	}
}

// equalLengthWinsProvider decides the tie-break of a tip exactly as long as
// the local one in the incoming tip's favour, and leaves every other
// comparison to the real Praos provider.
type equalLengthWinsProvider struct {
	consensus.Provider
}

func (p equalLengthWinsProvider) CompareTips(
	incoming ochainsync.Tip,
	local ochainsync.Tip,
	incomingView praos.PraosTiebreakerView,
	localView praos.PraosTiebreakerView,
) praos.ChainComparisonResult {
	if incoming.BlockNumber == local.BlockNumber {
		return praos.ChainABetter
	}
	return p.Provider.CompareTips(incoming, local, incomingView, localView)
}

// A fork past the security parameter whose tip is exactly as long as ours but
// wins the tie-break is a chain Praos would switch to, so it is refused the
// same way a longer one is: the peer is rejected at the equal-length header,
// without waiting for a longer one, and the local chain stays.
func TestChainsyncEqualLengthWinningForkPastKIsRefused(t *testing.T) {
	t.Parallel()

	const forkDepth = 12
	for _, reintersect := range []bool{false, true} {
		name := "streaming session"
		if reintersect {
			name = "re-intersected session"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newBehindPeerFixture(t)
			f.ls.config.Consensus = equalLengthWinsProvider{
				Provider: consensus.NewPraosProvider(),
			}
			localTip := f.ls.chain.Tip()
			localHeaderTip := f.ls.chain.HeaderTip()
			ancestor := f.tipAtDepth(forkDepth)
			generation := f.ls.loadConsensusSnapshot().generation
			parentHash := ancestor.Point.Hash
			sendForkHeader := func(n int) {
				hash := testHashBytes(fmt.Sprintf("equal-win-fork-%d", n))
				header := mockHeader{
					hash:        lcommon.NewBlake2b256(hash),
					prevHash:    lcommon.NewBlake2b256(parentHash),
					blockNumber: ancestor.BlockNumber + uint64(n),
					slot:        ancestor.Point.Slot + uint64(n)*10,
				}
				parentHash = hash
				point := ocommon.NewPoint(header.slot, hash)
				f.sendChainsync(ChainsyncEvent{
					Point: point,
					Tip: ochainsync.Tip{
						Point:       point,
						BlockNumber: header.blockNumber,
					},
					BlockHeader: header,
					BlockNumber: header.blockNumber,

					HeaderCryptoVerificationGeneration: generation,
				})
			}

			if reintersect {
				f.sendChainsync(ChainsyncEvent{SessionReopened: true})
			} else {
				f.sendHeader(1, "")
			}
			f.sendChainsync(ChainsyncEvent{
				Rollback: true,
				Point:    ancestor.Point,
				Tip:      f.competingTip(-3),
			})
			// Shorter headers lose the comparison and are not refused.
			for n := 1; n < forkDepth; n++ {
				sendForkHeader(n)
			}
			require.Equal(t, localTip, f.ls.chain.Tip())
			f.requireNoResyncEvent(t)

			// The equal-length header wins the tie-break.
			sendForkHeader(forkDepth)

			e := testutil.RequireReceive(
				t,
				f.resyncCh,
				testutil.AsyncWait,
				"an equal-length winning fork past K must be refused",
			)
			assert.Equal(
				t,
				event.ChainsyncResyncReasonForkResolutionExceedsK,
				e.Reason,
			)
			assert.Equal(t, localTip, f.ls.chain.Tip())
			assert.Equal(t, localHeaderTip, f.ls.chain.HeaderTip())
		})
	}
}
