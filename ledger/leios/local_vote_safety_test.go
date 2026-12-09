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

package leios

import (
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestLocalVoteCannotReturnToConcludedElection(t *testing.T) {
	t.Parallel()
	kinds := []string{
		"rollback",
		"header_rollback",
		"named_invalidation",
		"expiry",
		"same_manager_stop_start",
	}
	for _, kind := range kinds {
		for _, delta := range []uint64{0, 1} {
			t.Run(
				fmt.Sprintf("%s/slots_earlier_%d", kind, delta),
				func(t *testing.T) {
					t.Parallel()
					slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
					f := newHeaderArmingFixture(t, slots)
					id, ch := f.eventBus.Subscribe(VoteEmittedEventType)
					defer f.eventBus.Unsubscribe(VoteEmittedEventType, id)
					rb := common.NewBlake2b256([]byte("original ranking block"))
					eb := common.NewBlake2b256(
						[]byte("original endorser block"),
					)
					armAndVote(t, f, ch, headerArmingRbSlot, rb, eb, 1)
					point := ocommon.Point{Slot: headerArmingRbSlot - 2}
					switch kind {
					case "rollback":
						f.mgr.handleRollback(
							chain.ChainRollbackEvent{Point: point, Seq: 2},
						)
					case "header_rollback":
						f.mgr.handleChainHeaderInvalidation(
							chain.ChainHeaderInvalidationEvent{
								Point:  point,
								Seq:    2,
								Reason: chain.HeaderInvalidationRollback,
							},
						)
					case "expiry":
						f.mgr.mu.Lock()
						future := time.Now().Add(voteStoreTTL + time.Second)
						f.mgr.pruneExpiredLocked(future)
						f.mgr.prunePrototypeStateLocked(future)
						f.mgr.mu.Unlock()
					case "same_manager_stop_start":
						require.NoError(t, f.mgr.Stop())
						require.NoError(t, f.mgr.Start(t.Context()))
						f.mgr.handleRollback(
							chain.ChainRollbackEvent{Point: point, Seq: 2},
						)
					case "named_invalidation":
						f.mgr.handleChainHeaderInvalidation(
							chain.ChainHeaderInvalidationEvent{
								Point:    point,
								Seq:      2,
								Reason:   chain.HeaderInvalidationLocalBlock,
								RbHashes: []common.Blake2b256{rb},
							},
						)
					}
					slot := uint64(headerArmingRbSlot) - delta
					replacementRb := common.NewBlake2b256(
						[]byte("competing ranking block"),
					)
					replacementEb := common.NewBlake2b256(
						[]byte("competing endorser block"),
					)
					onset, err := slots.SlotToTime(slot)
					require.NoError(t, err)
					f.mgr.handleChainHeaderAnnouncement(
						chain.ChainHeaderAnnouncementEvent{
							Slot:      slot,
							RbHash:    replacementRb,
							EbHash:    replacementEb,
							Seq:       3,
							ArrivedAt: onset,
						},
					)
					f.mgr.HandleValidatedEndorserBlock(
						slot,
						replacementRb,
						replacementEb,
					)
					require.Empty(
						t,
						f.mgr.VotesByIds(
							[]common.LeiosVoteId{
								{
									SlotNo:  slot,
									VoterId: headerArmingSeatedVoterId,
								},
							},
						),
						"a local signer must not vote again in the same or "+
							"an earlier election after rollback",
					)
					select {
					case <-ch:
						t.Fatal("a competing local vote was published")
					default:
					}
					peerVote := f.makePrototypeVote(t, 4, replacementRb)
					require.NoError(
						t,
						f.mgr.HandlePrototypeVote("other-voter", peerVote),
					)
					require.Len(
						t,
						f.mgr.VotesByIds(
							[]common.LeiosVoteId{{SlotNo: slot, VoterId: 4}},
						),
						1,
						"local signing history must not reject another committee member's vote",
					)
					laterRb := common.NewBlake2b256(
						[]byte("later ranking block"),
					)
					laterEb := common.NewBlake2b256(
						[]byte("later endorser block"),
					)
					armAndVote(
						t,
						f,
						ch,
						headerArmingRbSlot+1,
						laterRb,
						laterEb,
						4,
					)
				},
			)
		}
	}
}

func TestLocalVoteKeySetReplayCountsDuplicateSeats(t *testing.T) {
	t.Parallel()
	slots := &fakeSlotProvider{slot: headerArmingEbAcquiredAt}
	f := newKeySetFixture(t, slots, withVoteRejectionMetrics)
	id, ch := f.eventBus.Subscribe(VoteEmittedEventType)
	defer f.eventBus.Unsubscribe(VoteEmittedEventType, id)
	require.NoError(
		t,
		f.mgr.ConfigureVotingKeys([]*VoteSigningKey{f.keys[3], f.keys[5]}),
	)
	rb := common.NewBlake2b256([]byte("replayed ranking block"))
	eb := common.NewBlake2b256([]byte("replayed endorser block"))
	armAnnouncement(t, f, headerArmingRbSlot, rb, eb, 1)
	require.Len(t, receiveVotes(t, ch, 2), 2)
	duplicate := f.mgr.metrics.votesNotEmittedTotal.WithLabelValues(
		voteNotEmittedDuplicate,
	)
	concluded := f.mgr.metrics.votesNotEmittedTotal.WithLabelValues(
		voteNotEmittedRoundConcluded,
	)
	beforeDuplicate := promtestutil.ToFloat64(duplicate)
	beforeConcluded := promtestutil.ToFloat64(concluded)
	f.mgr.handleRollback(
		chain.ChainRollbackEvent{
			Point: ocommon.Point{Slot: headerArmingRbSlot - 1},
			Seq:   2,
		},
	)
	onset, err := slots.SlotToTime(headerArmingRbSlot)
	require.NoError(t, err)
	f.mgr.handleChainHeaderAnnouncement(
		chain.ChainHeaderAnnouncementEvent{
			Slot:      headerArmingRbSlot,
			RbHash:    rb,
			EbHash:    eb,
			Seq:       3,
			ArrivedAt: onset,
		},
	)
	f.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rb, eb)
	require.Empty(
		t,
		f.mgr.VotesByIds(
			[]common.LeiosVoteId{
				{SlotNo: headerArmingRbSlot, VoterId: 3},
				{SlotNo: headerArmingRbSlot, VoterId: 5},
			},
		),
	)
	require.Equal(
		t,
		float64(2),
		promtestutil.ToFloat64(duplicate)-beforeDuplicate,
		"replayed seats of the same announcement are duplicates",
	)
	require.Equal(
		t,
		beforeConcluded,
		promtestutil.ToFloat64(concluded),
		"replaying the same announcement is not a competing election",
	)
}
