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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

// votersOn returns the voter type and credential of every live vote on the
// proposal, keyed as "type:hex-free" strings via voterKey.
func votersOn(
	t *testing.T,
	ls *LedgerState,
	proposalID uint,
) map[string]uint8 {
	t.Helper()
	votes, err := ls.ledgerDB().GetGovernanceVotes(
		context.Background(), proposalID, nil,
	)
	require.NoError(t, err)
	out := make(map[string]uint8, len(votes))
	for _, v := range votes {
		out[reapVoterKey(v.VoterType, v.VoterCredential)] = v.Vote
	}
	return out
}

func reapVoterKey(voterType uint8, credential []byte) string {
	return string(append([]byte{voterType}, credential...))
}

// TestApplyPoolRetirements_RetiredPoolVotesByEra: the Dijkstra POOLREAP rule
// removes the votes of the pools it retires from every open proposal, and
// only those votes. Earlier eras leave them in place, and a rollback past the
// boundary restores the removed vote.
func TestApplyPoolRetirements_RetiredPoolVotesByEra(t *testing.T) {
	t.Parallel()
	const (
		newEpoch     = uint64(5)
		boundarySlot = uint64(1_000)
		preBoundary  = uint64(500)
	)
	retiring := reapCred28(0xAA)
	staying := reapCred28(0xCC)
	for _, tc := range []struct {
		name        string
		eraID       uint
		wantRemoved bool
	}{
		{"conway keeps the vote", eras.ConwayEraDesc.Id, false},
		{"dijkstra removes the vote", eras.DijkstraEraDesc.Id, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ls, db, _ := newPoolreapTestLedger(t)
			fxRetiringPool(
				t, db, retiring, reapCred28(0x11), 500, 100, newEpoch, 200,
			)
			require.NoError(t, seedDB(t, db).SetEpoch(
				0, newEpoch-1, nil, nil, nil, nil,
				tc.eraID, 1, uint(boundarySlot), nil,
			))
			active := models.GovernanceProposal{
				ID:            1,
				TxHash:        bytes.Repeat([]byte{0x71}, 32),
				ExpiresEpoch:  newEpoch + 5,
				AnchorURL:     "https://example.invalid/a.json",
				AnchorHash:    bytes.Repeat([]byte{0x72}, 32),
				ReturnAddress: append([]byte{0xe0}, make([]byte, 28)...),
				GovActionCbor: []byte{0x80},
				AddedSlot:     10,
			}
			enacted := active
			enacted.ID = 2
			enacted.TxHash = bytes.Repeat([]byte{0x73}, 32)
			enactedEpoch := newEpoch - 1
			enacted.EnactedEpoch = &enactedEpoch
			vote := func(
				id, proposalID uint,
				voterType uint8,
				credential []byte,
				v uint8,
				txHash []byte,
			) VoteChange {
				return VoteChange{
					Slot: 20, TxHash: txHash,
					Vote: models.GovernanceVote{
						ID: id, ProposalID: proposalID,
						VoterType: voterType, VoterCredential: credential,
						Vote: v, AddedSlot: 20,
					},
				}
			}
			fxSeed(t, db, LedgerChanges{
				Proposals: []ProposalChange{
					{Slot: 10, Proposal: active},
					{Slot: 10, Proposal: enacted},
				},
				Votes: []VoteChange{
					vote(1, 1, models.VoterTypeSPO, retiring, models.VoteYes, active.TxHash),
					vote(2, 1, models.VoterTypeSPO, staying, models.VoteNo, active.TxHash),
					// A DRep whose credential bytes equal the retiring pool's
					// key hash is a different voter.
					vote(3, 1, models.VoterTypeDRep, retiring, models.VoteYes, active.TxHash),
					vote(4, 2, models.VoterTypeSPO, retiring, models.VoteYes, enacted.TxHash),
				},
			})
			fxTip(t, ls, fxPoint(preBoundary))

			fxReapBlockInEra(t, ls, newEpoch, boundarySlot, tc.eraID)

			got := votersOn(t, ls, 1)
			_, retiredVoteLive := got[reapVoterKey(models.VoterTypeSPO, retiring)]
			require.Equal(t, !tc.wantRemoved, retiredVoteLive,
				"retired pool's vote on an open proposal")
			stayingKey := reapVoterKey(models.VoterTypeSPO, staying)
			require.Contains(t, got, stayingKey,
				"a pool that stays keeps its vote")
			require.Equal(t, uint8(models.VoteNo), got[stayingKey],
				"a pool that stays keeps its vote")
			require.Contains(t, got,
				reapVoterKey(models.VoterTypeDRep, retiring),
				"a DRep vote is not a pool vote")
			require.Contains(t, votersOn(t, ls, 2),
				reapVoterKey(models.VoterTypeSPO, retiring),
				"a closed proposal's votes are untouched")

			fxRollback(t, ls, fxPoint(preBoundary))
			got = votersOn(t, ls, 1)
			require.Equal(t, uint8(models.VoteYes),
				got[reapVoterKey(models.VoterTypeSPO, retiring)],
				"rollback restores the removed vote")
		})
	}
}

// TestApplyPoolRetirements_RetiredPoolVotesExpiryBoundary: the Dijkstra reap
// selects the proposals open in the ended epoch. One expiring in that epoch is
// still open and loses the retired pool's vote; one that expired in the epoch
// before is closed and keeps it.
func TestApplyPoolRetirements_RetiredPoolVotesExpiryBoundary(t *testing.T) {
	t.Parallel()
	const (
		newEpoch     = uint64(5)
		endedEpoch   = newEpoch - 1
		boundarySlot = uint64(1_000)
		preBoundary  = uint64(500)
	)
	retiring := reapCred28(0xAA)
	ls, db, _ := newPoolreapTestLedger(t)
	fxRetiringPool(
		t, db, retiring, reapCred28(0x11), 500, 100, newEpoch, 200,
	)
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, endedEpoch, nil, nil, nil, nil,
		eras.DijkstraEraDesc.Id, 1, uint(boundarySlot), nil,
	))
	proposal := func(id uint, hashByte byte, expires uint64) models.GovernanceProposal {
		return models.GovernanceProposal{
			ID:            id,
			TxHash:        bytes.Repeat([]byte{hashByte}, 32),
			ExpiresEpoch:  expires,
			AnchorURL:     "https://example.invalid/a.json",
			AnchorHash:    bytes.Repeat([]byte{0x72}, 32),
			ReturnAddress: append([]byte{0xe0}, make([]byte, 28)...),
			GovActionCbor: []byte{0x80},
			AddedSlot:     10,
		}
	}
	atBoundary := proposal(1, 0x81, endedEpoch)
	expired := proposal(2, 0x82, endedEpoch-1)
	var votes []VoteChange
	for _, p := range []models.GovernanceProposal{atBoundary, expired} {
		votes = append(votes, VoteChange{
			Slot: 20, TxHash: p.TxHash,
			Vote: models.GovernanceVote{
				ID: p.ID, ProposalID: p.ID,
				VoterType: models.VoterTypeSPO, VoterCredential: retiring,
				Vote: models.VoteYes, AddedSlot: 20,
			},
		})
	}
	fxSeed(t, db, LedgerChanges{
		Proposals: []ProposalChange{
			{Slot: 10, Proposal: atBoundary},
			{Slot: 10, Proposal: expired},
		},
		Votes: votes,
	})
	fxTip(t, ls, fxPoint(preBoundary))

	fxReapBlockInEra(t, ls, newEpoch, boundarySlot, eras.DijkstraEraDesc.Id)

	key := reapVoterKey(models.VoterTypeSPO, retiring)
	require.NotContains(t, votersOn(t, ls, 1), key,
		"a proposal expiring in the ended epoch is still open")
	require.Contains(t, votersOn(t, ls, 2), key,
		"a proposal that expired before the ended epoch keeps its votes")
}
