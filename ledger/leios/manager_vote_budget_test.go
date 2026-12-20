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
	"encoding/hex"
	"fmt"
	"math"
	"testing"
	"testing/synctest"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// budgetTestCommitteeSize matches the 103-seat committee observed on Musashi,
// where one endorser block brings about 103 votes per connection.
const budgetTestCommitteeSize = 103

// withLargeCommittee replaces the fixture's 10-pool committee with one of
// size seats, each pool with a distinct stake and a registered key.
func withLargeCommittee(size int) func(*managerFixture, *VoteManagerConfig) {
	return func(f *managerFixture, cfg *VoteManagerConfig) {
		if size <= 0 || size > math.MaxUint8 {
			panic("withLargeCommittee: size out of range")
		}
		pools := make(map[string]uint64, size)
		var total uint64
		for i := range size {
			stake := uint64(1000 - i)
			//nolint:gosec // size is bounded to a byte above.
			pools[testPoolHash(byte(i+1))] = stake
			total += stake
		}
		committee, err := ComputeCommittee(5, 3, pools, total, uint64(size))
		if err != nil {
			panic(err)
		}
		keys := make(map[uint64]*VoteSigningKey, size)
		registered := make(map[string]*lcommon.LeiosKey, size)
		for _, member := range committee.Members {
			key, err := ParseVoteSigningKey(
				fmt.Sprintf("%064x", member.VoterId+1),
			)
			if err != nil {
				panic(err)
			}
			pub := key.PublicKeyBytes()
			proof, err := SignLeiosKeyProofOfPossession(key)
			if err != nil {
				panic(err)
			}
			keys[member.VoterId] = key
			registered[hex.EncodeToString(member.PoolKeyHash)] = &lcommon.LeiosKey{
				PublicKey:       pub,
				PossessionProof: proof,
			}
		}
		f.stake.pools = pools
		f.stake.total = total
		//nolint:gosec // size is bounded to a byte above.
		f.params.committeeSize = uint16(size)
		f.keys = keys
		f.members = committee.Members
		f.registeredKeys = registered
		cfg.KeyProvider = &fakeLeiosKeyProvider{keys: registered}
	}
}

func (f *managerFixture) rejectedAdmissions() float64 {
	return promtestutil.ToFloat64(
		f.mgr.metrics.votesRejectedTotal.WithLabelValues("admission"),
	)
}

type budgetTestElection struct {
	slot   uint64
	rbHash lcommon.Blake2b256
	ebHash lcommon.Blake2b256
}

// announceBudgetTestElections announces count endorser blocks in distinct
// slots starting at first, all inside the peer acceptance window.
func announceBudgetTestElections(
	f *managerFixture,
	first uint64,
	count int,
) []budgetTestElection {
	elections := make([]budgetTestElection, 0, count)
	for idx := range count {
		election := budgetTestElection{
			slot: first + uint64(idx)*5, //nolint:gosec // small test index
			rbHash: lcommon.NewBlake2b256(
				fmt.Appendf(nil, "budget-rb-%d", idx),
			),
			ebHash: lcommon.NewBlake2b256(
				fmt.Appendf(nil, "budget-eb-%d", idx),
			),
		}
		f.mgr.ObserveAnnouncement(election.slot, election.rbHash, election.ebHash)
		elections = append(elections, election)
	}
	return elections
}

// deliverFullCommittee sends every committee member's CIP-0164 vote for
// election over connKey and returns the vote ids.
func (f *managerFixture) deliverFullCommittee(
	t *testing.T,
	connKey string,
	election budgetTestElection,
) []lcommon.LeiosVoteId {
	t.Helper()
	ids := make([]lcommon.LeiosVoteId, 0, len(f.members))
	for _, member := range f.members {
		proto := f.makePrototypeVote(t, member.VoterId, election.rbHash)
		require.NoError(t, f.mgr.HandleVote(connKey, lcommon.LeiosVote{
			AnnouncingRbHash: proto.AnnouncingRbHash,
			VoterId:          uint16(member.VoterId), //nolint:gosec // seat < 103
			VoteSignature:    proto.VoteSignature,
		}))
		ids = append(ids, lcommon.LeiosVoteId{
			SlotNo:  election.slot,
			VoterId: member.VoterId,
		})
	}
	return ids
}

func (f *managerFixture) certifiedElection(election budgetTestElection) bool {
	f.mgr.mu.Lock()
	defer f.mgr.mu.Unlock()
	for key, tally := range f.mgr.tallies {
		if key.slotNo == election.slot && tally.certBuilt {
			return true
		}
	}
	return false
}

// TestVoteManagerAdmitsFullCommitteeVotesForSeveralEndorserBlocksPerWindow
// reproduces a single upstream relaying a 103-seat committee's votes for four
// endorser blocks inside one verification window, as a block producer with
// one relay sees on Musashi. Every vote verifies, so none may be dropped for
// admission and each endorser block must reach quorum from this node's own
// verified votes. Charging verified votes against the per-peer budget drops
// every vote after the 128th and leaves the later blocks uncertified.
func TestVoteManagerAdmitsFullCommitteeVotesForSeveralEndorserBlocksPerWindow(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fixture := newManagerFixture(
			t,
			withLargeCommittee(budgetTestCommitteeSize),
			currentVoteSlot(500),
			withVoteRejectionMetrics,
		)
		require.Len(t, fixture.members, budgetTestCommitteeSize)
		elections := announceBudgetTestElections(fixture, 500, 4)
		require.Greater(
			t,
			len(elections)*budgetTestCommitteeSize,
			3*voteVerificationMaxPerPeer,
			"the scenario must exceed the per-peer budget several times over",
		)
		for _, election := range elections {
			ids := fixture.deliverFullCommittee(t, "relay", election)
			assert.Equal(t, budgetTestCommitteeSize,
				len(fixture.mgr.VotesByIds(ids)),
				"every verified vote for slot %d is retained", election.slot)
			assert.True(t, fixture.certifiedElection(election),
				"slot %d reaches quorum from locally verified votes", election.slot)
		}
		assert.Zero(t, fixture.rejectedAdmissions(),
			"verified votes must not be dropped for admission")
		assert.Zero(t, fixture.rejectedSignatures())
	})
}

// TestVoteManagerPeerBudgetStillBoundsFailedVerifications proves the per-peer
// budget still limits the signature checks a hostile connection can cause
// once its valid votes no longer count against it: after relaying a full
// committee's valid votes for four endorser blocks, the connection repeats a
// vote whose signature fails. Only voteVerificationMaxPerPeer copies reach
// BLS in the window; the rest are dropped at admission, and another
// connection's budget is untouched.
func TestVoteManagerPeerBudgetStillBoundsFailedVerifications(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fixture := newManagerFixture(
			t,
			withLargeCommittee(budgetTestCommitteeSize),
			currentVoteSlot(500),
			withVoteRejectionMetrics,
		)
		elections := announceBudgetTestElections(fixture, 500, 5)
		for _, election := range elections[:4] {
			fixture.deliverFullCommittee(t, "hostile", election)
		}
		require.Zero(t, fixture.rejectedAdmissions())

		// A signature over another announcement fails BLS for this one.
		// The id is never stored, so each copy passes the dedup check and
		// would be verified again without the budget. The invalid-vote
		// strikes report ErrPeerMisbehavior after voteInvalidPeerLimit
		// failures; the loop keeps sending, as a connection would whose
		// strikes are not tracked (strike map at capacity), to show the
		// budget is the bound that still holds.
		target := elections[4]
		bad := fixture.makePrototypeVote(t, 0, elections[0].rbHash)
		bad.AnnouncingRbHash = target.rbHash
		const attempts = 3 * voteVerificationMaxPerPeer
		for range attempts {
			err := fixture.mgr.HandlePrototypeVote("hostile", bad)
			if err != nil {
				require.ErrorIs(t, err, ErrPeerMisbehavior)
			}
		}
		assert.Equal(t, float64(voteVerificationMaxPerPeer),
			fixture.rejectedSignatures(),
			"failed verifications stay bounded by the per-peer budget")
		assert.Equal(t, float64(attempts-voteVerificationMaxPerPeer),
			fixture.rejectedAdmissions())
		assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
			SlotNo: target.slot, VoterId: 0,
		}}))

		otherBad := fixture.makePrototypeVote(t, 1, elections[0].rbHash)
		otherBad.AnnouncingRbHash = target.rbHash
		require.NoError(t, fixture.mgr.HandlePrototypeVote("other", otherBad))
		assert.Equal(t, float64(voteVerificationMaxPerPeer+1),
			fixture.rejectedSignatures(),
			"another connection's failed vote still reaches verification")
	})
}
