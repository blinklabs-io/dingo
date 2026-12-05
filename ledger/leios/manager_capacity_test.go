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
	"math/big"
	"slices"
	"testing"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/stretchr/testify/require"
)

// fillLegacyVoteRecords fills the ledger to the given count from a separate
// epoch. Its synthetic pools share one registered key and sign the same
// message. The first vote goes through ordinary admission. We populate the
// other seats directly to avoid repeating verification and pruning.
func (f *managerFixture) fillLegacyVoteRecords(t *testing.T, target int) {
	t.Helper()
	m := f.mgr
	m.mu.Lock()
	count := target - len(m.voteRecords)
	m.mu.Unlock()
	require.Positive(t, count)

	const epoch = 6
	const slot = epoch * testSlotsPerEpoch
	// Keep one seat unfilled and require all the stake to reach quorum,
	// so the filler cannot produce a certificate or notify subscribers.
	pools := make(map[string]uint64, count+1)
	keys := make(map[string]*bls12381.G2Affine, count+1)
	key := f.keys[f.members[0].VoterId].PublicKey()
	for i := range count + 1 {
		pool := fmt.Sprintf("%056x", i+1)
		pools[pool] = 1
		keys[pool] = key
	}
	total := uint64(len(pools))
	committee, err := ComputeCommittee(
		epoch, CommitteeSnapshotEpoch(epoch), pools, total, total,
	)
	require.NoError(t, err)
	m.mu.Lock()
	m.committees[epoch] = &epochEntry{
		committee: committee, tau: big.NewRat(1, 1), onChainKeys: keys,
	}
	m.mu.Unlock()

	ebHash := lcommon.NewBlake2b256([]byte("capacity fixture"))
	legacy := f.makeVote(t, 0, slot, ebHash)
	require.NoError(t, m.HandleLegacyVote("capacity fixture", legacy))

	m.mu.Lock()
	defer m.mu.Unlock()
	seedID := lcommon.LeiosVoteId{SlotNo: slot, VoterId: legacy.VoterId}
	seed := m.votesById[seedID]
	require.NotNil(t, seed)
	record := m.voteRecords[seedID]
	tally := m.tallies[tallyKey{slotNo: slot, ebHash: ebHash}]
	require.NotNil(t, tally)
	require.Len(t, tally.verifiedVotes, 1)
	verified := tally.verifiedVotes[0]

	entries := make([]storedVote, count-1)
	m.voteLog = slices.Grow(m.voteLog, len(entries))
	tally.verifiedVotes = slices.Grow(tally.verifiedVotes, len(entries))
	seedStake := tally.verifiedStake
	for i := range entries {
		voterID := seedID.VoterId + uint64(i) + 1
		sv := &entries[i]
		*sv = *seed
		sv.vote.voterId = voterID
		sv.seq = m.nextSeq
		m.nextSeq++
		id := lcommon.LeiosVoteId{SlotNo: slot, VoterId: voterID}
		m.voteRecords[id] = record
		m.votesById[id] = sv
		m.voteLog = append(m.voteLog, sv)
		verified.VoterId = voterID
		tally.verifiedVotes = append(tally.verifiedVotes, verified)
		tally.observedStake += seedStake
		tally.verifiedStake += seedStake
	}
	m.enforceSizeLocked()
	m.updateRecordsGaugeLocked()
	require.Len(t, m.voteRecords, target)
}

// fillPendingPrototypeVotes sets up the pending store of a single peer.
// Until the ranking block is known, the distinct seats are just decoded
// candidates. One signature for that block is sufficient for the fixture.
func (f *managerFixture) fillPendingPrototypeVotes(
	t *testing.T,
	conn string,
) lcommon.Blake2b256 {
	t.Helper()
	m := f.mgr
	rbHash := lcommon.NewBlake2b256([]byte("pending capacity fixture"))
	vote := f.makePrototypeVote(t, 0, rbHash)
	require.NoError(t, m.HandlePrototypeVote(conn, vote))

	m.mu.Lock()
	defer m.mu.Unlock()
	byVoter := m.pendingVotes[rbHash]
	require.Len(t, byVoter[vote.VoterId], 1)
	seenAt := byVoter[vote.VoterId][0].seenAt.Add(time.Nanosecond)
	votes := make([]pendingPrototypeVote, voteRecordMaxEntries-1)
	for i := range votes {
		vote.VoterId = uint64(i) + 1
		votes[i] = pendingPrototypeVote{connKey: conn, vote: vote, seenAt: seenAt}
		byVoter[vote.VoterId] = votes[i : i+1 : i+1]
	}
	m.pendingVoteCount += len(votes)
	m.pendingVoteCountByConn[conn] += len(votes)
	require.Equal(t, voteRecordMaxEntries, m.pendingVoteCount)
	return rbHash
}
