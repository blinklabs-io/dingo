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
	"encoding/binary"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestBoundaryStakePastSlotWalksTheJournalOnce bounds the work of the stake
// reads GetStakeDistribution2 and GetRewardInfoPools make at a slot behind the
// tip. Every account changed after the slot has its earlier state in the set's
// journal, and reading that state one account at a time walks the journal
// after the slot once per account: quadratic in the changes since the slot,
// so a point a few hundred blocks back takes minutes.
func TestBoundaryStakePastSlotWalksTheJournalOnce(t *testing.T) {
	t.Parallel()

	const accounts = 300
	ls, db := newGovStateLedger(t, models.Epoch{
		EpochId: 1, StartSlot: 100, LengthInSlots: 432_000,
		EraId: eras.ConwayEraDesc.Id,
	})
	pool := repeatedBytes(28, 0xa5)
	key := func(i int) []byte {
		k := make([]byte, 28)
		k[0] = 0xa0
		binary.BigEndian.PutUint32(k[1:], uint32(i))
		return k
	}
	account := func(i int, slot uint64, reward uint64) AccountChange {
		return AccountChange{Slot: slot, Account: models.Account{
			StakingKey: key(i), Active: true, Pool: pool,
			CreatedSlot: 10, AddedSlot: slot,
			Reward: dbtypes.Uint64(reward),
		}}
	}
	var seeded, changed LedgerChanges
	for i := range accounts {
		seeded.Accounts = append(seeded.Accounts, account(i, 10, 1))
		changed.Accounts = append(changed.Accounts, account(i, 110, 6))
	}
	fxSeed(t, db, seeded)
	tip := ocommon.NewPoint(110, repeatedBytes(32, 0x0b))
	fxCommitAt(t, db, tip, changed)
	require.NoError(t, db.SetTip(ochainsync.Tip{Point: tip}, nil))
	set, ok := LiveSetOfForTest(db)
	require.True(t, ok)
	counter, ok := set.(interface{ JournalEntriesVisited() uint64 })
	require.True(t, ok, "the set counts the journal entries it reads")

	before := counter.JournalEntriesVisited()
	stakes, delegators, err := ls.ledgerDB().GetEpochBoundaryStakeByPools(
		[][]byte{pool}, 100, 0, nil, 0, 0, nil,
	)
	require.NoError(t, err)
	inputs, err := ls.ledgerDB().GetEpochBoundaryRewardStakeInputsForPools(
		[][]byte{pool}, 100, 0, nil, 0, 0, nil,
	)
	require.NoError(t, err)
	visited := counter.JournalEntriesVisited() - before

	// The balance as of slot 100 is the seeded one, not the one at the tip.
	require.Equal(t, uint64(accounts), stakes[string(pool)])
	require.Equal(t, uint64(accounts), delegators[string(pool)])
	require.Len(t, inputs, accounts)
	for _, in := range inputs {
		require.Equal(t, dbtypes.Uint64(1), in.Stake)
	}
	// The journal after the slot holds one entry per account. Each read
	// walks it a bounded number of times; one walk per account would visit
	// about accounts*accounts entries.
	require.LessOrEqual(t, visited, uint64(10*accounts),
		"a stake read behind the tip walked the state journal once per account")
}
