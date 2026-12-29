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

package utxoset_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/stretchr/testify/require"
)

// A reward write larger than one store transaction holds is applied in
// chunks, in order: here a wipe of the epoch ahead of 60,000 outputs, each
// of which is a row, an index row and two journal entries.
func TestRewardWriteLargerThanAStoreTransactionIsApplied(t *testing.T) {
	t.Parallel()
	testutil.SkipUnderRace(
		t,
		"single-goroutine write of 60k reward outputs across "+
			"store transactions; the chunked write is asserted in the "+
			"un-instrumented jobs",
	)
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })

	const outputs = 60_000
	pool := bytes.Repeat([]byte{0xd1}, 28)
	changes := []ledger.RewardOutputChange{{
		Kind: ledger.RewardOutputWipe, Output: models.RewardAccountOutput{Epoch: 5},
	}}
	for i := range outputs {
		key := make([]byte, 28)
		binary.BigEndian.PutUint32(key, uint32(i)) //nolint:gosec // a test index
		changes = append(changes, ledger.RewardOutputChange{
			Kind: ledger.RewardOutputPut, Slot: 10,
			Output: models.RewardAccountOutput{
				Epoch: 5, StakingKey: key, PoolKeyHash: pool, RewardType: "member",
				Amount: types.Uint64(uint64(i) + 1), Spendable: true,
				CapturedSlot: 10, BoundarySlot: 20,
			},
		})
	}
	require.NoError(t, set.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		RewardOutputs: changes,
	}))

	epochs, err := set.RewardOutputEpochs(nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{5}, epochs)
	for _, i := range []int{0, outputs / 2, outputs - 1} {
		key := make([]byte, 28)
		binary.BigEndian.PutUint32(key, uint32(i)) //nolint:gosec // a test index
		rows, err := set.CredentialRewardOutputs(0, key, nil)
		require.NoError(t, err)
		require.Len(t, rows, 1, "output %d", i)
		require.Equal(t, types.Uint64(uint64(i)+1), rows[0].Amount)
	}
	got, err := set.EpochRewardOutputs(5, outputs+1, nil)
	require.NoError(t, err)
	require.Len(t, got, outputs, "every output has its index row")
}

// AccountsWithRewardOutputsAt reads a credential that refs names more than
// once only once, so its output rows are not repeated.
func TestAccountsWithRewardOutputsAtReadsARepeatedCredentialOnce(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })

	key := bytes.Repeat([]byte{0xd2}, 28)
	require.NoError(t, set.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		Accounts: []ledger.AccountChange{{Slot: 10, Account: models.Account{
			StakingKey: key, Active: true, Reward: 1, CreatedSlot: 10, AddedSlot: 10,
		}}},
		RewardOutputs: []ledger.RewardOutputChange{{
			Kind: ledger.RewardOutputPut, Slot: 10,
			Output: models.RewardAccountOutput{
				Epoch: 5, StakingKey: key, PoolKeyHash: bytes.Repeat([]byte{0xd3}, 28),
				RewardType: "member", Amount: 3, Spendable: true,
				CapturedSlot: 10, BoundarySlot: 20,
			},
		}},
		RewardRounds: []ledger.RewardRoundChange{{
			Round: models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 20},
		}},
	}))

	ref := models.NewStakeCredentialRef(0, key)
	var scanned []models.StakeCredentialRef
	scan := func(tag uint8, key []byte) error {
		scanned = append(scanned, models.NewStakeCredentialRef(tag, bytes.Clone(key)))
		return nil
	}
	require.NoError(t, set.ForEachEpochRewardCredential(5, nil, scan))
	require.Equal(t, []models.StakeCredentialRef{ref}, scanned)
	scanned = nil
	beforeOutput := uint64(5)
	require.NoError(t, set.ForEachEpochRewardCredential(5, &beforeOutput, scan))
	require.Empty(t, scanned)
	accounts, outputs, rounds, err := set.AccountsWithRewardOutputsAt(
		t.Context(), []models.StakeCredentialRef{ref, ref}, 30,
	)
	require.NoError(t, err)
	require.Len(t, accounts, 1)
	require.Equal(t, types.Uint64(1), accounts[ref.MapKey()].Reward)
	require.Len(t, outputs[ref.MapKey()], 1,
		"a repeated credential's output rows were read once per mention")
	require.Equal(t, map[uint64]models.RewardCreditRound{
		5: {SnapshotEpoch: 5, BoundarySlot: 20},
	}, rounds)

	before := set.JournalEntriesVisited()
	accounts, outputs, _, err = set.AccountsWithRewardOutputsAt(t.Context(), nil, 5)
	require.NoError(t, err)
	require.Empty(t, accounts)
	require.Empty(t, outputs)
	require.Zero(t, set.JournalEntriesVisited()-before,
		"a read of no credential walked the state journal")
}
