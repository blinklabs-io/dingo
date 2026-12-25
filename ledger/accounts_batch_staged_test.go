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
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// batchAccountSet is a set whose committed accounts a read answers one at a
// time, as of a slot, or in one batch. The batch answer carries the committed
// reward, the as-of answer the slot as its reward, and batchCalls counts the
// batch reads, so a read shows which path answered it.
type batchAccountSet struct {
	*memSummarySet
	AccountReader
	committed   map[string]*models.Account
	batchCalls  atomic.Int64
	activeCalls atomic.Int64
	asOfActive  *bool
}

func (*batchAccountSet) AccountsLoaded() (bool, error) { return true, nil }

func (s *batchAccountSet) Account(
	tag uint8, key []byte,
) (*models.Account, error) {
	return s.committed[models.NewStakeCredentialRef(tag, key).MapKey()], nil
}

func (s *batchAccountSet) AccountAt(
	tag uint8, key []byte, slot uint64,
) (*models.Account, error) {
	a := s.committed[models.NewStakeCredentialRef(tag, key).MapKey()]
	if a == nil {
		return nil, nil
	}
	at := *a
	at.Reward = types.Uint64(slot)
	if s.asOfActive != nil {
		at.Active = *s.asOfActive
	}
	return &at, nil
}

func (s *batchAccountSet) AccountsByCredential(
	refs []models.StakeCredentialRef,
) (map[string]*models.Account, error) {
	s.batchCalls.Add(1)
	out := make(map[string]*models.Account, len(refs))
	for _, ref := range refs {
		if a := s.committed[ref.MapKey()]; a != nil {
			out[ref.MapKey()] = a
		}
	}
	return out, nil
}

func (s *batchAccountSet) ActiveAccountsByCredential(
	refs []models.StakeCredentialRef,
) (map[string]struct{}, error) {
	s.activeCalls.Add(1)
	out := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if a := s.committed[ref.MapKey()]; a != nil && a.Active {
			out[ref.MapKey()] = struct{}{}
		}
	}
	return out, nil
}

func newBatchAccountSet(rewards ...uint64) (*batchAccountSet, []models.StakeCredentialRef) {
	s := &batchAccountSet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		},
		committed: map[string]*models.Account{},
	}
	refs := make([]models.StakeCredentialRef, 0, len(rewards))
	for i, reward := range rewards {
		a := delegAccount(byte(i+1), delegDRepA, models.DrepTypeAddrKeyHash, true)
		a.Reward = types.Uint64(reward)
		ref := models.NewStakeCredentialRef(0, a.StakingKey)
		s.committed[ref.MapKey()] = &a
		refs = append(refs, ref)
	}
	return s, refs
}

// With no staged account change or rollback the batch read answers, and the
// per-account path is not used.
func TestGetAccountsByCredentialBatchesWhenNothingIsStaged(t *testing.T) {
	t.Parallel()
	set, refs := newBatchAccountSet(10, 20)
	ls := overlayLedger(&utxoSetBatch{})
	ls.config.UtxoSet = set

	got, err := stagingLedgerDB{ls: ls}.GetAccountsByCredential(
		t.Context(), refs, true, nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, types.Uint64(10), got[refs[0].MapKey()].Reward)
	require.Equal(t, types.Uint64(20), got[refs[1].MapKey()].Reward)
	require.EqualValues(t, 1, set.batchCalls.Load())
}

// A staged account change is read as staged, not as the set holds it.
func TestGetAccountsByCredentialReadsStagedAccountChange(t *testing.T) {
	t.Parallel()
	set, refs := newBatchAccountSet(10, 20)
	staged := *set.committed[refs[0].MapKey()]
	staged.Reward = 999
	ls := overlayLedger(&utxoSetBatch{
		accounts: []AccountChange{{Slot: 50, Account: staged}},
	})
	ls.config.UtxoSet = set

	got, err := stagingLedgerDB{ls: ls}.GetAccountsByCredential(
		t.Context(), refs, true, nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, types.Uint64(999), got[refs[0].MapKey()].Reward,
		"the staged change wins over the set")
	require.Equal(t, types.Uint64(20), got[refs[1].MapKey()].Reward)
	require.Zero(t, set.batchCalls.Load(), "a staged change keeps the per-account path")
}

// A staged rollback reads the set as the rollback will leave it, and drops
// the staged changes after its slot.
func TestGetAccountsByCredentialReadsStagedRollback(t *testing.T) {
	t.Parallel()
	set, refs := newBatchAccountSet(10, 20)
	kept := *set.committed[refs[0].MapKey()]
	kept.Reward = 111
	dropped := *set.committed[refs[1].MapKey()]
	dropped.Reward = 222
	ls := overlayLedger(
		&utxoSetBatch{accounts: []AccountChange{
			{Slot: 50, Account: kept}, {Slot: 150, Account: dropped},
		}},
		rollbackBatch(100),
	)
	ls.config.UtxoSet = set

	got, err := stagingLedgerDB{ls: ls}.GetAccountsByCredential(
		t.Context(), refs, true, nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, types.Uint64(111), got[refs[0].MapKey()].Reward,
		"the change before the rollback target survives")
	require.Equal(t, types.Uint64(100), got[refs[1].MapKey()].Reward,
		"the change after the target is dropped and the set is read as of it")
	require.Zero(t, set.batchCalls.Load(), "a staged rollback keeps the per-account path")
}

// A staged rollback alone is read as of its slot: the batch read would
// return the committed account and miss it.
func TestGetAccountsByCredentialReadsAsOfBareRollback(t *testing.T) {
	t.Parallel()
	set, refs := newBatchAccountSet(10)
	ls := overlayLedger(rollbackBatch(100))
	ls.config.UtxoSet = set

	got, err := stagingLedgerDB{ls: ls}.GetAccountsByCredential(
		t.Context(), refs, true, nil,
	)
	require.NoError(t, err)
	require.Equal(t, types.Uint64(100), got[refs[0].MapKey()].Reward)
	require.Zero(t, set.batchCalls.Load())
}

func TestGetActiveAccountsByCredentialUsesBatchAndStagedView(t *testing.T) {
	t.Parallel()
	set, refs := newBatchAccountSet(10, 20)
	inactive := *set.committed[refs[1].MapKey()]
	inactive.Active = false
	set.committed[refs[1].MapKey()] = &inactive
	missing := models.NewStakeCredentialRef(0, []byte{0xff})
	refs = append(refs, missing)
	ls := overlayLedger(&utxoSetBatch{})
	ls.config.UtxoSet = set
	read := func() map[string]struct{} {
		t.Helper()
		got, err := stagingLedgerDB{ls: ls}.GetActiveAccountsByCredential(
			t.Context(), refs, nil,
		)
		require.NoError(t, err)
		return got
	}
	require.Equal(t, map[string]struct{}{refs[0].MapKey(): {}}, read())
	require.EqualValues(t, 1, set.activeCalls.Load())
	require.Zero(t, set.batchCalls.Load())

	staged := *set.committed[refs[1].MapKey()]
	staged.Active = true
	ls = overlayLedger(&utxoSetBatch{
		accounts: []AccountChange{{Slot: 50, Account: staged}},
	})
	ls.config.UtxoSet = set
	require.Equal(t, map[string]struct{}{
		refs[0].MapKey(): {}, refs[1].MapKey(): {},
	}, read())
	require.EqualValues(t, 1, set.activeCalls.Load())

	rollbackActive := false
	set.asOfActive = &rollbackActive
	ls = overlayLedger(rollbackBatch(100))
	ls.config.UtxoSet = set
	require.Empty(t, read())
	require.EqualValues(t, 1, set.activeCalls.Load())
}
