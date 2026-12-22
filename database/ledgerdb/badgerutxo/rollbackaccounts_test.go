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

package badgerutxo_test

import (
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

func rolledBackKeys(
	t *testing.T,
	s *badgerutxo.Store,
	after uint64,
) ([]badgerutxo.AccountCredential, bool) {
	t.Helper()
	got, complete, err := s.RolledBackAccounts(after)
	require.NoError(t, err)
	return got, complete
}

// rolledBackCreds returns the credentials of the accounts acct builds for keys.
func rolledBackCreds(keys ...byte) []badgerutxo.AccountCredential {
	out := make([]badgerutxo.AccountCredential, 0, len(keys))
	for _, k := range keys {
		r := acct(k, 0, 0, false, 0)
		out = append(out, badgerutxo.AccountCredential{Tag: r.Tag, Key: r.Key})
	}
	return out
}

// A rollback lists the credentials of the accounts whose rows it undid, in
// both rollback paths, and a rollback that undoes none lists none and is
// still complete.
func TestRolledBackAccountsListsTheUndoneAccounts(t *testing.T) {
	t.Parallel()
	for _, viaJournal := range []bool{true, false} {
		s := open(t, t.TempDir())
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		bootstrap(t, s, point(1, 0x01))
		applyAccounts(t, s, point(10, 0x10), acct(1, 'p', 0, true, 5))
		applyAccounts(t, s, point(20, 0x20),
			acct(1, 'q', 0, false, 7), acct(2, 'p', 0, true, 0))
		applyAccounts(t, s, point(30, 0x30), acct(3, 'p', 0, true, 0))
		start, err := s.RollbackSeq()
		require.NoError(t, err)

		rollTo := func(slot uint64, hash byte) {
			if viaJournal {
				_, err := s.Rollback(point(slot, hash))
				require.NoError(t, err)
				return
			}
			to := slot
			tip := point(slot, hash)
			_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
				DeleteNoncesAfter: &to,
			})
			require.NoError(t, err)
		}
		// Undoes only the block at 30, which changed account 3.
		rollTo(20, 0x20)
		keys, complete := rolledBackKeys(t, s, start)
		require.True(t, complete, "journal=%t", viaJournal)
		require.Equal(t, rolledBackCreds(3), keys, "journal=%t", viaJournal)

		// A rollback past slot 30 with no account change after 20.
		mid, err := s.RollbackSeq()
		require.NoError(t, err)
		rollTo(20, 0x20)
		keys, complete = rolledBackKeys(t, s, mid)
		require.True(t, complete, "journal=%t", viaJournal)
		require.Empty(t, keys, "journal=%t", viaJournal)

		// The list accumulates over every rollback since the value asked.
		rollTo(10, 0x10)
		keys, complete = rolledBackKeys(t, s, start)
		require.True(t, complete, "journal=%t", viaJournal)
		require.ElementsMatch(t, rolledBackCreds(1, 2, 3), keys, "journal=%t", viaJournal)

		// Nothing has rolled back since the current value.
		now, err := s.RollbackSeq()
		require.NoError(t, err)
		keys, complete = rolledBackKeys(t, s, now)
		require.True(t, complete, "journal=%t", viaJournal)
		require.Empty(t, keys, "journal=%t", viaJournal)
	}
}

// A counter value the store holds no list for is reported as incomplete, so
// the reader falls back to every credential.
func TestRolledBackAccountsReportsAMissingListIncomplete(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	applyAccounts(t, s, point(10, 0x10), acct(1, 'p', 0, true, 5))
	applyAccounts(t, s, point(20, 0x20), acct(2, 'p', 0, true, 5))
	start, err := s.RollbackSeq()
	require.NoError(t, err)
	_, err = s.Rollback(point(10, 0x10))
	require.NoError(t, err)
	_, complete := rolledBackKeys(t, s, start)
	require.True(t, complete)

	// The counter is ahead of every list the store ever wrote.
	_, complete, err = s.RolledBackAccounts(start + 10_000)
	require.NoError(t, err)
	require.False(t, complete)
	// A counter older than the lists the store keeps.
	for range 5000 {
		_, err = s.Rollback(point(10, 0x10))
		require.NoError(t, err)
	}
	_, complete = rolledBackKeys(t, s, start)
	require.False(t, complete, "the oldest lists are pruned")
	now, err := s.RollbackSeq()
	require.NoError(t, err)
	_, complete = rolledBackKeys(t, s, now-1)
	require.True(t, complete)
}

// Credentials that share a leading key byte, or a key under another tag, are
// listed apart, each with its tag and whole key.
func TestRolledBackAccountsKeepWholeCredentials(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	applyAccounts(t, s, point(10, 0x10), acct(9, 'p', 0, true, 0))
	start, err := s.RollbackSeq()
	require.NoError(t, err)
	longer := acct(1, 'p', 0, true, 5)
	longer.Key = []byte{1, 2, 3}
	script := acct(1, 'p', 0, true, 5)
	script.Tag = 1
	applyAccounts(t, s, point(20, 0x20), acct(1, 'q', 0, true, 7), longer, script)
	_, err = s.Rollback(point(10, 0x10))
	require.NoError(t, err)
	got, complete := rolledBackKeys(t, s, start)
	require.True(t, complete)
	require.ElementsMatch(t, []badgerutxo.AccountCredential{
		{Tag: 0, Key: []byte{1, 1}},
		{Tag: 0, Key: []byte{1, 2, 3}},
		{Tag: 1, Key: []byte{1, 1}},
	}, got)
}
