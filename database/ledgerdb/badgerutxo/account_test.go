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
	"bytes"
	"encoding/binary"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func BenchmarkAccountsByCredential(b *testing.B) {
	const count = 10_000
	s, err := badgerutxo.Open(b.TempDir())
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, s.Close()) })
	require.NoError(
		b,
		s.Bootstrap(point(1, 1), func(func(badgerutxo.Output) error) error {
			return nil
		}),
	)
	refs := make([]badgerutxo.AccountRef, 0, count)
	require.NoError(
		b,
		s.LoadAccounts(func(put func(badgerutxo.AccountRow) error) error {
			for i := range count {
				key := make([]byte, 28)
				binary.BigEndian.PutUint32(
					key[24:],
					uint32(i),
				) //nolint:gosec // bounded benchmark index
				refs = append(refs, badgerutxo.AccountRef{Key: key})
				if err := put(badgerutxo.AccountRow{Key: key, Active: true}); err != nil {
					return err
				}
			}
			return nil
		}),
	)
	sparse := make([]badgerutxo.AccountRef, 0, count/100)
	for i := 0; i < count; i += 100 {
		sparse = append(sparse, refs[i])
	}
	reversed := slices.Clone(sparse)
	slices.Reverse(reversed)
	for _, tc := range []struct {
		name string
		refs []badgerutxo.AccountRef
	}{
		{"dense", refs}, {"sparse", sparse}, {"sparse-reversed", reversed},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				seen := 0
				err := s.AccountsByCredential(
					tc.refs,
					func(badgerutxo.AccountRow) error {
						seen++
						return nil
					},
				)
				if err != nil || seen != len(tc.refs) {
					b.Fatalf(
						"read %d of %d accounts: %v",
						seen,
						len(tc.refs),
						err,
					)
				}
			}
		})
	}
}

// Not t.Parallel: AllocsPerRun measures process-wide allocations.
func TestAccountsByCredentialDenseAllocations(t *testing.T) {
	const count = 128
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 1))
	refs := make([]badgerutxo.AccountRef, 0, count)
	rows := make([]badgerutxo.AccountRow, 0, count)
	for i := range count {
		key := binary.BigEndian.AppendUint32(
			nil,
			uint32(i),
		) //nolint:gosec // bounded test index
		refs = append(refs, badgerutxo.AccountRef{Key: key})
		rows = append(rows, badgerutxo.AccountRow{Key: key, Active: true})
	}
	applyAccounts(t, s, point(10, 10), rows...)
	var seen int
	var readErr error
	allocs := testing.AllocsPerRun(3, func() {
		seen = 0
		readErr = s.AccountsByCredential(
			refs,
			func(badgerutxo.AccountRow) error {
				seen++
				return nil
			},
		)
	})
	require.NoError(t, readErr)
	require.Equal(t, count, seen)
	require.Less(
		t,
		allocs,
		float64(500),
		"dense account reads allocated per key",
	)
}

func TestAccountsByCredentialOrderedRowsAndGaps(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 1))
	var rows []badgerutxo.AccountRow
	for i := range 100 {
		rows = append(rows, badgerutxo.AccountRow{
			Tag: 0, Key: binary.BigEndian.AppendUint32(nil, uint32(i)), //nolint:gosec // bounded test index
			Active: i%2 == 0,
		})
	}
	rows = append(rows, badgerutxo.AccountRow{
		Tag: 1, Key: binary.BigEndian.AppendUint32(nil, 0), Active: false,
	})
	applyAccounts(t, s, point(10, 10), rows...)
	refs := make([]badgerutxo.AccountRef, 0, 54)
	for i := range 50 {
		refs = append(refs, badgerutxo.AccountRef{
			Key: binary.BigEndian.AppendUint32(
				nil,
				uint32(2*i),
			), //nolint:gosec // bounded test index
		})
	}
	refs = append(
		refs,
		refs[len(refs)-1],
		badgerutxo.AccountRef{Key: binary.BigEndian.AppendUint32(nil, 99)},
		badgerutxo.AccountRef{Key: binary.BigEndian.AppendUint32(nil, 100)},
		badgerutxo.AccountRef{
			Tag: 1,
			Key: binary.BigEndian.AppendUint32(nil, 0),
		},
	)
	type observed struct {
		tag    uint8
		key    uint32
		active bool
	}
	var got []observed
	err := s.AccountsByCredential(refs, func(row badgerutxo.AccountRow) error {
		got = append(
			got,
			observed{row.Tag, binary.BigEndian.Uint32(row.Key), row.Active},
		)
		return nil
	})
	require.NoError(t, err)
	want := make([]observed, 0, 53)
	for i := range 50 {
		want = append(
			want,
			observed{0, uint32(2 * i), true},
		) //nolint:gosec // bounded test index
	}
	want = append(
		want,
		observed{0, 98, true},
		observed{0, 99, false},
		observed{1, 0, false},
	)
	require.Equal(t, want, got)
	var active []observed
	err = s.ActiveAccountsByCredential(refs, func(ref badgerutxo.AccountRef) error {
		active = append(active, observed{ref.Tag, binary.BigEndian.Uint32(ref.Key), true})
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, want[:51], active)
}

func acct(key byte, pool, drep byte, active bool, reward uint64) badgerutxo.AccountRow {
	r := badgerutxo.AccountRow{
		Tag: 0, Key: []byte{key, key}, Active: active, Reward: reward,
	}
	if pool != 0 {
		r.Pool = []byte{pool}
	}
	if drep != 0 {
		r.Drep = []byte{drep}
	}
	return r
}

func applyAccounts(
	t *testing.T,
	s *badgerutxo.Store,
	tip ocommon.Point,
	rows ...badgerutxo.AccountRow,
) {
	t.Helper()
	puts := make([]badgerutxo.AccountPut, 0, len(rows))
	for _, r := range rows {
		puts = append(puts, badgerutxo.AccountPut{Slot: tip.Slot, Row: r})
	}
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Accounts: puts})
	require.NoError(t, err)
}

func byPool(t *testing.T, s *badgerutxo.Store, pool byte) []byte {
	t.Helper()
	var keys []byte
	require.NoError(t, s.AccountsByPool([]byte{pool}, func(r badgerutxo.AccountRow) error {
		keys = append(keys, r.Key[0])
		return nil
	}))
	return keys
}

func byDrep(t *testing.T, s *badgerutxo.Store, drep byte) []byte {
	t.Helper()
	var keys []byte
	require.NoError(t, s.AccountsByDrep(0, []byte{drep}, func(r badgerutxo.AccountRow) error {
		keys = append(keys, r.Key[0])
		return nil
	}))
	return keys
}

func TestAccountRefsByDrepsFollowsActiveDelegation(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	read := func(dreps ...byte) []badgerutxo.AccountRef {
		t.Helper()
		keys := make([]badgerutxo.AccountRef, 0, len(dreps))
		for _, drep := range dreps {
			keys = append(keys, badgerutxo.AccountRef{Key: []byte{drep}})
		}
		var refs []badgerutxo.AccountRef
		require.NoError(t, s.AccountRefsByDreps(keys, func(ref badgerutxo.AccountRef) error {
			refs = append(refs, ref)
			return nil
		}))
		return refs
	}
	applyAccounts(t, s, point(10, 0x10),
		acct(1, 0, 'd', true, 0),
		acct(2, 0, 'd', true, 0),
		acct(3, 0, 'd', false, 0),
		acct(4, 0, 'e', true, 0),
	)
	require.Equal(t, []badgerutxo.AccountRef{
		{Tag: 0, Key: []byte{1, 1}},
		{Tag: 0, Key: []byte{2, 2}},
	}, read('d'))
	require.Equal(t, []badgerutxo.AccountRef{
		{Tag: 0, Key: []byte{4, 4}},
		{Tag: 0, Key: []byte{1, 1}},
		{Tag: 0, Key: []byte{2, 2}},
	}, read('e', 'd', 'd'))
	require.Empty(t, read())
	require.Empty(t, read('f'))
	applyAccounts(t, s, point(20, 0x20),
		acct(1, 0, 'e', true, 0),
		acct(2, 0, 'd', false, 0),
	)
	require.Empty(t, read('d'))
	require.Equal(t, []badgerutxo.AccountRef{
		{Tag: 0, Key: []byte{1, 1}},
		{Tag: 0, Key: []byte{4, 4}},
	}, read('e'))
}

// The secondary keys follow an account's delegation and drop it when it
// stops being active.
func TestAccountSecondaryKeysFollowTheAccount(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	applyAccounts(t, s, point(10, 0x10),
		acct(1, 'p', 'd', true, 5), acct(2, 'p', 0, true, 0))
	require.Equal(t, []byte{1, 2}, byPool(t, s, 'p'))
	require.Equal(t, []byte{1}, byDrep(t, s, 'd'))
	applyAccounts(t, s, point(20, 0x20),
		acct(1, 'q', 'd', true, 5), acct(2, 'p', 0, false, 0))
	require.Empty(t, byPool(t, s, 'p'))
	require.Equal(t, []byte{1}, byPool(t, s, 'q'))
	r, ok, err := s.Account(0, []byte{2, 2})
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, r.Active)
}

func TestAccountsByCredentialMatchesIndividualReads(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	applyAccounts(t, s, point(10, 0x10),
		acct(1, 'p', 0, true, 5),
		acct(2, 'q', 0, false, 7),
	)
	refs := []badgerutxo.AccountRef{
		{Tag: 0, Key: []byte{2, 2}},
		{Tag: 0, Key: []byte{3, 3}},
		{Tag: 0, Key: []byte{1, 1}},
	}
	got := make(map[byte]badgerutxo.AccountRow)
	err := s.AccountsByCredential(refs, func(row badgerutxo.AccountRow) error {
		got[row.Key[0]] = row
		return nil
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	for _, ref := range refs {
		row, ok, err := s.Account(ref.Tag, ref.Key)
		require.NoError(t, err)
		batched, inBatch := got[ref.Key[0]]
		require.Equal(t, ok, inBatch, "presence of account %x", ref.Key)
		if ok {
			require.Equal(t, row, batched)
		}
	}
}

func TestActiveAccountsByCredentialExcludesInactiveAndMissing(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	applyAccounts(t, s, point(10, 0x10),
		acct(1, 'p', 0, true, 5),
		acct(2, 'q', 0, false, 7),
	)
	refs := []badgerutxo.AccountRef{
		{Tag: 0, Key: []byte{2, 2}},
		{Tag: 0, Key: []byte{3, 3}},
		{Tag: 0, Key: []byte{1, 1}},
	}
	var got []byte
	err := s.ActiveAccountsByCredential(refs, func(ref badgerutxo.AccountRef) error {
		got = append(got, ref.Key[0])
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []byte{1}, got)
}

func TestActiveAccountsByCredentialMatchesAccountDecoder(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))

	ref := badgerutxo.AccountRef{Key: []byte{16}}
	key := badgerutxo.AccountRowKey(ref.Tag, ref.Key)
	legacy := make([]byte, 42) // fixed fields and two empty byte strings
	legacy[1] = 1
	current := append(bytes.Clone(legacy), make([]byte, 9)...)
	activated := bytes.Clone(current)
	activated[42] = 1
	binary.BigEndian.PutUint64(activated[43:], 7)
	badPool := bytes.Clone(legacy)
	binary.BigEndian.PutUint32(badPool[34:], 1)
	badDrep := bytes.Clone(legacy)
	binary.BigEndian.PutUint32(badDrep[38:], 1)
	badFlag := bytes.Clone(current)
	badFlag[42] = 2
	badEpoch := bytes.Clone(current)
	binary.BigEndian.PutUint64(badEpoch[43:], 1)

	cases := []struct {
		name            string
		value           []byte
		active          bool
		activation      bool
		activationEpoch uint64
		malformed       bool
	}{
		{"legacy active", legacy, true, false, 0, false},
		{"legacy inactive", append([]byte{0, 0}, legacy[2:]...), false, false, 0, false},
		{"current unactivated", current, true, false, 0, false},
		{"current activated", activated, true, true, 7, false},
		{"short header", legacy[:33], false, false, 0, true},
		{"truncated pool", badPool, false, false, 0, true},
		{"truncated drep", badDrep, false, false, 0, true},
		{"short tail", append(bytes.Clone(legacy), 1), false, false, 0, true},
		{"invalid tail flag", badFlag, false, false, 0, true},
		{"inactive tail with epoch", badEpoch, false, false, 0, true},
		{"extra tail byte", append(bytes.Clone(current), 0), false, false, 0, true},
	}

	ordered := make([]badgerutxo.AccountRef, 32)
	for i := range ordered {
		ordered[i].Key = []byte{byte(i)} //nolint:gosec // bounded test index
	}
	for _, path := range []struct {
		name string
		refs []badgerutxo.AccountRef
	}{{"point", []badgerutxo.AccountRef{ref}}, {"scan", ordered}} {
		t.Run(path.name, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					require.NoError(t, s.PutRawForTest(key, tc.value))
					var rows []badgerutxo.AccountRow
					fullErr := s.AccountsByCredential(path.refs, func(row badgerutxo.AccountRow) error {
						rows = append(rows, row)
						return nil
					})
					var active []badgerutxo.AccountRef
					fastErr := s.ActiveAccountsByCredential(path.refs, func(got badgerutxo.AccountRef) error {
						active = append(active, got)
						return nil
					})
					if tc.malformed {
						require.Error(t, fullErr)
						require.EqualError(t, fastErr, fullErr.Error())
						require.Empty(t, rows)
						require.Empty(t, active)
						return
					}
					require.NoError(t, fullErr)
					require.NoError(t, fastErr)
					require.Len(t, rows, 1)
					require.Equal(t, tc.active, rows[0].Active)
					require.Equal(t, tc.activation, rows[0].InactivityActivation)
					require.Equal(t, tc.activationEpoch, rows[0].InactivityActivationEpoch)
					if tc.active {
						require.Equal(t, []badgerutxo.AccountRef{ref}, active)
					} else {
						require.Empty(t, active)
					}
				})
			}
		})
	}
}

// Activation provenance survives restart, while an account encoded by the
// previous format remains readable with no invented membership.
func TestAccountInactivityActivationEncoding(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := open(t, dir)
	bootstrap(t, s, point(1, 0x01))
	r := acct(1, 'p', 0, true, 5)
	r.InactivityActivation = true
	r.InactivityActivationEpoch = 7
	applyAccounts(t, s, point(10, 0x10), r)
	require.NoError(t, s.Close())

	s = open(t, dir)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	got, ok, err := s.Account(r.Tag, r.Key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, r, got)

	legacy, err := badgerutxo.DecodeLegacyAccountForTest(r)
	require.NoError(t, err)
	require.False(t, legacy.InactivityActivation)
	require.Zero(t, legacy.InactivityActivationEpoch)
}

// Migrating a legacy account patches only journal states after activation, so
// rollback keeps the membership at and after the boundary and removes it
// before the boundary.
func TestLoadAccountInactivityActivationPreservesRollback(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	before := acct(1, 'p', 0, true, 5)
	applyAccounts(t, s, point(5, 0x05), before)
	stamped := before
	stamped.ExpirationEpoch = 3
	applyAccounts(t, s, point(10, 0x10), stamped)
	after := stamped
	after.Active = false
	applyAccounts(t, s, point(20, 0x20), after)

	members := map[string]struct{}{string(append([]byte{before.Tag}, before.Key...)): {}}
	require.NoError(t, s.LoadAccountInactivityActivation(1, 10, members))
	at15, ok, err := s.AccountAt(before.Tag, before.Key, 15)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, at15.InactivityActivation)
	require.Equal(t, uint64(1), at15.InactivityActivationEpoch)
	at9, ok, err := s.AccountAt(before.Tag, before.Key, 9)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, at9.InactivityActivation)
	require.Zero(t, at9.InactivityActivationEpoch)
}

// A rollback restores every account to its state at the target, newest
// change first, in both rollback paths, including removing an account
// created after it.
func TestRollbackRestoresAccounts(t *testing.T) {
	t.Parallel()
	for _, viaJournal := range []bool{true, false} {
		s := open(t, t.TempDir())
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		bootstrap(t, s, point(1, 0x01))
		applyAccounts(t, s, point(10, 0x10), acct(1, 'p', 0, true, 5))
		applyAccounts(t, s, point(20, 0x20),
			acct(1, 'q', 'd', true, 7), acct(2, 'p', 0, true, 0))
		applyAccounts(t, s, point(30, 0x1e), acct(1, 'r', 0, false, 9))
		if viaJournal {
			_, err := s.Rollback(point(10, 0x10))
			require.NoError(t, err)
		} else {
			to := uint64(15)
			tip := point(15, 0x0f)
			_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
				DeleteNoncesAfter: &to,
			})
			require.NoError(t, err)
		}
		r, ok, err := s.Account(0, []byte{1, 1})
		require.NoError(t, err)
		require.True(t, ok, "journal=%t", viaJournal)
		require.Equal(t, acct(1, 'p', 0, true, 5), r, "journal=%t", viaJournal)
		_, ok, err = s.Account(0, []byte{2, 2})
		require.NoError(t, err)
		require.False(t, ok, "journal=%t", viaJournal)
		require.Equal(t, []byte{1}, byPool(t, s, 'p'), "journal=%t", viaJournal)
		require.Empty(t, byPool(t, s, 'q'), "journal=%t", viaJournal)
		require.Empty(t, byPool(t, s, 'r'), "journal=%t", viaJournal)
		require.Empty(t, byDrep(t, s, 'd'), "journal=%t", viaJournal)
	}
}

// A pruned journal no longer undoes changes before the prune slot.
func TestPruneJournalDropsOldAccountEntries(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	applyAccounts(t, s, point(10, 0x10), acct(1, 'p', 0, true, 5))
	applyAccounts(t, s, point(20, 0x20), acct(1, 'q', 0, true, 6))
	require.NoError(t, s.PruneJournal(15))
	to := uint64(5)
	tip := point(5, 0x05)
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{DeleteNoncesAfter: &to})
	require.NoError(t, err)
	r, ok, err := s.Account(0, []byte{1, 1})
	require.NoError(t, err)
	require.True(t, ok, "the change at slot 10 is past the pruned journal")
	require.Equal(t, acct(1, 'p', 0, true, 5), r)
}

func TestLoadAccountsAndBootstrapMarker(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	loaded, err := s.AccountsLoaded()
	require.NoError(t, err)
	require.False(t, loaded)
	require.NoError(t, s.LoadAccounts(func(put func(badgerutxo.AccountRow) error) error {
		return put(acct(3, 'p', 'd', true, 4))
	}))
	loaded, err = s.AccountsLoaded()
	require.NoError(t, err)
	require.True(t, loaded)
	require.Equal(t, []byte{3}, byPool(t, s, 'p'))
	require.Equal(t, []byte{3}, byDrep(t, s, 'd'))

	bootstrap(t, s, point(5, 0x05))
	loaded, err = s.AccountsLoaded()
	require.NoError(t, err)
	require.False(t, loaded)
	n := 0
	require.NoError(t, s.Accounts(func(badgerutxo.AccountRow) error { n++; return nil }))
	require.Zero(t, n)
	require.Empty(t, byPool(t, s, 'p'))
}

// AccountAt answers from the journal what a rollback to the slot would
// leave.
func TestAccountAtSlot(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	applyAccounts(t, s, point(10, 0x10), acct(1, 'p', 0, true, 5))
	applyAccounts(t, s, point(20, 0x20), acct(1, 'q', 0, true, 6))
	for _, tc := range []struct {
		slot uint64
		ok   bool
		pool byte
	}{{5, false, 0}, {10, true, 'p'}, {15, true, 'p'}, {20, true, 'q'}, {99, true, 'q'}} {
		r, ok, err := s.AccountAt(0, []byte{1, 1}, tc.slot)
		require.NoError(t, err)
		require.Equal(t, tc.ok, ok, "slot %d", tc.slot)
		if ok {
			require.Equal(t, []byte{tc.pool}, r.Pool, "slot %d", tc.slot)
		}
	}
}

// Reward records are written with the batch, deleted by a rollback past
// their slot and pruned with the journal.
func TestRewardRecordsFollowRollbackAndPrune(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	rec := func(slot uint64, withdrawal bool) badgerutxo.RewardRecord {
		return badgerutxo.RewardRecord{
			Slot: slot, Withdrawal: withdrawal, Source: []byte{7},
			Tag: 0, Key: []byte{1, 1},
		}
	}
	for _, r := range []badgerutxo.RewardRecord{rec(10, false), rec(20, true)} {
		tip := point(r.Slot, byte(r.Slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
			RewardRecords: []badgerutxo.RewardRecord{r},
		})
		require.NoError(t, err)
	}
	has := func(r badgerutxo.RewardRecord) bool {
		ok, err := s.HasRewardRecord(r)
		require.NoError(t, err)
		return ok
	}
	require.True(t, has(rec(10, false)))
	require.False(t, has(rec(10, true)), "a withdrawal is not a credit")
	require.True(t, has(rec(20, true)))
	to := uint64(15)
	tip := point(15, 0x0f)
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{DeleteNoncesAfter: &to})
	require.NoError(t, err)
	require.True(t, has(rec(10, false)))
	require.False(t, has(rec(20, true)))
	require.NoError(t, s.PruneJournal(11))
	require.False(t, has(rec(10, false)))
}

// WithdrawnAt sums the withdrawals recorded at one slot per credential and
// leaves out credits and the withdrawals of other slots.
func TestWithdrawnAtSumsTheWithdrawalsOfOneSlot(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	rec := func(slot uint64, withdrawal bool, source byte, key byte, amount uint64) badgerutxo.RewardRecord {
		return badgerutxo.RewardRecord{
			Slot: slot, Withdrawal: withdrawal, Source: []byte{source},
			Tag: 0, Key: []byte{key}, Amount: amount,
		}
	}
	tip := point(20, 0x14)
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		RewardRecords: []badgerutxo.RewardRecord{
			rec(20, true, 1, 1, 5),
			rec(20, true, 2, 1, 7),
			rec(20, true, 3, 2, 11),
			rec(20, false, 4, 1, 100),
			rec(21, true, 5, 1, 1000),
		},
	})
	require.NoError(t, err)
	got, complete, err := s.WithdrawnAt(20)
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, map[string]uint64{
		string([]byte{0, 1}): 12,
		string([]byte{0, 2}): 11,
	}, got)
}

// A record applied again is the same record, and a prune drops every record
// dated below its slot: nothing outside the ledger holds a record back.
func TestRewardRecordPruneDropsEveryRecordBelowTheSlot(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	recs := []badgerutxo.RewardRecord{
		{Slot: 10, Source: []byte{1}, Tag: 1, Key: []byte{1}, Amount: 1},
		{Slot: 20, Source: []byte{2}, Tag: 1, Key: []byte{1}, Amount: 2, PostSnapshot: true},
		{Slot: 30, Source: []byte{3}, Tag: 1, Key: []byte{1}, Amount: 3},
	}
	tip := point(100, 0x64)
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{RewardRecords: recs})
	require.NoError(t, err)
	tip = point(101, 0x65)
	_, err = s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{RewardRecords: recs[:1]})
	require.NoError(t, err)
	for _, r := range recs {
		ok, err := s.HasRewardRecord(r)
		require.NoError(t, err)
		require.True(t, ok, "slot %d", r.Slot)
	}

	require.NoError(t, s.PruneJournal(25))
	for _, r := range recs {
		ok, err := s.HasRewardRecord(r)
		require.NoError(t, err)
		require.Equal(t, r.Slot >= 25, ok, "slot %d", r.Slot)
	}
}

// A secondary key holds a pool or DRep hash behind a one-byte length, so a
// longer hash is refused where it enters the store instead of being filed
// under the key of a shorter one.
func TestAccountRejectsDelegationHashLongerThanItsKeyLength(t *testing.T) {
	t.Parallel()
	hash := func(n int) []byte { return bytes.Repeat([]byte{0xab}, n) }
	row := func(pool, drep []byte) badgerutxo.AccountRow {
		return badgerutxo.AccountRow{
			Tag: 0, Key: []byte{1, 1}, Active: true, Pool: pool, Drep: drep,
		}
	}
	apply := func(s *badgerutxo.Store, r badgerutxo.AccountRow) error {
		tip := point(10, 0x10)
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
			Accounts: []badgerutxo.AccountPut{{Slot: tip.Slot, Row: r}},
		})
		return err
	}
	load := func(s *badgerutxo.Store, r badgerutxo.AccountRow) error {
		return s.LoadAccounts(func(put func(badgerutxo.AccountRow) error) error {
			return put(r)
		})
	}
	count := func(t *testing.T, walk func(func(badgerutxo.AccountRow) error) error) int {
		t.Helper()
		n := 0
		require.NoError(t, walk(func(badgerutxo.AccountRow) error { n++; return nil }))
		return n
	}
	for name, write := range map[string]func(*badgerutxo.Store, badgerutxo.AccountRow) error{
		"batch": apply, "load": load,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := open(t, t.TempDir())
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			bootstrap(t, s, point(1, 0x01))
			require.ErrorIs(t, write(s, row(hash(256), nil)), badgerutxo.ErrKeyPartTooLong)
			require.ErrorIs(t, write(s, row(nil, hash(256))), badgerutxo.ErrKeyPartTooLong)
			require.NoError(t, write(s, row(hash(255), hash(255))))
			require.Equal(t, 1, count(t, func(fn func(badgerutxo.AccountRow) error) error {
				return s.AccountsByPool(hash(255), fn)
			}))
			require.Equal(t, 1, count(t, func(fn func(badgerutxo.AccountRow) error) error {
				return s.AccountsByDrep(0, hash(255), fn)
			}))
			// A 256-byte hash truncates to the length of an empty one.
			require.Zero(t, count(t, func(fn func(badgerutxo.AccountRow) error) error {
				return s.AccountsByPool(nil, fn)
			}))
			abstain := row(nil, nil)
			abstain.DrepType = 2
			require.NoError(t, write(s, abstain))
			require.Equal(t, 1, count(t, func(fn func(badgerutxo.AccountRow) error) error {
				return s.AccountsByDrep(2, nil, fn)
			}))
		})
	}
	t.Run("read", func(t *testing.T) {
		t.Parallel()
		s := open(t, t.TempDir())
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		bootstrap(t, s, point(1, 0x01))
		none := func(badgerutxo.AccountRow) error { return nil }
		require.ErrorIs(t, s.AccountsByPool(hash(256), none), badgerutxo.ErrKeyPartTooLong)
		require.ErrorIs(t, s.AccountsByDrep(0, hash(256), none), badgerutxo.ErrKeyPartTooLong)
	})
}

// A reward record's key holds its source behind a one-byte length.
func TestRewardRecordRejectsSourceLongerThanItsKeyLength(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	rec := func(n int) badgerutxo.RewardRecord {
		return badgerutxo.RewardRecord{
			Slot: 10, Source: bytes.Repeat([]byte{7}, n), Tag: 0, Key: []byte{1, 1},
		}
	}
	apply := func(r badgerutxo.RewardRecord) error {
		tip := point(10, 0x10)
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
			RewardRecords: []badgerutxo.RewardRecord{r},
		})
		return err
	}
	require.ErrorIs(t, apply(rec(256)), badgerutxo.ErrKeyPartTooLong)
	_, err := s.HasRewardRecord(rec(256))
	require.ErrorIs(t, err, badgerutxo.ErrKeyPartTooLong)
	require.NoError(t, apply(rec(255)))
	ok, err := s.HasRewardRecord(rec(255))
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = s.HasRewardRecord(rec(0))
	require.NoError(t, err)
	require.False(t, ok, "a 256-byte source must not be filed as an empty one")
}
