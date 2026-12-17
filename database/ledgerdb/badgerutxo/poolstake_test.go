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
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// poolStakeStore is powerStore with the pool stake rows built.
func poolStakeStore(t *testing.T) *badgerutxo.Store {
	t.Helper()
	s := powerStore(t)
	require.NoError(t, s.EnsurePoolStake())
	kept, err := s.PoolStakeKept()
	require.NoError(t, err)
	require.True(t, kept)
	return s
}

func poolAcct(key byte, pool byte, active bool, reward uint64) badgerutxo.AccountRow {
	r := acct28(key, 0, active, reward)
	if pool != 0 {
		r.Pool = bytes.Repeat([]byte{pool}, 28)
	}
	return r
}

func requirePoolStake(
	t *testing.T,
	s *badgerutxo.Store,
	pool byte,
	stake, delegators, funded uint64,
) {
	t.Helper()
	var got badgerutxo.PoolStake
	ok, err := s.ViewPoolStake(func(v *badgerutxo.PoolStakeView) error {
		pools, err := v.Pools(0)
		for _, p := range pools {
			if bytes.Equal(p.Pool, bytes.Repeat([]byte{pool}, 28)) {
				got = p
			}
		}
		return err
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, stake, got.Stake, "stake of pool %d", pool)
	require.Equal(t, delegators, got.Delegators, "delegators of pool %d", pool)
	require.Equal(t, funded, got.Funded, "funded delegators of pool %d", pool)
	require.NoError(t, s.AuditPoolStake())
}

func dirtyCredentials(
	t *testing.T,
	s *badgerutxo.Store,
	cutoff uint64,
) map[byte]bool {
	t.Helper()
	out := map[byte]bool{}
	_, err := s.ViewPoolStake(func(v *badgerutxo.PoolStakeView) error {
		creds, err := v.Dirty(cutoff)
		for _, c := range creds {
			out[c.Key[0]] = true
		}
		return err
	})
	require.NoError(t, err)
	return out
}

// The pool rows follow delegation, redelegation, deregistration, reward
// balances and stake moves, mark each credential whose contribution changed,
// and return to their earlier values through a rollback.
func TestPoolStakeFollowsEveryInput(t *testing.T) {
	t.Parallel()
	s := poolStakeStore(t)

	// Account 1 delegates to pool 0xa0 with stake 10 and reward 5; account 2
	// to the same pool with stake 20; account 3 has no stake.
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(
			10, poolAcct(1, 0xa0, true, 5), poolAcct(2, 0xa0, true, 0),
			poolAcct(3, 0xa0, true, 0),
		),
		Changes: []badgerutxo.Change{{
			Point: point(10, 0x10),
			Added: []badgerutxo.Output{outputOf(1, 0x21, 10), outputOf(2, 0x22, 20)},
		}},
	})
	requirePoolStake(t, s, 0xa0, 35, 3, 2)
	require.Equal(t, map[byte]bool{1: true, 2: true, 3: true},
		dirtyCredentials(t, s, 0))

	// A stake move over a delegated credential makes it unfunded, then funded
	// again; a credit funds the third account.
	applyStep(t, s, point(20, 0x20), badgerutxo.LedgerBatch{
		Accounts: accountPuts(20, poolAcct(3, 0xa0, true, 7)),
		Changes: []badgerutxo.Change{{
			Point:   point(20, 0x20),
			Removed: []badgerutxo.Ref{ref(0x22, 0)},
		}},
	})
	requirePoolStake(t, s, 0xa0, 10+5+7, 3, 2)

	// Redelegation moves the whole contribution; an inactive account and one
	// delegating to nothing leave the pool.
	applyStep(t, s, point(30, 0x30), badgerutxo.LedgerBatch{
		Accounts: accountPuts(
			30, poolAcct(1, 0xb0, true, 5), poolAcct(3, 0xa0, false, 7),
		),
	})
	requirePoolStake(t, s, 0xa0, 0, 1, 0)
	requirePoolStake(t, s, 0xb0, 15, 1, 1)
	applyStep(t, s, point(40, 0x40), badgerutxo.LedgerBatch{
		Accounts: accountPuts(40, poolAcct(2, 0, true, 0)),
	})
	requirePoolStake(t, s, 0xa0, 0, 0, 0)

	// Every step above is undone from the journals of the inputs.
	_, err := s.Rollback(point(10, 0x10))
	require.NoError(t, err)
	requirePoolStake(t, s, 0xa0, 35, 3, 2)
	requirePoolStake(t, s, 0xb0, 0, 0, 0)
}

// The audit fails for a writer that does not maintain the rows.
func TestPoolStakeAuditCatchesAnUnhookedWriter(t *testing.T) {
	t.Parallel()
	s := poolStakeStore(t)
	require.NoError(t, s.RawSetAccountForTest(poolAcct(1, 0xa0, true, 5)))
	require.ErrorContains(t, s.AuditPoolStake(), "pool")
}

// A capture's begin consumes the dirty rows below the sequence its commit
// started at; the rows the commit itself wrote stay, as do later ones.
func TestStakeCaptureBeginKeepsTheRowsOfItsOwnCommit(t *testing.T) {
	t.Parallel()
	s := poolStakeStore(t)
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(10, poolAcct(1, 0xa0, true, 5)),
		Changes: []badgerutxo.Change{{
			Point: point(10, 0x10),
			Added: []badgerutxo.Output{outputOf(1, 0x21, 10)},
		}},
	})
	applyStep(t, s, point(20, 0x20), badgerutxo.LedgerBatch{
		Accounts: accountPuts(20, poolAcct(2, 0xa0, true, 5)),
		Changes: []badgerutxo.Change{{
			Point: point(20, 0x20),
			Added: []badgerutxo.Output{outputOf(2, 0x22, 10)},
		}},
	})
	require.Equal(t, map[byte]bool{1: true, 2: true}, dirtyCredentials(t, s, 0))

	// Credential 3 changes in the commit that begins the capture.
	applyStep(t, s, point(30, 0x30), badgerutxo.LedgerBatch{
		Accounts: accountPuts(30, poolAcct(3, 0xa0, true, 5)),
		StakeCapture: []badgerutxo.StakeCaptureOp{{
			Kind: badgerutxo.StakeCaptureBegin, Epoch: 2,
		}},
	})
	var rec badgerutxo.StakeCaptureRecord
	_, err := s.ViewPoolStake(func(v *badgerutxo.PoolStakeView) error {
		var ok bool
		var err error
		rec, ok, err = v.Record()
		require.True(t, ok)
		return err
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), rec.Epoch)
	require.False(t, rec.Valid, "a capture is not a base until it finishes")
	require.Equal(t, map[byte]bool{3: true}, dirtyCredentials(t, s, 0),
		"the rows the capture read are gone and its own commit's stay")
	require.Equal(t, map[byte]bool{3: true}, dirtyCredentials(t, s, rec.Cutoff))

	// A finish validates the record and keeps the sticky credentials dirty.
	applyStep(t, s, point(40, 0x40), badgerutxo.LedgerBatch{
		StakeCapture: []badgerutxo.StakeCaptureOp{{
			Kind: badgerutxo.StakeCaptureFinish, Epoch: 2, Valid: true,
			Owners: []badgerutxo.CaptureCredential{{Tag: 0, Key: bytes.Repeat([]byte{9}, 28)}},
			Sticky: []badgerutxo.CaptureCredential{{Tag: 0, Key: bytes.Repeat([]byte{7}, 28)}},
		}},
	})
	_, err = s.ViewPoolStake(func(v *badgerutxo.PoolStakeView) error {
		var err error
		rec, _, err = v.Record()
		return err
	})
	require.NoError(t, err)
	require.True(t, rec.Valid)
	require.Len(t, rec.Owners, 1)
	require.Equal(t, map[byte]bool{3: true, 7: true},
		dirtyCredentials(t, s, rec.Cutoff))

	// A rollback leaves the record, but not the rollback counter it holds.
	_, err = s.Rollback(point(30, 0x30))
	require.NoError(t, err)
	var seq uint64
	_, err = s.ViewPoolStake(func(v *badgerutxo.PoolStakeView) error {
		var err error
		seq, err = v.RollbackSeq()
		return err
	})
	require.NoError(t, err)
	require.NotEqual(t, rec.RollbackSeq, seq)
}

// A store without the rows builds them from the accounts and drops the
// capture state a bulk load invalidated.
func TestPoolStakeBuildsFromTheAccountsAndIsDroppedByALoad(t *testing.T) {
	t.Parallel()
	s := powerStore(t)
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(10, poolAcct(1, 0xa0, true, 9)),
		Changes: []badgerutxo.Change{{
			Point: point(10, 0x10),
			Added: []badgerutxo.Output{outputOf(1, 0x21, 10)},
		}},
	})
	_, err := s.ViewPoolStake(func(*badgerutxo.PoolStakeView) error { return nil })
	require.NoError(t, err)
	kept, err := s.PoolStakeKept()
	require.NoError(t, err)
	require.False(t, kept)
	require.NoError(t, s.EnsurePoolStake())
	requirePoolStake(t, s, 0xa0, 19, 1, 1)

	require.NoError(t, s.LoadAccounts(
		func(put func(badgerutxo.AccountRow) error) error {
			return put(poolAcct(1, 0xa0, true, 9))
		},
	))
	kept, err = s.PoolStakeKept()
	require.NoError(t, err)
	require.False(t, kept, "a load that bypasses the writers drops the rows")
	require.NoError(t, s.EnsurePoolStake())
	requirePoolStake(t, s, 0xa0, 19, 1, 1)
}

// A stake move marks a credential that delegates to a pool and no other, even
// when no account row is written with it.
func TestStakeDirtyMarksAStakeMoveOfADelegatingCredential(t *testing.T) {
	t.Parallel()
	s := poolStakeStore(t)
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(10, poolAcct(1, 0xa0, true, 0), poolAcct(2, 0, true, 0)),
		Changes: []badgerutxo.Change{{
			Point: point(10, 0x10),
			Added: []badgerutxo.Output{outputOf(2, 0x20, 1)},
		}},
	})
	// The capture begins in a commit of its own, so the account rows above are
	// below its cutoff.
	applyStep(t, s, point(15, 0x15), badgerutxo.LedgerBatch{
		Changes: []badgerutxo.Change{{
			Point: point(15, 0x15),
			Added: []badgerutxo.Output{outputOf(2, 0x25, 1)},
		}},
		StakeCapture: []badgerutxo.StakeCaptureOp{{
			Kind: badgerutxo.StakeCaptureBegin, Epoch: 1,
		}},
	})
	var cutoff uint64
	_, err := s.ViewPoolStake(func(v *badgerutxo.PoolStakeView) error {
		rec, _, err := v.Record()
		cutoff = rec.Cutoff
		return err
	})
	require.NoError(t, err)
	require.Empty(t, dirtyCredentials(t, s, cutoff))

	applyStep(t, s, point(20, 0x20), badgerutxo.LedgerBatch{
		Changes: []badgerutxo.Change{{
			Point: point(20, 0x20),
			Added: []badgerutxo.Output{outputOf(1, 0x21, 10), outputOf(2, 0x22, 20)},
		}},
	})
	require.Equal(t, map[byte]bool{1: true}, dirtyCredentials(t, s, cutoff))
	requirePoolStake(t, s, 0xa0, 10, 1, 1)
}

// A write that changes no pool stake input does not depend on the journal
// sequence, so a block apply that commits while it is open does not make it
// conflict.
func TestWriteChangingNoPoolStakeCommitsPastABlockApply(t *testing.T) {
	t.Parallel()
	s := poolStakeStore(t)
	err := s.UpdateForTest([]byte("unrelated"), []byte{1}, func() {
		require.NoError(t, s.BumpJournalSeqForTest())
	})
	require.NoError(t, err)
}

// The dirty rows of a commit carry the journal sequence it began at, not the
// one its own journal records advance to.
func TestStakeDirtyRowsCarryTheSequenceTheirCommitBeganAt(t *testing.T) {
	t.Parallel()
	s := poolStakeStore(t)
	begin, err := s.JournalSeqForTest()
	require.NoError(t, err)
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(10, poolAcct(1, 0xa0, true, 5)),
		Changes: []badgerutxo.Change{{
			Point: point(10, 0x10),
			Added: []badgerutxo.Output{outputOf(1, 0x21, 10)},
		}},
	})
	after, err := s.JournalSeqForTest()
	require.NoError(t, err)
	require.Greater(t, after, begin, "the commit appends to the journal")
	require.Equal(t, map[byte]bool{1: true}, dirtyCredentials(t, s, begin))
	require.Empty(t, dirtyCredentials(t, s, begin+1))
}
