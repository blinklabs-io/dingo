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
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// powerCodec names the credential of testAgg's sums: the sum under key k is
// the stake of the credential of 28 bytes k.
var powerCodec = badgerutxo.StakeKeyCodec{
	Parse: func(k []byte) (uint8, []byte, bool) {
		if len(k) != 1 {
			return 0, nil, false
		}
		return 0, bytes.Repeat(k, 28), true
	},
	Key: func(tag uint8, cred []byte) []byte {
		if tag != 0 || len(cred) != 28 {
			return nil
		}
		return []byte{cred[0]}
	},
}

func openPower(t *testing.T, dir string) *badgerutxo.Store {
	t.Helper()
	opts := []badgerutxo.Option{
		badgerutxo.WithAggregator(testAgg),
		badgerutxo.WithStakeKeyCodec(powerCodec),
	}
	s, err := badgerutxo.Open(dir, opts...)
	require.NoError(t, err)
	return s
}

// powerStore is a store with accounts loaded and the power rows built, in
// audit mode: every write transaction below fails if the maintained rows
// differ from a recompute.
func powerStore(t *testing.T) *badgerutxo.Store {
	t.Helper()
	s := openPower(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	require.NoError(t, s.LoadAccounts(
		func(func(badgerutxo.AccountRow) error) error { return nil },
	))
	require.NoError(t, s.LoadRewardOutputs(
		func(func(k, v []byte) error) error { return nil },
	))
	require.NoError(t, s.EnsureDRepPower())
	kept, err := s.DRepPowerKept()
	require.NoError(t, err)
	require.True(t, kept)
	return s
}

func acct28(key byte, drep byte, active bool, reward uint64) badgerutxo.AccountRow {
	r := badgerutxo.AccountRow{
		Tag: 0, Key: bytes.Repeat([]byte{key}, 28), Active: active, Reward: reward,
	}
	if drep != 0 {
		r.Drep = []byte{drep}
	}
	return r
}

func requirePower(
	t *testing.T,
	s *badgerutxo.Store,
	drep byte,
	power, count uint64,
) {
	t.Helper()
	p, c, ok, err := s.DRepPower(0, []byte{drep})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, power, p, "power of DRep %d", drep)
	require.Equal(t, count, c, "delegators of DRep %d", drep)
	require.NoError(t, s.AuditDRepPower())
}

func applyStep(
	t *testing.T,
	s *badgerutxo.Store,
	tip ocommon.Point,
	b badgerutxo.LedgerBatch,
) {
	t.Helper()
	_, err := s.ApplyLedgerBatch(&tip, b)
	require.NoError(t, err)
}

func accountPuts(slot uint64, rows ...badgerutxo.AccountRow) []badgerutxo.AccountPut {
	var out []badgerutxo.AccountPut
	for _, r := range rows {
		out = append(out, badgerutxo.AccountPut{Slot: slot, Row: r})
	}
	return out
}

// outputOf is an output testAgg adds amount (1 to 256) to the sum of key
// (1 or 2) for.
func outputOf(key byte, id byte, amount byte) badgerutxo.Output {
	return badgerutxo.Output{
		Ref:  ref(id, 0),
		Cbor: []byte{key, amount - 1},
	}
}

// The totals follow delegation, redelegation, deregistration, reward
// balances, stake moves and unfolded reward outputs of credited rounds, and
// return to their earlier values through a rollback.
func TestDRepPowerFollowsEveryInput(t *testing.T) {
	t.Parallel()
	s := powerStore(t)

	// Account 1 delegates to DRep 0x0a with stake 10 and reward 5; account 2
	// to the same DRep with stake 20.
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(10, acct28(1, 0x0a, true, 5), acct28(2, 0x0a, true, 0)),
		Changes: []badgerutxo.Change{{
			Point: point(10, 0x10),
			Added: []badgerutxo.Output{outputOf(1, 0x21, 10), outputOf(2, 0x22, 20)},
		}},
	})
	requirePower(t, s, 0x0a, 35, 2)

	// A stake move over a delegated credential, and a credit.
	applyStep(t, s, point(20, 0x20), badgerutxo.LedgerBatch{
		Accounts: accountPuts(20, acct28(2, 0x0a, true, 7)),
		Changes: []badgerutxo.Change{{
			Point:   point(20, 0x20),
			Removed: []badgerutxo.Ref{ref(0x21, 0)},
			Added:   []badgerutxo.Output{outputOf(1, 0x23, 3)},
		}},
	})
	requirePower(t, s, 0x0a, 3+5+20+7, 2)

	// Redelegation moves the whole contribution.
	applyStep(t, s, point(30, 0x30), badgerutxo.LedgerBatch{
		Accounts: accountPuts(30, acct28(1, 0x0b, true, 5)),
	})
	requirePower(t, s, 0x0a, 27, 1)
	requirePower(t, s, 0x0b, 8, 1)

	// An unfolded output counts only once its epoch's round is credited.
	out := rewardRef(4, 1, "member")
	puts := rewardPuts(40, out)
	puts[0].Value = badgerutxo.RewardOutputValue(100, 1, 2)
	applyStep(t, s, point(40, 0x40), badgerutxo.LedgerBatch{Rows: puts})
	requirePower(t, s, 0x0b, 8, 1)
	round := badgerutxo.RowPut{
		Slot: 41, Key: badgerutxo.RewardRoundRowKey(4),
		Value: binary.BigEndian.AppendUint64(nil, 41),
	}
	applyStep(t, s, point(41, 0x41), badgerutxo.LedgerBatch{
		Rows: []badgerutxo.RowPut{round},
	})
	requirePower(t, s, 0x0b, 108, 1)

	// Folding it into the balance is neutral; deleting it is not.
	applyStep(t, s, point(42, 0x42), badgerutxo.LedgerBatch{
		Accounts: accountPuts(42, acct28(1, 0x0b, true, 105)),
		Rows: []badgerutxo.RowPut{
			{Slot: 42, Key: badgerutxo.RewardOutputRowKey(out), Delete: true},
			{Slot: 42, Key: badgerutxo.RewardEpochRowKey(out), Delete: true},
		},
	})
	requirePower(t, s, 0x0b, 108, 1)

	// Deregistration and delegating to nothing drop the contribution.
	applyStep(t, s, point(50, 0x50), badgerutxo.LedgerBatch{
		Accounts: accountPuts(50, acct28(1, 0x0b, false, 105), acct28(2, 0, true, 7)),
	})
	requirePower(t, s, 0x0a, 0, 0)
	requirePower(t, s, 0x0b, 0, 0)

	// Every step above is undone from the journals of the inputs.
	applyStep(t, s, point(60, 0x60), badgerutxo.LedgerBatch{
		Accounts: accountPuts(60, acct28(1, 0x0a, true, 5)),
	})
	_, err := s.Rollback(point(30, 0x30))
	require.NoError(t, err)
	requirePower(t, s, 0x0a, 27, 1)
	requirePower(t, s, 0x0b, 8, 1)
	_, err = s.Rollback(point(10, 0x10))
	require.NoError(t, err)
	requirePower(t, s, 0x0a, 35, 2)
	requirePower(t, s, 0x0b, 0, 0)
}

// A store written before the rows existed builds them when it opens, and a
// store opened without the codec drops them rather than let them go stale.
func TestDRepPowerBuildsOnOpenAndIsDroppedWithoutCodec(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := openPower(t, dir)
	bootstrap(t, s, point(1, 0x01))
	require.NoError(t, s.LoadAccounts(
		func(put func(badgerutxo.AccountRow) error) error {
			return put(acct28(1, 0x0a, true, 9))
		},
	))
	require.NoError(t, s.LoadRewardOutputs(
		func(func(k, v []byte) error) error { return nil },
	))
	require.NoError(t, s.EnsureDRepPower())
	requirePower(t, s, 0x0a, 9, 1)
	require.NoError(t, s.Close())

	s, err := badgerutxo.Open(dir, badgerutxo.WithAggregator(testAgg))
	require.NoError(t, err)
	kept, err := s.DRepPowerKept()
	require.NoError(t, err)
	require.False(t, kept)
	_, _, ok, err := s.DRepPower(0, []byte{0x0a})
	require.NoError(t, err)
	require.False(t, ok, "a read is not served while the rows are not kept")
	require.NoError(t, s.Close())

	s = openPower(t, dir)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	requirePower(t, s, 0x0a, 9, 1)
}

// A reward epoch wipe, which writes no journal entry, takes its outputs out of
// the totals.
func TestDRepPowerFollowsAnEpochWipe(t *testing.T) {
	t.Parallel()
	s := powerStore(t)
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(10, acct28(1, 0x0a, true, 0)),
	})
	puts := rewardPuts(11, rewardRef(4, 1, "member"))
	puts[0].Value = badgerutxo.RewardOutputValue(100, 1, 2)
	puts = append(puts, badgerutxo.RowPut{
		Slot: 11, Key: badgerutxo.RewardRoundRowKey(4),
		Value: binary.BigEndian.AppendUint64(nil, 11),
	})
	applyStep(t, s, point(11, 0x11), badgerutxo.LedgerBatch{Rows: puts})
	requirePower(t, s, 0x0a, 100, 1)
	applyStep(t, s, point(12, 0x12), badgerutxo.LedgerBatch{
		Rows: []badgerutxo.RowPut{{
			WipeRewardEpoch: true, Key: binary.BigEndian.AppendUint64(nil, 4),
		}},
	})
	requirePower(t, s, 0x0a, 0, 1)
}

// The old output bodies recorded by a spend's undo journal can exceed the
// transaction budget. DRep power stays exact when the spend is retried in
// smaller transactions and when the outputs are restored by a rollback.

func TestDRepPowerSurvivesTheTxnTooBigRetry(t *testing.T) {
	t.Parallel()
	s, err := badgerutxo.Open(t.TempDir(),
		badgerutxo.WithAggregator(func(cbor []byte) ([]byte, uint64, bool) {
			return benchAgg(cbor[:min(len(cbor), 8)])
		}),
		badgerutxo.WithStakeKeyCodec(benchCodec),
		badgerutxo.WithMemTableSize(8<<20),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	require.NoError(t, s.LoadAccounts(
		func(func(badgerutxo.AccountRow) error) error { return nil },
	))
	require.NoError(t, s.LoadRewardOutputs(
		func(func(k, v []byte) error) error { return nil },
	))
	require.NoError(t, s.EnsureDRepPower())
	const n, perPoint = 180, 30
	var puts []badgerutxo.AccountPut
	var changes []badgerutxo.Change
	for i := range n {
		puts = append(puts, badgerutxo.AccountPut{Slot: 2, Row: badgerutxo.AccountRow{
			Key: append(benchCred(i), make([]byte, 24)...)[:28], Active: true,
			Reward: 3, Drep: []byte{byte(i % 7), 1},
		}})
		o := benchOutput(i, 0, 100)
		o.Ref = benchRef(i)
		if i%perPoint == 0 {
			slot := uint64(3 + i/perPoint) //nolint:gosec // a test index
			changes = append(changes, badgerutxo.Change{Point: point(slot, byte(slot))})
		}
		changes[len(changes)-1].Added = append(changes[len(changes)-1].Added, o)
	}
	removals := largeOutputs(changes)
	tip := changes[len(changes)-1].Point
	first := point(2, 0x02)
	_, err = s.ApplyLedgerBatch(&first, badgerutxo.LedgerBatch{Accounts: puts})
	require.NoError(t, err)
	_, err = s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Changes: changes})
	require.NoError(t, err)
	requireTotal := func(want uint64) {
		t.Helper()
		require.NoError(t, s.AuditDRepPower())
		var total uint64
		for d := range 7 {
			p, _, ok, err := s.DRepPower(0, []byte{byte(d), 1})
			require.NoError(t, err)
			require.True(t, ok)
			total += p
		}
		require.Equal(t, want, total)
	}
	requireTotal(n * 103)

	spent := removals[len(removals)-1].Point
	_, err = s.ApplyLedgerBatch(&spent, badgerutxo.LedgerBatch{Changes: removals})
	require.NoError(t, err)
	requireTotal(n * 3)

	_, err = s.Rollback(tip)
	require.NoError(t, err)
	requireTotal(n * 103)

	_, err = s.Rollback(point(1, 0x01))
	require.NoError(t, err)
	require.NoError(t, s.AuditDRepPower())
	_, count, _, err := s.DRepPower(0, []byte{1, 1})
	require.NoError(t, err)
	require.Zero(t, count)
}

// A load refused over held rows changes nothing, the maintained power rows
// included.
func TestRefusedLoadsKeepDRepPower(t *testing.T) {
	t.Parallel()
	s := openPower(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	require.NoError(t, s.LoadAccounts(
		func(put func(badgerutxo.AccountRow) error) error {
			return put(acct28(1, 0x0a, true, 9))
		},
	))
	require.NoError(t, s.LoadRewardOutputs(
		func(put func(k, v []byte) error) error {
			return put(badgerutxo.RewardRoundRowKey(7), nil)
		},
	))
	require.NoError(t, s.EnsureDRepPower())
	requirePower(t, s, 0x0a, 9, 1)

	s.RefuseLoads()
	err := s.LoadAccounts(func(func(badgerutxo.AccountRow) error) error { return nil })
	require.ErrorIs(t, err, badgerutxo.ErrLoadsRefused)
	kept, err := s.DRepPowerKept()
	require.NoError(t, err)
	require.True(t, kept, "a refused account load keeps the power rows")
	requirePower(t, s, 0x0a, 9, 1)

	err = s.LoadRewardOutputs(func(func(k, v []byte) error) error { return nil })
	require.ErrorIs(t, err, badgerutxo.ErrLoadsRefused)
	kept, err = s.DRepPowerKept()
	require.NoError(t, err)
	require.True(t, kept, "a refused reward load keeps the power rows")
	requirePower(t, s, 0x0a, 9, 1)
}

// An extra epoch that is already credited, or listed twice, adds an unfolded
// output once.
func TestDRepPowerViewCountsAnEpochOnce(t *testing.T) {
	t.Parallel()
	s := powerStore(t)
	applyStep(t, s, point(10, 0x10), badgerutxo.LedgerBatch{
		Accounts: accountPuts(10, acct28(1, 0x0b, true, 8)),
	})
	out := rewardRef(4, 1, "member")
	puts := rewardPuts(20, out)
	puts[0].Value = badgerutxo.RewardOutputValue(100, 1, 2)
	applyStep(t, s, point(20, 0x20), badgerutxo.LedgerBatch{Rows: puts})
	credited := badgerutxo.RowPut{
		Slot: 21, Key: badgerutxo.RewardRoundRowKey(4),
		Value: binary.BigEndian.AppendUint64(nil, 21),
	}

	power := func(extra ...uint64) uint64 {
		var got uint64
		ok, err := s.ViewDRepPower(func(v *badgerutxo.DRepPowerView) error {
			var err error
			got, _, err = v.Power(0, []byte{0x0b}, extra, 0)
			return err
		})
		require.NoError(t, err)
		require.True(t, ok)
		return got
	}
	require.Equal(t, uint64(8), power())
	require.Equal(t, uint64(108), power(4), "an extra epoch counts as credited")
	require.Equal(t, uint64(108), power(4, 4), "a duplicate counts once")

	applyStep(t, s, point(21, 0x21), badgerutxo.LedgerBatch{
		Rows: []badgerutxo.RowPut{credited},
	})
	require.Equal(t, uint64(108), power())
	require.Equal(t, uint64(108), power(4), "a credited epoch counts once")
}
