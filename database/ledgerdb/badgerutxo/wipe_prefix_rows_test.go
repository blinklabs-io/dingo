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
	"encoding/binary"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// A wipe outside the batch writers takes one epoch of the reward stake
// input, derived or cursor rows, and refuses every other prefix: the
// families kept beside a wipe, such as the DRep power and pool stake totals,
// must not be dropped outside the lock their writers hold.
func TestWipePrefixRowsTakesOnlyOneRewardRowEpoch(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	stake := badgerutxo.RewardStakeInputEpochPrefix(3)
	derived := badgerutxo.RewardDerivedEpochPrefix(3)
	cursor := badgerutxo.RewardCursorKey(3)
	kept := badgerutxo.RewardStakeInputEpochPrefix(4)
	tip := point(2, 0x02)
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Rows: []badgerutxo.RowPut{
		{Slot: 2, Key: append(stake, 0x01), Value: []byte{1}},
		{Slot: 2, Key: append(derived, 0x01), Value: []byte{1}},
		{Slot: 2, Key: cursor, Value: []byte{1}},
		{Slot: 2, Key: append(kept, 0x01), Value: []byte{1}},
	}})
	require.NoError(t, err)

	refusals := [][]byte{
		nil,
		{badgerutxo.RewardStakeInputTag},
		// Part of one epoch of an accepted family.
		append(slices.Clone(stake), 0x01),
		append(slices.Clone(derived), 0x01),
		append(slices.Clone(cursor), 0x01),
	}
	for _, tag := range []byte{
		badgerutxo.AccountTag,
		badgerutxo.AggTag,
		badgerutxo.RewardOutputTag,
		badgerutxo.RewardStakeSpanTag,
		badgerutxo.PoolStakeTag,
		badgerutxo.DRepPowerTag,
	} {
		// The tag alone and a whole epoch of a family kept beside a wipe.
		refusals = append(refusals,
			[]byte{tag},
			binary.BigEndian.AppendUint64([]byte{tag}, 3),
		)
	}
	for _, refused := range refusals {
		require.Error(t, s.WipePrefixRows(refused), "prefix %x", refused)
	}
	var left int
	require.NoError(t, s.Rows(stake, func(_, _ []byte) error { left++; return nil }))
	require.Equal(t, 1, left, "a refused wipe deletes nothing")

	for _, p := range [][]byte{stake, derived, cursor} {
		require.NoError(t, s.WipePrefixRows(p))
	}
	for _, p := range [][]byte{stake, derived, cursor} {
		var n int
		require.NoError(t, s.Rows(p, func(_, _ []byte) error { n++; return nil }))
		require.Zero(t, n, "rows left under %q", p)
	}
	var n int
	require.NoError(t, s.Rows(kept, func(_, _ []byte) error { n++; return nil }))
	require.Equal(t, 1, n, "the next epoch's rows stay")
}
