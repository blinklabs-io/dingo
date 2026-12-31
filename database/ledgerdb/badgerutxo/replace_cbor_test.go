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
	"github.com/stretchr/testify/require"
)

// Large outputs with three index rows each, many more than one of the small
// store's transactions holds by size, are all replaced, each chunk within
// Badger's batch limits.
func TestReplaceCborSplitsLargeOutputsAcrossTransactions(t *testing.T) {
	t.Parallel()
	threeBodies := func(cbor []byte) [][]byte {
		if len(cbor) == 0 {
			return nil
		}
		return [][]byte{{'a', cbor[0]}, {'s', cbor[0]}, {'d', cbor[0]}}
	}
	s, err := badgerutxo.Open(
		t.TempDir(),
		badgerutxo.WithMemTableSize(familyMemtable),
		badgerutxo.WithIndexer(threeBodies),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	const n = 4000
	const size = 4 << 10
	outs := make([]badgerutxo.Output, 0, n)
	repl := make([]badgerutxo.Output, 0, n)
	for i := range n {
		var id [32]byte
		binary.BigEndian.PutUint32(id[:], uint32(i)) //nolint:gosec // a test index
		ref := badgerutxo.NewRef(id[:], 0)
		outs = append(outs, badgerutxo.Output{
			Ref: ref, Cbor: bytes.Repeat([]byte{0x01}, size),
		})
		repl = append(repl, badgerutxo.Output{
			Ref:  ref,
			Cbor: append([]byte{0x01}, bytes.Repeat([]byte{0x02}, size)...),
		})
	}
	bootstrap(t, s, point(1, 0x01), outs...)

	replaced, err := s.ReplaceCbor(repl)
	require.NoError(t, err)
	require.Equal(t, n, replaced)
	for _, i := range []int{0, n / 2, n - 1} {
		got, ok, err := s.Get(repl[i].Ref)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, repl[i].Cbor, got)
	}
	count, err := s.Count()
	require.NoError(t, err)
	require.Equal(t, uint64(n), count)
}

// A replacement moves the output's index rows and running sums to its new
// CBOR, in the transaction that writes it; an output that is not live, or
// already holds the CBOR, is left alone.
func TestReplaceCborMovesIndexRowsAndSums(t *testing.T) {
	t.Parallel()
	s, err := openIndexed(t, t.TempDir(), badgerutxo.WithAggregator(testAgg))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01), out(0xAA, 0), out(0xAA, 1), out(0xBB, 0))
	requireSums(t, s)

	moved := badgerutxo.Output{Ref: ref(0xAA, 0), Cbor: []byte{0xBB, 0x05}}
	replaced, err := s.ReplaceCbor([]badgerutxo.Output{
		moved,
		out(0xAA, 1),
		{Ref: ref(0xCC, 0), Cbor: []byte{0xCC, 0x00}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, replaced)

	got, ok, err := s.Get(moved.Ref)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, moved.Cbor, got)
	requireLive(t, s, false, ref(0xCC, 0))
	require.Equal(t, []badgerutxo.Ref{ref(0xAA, 1)}, indexed(t, s, 0xAA, nil))
	require.Equal(t, []badgerutxo.Ref{ref(0xAA, 0), ref(0xBB, 0)},
		indexed(t, s, 0xBB, nil))
	requireSums(t, s)
	sum, err := s.Sum([]byte{0xBB % 3})
	require.NoError(t, err)
	require.Equal(t, uint64(1+6), sum, "out(0xBB, 0) and the moved output")
}

// A store with a rollback pending takes no replacement until it is finished.
func TestReplaceCborRefusedWhileARollbackIsPending(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := smallRollbackStore(t, dir)
	t.Cleanup(func() { _ = s.Close() })
	mid, _ := seedRollback(t, s)
	_, err := s.EmptyStateJournalValueForTest(mid.Slot, 1)
	require.NoError(t, err)
	_, err = s.Rollback(mid)
	require.ErrorContains(t, err, "malformed state journal entry")
	require.NoError(t, s.Close())
	s = open(t, dir)

	before, beforeOK, err := s.Get(ref(0x14, 0))
	require.NoError(t, err)
	_, err = s.ReplaceCbor([]badgerutxo.Output{
		{Ref: ref(0x14, 0), Cbor: []byte{0x14, 0x07}},
	})
	require.ErrorIs(t, err, badgerutxo.ErrRollbackPending)
	after, afterOK, err := s.Get(ref(0x14, 0))
	require.NoError(t, err)
	require.Equal(t, beforeOK, afterOK)
	require.Equal(t, before, after)
}

func TestHasOutputsOfBatchMatchesSingle(t *testing.T) {
	t.Parallel()
	s, err := badgerutxo.Open(
		t.TempDir(),
		badgerutxo.WithMemTableSize(familyMemtable),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	// Bootstrap tx 0x01 (2 outputs), tx 0x02 (1 output), tx 0x03 (1 output).
	// Spend tx 0x02#0 and tx 0x01#0, leaving tx 0x01#1 and tx 0x03#0 live.
	bootstrap(t, s, point(1, 0x01),
		out(0x01, 0), out(0x01, 1), out(0x02, 0), out(0x03, 0),
	)
	_, err = s.Apply(point(2, 0x02), nil, []badgerutxo.Ref{
		ref(0x01, 0), ref(0x02, 0),
	})
	require.NoError(t, err)

	empty, err := s.HasOutputsOfBatch(nil)
	require.NoError(t, err)
	require.Empty(t, empty)

	id := func(b byte) [32]byte {
		return [32]byte(bytes.Repeat([]byte{b}, 32))
	}
	query := [][32]byte{id(0x04), id(0x02), id(0x01), id(0x03), id(0x01)}
	batch, err := s.HasOutputsOfBatch(query)
	require.NoError(t, err)

	for _, txID := range query {
		single, err := s.HasOutputsOf(txID[:])
		require.NoError(t, err)
		require.Equal(t, single, batch[txID], "mismatch for tx %x", txID[:4])
	}
	require.True(t, batch[id(0x01)])
	require.False(t, batch[id(0x02)])
	require.True(t, batch[id(0x03)])
	require.False(t, batch[id(0x04)])
}

func BenchmarkHasOutputsOf(b *testing.B) {
	s, err := badgerutxo.Open(
		b.TempDir(),
		badgerutxo.WithMemTableSize(familyMemtable),
	)
	require.NoError(b, err)
	b.Cleanup(func() { _ = s.Close() })

	const total = 1000
	outs := make([]badgerutxo.Output, 0, total)
	ids := make([][32]byte, 0, total)
	for i := range total {
		var txID [32]byte
		binary.BigEndian.PutUint32(txID[:], uint32(i)) //nolint:gosec // benchmark index
		ids = append(ids, txID)
		if i%10 == 0 {
			outs = append(outs, badgerutxo.Output{
				Ref:  badgerutxo.NewRef(txID[:], 0),
				Cbor: []byte{0x01, 0x02},
			})
		}
	}
	require.NoError(b, s.Bootstrap(point(1, 0x01), func(put func(badgerutxo.Output) error) error {
		for _, o := range outs {
			if err := put(o); err != nil {
				return err
			}
		}
		return nil
	}))

	b.Run("Single", func(b *testing.B) {
		for b.Loop() {
			for i := range ids {
				ok, err := s.HasOutputsOf(ids[i][:])
				if err != nil {
					b.Fatal(err)
				}
				_ = ok
			}
		}
	})

	b.Run("Batch256", func(b *testing.B) {
		for b.Loop() {
			for start := 0; start < len(ids); start += 256 {
				end := min(start+256, len(ids))
				res, err := s.HasOutputsOfBatch(ids[start:end])
				if err != nil {
					b.Fatal(err)
				}
				_ = res
			}
		}
	})
}
