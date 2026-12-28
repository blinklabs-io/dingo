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
