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

package forging

import (
	"fmt"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

func TestHashRawCBORArrayMatchesEncoder(t *testing.T) {
	t.Parallel()
	for _, count := range []int{0, 1, 23, 24, 255, 256, 65535, 65536} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()
			items := make([]cbor.RawMessage, count)
			for i := range items {
				if i%2 == 0 {
					items[i] = cbor.RawMessage{0x18, byte(i)}
				}
			}
			encoded, err := cbor.Encode(items)
			require.NoError(t, err)
			hash, size, err := hashRawCBORArray(items)
			require.NoError(t, err)
			require.Equal(t, uint64(len(encoded)), size)
			require.Equal(t, blake2b.Sum256(encoded), hash)
		})
	}
}

func TestDijkstraBlockBodyHashMatchesEncoder(t *testing.T) {
	t.Parallel()
	for _, count := range []int{0, 1, 23, 24, 255, 256} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()
			transactions := make([]cbor.RawMessage, count)
			for i := range transactions {
				transactions[i] = cbor.RawMessage{0x01}
			}
			for _, cert := range []*dijkstra.DijkstraLeiosCertificate{
				nil, {},
			} {
				encoded, err := encodeDijkstraBlockBodyCbor(transactions, cert)
				require.NoError(t, err)
				hash, size, err := computeBlockBodyHash(
					eraDijkstra, transactions, nil, nil,
					lcommon.TransactionMetadataSet{}, nil, cert,
				)
				require.NoError(t, err)
				require.Equal(t, uint64(len(encoded)), size)
				require.Equal(t, lcommon.Blake2b256Hash(encoded), hash)
			}
		})
	}
}

func TestStoredMetadataBlockBodyHashMatchesEncodedComponents(t *testing.T) {
	t.Parallel()
	auxiliary, err := cbor.Encode(map[uint]any{0: "metadata"})
	require.NoError(t, err)
	encoded, err := cbor.Encode(map[uint]cbor.RawMessage{0: auxiliary})
	require.NoError(t, err)
	var metadata lcommon.TransactionMetadataSet
	require.NoError(t, metadata.UnmarshalCBOR(encoded))
	hash, size, err := computeBlockBodyHash(
		eraConway, nil, nil, nil, metadata, nil, nil,
	)
	require.NoError(t, err)
	empty := blake2b.Sum256([]byte{0x80})
	meta := blake2b.Sum256(encoded)
	components := make([]byte, 0, 4*32)
	components = append(components, empty[:]...)
	components = append(components, empty[:]...)
	components = append(components, meta[:]...)
	components = append(components, empty[:]...)
	expected := blake2b.Sum256(components)
	require.Equal(t, lcommon.NewBlake2b256(expected[:]), hash)
	require.Equal(t, uint64(3+len(encoded)), size)
}

func TestAlonzoEmptyInvalidBlockBodyHashMatchesEncoder(t *testing.T) {
	t.Parallel()
	invalid, err := cbor.Encode(cbor.IndefLengthList{})
	require.NoError(t, err)
	metadata, err := cbor.Encode(lcommon.TransactionMetadataSet{})
	require.NoError(t, err)
	hash, size, err := computeBlockBodyHash(
		eraAlonzo, nil, nil, nil,
		lcommon.TransactionMetadataSet{}, nil, nil,
	)
	require.NoError(t, err)
	emptyHash := blake2b.Sum256([]byte{0x80})
	metadataHash := blake2b.Sum256(metadata)
	invalidHash := blake2b.Sum256(invalid)
	components := make([]byte, 0, 4*32)
	components = append(components, emptyHash[:]...)
	components = append(components, emptyHash[:]...)
	components = append(components, metadataHash[:]...)
	components = append(components, invalidHash[:]...)
	expected := blake2b.Sum256(components)
	require.Equal(t, lcommon.NewBlake2b256(expected[:]), hash)
	require.Equal(t, uint64(2+len(metadata)+len(invalid)), size)
}

func BenchmarkComputeBlockBodyHash(b *testing.B) {
	const count = 100
	bodies := make([]cbor.RawMessage, count)
	witnesses := make([]cbor.RawMessage, count)
	for i := range bodies {
		body, err := cbor.Encode(make([]byte, 800))
		if err != nil {
			b.Fatal(err)
		}
		witness, err := cbor.Encode(make([]byte, 200))
		if err != nil {
			b.Fatal(err)
		}
		bodies[i] = body
		witnesses[i] = witness
	}
	b.ReportAllocs()
	b.SetBytes(count * 1000)
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := computeBlockBodyHash(
			eraConway, nil, bodies, witnesses,
			lcommon.TransactionMetadataSet{}, nil, nil,
		); err != nil {
			b.Fatal(err)
		}
	}
}

// Not t.Parallel: AllocsPerRun measures process-wide allocations.
func TestComputeBlockBodyHashAllocationBound(t *testing.T) {
	items := []cbor.RawMessage{{0x80}}
	var result lcommon.Blake2b256
	allocs := testing.AllocsPerRun(100, func() {
		hash, _, err := computeBlockBodyHash(
			eraConway, nil, items, items,
			lcommon.TransactionMetadataSet{}, nil, nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		result = hash
	})
	require.NotEqual(t, lcommon.Blake2b256{}, result)
	require.LessOrEqual(t, allocs, 9.0)
}

func BenchmarkComputeDijkstraBlockBodyHash(b *testing.B) {
	const count = 100
	transactions := make([]cbor.RawMessage, count)
	for i := range transactions {
		raw, err := cbor.Encode(make([]byte, 1000))
		if err != nil {
			b.Fatal(err)
		}
		transactions[i] = raw
	}
	b.ReportAllocs()
	b.SetBytes(count * 1000)
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := computeBlockBodyHash(
			eraDijkstra, transactions, nil, nil,
			lcommon.TransactionMetadataSet{}, nil, nil,
		); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDijkstraCandidateBodySize(b *testing.B) {
	for _, count := range []int{100, 1000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			tx, err := cbor.Encode(make([]byte, 100))
			if err != nil {
				b.Fatal(err)
			}
			emptyBody, err := encodeDijkstraBlockBodyCbor(nil, nil)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				transactions := make([]cbor.RawMessage, 0, count)
				size := uint64(len(emptyBody))
				for range count {
					size = dijkstraBodySizeWithTransaction(
						size, len(transactions), tx,
					)
					transactions = append(transactions, tx)
				}
				if size == 0 {
					b.Fatal("empty Dijkstra block body")
				}
			}
		})
	}
}

func BenchmarkComputeMetadataBlockBodyHash(b *testing.B) {
	auxiliary, err := cbor.Encode(map[uint]any{0: make([]byte, 500)})
	if err != nil {
		b.Fatal(err)
	}
	entries := make(map[uint]cbor.RawMessage, 100)
	for i := range 100 {
		entries[uint(i)] = auxiliary
	}
	encoded, err := cbor.Encode(entries)
	if err != nil {
		b.Fatal(err)
	}
	var metadata lcommon.TransactionMetadataSet
	if err := metadata.UnmarshalCBOR(encoded); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(encoded)))
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := computeBlockBodyHash(
			eraConway, nil, nil, nil, metadata, nil, nil,
		); err != nil {
			b.Fatal(err)
		}
	}
}
