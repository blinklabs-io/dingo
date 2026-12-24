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

import "github.com/blinklabs-io/gouroboros/cbor"

// dijkstraBodySizeWithTransaction accounts for the raw transaction and any
// growth in the transaction array's CBOR header. An empty RawMessage encodes
// as CBOR null.
func dijkstraBodySizeWithTransaction(
	current uint64,
	txCount int,
	transaction cbor.RawMessage,
) uint64 {
	txBytes := len(transaction)
	if txBytes == 0 {
		txBytes = 1
	}
	return current + uint64(txBytes) +
		uint64(cbor.ArrayHeaderSize(txCount+1)-cbor.ArrayHeaderSize(txCount))
}

type segmentedBodySize struct {
	payloadSize   uint64
	txCount       int
	metadataCount int
	invalidCount  int
	invalidBytes  uint64
}

func (size segmentedBodySize) withTransaction(
	body, witnesses, metadata cbor.RawMessage,
	valid bool,
) segmentedBodySize {
	size.payloadSize += uint64(len(body)) + uint64(len(witnesses))
	if metadata != nil {
		size.payloadSize += uint64(cbor.ArrayHeaderSize(size.txCount)) +
			uint64(len(metadata))
		size.metadataCount++
	}
	if !valid {
		// Unsigned indexes and array lengths use the same CBOR argument width.
		size.invalidBytes += uint64(cbor.ArrayHeaderSize(size.txCount))
		size.invalidCount++
	}
	size.txCount++
	return size
}

func (size segmentedBodySize) size(era eraKind) uint64 {
	total := size.payloadSize + 2*uint64(cbor.ArrayHeaderSize(size.txCount)) +
		uint64(cbor.ArrayHeaderSize(size.metadataCount))
	if era.hasInvalidTxs() {
		total += size.invalidBytes
		if era.usesIndefInvalidList() {
			total += 2
		} else {
			total += uint64(cbor.ArrayHeaderSize(size.invalidCount))
		}
	}
	return total
}
