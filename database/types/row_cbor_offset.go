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

package types

// CborOffsetSource names the CBOR entries of the outputs and transactions of
// the block being written: each is an encoded offset into that block.
// Without one, a row is written with no entry.
type CborOffsetSource interface {
	// UtxoCborOffset returns the encoded entry of an output, or nil.
	UtxoCborOffset(txID []byte, outputIdx uint32) []byte
	// TransactionCborOffset returns the encoded entry of a transaction, or
	// nil.
	TransactionCborOffset(hash []byte) []byte
}

// CborOffsetSetter is implemented by metadata transactions and batch
// accumulators that write CBOR entries into the rows they describe. The
// writer sets the source of the block before it writes each transaction of
// it.
type CborOffsetSetter interface {
	SetCborOffsets(CborOffsetSource)
}
