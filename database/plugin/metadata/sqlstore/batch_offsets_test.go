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

package sqlstore

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// staticCborOffsets answers every lookup with one entry.
type staticCborOffsets []byte

func (s staticCborOffsets) UtxoCborOffset([]byte, uint32) []byte { return s }

func (s staticCborOffsets) TransactionCborOffset([]byte) []byte { return s }

// A reset accumulator carries no CBOR entries into the next batch, whose
// writes would otherwise store the last block's entries.
func TestBatchAccumulatorResetDropsCborOffsets(t *testing.T) {
	t.Parallel()
	acc := &transactionBatchAccumulator{}
	acc.SetCborOffsets(staticCborOffsets("DOFF"))
	require.NotNil(t, cborOffsetsFor(nil, acc))
	acc.Reset()
	require.Nil(t, cborOffsetsFor(nil, acc))
}
