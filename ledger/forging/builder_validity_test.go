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
	"github.com/stretchr/testify/require"
)

func invalidBodyBudgetTransaction(t *testing.T, era eraKind, index int) MempoolTransaction {
	t.Helper()
	tx := bodyBudgetTransaction(t, era, index, false)
	var parts []cbor.RawMessage
	_, err := cbor.Decode(tx.Cbor, &parts)
	require.NoError(t, err)
	var body map[uint]cbor.RawMessage
	_, err = cbor.Decode(parts[0], &body)
	require.NoError(t, err)
	body[13], err = cbor.Encode([]any{[]any{testHash32(0xcd), uint(index)}})
	require.NoError(t, err)
	parts[0], err = cbor.Encode(body)
	require.NoError(t, err)
	parts[2] = cbor.RawMessage{0xf4}
	tx.Cbor, err = cbor.Encode(parts)
	require.NoError(t, err)
	parsed, err := decodeMempoolTx(tx)
	require.NoError(t, err)
	require.False(t, parsed.IsValid())
	tx.Hash = parsed.Hash().String()
	return tx
}

func TestBuildBlockPreservesInvalidTransactionFlags(t *testing.T) {
	t.Parallel()
	for _, era := range []eraKind{eraAlonzo, eraBabbage, eraConway} {
		t.Run(fmt.Sprint(era), func(t *testing.T) {
			t.Parallel()
			txs := []MempoolTransaction{
				bodyBudgetTransaction(t, era, 0, false),
				invalidBodyBudgetTransaction(t, era, 1),
				bodyBudgetTransaction(t, era, 2, false),
			}
			builder := setupCredentialValidationBuilder(t, setupTestCredentials(t))
			builder.mempool = &mockMempool{transactions: txs}
			builder.pparamsProvider = &mockPParamsProvider{pparams: bodyBudgetParams(era, 90112)}
			block, encoded, err := builder.BuildBlock(t.Context(), 1001, 0)
			require.NoError(t, err)
			require.Len(t, block.Transactions(), 3)
			for i, tx := range block.Transactions() {
				require.Equal(t, i != 1, tx.IsValid(), "transaction %d validity changed", i)
			}
			require.NoError(t, lcommon.ValidateBlockBodyHash(encoded, block.Header().BlockBodyHash(), fmt.Sprint(era), 5))
			var fields []cbor.RawMessage
			_, err = cbor.Decode(encoded, &fields)
			require.NoError(t, err)
			var invalid []uint
			_, err = cbor.Decode(fields[4], &invalid)
			require.NoError(t, err)
			require.Equal(t, []uint{1}, invalid)
			var wireSize uint64
			for _, part := range fields[1:] {
				wireSize += uint64(len(part))
			}
			require.Equal(t, wireSize, block.BlockBodySize())
		})
	}
}

func TestBuildBlockInvalidTransactionIndexBudget(t *testing.T) {
	t.Parallel()
	for _, era := range []eraKind{eraAlonzo, eraBabbage, eraConway} {
		for _, count := range []int{24, 25, 257} {
			t.Run(fmt.Sprintf("era=%d/count=%d", era, count), func(t *testing.T) {
				t.Parallel()
				txs := make([]MempoolTransaction, count)
				for i := range txs {
					txs[i] = invalidBodyBudgetTransaction(t, era, i)
				}
				exact := bodyBudgetEncodedSize(t, era, txs)
				for _, delta := range []int{-1, 0} {
					builder := setupCredentialValidationBuilder(t, setupTestCredentials(t))
					builder.mempool = &mockMempool{transactions: txs}
					limit := uint(int(exact) + delta)
					builder.pparamsProvider = &mockPParamsProvider{pparams: bodyBudgetParams(era, limit)}
					block, encoded, err := builder.BuildBlock(t.Context(), 1001, 0)
					require.NoError(t, err)
					want := count
					if delta < 0 {
						want--
					}
					require.Len(t, block.Transactions(), want)
					for _, tx := range block.Transactions() {
						require.False(t, tx.IsValid())
					}
					require.NoError(t, lcommon.ValidateBlockBodyHash(encoded, block.Header().BlockBodyHash(), fmt.Sprint(era), 5))
					require.LessOrEqual(t, block.BlockBodySize(), uint64(limit))
				}
			})
		}
	}
}
