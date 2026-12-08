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

package ledger

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type outOfRangeEraTransaction struct {
	common.Transaction
	txType int
}

func (t outOfRangeEraTransaction) Type() int {
	return t.txType
}

func TestValidateTransactionOutputIndexes(t *testing.T) {
	t.Parallel()
	newOutputs := func(count int) []dijkstra.DijkstraTransactionOutput {
		outputs := make([]dijkstra.DijkstraTransactionOutput, count)
		for i := range outputs {
			outputs[i].Output = &mary.MaryTransactionOutput{}
		}
		return outputs
	}

	t.Run("valid final output index", func(t *testing.T) {
		t.Parallel()
		tx := &dijkstra.DijkstraTransaction{
			Body: dijkstra.DijkstraTransactionBody{
				TxOutputs: newOutputs(1 << 16),
			},
			TxIsValid: true,
		}
		require.NoError(t, validateTransactionOutputIndexes(
			[]common.Transaction{tx},
		))
	})

	t.Run("rejects transaction output index overflow", func(t *testing.T) {
		t.Parallel()
		tx := &dijkstra.DijkstraTransaction{
			Body: dijkstra.DijkstraTransactionBody{
				TxOutputs: newOutputs((1 << 16) + 1),
			},
			TxIsValid: true,
		}
		err := validateTransactionOutputIndexes([]common.Transaction{tx})
		require.Error(t, err)
		require.Contains(
			t,
			err.Error(),
			"output index 65536 exceeds maximum 65535",
		)
	})

	t.Run("rejects sub-transaction output index overflow", func(t *testing.T) {
		t.Parallel()
		tx := &dijkstra.DijkstraTransaction{
			Body: dijkstra.DijkstraTransactionBody{
				TxSubTransactions: cbor.NewSetType(
					[]dijkstra.DijkstraSubTransaction{{
						Body: dijkstra.DijkstraSubTransactionBody{
							TxOutputs: newOutputs((1 << 16) + 1),
						},
					}},
					false,
				),
			},
			TxIsValid: true,
		}
		err := validateTransactionOutputIndexes([]common.Transaction{tx})
		require.Error(t, err)
		require.Contains(
			t,
			err.Error(),
			"output index 65536 exceeds maximum 65535",
		)
	})

	t.Run("collateral return output index overflow", func(t *testing.T) {
		t.Parallel()
		tx := &dijkstra.DijkstraTransaction{
			Body: dijkstra.DijkstraTransactionBody{
				TxOutputs: newOutputs(1 << 16),
				TxCollateralReturn: &dijkstra.DijkstraTransactionOutput{
					Output: &mary.MaryTransactionOutput{},
				},
			},
		}
		err := validateTransactionOutputIndexes([]common.Transaction{tx})
		require.Error(t, err)
		require.Contains(
			t,
			err.Error(),
			"collateral return index 65536 exceeds maximum 65535",
		)
	})
}

func TestTxIndexEntriesForBlockUsesCanonicalExpandedIndexes(t *testing.T) {
	t.Parallel()
	batched := &dijkstra.DijkstraTransaction{
		Body: dijkstra.DijkstraTransactionBody{
			TxSubTransactions: cbor.NewSetType(
				[]dijkstra.DijkstraSubTransaction{
					{Body: dijkstra.DijkstraSubTransactionBody{}},
					{Body: dijkstra.DijkstraSubTransactionBody{}},
				},
				true,
			),
		},
		TxIsValid: true,
	}
	plain := &dijkstra.DijkstraTransaction{TxIsValid: true}
	point := ocommon.NewPoint(42, bytes.Repeat([]byte{0x42}, 32))
	entries, err := TxIndexEntriesForBlock(
		point,
		[]common.Transaction{batched, plain},
	)
	require.NoError(t, err)
	require.Len(t, entries, 4)
	require.Equal(t, []uint32{0, 1, 2, 3}, []uint32{
		entries[0].BlockIndex,
		entries[1].BlockIndex,
		entries[2].BlockIndex,
		entries[3].BlockIndex,
	})
	levels := TransactionLevelsForApply(batched)
	require.Len(t, levels, 3)
	for idx, level := range levels {
		require.Equal(t, level.Hash().Bytes(), entries[idx].Hash)
	}
	require.Equal(t, plain.Hash().Bytes(), entries[3].Hash)
	for _, entry := range entries {
		require.Equal(t, point.Slot, entry.Slot)
		require.Equal(t, point.Hash, entry.BlockHash)
		require.True(t, entry.Valid)
	}
}

func TestTransactionBodyLevelUtxorpcUsesChildBody(t *testing.T) {
	t.Parallel()
	tx := &dijkstra.DijkstraTransaction{
		Body: dijkstra.DijkstraTransactionBody{
			TxFee: 99,
			TxSubTransactions: cbor.NewSetType(
				[]dijkstra.DijkstraSubTransaction{{
					Body: dijkstra.DijkstraSubTransactionBody{Ttl: 42},
				}},
				true,
			),
		},
		TxIsValid: true,
	}
	levels := TransactionLevelsForApply(tx)
	require.Len(t, levels, 2)
	child := levels[0]
	converted, err := child.Utxorpc()
	require.NoError(t, err)
	require.Equal(t, child.Hash().Bytes(), converted.Hash)
	require.NotEqual(t, tx.Hash().Bytes(), converted.Hash)
	require.EqualValues(t, 42, converted.GetValidity().GetTtl())
}

func TestTxIndexEntriesForBlockRejectsOutOfRangeEra(t *testing.T) {
	t.Parallel()
	point := ocommon.NewPoint(42, bytes.Repeat([]byte{0x42}, 32))
	for _, txType := range []int{-1, 1 << 8} {
		t.Run(fmt.Sprintf("type_%d", txType), func(t *testing.T) {
			t.Parallel()
			tx := outOfRangeEraTransaction{
				Transaction: &dijkstra.DijkstraTransaction{TxIsValid: true},
				txType:      txType,
			}
			_, err := TxIndexEntriesForBlock(
				point,
				[]common.Transaction{tx},
			)
			require.EqualError(
				t,
				err,
				fmt.Sprintf("transaction era out of range: %d", txType),
			)
		})
	}
}

func TestTxIndexEntriesForBlockSkipsInvalidDijkstraChildren(t *testing.T) {
	t.Parallel()
	invalid := &dijkstra.DijkstraTransaction{
		Body: dijkstra.DijkstraTransactionBody{
			TxSubTransactions: cbor.NewSetType(
				[]dijkstra.DijkstraSubTransaction{{
					Body: dijkstra.DijkstraSubTransactionBody{},
				}},
				true,
			),
		},
		TxIsValid: false,
	}
	plain := &dijkstra.DijkstraTransaction{TxIsValid: true}
	point := ocommon.NewPoint(43, bytes.Repeat([]byte{0x43}, 32))
	entries, err := TxIndexEntriesForBlock(
		point,
		[]common.Transaction{invalid, plain},
	)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, []uint32{0, 1}, []uint32{
		entries[0].BlockIndex,
		entries[1].BlockIndex,
	})
	require.Equal(t, invalid.Hash().Bytes(), entries[0].Hash)
	require.False(t, entries[0].Valid)
	require.Equal(t, plain.Hash().Bytes(), entries[1].Hash)
}

// guardsSet decodes a Dijkstra guards set holding a script credential and
// then a key-hash credential, in that serialized order.
func guardsSet(t *testing.T, script, key byte) *dijkstra.DijkstraGuards {
	t.Helper()
	raw := []byte{0xd9, 0x01, 0x02, 0x82, 0x82, 0x01, 0x58, 0x1c}
	raw = append(raw, bytes.Repeat([]byte{script}, common.AddressHashSize)...)
	raw = append(raw, 0x82, 0x00, 0x58, 0x1c)
	raw = append(raw, bytes.Repeat([]byte{key}, common.AddressHashSize)...)
	var guards dijkstra.DijkstraGuards
	_, err := cbor.Decode(raw, &guards)
	require.NoError(t, err)
	return &guards
}

// The script index reads a guarding redeemer's guards from the level it is
// handed, so each level of a batch must expose its own body's guards.
func TestTransactionLevelsExposeGuardingCredentials(t *testing.T) {
	t.Parallel()
	tx := subGovTx(
		t,
		true,
		&dijkstra.DijkstraTransactionBody{TxGuards: guardsSet(t, 0xb1, 0xb2)},
		dijkstra.DijkstraSubTransactionBody{TxGuards: guardsSet(t, 0xc1, 0xc2)},
	)
	levels := TransactionLevels(tx)
	require.Len(t, levels, 2)
	for idx, want := range []byte{0xc1, 0xb1} {
		guarded, ok := levels[idx].(interface {
			GuardingCredentials() []common.Credential
		})
		require.True(t, ok, "level %d does not expose GuardingCredentials", idx)
		guards := guarded.GuardingCredentials()
		require.Len(t, guards, 2, "level %d", idx)
		require.EqualValues(t, common.CredentialTypeScriptHash, guards[0].CredType)
		require.Equal(
			t,
			bytes.Repeat([]byte{want}, common.AddressHashSize),
			guards[0].Credential.Bytes(),
			"level %d", idx,
		)
	}
}
