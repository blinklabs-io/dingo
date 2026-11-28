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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// scriptOverlayChain is a seed transaction whose only output sits at a script
// address and a chain of plain transactions, the first spending that output
// and each later one its predecessor's key-address output.
func scriptOverlayChain(
	t testing.TB,
	n int,
) (lcommon.Transaction, []lcommon.Transaction) {
	t.Helper()
	address := func(kind uint8, first byte) lcommon.Address {
		payment := make([]byte, 28)
		payment[0] = first
		addr, err := lcommon.NewAddressFromParts(
			kind, lcommon.AddressNetworkTestnet, payment, nil,
		)
		require.NoError(t, err)
		return addr
	}
	script := address(lcommon.AddressTypeScriptNone, 0x41)
	key := address(lcommon.AddressTypeKeyNone, 0x42)
	output := func(addr lcommon.Address, lovelace uint64) lcommon.TransactionOutput {
		out, err := mockledger.NewTransactionOutputBuilder().
			WithAddress(addr.String()).
			WithLovelace(lovelace).
			Build()
		require.NoError(t, err)
		return out
	}
	seed := mockledger.NewTransactionBuilder()
	seed.WithId(overlayTxID(0x61, 0))
	seed.WithOutputs(output(script, 10_000_000))
	seed.WithValid(true)
	transactions := make([]lcommon.Transaction, 0, n)
	prior := seed.Hash().Bytes()
	for i := range n {
		tx := mockledger.NewTransactionBuilder()
		tx.WithId(overlayTxID(0x62, i))
		tx.WithInputs(overlayTxInput(t, prior, 0))
		tx.WithOutputs(output(key, 10_000_000-uint64(i+1)*100_000))
		tx.WithValid(true)
		tx.WithWitnesses(
			mockledger.NewMockTransactionWitnessSet().
				WithVkeyWitnesses(lcommon.VkeyWitness{
					Vkey:      []byte{byte(i), 0x03},
					Signature: []byte{0x04, byte(i)},
				}),
		)
		transactions = append(transactions, tx)
		prior = tx.Hash().Bytes()
	}
	return seed, transactions
}

// The Leios closure overlay stages rows without the per-row insert and spend
// statements that keep the aggregate, so a closure that spends a script-locked
// output must stay off it. The closure then applies row by row and the
// aggregate drops to zero with the spent output, as a full scan reads.
func TestScriptLockedSupplyLeiosClosureOverlayDeclinesScriptInput(t *testing.T) {
	t.Parallel()
	seed, transactions := scriptOverlayChain(t, 6)
	store := newForeignKeySQLiteStore(t)
	store.storageMode = types.StorageModeAPI
	require.NoError(t, store.SetTransaction(
		seed,
		ocommon.Point{Slot: 10, Hash: seed.Hash().Bytes()},
		0, nil, true, nil, 0,
	))
	before, err := store.GetScriptLockedSupply(nil)
	require.NoError(t, err)
	require.EqualValues(t, 10_000_000, before)

	txn := store.Transaction(context.Background())
	acc := store.NewLeiosClosureBatchAccumulator()
	enabled, err := store.EnableLeiosClosureUtxoOverlay(acc, txn, transactions)
	require.NoError(t, err)
	require.False(t, enabled)
	acc.Reset()
	require.NoError(t, txn.Rollback())

	applyPlainOverlayChain(t, store, transactions, false, false)
	require.Zero(t, fullScanScriptLockedSupply(t, store))
	got, err := store.GetScriptLockedSupply(nil)
	require.NoError(t, err)
	require.Zero(t, got)
}
