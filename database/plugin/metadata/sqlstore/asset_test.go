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
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// insertAssetHolding stores a UTxO that holds amount of the asset. A
// deletedSlot above zero makes it a spent holding.
func insertAssetHolding(
	t *testing.T,
	store *Store,
	seed byte,
	policyID, assetName []byte,
	amount uint64,
	deletedSlot uint64,
) {
	t.Helper()
	utxo := utxoForInsertCacheTest(seed, 0, 1_000_000)
	utxo.Address = []byte("test-address")
	utxo.DeletedSlot = deletedSlot
	utxo.Assets = []models.Asset{{
		Name:     assetName,
		PolicyId: policyID,
		Amount:   types.Uint64(amount),
	}}
	insertUtxoInTxn(t, store, utxo, true)
}

// TestGetAssetQuantityByPolicyAndNameSumsLiveHoldings covers the quantity
// being totalled by the database: every live holding counts, a spent one and
// another asset's do not, and an asset nobody holds totals zero.
func TestGetAssetQuantityByPolicyAndNameSumsLiveHoldings(t *testing.T) {
	t.Parallel()
	store := withAPIStorage(newMigratedSQLiteStore(t))
	policyID := bytes.Repeat([]byte{0x51}, 28)
	assetName := []byte("summed")
	other := []byte("other")
	policy := lcommon.NewBlake2b224(policyID)

	zero, err := store.GetAssetQuantityByPolicyAndName(policy, assetName, nil)
	require.NoError(t, err)
	require.Equal(t, "0", zero.String())

	insertAssetHolding(t, store, 40, policyID, assetName, 10, 0)
	insertAssetHolding(t, store, 41, policyID, assetName, 25, 0)
	insertAssetHolding(t, store, 42, policyID, assetName, 7, 0)
	insertAssetHolding(t, store, 43, policyID, assetName, 1000, 9)
	insertAssetHolding(t, store, 44, policyID, other, 500, 0)

	got, err := store.GetAssetQuantityByPolicyAndName(policy, assetName, nil)
	require.NoError(t, err)
	require.Equal(t, "42", got.String())
}

// TestGetAssetQuantityByPolicyAndNameSumsPast64Bits covers a total past 64
// bits from holdings that each fit, as an asset minted repeatedly at the
// int64 mint bound has: the exact total is returned rather than an error or a
// wrapped value.
func TestGetAssetQuantityByPolicyAndNameSumsPast64Bits(t *testing.T) {
	t.Parallel()
	store := withAPIStorage(newMigratedSQLiteStore(t))
	policyID := bytes.Repeat([]byte{0x52}, 28)
	assetName := []byte("overflow")
	for i := range 6 {
		insertAssetHolding(
			t, store, byte(50+i), policyID, assetName, 1<<63-1, 0,
		)
	}

	got, err := store.GetAssetQuantityByPolicyAndName(
		lcommon.NewBlake2b224(policyID), assetName, nil,
	)
	require.NoError(t, err)
	require.Equal(t, "55340232221128654842", got.String())
}

// TestGetAssetQuantityByPolicyAndNameStopsWithItsContext covers the scan
// running under the caller's transaction: once that context is done the query
// fails instead of running to completion.
func TestGetAssetQuantityByPolicyAndNameStopsWithItsContext(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	policyID := bytes.Repeat([]byte{0x53}, 28)
	assetName := []byte("canceled")
	insertAssetHolding(t, store, 60, policyID, assetName, 5, 0)

	ctx, cancel := context.WithCancel(t.Context())
	txn := store.ReadTransaction(ctx)
	defer txn.Rollback() //nolint:errcheck
	cancel()
	_, err := store.GetAssetQuantityByPolicyAndName(
		lcommon.NewBlake2b224(policyID), assetName, txn,
	)
	require.ErrorIs(t, err, context.Canceled)
}

// TestGetAssetHoldersOrdersTotalsPast64Bits covers holder totals of different
// decimal widths, including ones past 64 bits, on SQLite.
func TestGetAssetHoldersOrdersTotalsPast64Bits(t *testing.T) {
	t.Parallel()
	requireWideAssetTotals(t, withAPIStorage(newMigratedSQLiteStore(t)))
}

// requireWideAssetTotals stores holders whose totals have different decimal
// widths, including ones past 64 bits, and requires the holder page to order
// them by value in both directions, not by their text, and the asset's total
// to be exact.
func requireWideAssetTotals(t *testing.T, store *Store) {
	t.Helper()
	policyID := bytes.Repeat([]byte{0x54}, 28)
	assetName := []byte("wide")
	seed := byte(90)
	hold := func(address string, amounts ...uint64) {
		for _, amount := range amounts {
			utxo := utxoForInsertCacheTest(seed, 0, 1_000_000)
			seed++
			utxo.Address = []byte("test-address")
			utxo.Assets = []models.Asset{{
				Name:     assetName,
				PolicyId: policyID,
				Amount:   types.Uint64(amount),
			}}
			insertUtxoInTxn(t, store, utxo, true)
			require.NoError(t, store.SetUtxoAddress(
				utxo.ID, []byte(address), nil,
			))
		}
	}
	const maxMint = 1<<63 - 1
	hold("one-digit", 9)
	hold("max-uint64", 1<<64-1)
	hold("six-max-mints",
		maxMint, maxMint, maxMint, maxMint, maxMint, maxMint)
	hold("eleven-max-uint64", 1<<64-1, 1<<64-1, 1<<64-1, 1<<64-1,
		1<<64-1, 1<<64-1, 1<<64-1, 1<<64-1, 1<<64-1, 1<<64-1, 1<<64-1)
	want := []string{
		"one-digit=9",
		"max-uint64=18446744073709551615",
		"six-max-mints=55340232221128654842",
		"eleven-max-uint64=202914184810805067765",
	}

	page := func(descending bool) []string {
		holders, total, err := store.GetAssetHolders(models.AssetHolderQuery{
			PolicyID:   policyID,
			AssetName:  assetName,
			Descending: descending,
			Limit:      10,
		}, nil)
		require.NoError(t, err)
		require.Equal(t, len(want), total)
		ret := make([]string, 0, len(holders))
		for _, holder := range holders {
			ret = append(ret,
				string(holder.Address)+"="+holder.Quantity.String())
		}
		return ret
	}
	require.Equal(t, want, page(false))
	reversed := make([]string, len(want))
	for i, line := range want {
		reversed[len(want)-1-i] = line
	}
	require.Equal(t, reversed, page(true))

	const supply = "276701161105643274231"
	quantity, err := store.GetAssetQuantityByPolicyAndName(
		lcommon.NewBlake2b224(policyID), assetName, nil,
	)
	require.NoError(t, err)
	require.Equal(t, supply, quantity.String())
	quantities, err := store.GetAssetQuantitiesByPolicyAndName(
		[]models.MintedAsset{{PolicyId: policyID, Name: assetName}}, nil,
	)
	require.NoError(t, err)
	require.Equal(t, []string{supply}, quantityStrings(quantities))
}
