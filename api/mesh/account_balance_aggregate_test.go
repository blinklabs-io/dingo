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

package mesh

import (
	"context"
	"database/sql"
	"errors"
	"math/big"
	"net/http"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// insertIndexedUtxo writes an output's metadata rows and its utxo_address row
// directly, with no output CBOR anywhere: a balance read that resolves CBOR
// fails on it.
func insertIndexedUtxo(
	t *testing.T,
	raw *sql.DB,
	txHash byte,
	addr lcommon.Address,
	amount string,
	assets ...models.Asset,
) int64 {
	t.Helper()
	var stakingKey any
	if stake := addr.StakeKeyHash(); stake != lcommon.NewBlake2b224(nil) {
		stakingKey = stake.Bytes()
	}
	result, err := raw.Exec(`
INSERT INTO utxo (
    tx_id, payment_key, staking_key, added_slot, amount, output_idx,
    payment_script
) VALUES (?, ?, ?, 1, ?, 0, FALSE)`,
		testutil.TransactionID(t, raw, testHash(txHash)),
		addr.PaymentKeyHash().Bytes(),
		stakingKey,
		amount,
	)
	require.NoError(t, err)
	utxoID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO utxo_address (utxo_id, address) VALUES (?, ?)`,
		utxoID, []byte(addr.String()),
	)
	require.NoError(t, err)
	for _, asset := range assets {
		testutil.InsertAssetHolding(
			t, raw, utxoID, asset.PolicyId, asset.Name,
			new(big.Int).SetUint64(uint64(asset.Amount)).String(),
		)
	}
	return utxoID
}

// TestAccountBalanceAggregatesWithoutReadingUtxos runs a current-tip balance
// against real storage whose outputs have no CBOR, so the answer can only
// come from the metadata aggregate, never from hydrating the address's UTxOs.
func TestAccountBalanceAggregatesWithoutReadingUtxos(t *testing.T) {
	t.Parallel()

	_, indexerDB := newAdapterDatabase(t)
	indexed, err := indexerDB.ExactAddressIndexComplete(nil)
	require.NoError(t, err)
	require.True(t, indexed, "an empty API-mode IndexerDB is fully indexed")
	tipHash := testHash(0x99)
	require.NoError(t, indexerDB.SetTip(ochainsync.Tip{
		Point:       ocommon.NewPoint(500, tipHash),
		BlockNumber: 25,
	}, nil))
	raw, err := dbtest.RawSQLiteMetadata(t, indexerDB)
	require.NoError(t, err)

	payment := testKeyHash(0x05)
	enterprise, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet,
		payment, nil,
	)
	require.NoError(t, err)
	base, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
		payment, testKeyHash(0x06),
	)
	require.NoError(t, err)
	policyA := testKeyHash(0xaa)
	policyB := testKeyHash(0xbb)
	const maxQuantity = ^uint64(0)
	insertIndexedUtxo(t, raw, 0x01, enterprise, "2000000",
		testAsset(policyB, []byte("zeta"), 5),
		testAsset(policyA, []byte("beta"), 7),
		testAsset(policyB, []byte("max"), maxQuantity),
	)
	insertIndexedUtxo(t, raw, 0x02, enterprise, "3000000",
		testAsset(policyA, []byte("beta"), 3),
		testAsset(policyA, []byte("alpha"), 1),
		testAsset(policyB, []byte("max"), maxQuantity),
	)
	spent := insertIndexedUtxo(t, raw, 0x03, enterprise, "100000000",
		testAsset(policyA, []byte("beta"), 1000),
	)
	_, err = raw.Exec(
		`INSERT INTO utxo_spend (utxo_id, slot) VALUES (?, 2)`, spent,
	)
	require.NoError(t, err)
	// Same payment credential, different address: not this account.
	insertIndexedUtxo(t, raw, 0x04, base, "50000000",
		testAsset(policyA, []byte("alpha"), 9),
	)
	testutil.StampUtxoCreatedPositions(t, raw)

	h := newTestHandler(t, newTestDeps(), func(cfg *ServerConfig) {
		cfg.Database = NewMeshDatabase(indexerDB)
	})
	resp := decodeResponse[AccountBalanceResponse](
		t, postJSON(t, h, "/account/balance",
			balanceRequest(enterprise.String())),
	)

	require.Equal(
		t,
		&BlockIdentifier{Index: 25, Hash: hexString(tipHash)},
		resp.BlockIdentifier,
	)
	asset := func(policy []byte, name, value string) *Amount {
		return &Amount{
			Value: value,
			Currency: nativeAssetCurrency(
				hexString(policy), hexString([]byte(name)),
			),
		}
	}
	require.Equal(t, []*Amount{
		convertAmount(5_000_000),
		asset(policyA, "alpha", "1"),
		asset(policyA, "beta", "10"),
		asset(policyB, "max", "36893488147419103230"),
		asset(policyB, "zeta", "5"),
	}, resp.Balances)

	req := balanceRequest(enterprise.String())
	req.Currencies = []*Currency{nativeAssetCurrency(
		hexString(policyA), hexString([]byte("beta")),
	)}
	filtered := decodeResponse[AccountBalanceResponse](
		t, postJSON(t, h, "/account/balance", req),
	)
	require.Equal(
		t, []*Amount{asset(policyA, "beta", "10")}, filtered.Balances,
	)
}

// TestAccountBalanceUsesAggregateInsteadOfScan pins the current-tip read to
// the aggregate and its snapshot tip whenever the store offers it.
func TestAccountBalanceUsesAggregateInsteadOfScan(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	payment := testKeyHash(0x07)
	addr := testAddress(t, lcommon.AddressTypeKeyNone, payment, nil)
	tipHash := testHash(0x42)
	policy := testKeyHash(0xcc)
	deps.database.balance = func(
		_ context.Context,
		got lcommon.Address,
	) (models.AddressBalance, ochainsync.Tip, error) {
		require.Equal(t, addr, got.String())
		return models.AddressBalance{
				Lovelace:  7_000_000,
				UtxoCount: 3,
				Assets: []models.AssetBalance{{
					PolicyId: policy,
					Name:     []byte("coin"),
					Amount:   big.NewInt(12),
				}},
			}, ochainsync.Tip{
				Point:       ocommon.NewPoint(800, tipHash),
				BlockNumber: 40,
			}, nil
	}
	deps.database.scan = func(
		context.Context,
		*models.UtxoWithOrderingQuery,
		int,
		int64,
		func([]models.UtxoWithOrdering) error,
	) (ochainsync.Tip, error) {
		t.Error("a current balance must not scan the address's UTxOs")
		return ochainsync.Tip{}, errors.New("scan called")
	}
	h := newTestHandler(t, deps)

	resp := decodeResponse[AccountBalanceResponse](
		t, postJSON(t, h, "/account/balance", balanceRequest(addr)),
	)

	require.Equal(
		t,
		&BlockIdentifier{Index: 40, Hash: hexString(tipHash)},
		resp.BlockIdentifier,
	)
	require.Equal(t, []*Amount{
		convertAmount(7_000_000),
		{
			Value: "12",
			Currency: nativeAssetCurrency(
				hexString(policy), hexString([]byte("coin")),
			),
		},
	}, resp.Balances)
}

// TestAccountBalanceAggregateErrorDoesNotFallBack keeps a failed aggregate
// from being retried as a full scan: only a missing exact-address index
// falls back.
func TestAccountBalanceAggregateErrorDoesNotFallBack(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	addr := testAddress(
		t, lcommon.AddressTypeKeyNone, testKeyHash(0x08), nil,
	)
	deps.database.balance = func(
		context.Context,
		lcommon.Address,
	) (models.AddressBalance, ochainsync.Tip, error) {
		return models.AddressBalance{}, ochainsync.Tip{},
			errors.New("utxo balance overflow")
	}
	deps.database.scan = func(
		context.Context,
		*models.UtxoWithOrderingQuery,
		int,
		int64,
		func([]models.UtxoWithOrdering) error,
	) (ochainsync.Tip, error) {
		t.Error("a failed aggregate must not fall back to a scan")
		return ochainsync.Tip{}, errors.New("scan called")
	}
	h := newTestHandler(t, deps)

	rec := postJSON(t, h, "/account/balance", balanceRequest(addr))

	requireMeshError(t, rec, ErrInternal, http.StatusInternalServerError)
}
