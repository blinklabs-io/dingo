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
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestAccountBalanceSnapshot(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	key := testKeyHash(1)
	addr := testAddress(t, lcommon.AddressTypeKeyNone, key, nil)
	deps.chain.tip = ochainsync.Tip{
		Point: ocommon.NewPoint(100, testHash(2)), BlockNumber: 10,
	}
	deps.database.scanTip = ochainsync.Tip{
		Point: ocommon.NewPoint(90, testHash(3)), BlockNumber: 9,
	}

	// Ordered scans return CBOR without separately hydrated asset rows.
	output := testOutput(t, addr, 1_000_000)
	assets := lcommon.NewMultiAsset(
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{
			lcommon.Blake2b224(testKeyHash(4)): {
				cbor.NewByteString([]byte("x")): big.NewInt(17),
			},
		},
	)
	output.OutputAmount.Assets = &assets
	encoded, err := cbor.Encode(&output)
	require.NoError(t, err)
	deps.database.utxos = func([]lcommon.Address) ([]models.Utxo, error) {
		u := testUtxo(testHash(5), 0, 1_000_000, key, nil)
		u.Cbor = encoded
		return []models.Utxo{u}, nil
	}
	resp := decodeResponse[AccountBalanceResponse](t, postJSON(
		t, newTestHandler(t, deps), "/account/balance", balanceRequest(addr),
	))
	require.Equal(t, &BlockIdentifier{
		Index: 9, Hash: hexString(testHash(3)),
	}, resp.BlockIdentifier)
	require.Len(t, resp.Balances, 2)
	require.Equal(t, "17", resp.Balances[1].Value)
}

func TestAccountBalanceWideAssetTotals(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	key, policy := testKeyHash(1), testKeyHash(2)
	addr := testAddress(t, lcommon.AddressTypeKeyNone, key, nil)
	utxos := []models.Utxo{
		testUtxo(testHash(3), 0, 1_000_000, key, []models.Asset{
			testAsset(policy, nil, 1<<63),
		}),
		testUtxo(testHash(4), 0, 1_000_000, key, []models.Asset{
			testAsset(policy, nil, 1<<63),
		}),
	}
	deps.database.utxos = func([]lcommon.Address) ([]models.Utxo, error) {
		return utxos, nil
	}
	deps.database.blockByIndex = func(uint64) (models.Block, error) {
		return models.Block{Hash: testHash(5), Number: 9, Slot: 90}, nil
	}
	deps.database.utxosAtSlot = func(lcommon.Address, uint64) ([]models.Utxo, error) {
		return utxos, nil
	}
	h := newTestHandler(t, deps, func(c *ServerConfig) {
		c.accountCoinsPageSize = 1
	})
	for name, id := range map[string]*PartialBlockIdentifier{
		"current": nil, "historical": byIndex(9),
	} {
		t.Run(name, func(t *testing.T) {
			req := balanceRequest(addr)
			req.BlockIdentifier = id
			resp := decodeResponse[AccountBalanceResponse](
				t, postJSON(t, h, "/account/balance", req),
			)
			require.Len(t, resp.Balances, 2)
			require.Equal(t, "2000000", resp.Balances[0].Value)
			require.Equal(t, "18446744073709551616", resp.Balances[1].Value)
		})
	}
}

func TestAccountCurrencyFilters(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	key := testKeyHash(1)
	addr := testAddress(t, lcommon.AddressTypeKeyNone, key, nil)
	token := nativeAssetCurrency(hexString(testKeyHash(3)), "78")
	policy := hexString(testKeyHash(0xab))
	canonical := nativeAssetCurrency(policy, "fa")
	upper := nativeAssetCurrency(strings.ToUpper(policy), "FA")
	mixed := nativeAssetCurrency(policy, "fa")
	mixed.Metadata["assetName"] = "Fa"
	utxos := []models.Utxo{
		testUtxo(testHash(4), 0, 1_000_000, key, []models.Asset{
			testAsset(testKeyHash(2), []byte("x"), 3),
			testAsset(testKeyHash(3), []byte("x"), 7),
			testAsset(testKeyHash(0xab), []byte{0xfa}, 11),
		}),
	}
	deps.database.utxos = func([]lcommon.Address) ([]models.Utxo, error) {
		return utxos, nil
	}
	deps.database.blockByIndex = func(uint64) (models.Block, error) {
		return models.Block{Hash: testHash(5), Number: 9, Slot: 90}, nil
	}
	deps.database.utxosAtSlot = func(lcommon.Address, uint64) ([]models.Utxo, error) {
		return utxos, nil
	}
	h := newTestHandler(t, deps)
	for _, tc := range []struct {
		name     string
		currency *Currency
		want     []*Amount
	}{
		{"ADA", adaCurrency(), []*Amount{{Currency: adaCurrency(), Value: "1000000"}}},
		{"policy", token, []*Amount{{Currency: token, Value: "7"}}},
		{"uppercase hex", upper, []*Amount{{Currency: canonical, Value: "11"}}},
		{"mixed case asset name", mixed, []*Amount{{Currency: canonical, Value: "11"}}},
		{"different decimals", &Currency{Symbol: "ADA", Decimals: 3}, []*Amount{}},
	} {
		for name, id := range map[string]*PartialBlockIdentifier{
			"current": nil, "historical": byIndex(9),
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				req := balanceRequest(addr)
				req.BlockIdentifier = id
				req.Currencies = []*Currency{tc.currency}
				resp := decodeResponse[AccountBalanceResponse](
					t, postJSON(t, h, "/account/balance", req),
				)
				require.Equal(t, tc.want, resp.Balances)
			})
		}
		t.Run("coins/"+tc.name, func(t *testing.T) {
			req := coinsRequest(addr)
			req.Currencies = []*Currency{tc.currency}
			resp := decodeResponse[AccountCoinsResponse](
				t, postJSON(t, h, "/account/coins", req),
			)
			require.NotNil(t, resp.Coins)
			require.Len(t, resp.Coins, len(tc.want))
			for i, amount := range tc.want {
				require.Equal(t, amount, resp.Coins[i].Amount)
			}
		})
	}
}

func TestBlockCollateralOperations(t *testing.T) {
	t.Parallel()

	deps := newTestDeps()
	key := testKeyHash(1)
	txID := testHash(2)
	assets := []models.Asset{testAsset(testKeyHash(3), []byte("x"), 7)}
	collateral := testUtxo(testHash(4), 0, 5_000_000, key, assets)
	change := testUtxo(txID, 2, 4_000_000, key, assets)
	forfeited := testUtxo(testHash(8), 1, 3_000_000, key, nil)
	deps.database.blockByIndex = func(uint64) (models.Block, error) {
		return models.Block{Hash: testHash(5), Number: 9, Slot: 90}, nil
	}
	deps.database.txsByBlockHash = func([]byte) ([]models.Transaction, error) {
		return []models.Transaction{
			{
				Hash: txID, Valid: false,
				Inputs: []models.Utxo{collateral},
				Collateral: []models.Utxo{
					collateral,
				}, CollateralReturn: &change,
			},
			{
				Hash: testHash(6), Valid: true,
				Inputs: []models.Utxo{
					testUtxo(testHash(7), 1, 2_000_000, key, nil),
				},
				Collateral: []models.Utxo{collateral},
			},
			{
				Hash: testHash(9), Valid: false,
				Inputs:     []models.Utxo{forfeited},
				Collateral: []models.Utxo{forfeited},
			},
		}, nil
	}
	resp := decodeResponse[BlockResponse](t, postJSON(
		t, newTestHandler(t, deps), "/block", blockRequest(byIndex(9)),
	))
	require.Len(t, resp.Block.Transactions, 3)
	t.Run("without return", func(t *testing.T) {
		noReturn := resp.Block.Transactions[2].Operations
		require.Len(t, noReturn, 1)
		require.Equal(t, StatusSuccess, *noReturn[0].Status)
		require.Equal(t, CoinSpent, noReturn[0].CoinChange.CoinAction)
		require.Equal(t, "-3000000", noReturn[0].Amount.Value)
	})
	t.Run("with return", func(t *testing.T) {
		ops := resp.Block.Transactions[0].Operations
		require.Len(t, ops, 4)
		for i, value := range []string{"-5000000", "-7", "4000000", "7"} {
			require.Equal(t, StatusSuccess, *ops[i].Status)
			require.Equal(t, value, ops[i].Amount.Value)
		}
		require.Equal(t, CoinSpent, ops[0].CoinChange.CoinAction)
		require.Equal(t, CoinCreated, ops[2].CoinChange.CoinAction)
		require.Equal(
			t,
			hexString(txID)+":2",
			ops[2].CoinChange.CoinIdentifier.Identifier,
		)
		require.Equal(
			t,
			[]*OperationIdentifier{{Index: 0}},
			ops[2].RelatedOperations,
		)
	})
	require.Len(t, resp.Block.Transactions[1].Operations, 1)
	require.Equal(
		t,
		"-2000000",
		resp.Block.Transactions[1].Operations[0].Amount.Value,
	)
}
