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

package blockfrost

import (
	"bytes"
	"math/big"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// Preview transaction 5d438cce...a71b withdraws from five script reward
// accounts. Blockfrost lists them in the ledger's reward-account order (by
// credential hash), which is not the order of their bech32 text.
func TestTransactionWithdrawalsLedgerOrder(t *testing.T) {
	t.Parallel()
	expected := []TransactionWithdrawalInfo{
		{
			Address: "stake_test17qtu26mrza0nea07a58w0t8kvxjs9e4xgtr3x490322s9ecuysch4",
			Amount:  "1457128414",
		},
		{
			Address: "stake_test17zjahuu8s8jf78hrgnzt6gngg33vyun45t5val35q8nr3xqyrn2xu",
			Amount:  "1762665769",
		},
		{
			Address: "stake_test17rytuehrxyg8q930uwpfxg2glnp7cwp2la68964f5jyd0zcwh44pk",
			Amount:  "1694949576",
		},
		{
			Address: "stake_test17ryvn36ne82kchuprqvw0t83zwswd6u8v2xmttxgvr5e4fq0yed4n",
			Amount:  "1623115613",
		},
		{
			Address: "stake_test17r8p8rec6sr8645zdxuy65mhfm252glrvvlxk22t3ev37dcty4pr9",
			Amount:  "1790870828",
		},
	}
	withdrawals := make(map[*lcommon.Address]*big.Int, len(expected))
	for _, item := range expected {
		addr, err := lcommon.NewAddress(item.Address)
		require.NoError(t, err)
		amount, ok := new(big.Int).SetString(item.Amount, 10)
		require.True(t, ok)
		withdrawals[&addr] = amount
	}
	require.Equal(t, expected, transactionWithdrawals(withdrawals))
}

// The ledger orders a script credential before a key credential regardless
// of hash bytes.
func TestCompareRewardAccountsScriptBeforeKey(t *testing.T) {
	t.Parallel()
	script, err := lcommon.NewAddressFromBytes(
		append([]byte{0xf0}, bytes.Repeat([]byte{0xff}, 28)...),
	)
	require.NoError(t, err)
	key, err := lcommon.NewAddressFromBytes(
		append([]byte{0xe0}, bytes.Repeat([]byte{0x00}, 28)...),
	)
	require.NoError(t, err)
	require.Negative(t, compareRewardAccounts(&script, &key))
	require.Positive(t, compareRewardAccounts(&key, &script))
}
