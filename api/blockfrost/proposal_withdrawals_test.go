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
	"strconv"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// Treasury withdrawals are listed in the ledger's reward-account order, as
// db-sync stores them: by credential hash here, which differs from the
// order of the bech32 strings. The accounts and amounts are the Preview
// governance-proposal-withdrawals fixture's.
func TestTreasuryWithdrawalsInLedgerOrder(t *testing.T) {
	t.Parallel()
	want := []GovernanceWithdrawalInfo{
		{StakeAddress: "stake_test1upugeuz3jdy0a7hncusutadavzcetdzylgxcldz39hp9n0s0xy0n5", Amount: "2000"},
		{StakeAddress: "stake_test1uzapf83wydusjln97rqr7fen6vgrz5087yqdxm0akqdqkgstjz8g4", Amount: "1000"},
		{StakeAddress: "stake_test1urmrzdcvepug9067zj4hy56v4un9t59z559f4z3cyzak7js3z5t2t", Amount: "3000"},
	}
	action := &lcommon.TreasuryWithdrawalGovAction{
		Withdrawals: map[*lcommon.Address]uint64{},
	}
	for _, w := range want {
		addr, err := lcommon.NewAddress(w.StakeAddress)
		require.NoError(t, err)
		amount, err := strconv.ParseUint(w.Amount, 10, 64)
		require.NoError(t, err)
		action.Withdrawals[&addr] = amount
	}
	for range 20 {
		require.Equal(t, want, treasuryWithdrawals(action))
	}
}
