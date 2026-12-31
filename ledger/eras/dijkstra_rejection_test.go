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

package eras

import (
	"errors"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// Not t.Parallel: validateDijkstraWithRule swaps the package-level Dijkstra
// rule list.
func TestValidateTxDijkstraAccountsFailureDetail(t *testing.T) {
	registered, hash := testRewardAccount(testRewardHeaderKeyTestnet, 0x51)
	missing, _ := testRewardAccount(testRewardHeaderKeyTestnet, 0x52)
	other, _ := testRewardAccount(testRewardHeaderKeyTestnet, 0x53)
	state := testDijkstraAccountState(map[lcommon.Blake2b224]uint64{hash: 100})
	params := &gdijkstra.DijkstraProtocolParameters{}
	rule := lcommon.UtxoValidationRuleAccountBalanceIntervals
	validate := func(t *testing.T, tx *gdijkstra.DijkstraTransaction) error {
		err := validateDijkstraWithRule(t, rule, tx, state, params)
		require.Error(t, err)
		require.True(t, IsSemanticRuleValidationError(err))
		return err
	}

	t.Run("direct deposit to an unregistered account", func(t *testing.T) {
		err := validate(t, testDijkstraBatch(gdijkstra.DijkstraTransactionBody{
			TxDirectDeposits: gdijkstra.DijkstraDirectDeposits{
				missing:    5_000_000,
				registered: 1,
			},
		}))
		detail, ok := errors.AsType[*DijkstraAccountsFailureError](err)
		require.True(t, ok, "no account detail on %v", err)
		require.Equal(t, []DijkstraAccountEntry{{
			Account: missing.Bytes(), Coin: 5_000_000,
		}}, detail.Accounts)
		var rule gdijkstra.DirectDepositAccountsMissingError
		require.ErrorAs(t, err, &rule)
	})
	t.Run("balance outside its interval", func(t *testing.T) {
		err := validate(t, testDijkstraBatch(gdijkstra.DijkstraTransactionBody{
			TxBalanceIntervals: gdijkstra.DijkstraAccountBalanceIntervals{
				registered: exactInterval(1),
			},
		}))
		detail, ok := errors.AsType[*DijkstraAccountsFailureError](err)
		require.True(t, ok, "no account detail on %v", err)
		require.Equal(t, []DijkstraAccountEntry{{
			Account: registered.Bytes(), Coin: 100, Interval: exactInterval(1),
		}}, detail.Accounts)
	})
	t.Run("starting interval on an unregistered account", func(t *testing.T) {
		err := validate(t, testDijkstraBatch(gdijkstra.DijkstraTransactionBody{
			TxStartingBalanceIntervals: gdijkstra.DijkstraAccountBalanceIntervals{
				missing: boundedInterval(u64(0), nil),
				other:   boundedInterval(u64(0), nil),
			},
		}))
		detail, ok := errors.AsType[*DijkstraAccountsFailureError](err)
		require.True(t, ok, "no account detail on %v", err)
		require.ElementsMatch(t, []DijkstraAccountEntry{
			{Account: missing.Bytes(), Interval: boundedInterval(u64(0), nil)},
			{Account: other.Bytes(), Interval: boundedInterval(u64(0), nil)},
		}, detail.Accounts)
	})
	t.Run("failure in a batch has no level", func(t *testing.T) {
		err := validate(t, testDijkstraBatch(
			gdijkstra.DijkstraTransactionBody{},
			testSubTransaction(
				gdijkstra.DijkstraDirectDeposits{missing: 1}, nil,
			),
		))
		_, ok := errors.AsType[*SubTransactionLevelFailureError](err)
		require.True(t, ok, "no level marker on %v", err)
		_, ok = errors.AsType[*DijkstraAccountsFailureError](err)
		require.False(t, ok)
	})
}
