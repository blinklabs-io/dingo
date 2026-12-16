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

package utxoset_test

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// Reading the account outputs of an epoch after a position, a page at a time,
// returns the rows RewardAccountOutputRows does, in its order, whatever the
// page size, and no other epoch's rows.
func TestRewardAccountOutputRowsAfterPagesTheEpoch(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	tip := ocommon.NewPoint(20, bytes.Repeat([]byte{20}, 32))
	require.NoError(t, set.ApplyLedgerChanges(&tip, ledger.LedgerChanges{
		RewardDerived: []ledger.RewardDerivedChange{
			{
				Kind: ledger.RewardDerivedAccounts, Epoch: 6,
				Accounts: derivedAccounts(6, 50, 20),
			},
			{
				Kind: ledger.RewardDerivedAccounts, Epoch: 7,
				Accounts: derivedAccounts(7, 9, 20),
			},
		},
	}))
	want, err := set.RewardAccountOutputRows(6, nil)
	require.NoError(t, err)
	require.Len(t, want, 50)

	for _, limit := range []int{1, 7, 49, 50, 51} {
		var got []*models.RewardAccountOutput
		var after *models.RewardAccountOutput
		ended := false
		for range len(want) + 1 {
			page, err := set.RewardAccountOutputRowsAfter(6, after, limit, nil)
			require.NoError(t, err)
			if len(page) == 0 {
				ended = true
				break
			}
			require.LessOrEqual(t, len(page), limit)
			got = append(got, page...)
			after = page[len(page)-1]
		}
		require.True(t, ended, "limit %d: paging did not end", limit)
		require.Equal(t, want, got, "limit %d", limit)
	}
	none, err := set.RewardAccountOutputRowsAfter(6, nil, 0, nil)
	require.NoError(t, err)
	require.Empty(t, none)
}
