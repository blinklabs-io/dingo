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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// An epoch boundary that computes rewards in its own transaction reads every
// delegator's account while it stages a reward output for each one, so an
// account read whose cost grows with the staged reward outputs makes the
// boundary quadratic.
//
// Not t.Parallel: testing.AllocsPerRun is a process-wide measurement.
func TestStagedAccountReadDoesNotCopyStagedRewardOutputs(t *testing.T) {
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(db)) })
	ls := &LedgerState{db: db}
	attachTestLiveSet(t, ls)

	key := bytes.Repeat([]byte{0x51}, 28)
	const slot = uint64(1000)
	fxBlock(t, ls, fxPoint(slot), func(_ ledgerdb.LedgerDB, txn ledgerdb.Txn) error {
		ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{{
			Slot: slot,
			Account: models.Account{
				StakingKey: key, Active: true, Reward: 7, AddedSlot: slot,
			},
		}}})
		r := ls.accountReader(txn)
		read := func() float64 {
			return testing.AllocsPerRun(20, func() {
				a, err := ls.accountView(r, txn, 0, key)
				if err != nil || a == nil || a.Reward != 7 {
					t.Errorf("account read: %v %v", a, err)
				}
			})
		}
		base := read()
		outputs := make([]RewardOutputChange, 4096)
		for i := range outputs {
			outputs[i] = RewardOutputChange{
				Kind: RewardOutputPut, Slot: slot,
				Output: models.RewardAccountOutput{
					Epoch: 1, StakingKey: bytes.Repeat([]byte{byte(i)}, 28),
				},
			}
		}
		ls.stageLedgerChanges(txn, LedgerChanges{RewardOutputs: outputs})
		require.Equal(t, base, read(),
			"an account read must not copy the staged reward outputs")
		return nil
	})
}
