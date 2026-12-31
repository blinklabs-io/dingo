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
	"context"
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestBoundaryCurrentStagedRollbackThenPastSlot stages a rollback below the
// read slot and then a block past it in one transaction. The view the
// transaction sees is then past the slot, so it is not the state at the slot.
func TestBoundaryCurrentStagedRollbackThenPastSlot(t *testing.T) {
	t.Parallel()

	db := newDonationTestDB(t)
	ls := &LedgerState{db: db}
	attachTestLiveSet(t, ls)
	tipAt := func(slot uint64) ochainsync.Tip {
		return ochainsync.Tip{Point: ocommon.NewPoint(
			slot, bytes.Repeat([]byte{byte(slot)}, 32),
		)}
	}
	commitTestLedgerChanges(t, ls, tipAt(50), LedgerChanges{})
	commitTestLedgerChanges(t, ls, tipAt(120), LedgerChanges{})

	errDiscard := errors.New("discard")
	txn := db.Transaction(context.Background(), true)
	err := txn.Do(func(txn *database.Txn) error {
		ls.stageUtxoSetRollback(txn, tipAt(50).Point)
		require.True(
			t, ls.boundaryCurrent(txn, 99),
			"a rollback to 50 leaves the view at 50",
		)
		past := tipAt(150).Point
		ls.stageUtxoSet(txn, &past)
		require.False(
			t, ls.boundaryCurrent(txn, 99),
			"a block staged at 150 after the rollback is past slot 99",
		)
		return errDiscard
	})
	require.ErrorIs(t, err, errDiscard)
}
