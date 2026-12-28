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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// The set lists the accounts of the rollbacks it applied, so a transaction
// that sees a staged rollback gets no list: the accounts that rollback
// restores are not in it. The rollback leaves the counter unchanged, so the
// host reports it as staged, and the boundary rechecks every credential.
func TestRewardRolledBackCredentialsIncompleteUnderStagedRollback(
	t *testing.T,
) {
	t.Parallel()
	ls, db := delegatorsFixture(t)
	h := engineHost{ls: ls}
	runDelegatorsTxn(t, db, func(txn *database.Txn) {
		seq, err := h.RewardRollbackSeq(txn)
		require.NoError(t, err)
		require.False(t, h.RewardRollbackStaged(txn))
		_, complete, err := h.RewardRolledBackCredentials(txn, seq)
		require.NoError(t, err)
		require.True(t, complete, "no rollback since the counter value")

		hash := make([]byte, 32)
		hash[len(hash)-1] = 160
		ls.stageUtxoSetRollback(txn, ocommon.NewPoint(160, hash))
		require.False(t, ls.utxoSetFailed.Load())
		staged, err := h.RewardRollbackSeq(txn)
		require.NoError(t, err)
		require.Equal(t, seq, staged,
			"the staged rollback does not move the stored counter")
		require.True(t, h.RewardRollbackStaged(txn),
			"the boundary must learn of the rollback the counter misses")
		refs, complete, err := h.RewardRolledBackCredentials(txn, seq)
		require.NoError(t, err)
		require.False(t, complete,
			"the list omits the accounts the staged rollback restores")
		require.Empty(t, refs)
	})
}
