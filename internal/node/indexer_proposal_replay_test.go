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

package node

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/governance"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// TestIndexerReplayExpiresAndRefundsProposalAtTheChainBoundaries replays an
// Info proposal through the indexer's governance path in epoch 10 with a
// lifetime of 3 and runs the epoch engine's boundaries over the result. The
// proposal must stay live at submission, be marked expired at the boundary
// after epoch 13, and be dropped with its deposit credited to the registered
// return account at the boundary after that.
func TestIndexerReplayExpiresAndRefundsProposalAtTheChainBoundaries(
	t *testing.T,
) {
	t.Parallel()
	ctx := context.Background()
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())

	stakeCred := bytes.Repeat([]byte{0xA1}, 28)
	const deposit = uint64(100_000_000_000)
	const initialReward = uint64(5)
	require.NoError(t, db.Metadata().CreateAccount(nil, &models.Account{
		StakingKey: stakeCred,
		Reward:     types.Uint64(initialReward),
		Active:     true,
	}))
	rewardAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey,
		lcommon.AddressNetworkTestnet,
		nil,
		stakeCred,
	)
	require.NoError(t, err)
	procedure, err := conway.NewConwayProposalProcedure(
		deposit,
		rewardAddr,
		&lcommon.InfoGovAction{Type: uint(lcommon.GovActionTypeInfo)},
		lcommon.GovAnchor{Url: "https://example.invalid/info"},
	)
	require.NoError(t, err)
	txHash := bytes.Repeat([]byte{0xB2}, 32)
	tx := mockledger.NewTransactionBuilder()
	tx.WithId(txHash)
	tx.WithValid(true)
	tx.WithProposalProcedures(procedure)

	pparams := mockledger.NewMockConwayProtocolParams()
	pparams.GovActionValidityPeriod = 3
	pparams.DRepInactivityPeriod = 20
	pparams.ProtocolVersion.Major = 10
	const proposedEpoch = uint64(10)
	const submitSlot = uint64(1000)
	txn := db.Transaction(ctx, true)
	defer txn.Release()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return bf.processBlockGovernanceLevel(
			ctx, tx,
			ocommon.NewPoint(submitSlot, bytes.Repeat([]byte{0xCD}, 32)),
			0, proposedEpoch, &pparams, txn,
		)
	}))

	proposal, err := db.GetGovernanceProposal(ctx, txHash, 0, nil)
	require.NoError(t, err)
	require.Equal(t, proposedEpoch+3, proposal.ExpiresEpoch)
	require.Nil(t, proposal.ExpiredEpoch, "expired at submission")
	require.Nil(t, proposal.ExpiredSlot)
	require.Nil(t, proposal.DroppedEpoch, "dropped at submission")
	require.Nil(t, proposal.DroppedSlot)

	reward := func() uint64 {
		t.Helper()
		account, err := db.Metadata().GetAccountByCredential(
			0, stakeCred, false, nil,
		)
		require.NoError(t, err)
		require.NotNil(t, account)
		return uint64(account.Reward)
	}
	boundary := func(newEpoch uint64) *governance.EpochOutput {
		t.Helper()
		var out *governance.EpochOutput
		txn := db.Transaction(ctx, true)
		defer txn.Release()
		require.NoError(t, txn.Do(func(txn *database.Txn) error {
			var err error
			out, err = governance.ProcessEpoch(ctx, &governance.EpochInput{
				DB:           dbadapter.New(db),
				Txn:          dbadapter.Txn(txn),
				PrevEpoch:    newEpoch - 1,
				NewEpoch:     newEpoch,
				BoundarySlot: newEpoch * 100,
				PParams:      &pparams,
				UpdateFn: func(
					pp lcommon.ProtocolParameters,
					_ any,
				) (lcommon.ProtocolParameters, error) {
					return pp, nil
				},
			})
			return err
		}))
		return out
	}

	for epoch := proposedEpoch + 1; epoch <= proposedEpoch+3; epoch++ {
		out := boundary(epoch)
		require.Zero(t, out.ExpiredCount, "expired at boundary %d", epoch)
		require.Zero(t, out.DroppedCount, "dropped at boundary %d", epoch)
	}
	require.Equal(t, initialReward, reward())

	out := boundary(proposedEpoch + 4)
	require.Equal(t, 1, out.ExpiredCount)
	require.Zero(t, out.DroppedCount)
	require.Equal(t, initialReward, reward(), "refunded with the expiry")

	out = boundary(proposedEpoch + 5)
	require.Zero(t, out.ExpiredCount)
	require.Equal(t, 1, out.DroppedCount)
	require.Equal(t, initialReward+deposit, reward(), "deposit not refunded")

	proposal, err = db.GetGovernanceProposal(ctx, txHash, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, proposal.ExpiredEpoch)
	require.Equal(t, proposedEpoch+4, *proposal.ExpiredEpoch)
	require.NotNil(t, proposal.DroppedEpoch)
	require.Equal(t, proposedEpoch+5, *proposal.DroppedEpoch)
}
