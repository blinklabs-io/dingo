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

package governance

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// TestProcessEpochRecordsTheDepositAdjustedSPODistribution pins the boundary
// snapshot's SPO distribution to the DRep pulser's: each pool's mark stake
// with every pending proposal's deposit added to the pool its return account
// delegates to, whether or not any SPO vote is tallied.
func TestProcessEpochRecordsTheDepositAdjustedSPODistribution(t *testing.T) {
	t.Parallel()

	db, store := newTallyTestDB(t)
	const epoch = uint64(6)
	poolWithDeposit := testBytes(28, 0x91)
	otherPool := testBytes(28, 0x92)
	seedPoolWithStake(t, store, poolWithDeposit, testBytes(28, 0x93), 100, epoch)
	seedPoolWithStake(t, store, otherPool, testBytes(28, 0x94), 300, epoch)
	returnAddress := seedProposalReturnAccount(
		t, store, testBytes(28, 0x95), &models.Account{
			Pool:      poolWithDeposit,
			DrepType:  models.DrepTypeAlwaysAbstain,
			AddedSlot: 1,
			Active:    true,
		},
	)
	infoAction, err := cbor.Encode(&lcommon.InfoGovAction{
		Type: uint(lcommon.GovActionTypeInfo),
	})
	require.NoError(t, err)
	require.NoError(t, db.SetGovernanceProposal(context.Background(),
		&models.GovernanceProposal{
			TxHash:        testBytes(32, 0x96),
			ActionType:    uint8(lcommon.GovActionTypeInfo),
			ProposedEpoch: epoch - 1,
			ExpiresEpoch:  epoch + 4,
			Deposit:       30,
			ReturnAddress: returnAddress,
			AnchorURL:     "https://example.invalid/deposit",
			AnchorHash:    testBytes(32, 0x97),
			GovActionCbor: infoAction,
			AddedSlot:     1,
		}, nil,
	))

	txn := db.MetadataTxn(context.Background(), true)
	defer txn.Release()
	_, err = ProcessEpoch(context.Background(), &EpochInput{
		DB:                   dbadapter.New(db),
		Txn:                  txn,
		SaveBoundarySnapshot: boundarySnapshotSink(db),
		PrevEpoch:            epoch - 1,
		NewEpoch:             epoch,
		BoundarySlot:         epoch * 100,
		PParams:              conwayPParamsFixture(10),
		UpdateFn: func(
			p lcommon.ProtocolParameters,
			_ any,
		) (lcommon.ProtocolParameters, error) {
			return p, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, txn.Commit())

	snapshot := savedBoundarySnapshot(t, db, epoch)
	require.NotNil(t, snapshot.DormantDRepEpochs)
	require.Zero(t, *snapshot.DormantDRepEpochs)
	require.NotNil(t, snapshot.SPODistribution)
	require.True(t, snapshot.SPODistributionDelegated)
	got := make(map[string]uint64, len(*snapshot.SPODistribution))
	for _, entry := range *snapshot.SPODistribution {
		got[string(entry.PoolKeyHash)] = entry.Stake
	}
	require.Equal(t, map[string]uint64{
		string(poolWithDeposit): 130,
		string(otherPool):       300,
	}, got)
}

// TestProcessEpochRecordsAnEmptySPODistribution pins that a boundary with a
// proposal pending and no pool stake records an empty distribution, which a
// query answers, rather than none.
func TestProcessEpochRecordsAnEmptySPODistribution(t *testing.T) {
	t.Parallel()

	db, store := newTallyTestDB(t)
	const epoch = uint64(6)
	returnAddress := seedProposalReturnAccount(
		t, store, testBytes(28, 0x95), &models.Account{
			DrepType:  models.DrepTypeAlwaysAbstain,
			AddedSlot: 1,
			Active:    true,
		},
	)
	infoAction, err := cbor.Encode(&lcommon.InfoGovAction{
		Type: uint(lcommon.GovActionTypeInfo),
	})
	require.NoError(t, err)
	require.NoError(t, db.SetGovernanceProposal(context.Background(),
		&models.GovernanceProposal{
			TxHash:        testBytes(32, 0x96),
			ActionType:    uint8(lcommon.GovActionTypeInfo),
			ProposedEpoch: epoch - 1,
			ExpiresEpoch:  epoch + 4,
			Deposit:       30,
			ReturnAddress: returnAddress,
			AnchorURL:     "https://example.invalid/deposit",
			AnchorHash:    testBytes(32, 0x97),
			GovActionCbor: infoAction,
			AddedSlot:     1,
		}, nil,
	))

	txn := db.MetadataTxn(context.Background(), true)
	defer txn.Release()
	_, err = ProcessEpoch(context.Background(), &EpochInput{
		DB:                   dbadapter.New(db),
		Txn:                  txn,
		SaveBoundarySnapshot: boundarySnapshotSink(db),
		PrevEpoch:            epoch - 1,
		NewEpoch:             epoch,
		BoundarySlot:         epoch * 100,
		PParams:              conwayPParamsFixture(10),
		UpdateFn: func(
			p lcommon.ProtocolParameters,
			_ any,
		) (lcommon.ProtocolParameters, error) {
			return p, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, txn.Commit())

	snapshot := savedBoundarySnapshot(t, db, epoch)
	require.NotNil(t, snapshot.SPODistribution)
	require.Empty(t, *snapshot.SPODistribution)
}
