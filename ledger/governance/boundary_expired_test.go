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
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The ratify state's expired set holds only the actions RATIFY found expired
// by time. A sibling removed because a competing action was enacted at the
// same boundary leaves the proposals without being listed there, on the
// first pass over the boundary and on a replay of it.
func TestProcessEpochBoundarySnapshotOmitsEnactmentOrphanFromExpired(
	t *testing.T,
) {
	t.Parallel()

	db, store := newTallyTestDB(t)
	require.NoError(t, store.SetNetworkState(100, 20, 1, nil))
	winnerCred := testBytes(28, 0x91)
	siblingCred := testBytes(28, 0x92)
	for _, cred := range [][]byte{winnerCred, siblingCred} {
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey: cred,
			Reward:     types.Uint64(0),
			Active:     true,
		}))
	}
	ratifiedEpoch := uint64(4)
	ratifiedSlot := uint64(400)
	require.NoError(t, db.SetGovernanceProposal(context.Background(),
		buildNoConfidenceProposal(
			t, testBytes(32, 0x93), 0, 10, 30,
			buildRewardAddr(t, winnerCred), 100,
			nil, nil, &ratifiedEpoch, &ratifiedSlot,
		),
		nil,
	))
	// The sibling's lifetime has also passed, so the expiry rule would see
	// it but for the enactment removing it first.
	require.NoError(t, db.SetGovernanceProposal(context.Background(),
		buildNoConfidenceProposal(
			t, testBytes(32, 0x94), 0, 4, 25,
			buildRewardAddr(t, siblingCred), 101,
			nil, nil, nil, nil,
		),
		nil,
	))

	runEpoch := func() {
		t.Helper()
		txn := db.MetadataTxn(context.Background(), true)
		defer txn.Release()
		_, err := ProcessEpoch(context.Background(), &EpochInput{
			DB:                   dbadapter.New(db),
			Txn:                  txn,
			SaveBoundarySnapshot: boundarySnapshotSink(db),
			PrevEpoch:            4,
			NewEpoch:             5,
			BoundarySlot:         500,
			PParams:              conwayPParamsFixture(10),
			UpdateFn: func(
				pparams lcommon.ProtocolParameters,
				_ any,
			) (lcommon.ProtocolParameters, error) {
				return pparams, nil
			},
		})
		require.NoError(t, err)
		require.NoError(t, txn.Commit())
	}

	runEpoch()
	snapshot := savedBoundarySnapshot(t, db, 5)
	assert.Empty(t, snapshot.Expired,
		"an enactment orphan is not an expired action")

	runEpoch()
	replayed := savedBoundarySnapshot(t, db, 5)
	assert.Empty(t, replayed.Expired,
		"a replayed boundary keeps the enactment orphan out of the expired set")
}

// The descendants of an action expiring at a boundary are marked expired
// with it, but the ratify state's expired set lists only the action whose
// lifetime ended, on the first pass and on a replay of the boundary.
func TestProcessEpochBoundarySnapshotOmitsExpiredDescendantFromExpired(
	t *testing.T,
) {
	t.Parallel()

	db, store := newTallyTestDB(t)
	require.NoError(t, store.SetNetworkState(100, 20, 1, nil))
	cred := testBytes(28, 0xA1)
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: cred,
		Reward:     types.Uint64(0),
		Active:     true,
	}))
	parentHash := testBytes(32, 0xA2)
	parentIdx := uint32(0)
	require.NoError(t, db.SetGovernanceProposal(context.Background(),
		buildNoConfidenceProposal(
			t, parentHash, parentIdx, 4, 30,
			buildRewardAddr(t, cred), 100,
			nil, nil, nil, nil,
		),
		nil,
	))
	require.NoError(t, db.SetGovernanceProposal(context.Background(),
		buildNoConfidenceProposal(
			t, testBytes(32, 0xA3), 0, 10, 25,
			buildRewardAddr(t, cred), 101,
			parentHash, &parentIdx, nil, nil,
		),
		nil,
	))

	runEpoch := func() {
		t.Helper()
		txn := db.MetadataTxn(context.Background(), true)
		defer txn.Release()
		_, err := ProcessEpoch(context.Background(), &EpochInput{
			DB:                   dbadapter.New(db),
			Txn:                  txn,
			SaveBoundarySnapshot: boundarySnapshotSink(db),
			PrevEpoch:            4,
			NewEpoch:             5,
			BoundarySlot:         500,
			PParams:              conwayPParamsFixture(10),
			UpdateFn: func(
				pparams lcommon.ProtocolParameters,
				_ any,
			) (lcommon.ProtocolParameters, error) {
				return pparams, nil
			},
		})
		require.NoError(t, err)
		require.NoError(t, txn.Commit())
	}

	want := []models.GovernanceActionRef{{
		TxHash: parentHash, ActionIndex: parentIdx,
	}}
	runEpoch()
	assert.Equal(t, want, savedBoundarySnapshot(t, db, 5).Expired)
	runEpoch()
	assert.Equal(t, want, savedBoundarySnapshot(t, db, 5).Expired,
		"a replayed boundary keeps the descendant out of the expired set")
}
