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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A boundary Dingo computed itself keeps answering GetGovState once the UTxO
// set's journal is pruned past it, as it is k blocks into every epoch: the
// pulser's DRep registrations are those the boundary captured, not a read of
// the set as of the slot before it.
func TestQueryShelleyGovStateAnswersAfterTheJournalPassesTheBoundary(
	t *testing.T,
) {
	t.Parallel()

	ctx := context.Background()
	f := newTreasuryRolloverFixture(t, 100)
	require.NoError(t, seedDB(t, f.db).SetConstitution(&models.Constitution{
		AnchorURL:  "https://example.com/constitution.txt",
		AnchorHash: repeatedBytes(32, 0x62),
		AddedSlot:  1,
	}, nil))
	drep := stakeCred28(0xc1)
	require.NoError(t, seedCreateDrep(t, f.db, ctx, nil, &models.Drep{
		Credential:  drep,
		Active:      true,
		ExpiryEpoch: 30,
		AddedSlot:   510,
	}))
	delegator := stakeCred28(0xd1)
	fxImportAccount(t, f.db, &models.Account{
		StakingKey: delegator,
		Drep:       drep,
		DrepType:   models.DrepTypeAddrKeyHash,
		Active:     true,
		AddedSlot:  520,
	})

	last := ocommon.NewPoint(
		f.currentEpoch.StartSlot+uint64(f.currentEpoch.LengthInSlots)-1,
		bytes.Repeat([]byte{0x93}, lcommon.Blake2b256Size),
	)
	commitTestLedgerChanges(
		t, f.ls, ochainsync.Tip{Point: last}, LedgerChanges{},
	)
	seedEmptyRewardBasisForRollover(t, f.db, f.currentEpoch, f.currentPParams)
	var result *EpochRolloverResult
	require.NoError(t, f.db.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			var err error
			result, err = f.ls.processEpochRollover(
				ctx, txn, f.currentEpoch, eras.ConwayEraDesc, f.currentPParams,
			)
			if err != nil {
				return err
			}
			boundary := ocommon.NewPoint(
				result.NewCurrentEpoch.StartSlot,
				bytes.Repeat([]byte{0x94}, lcommon.Blake2b256Size),
			)
			f.ls.stageUtxoSet(txn, &boundary)
			return nil
		},
	))
	f.ls.currentEpoch = result.NewCurrentEpoch
	f.ls.publishSnapshotsLocked()

	later := ocommon.NewPoint(
		result.NewCurrentEpoch.StartSlot+50,
		bytes.Repeat([]byte{0x95}, lcommon.Blake2b256Size),
	)
	commitTestLedgerChanges(
		t, f.ls, ochainsync.Tip{Point: later}, LedgerChanges{},
	)
	inWindow, err := f.ls.queryShelleyGovState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	// While the journal reaches the slot before the boundary, the recorded
	// registrations are those a read as of that slot gives.
	snapshot, err := f.ls.GovernanceBoundarySnapshotAtSlot(later.Slot)
	require.NoError(t, err)
	require.NotEmpty(t, snapshot.DRepState)
	asOf := *snapshot
	asOf.DRepState = nil
	readAsOf, err := f.ls.boundaryDRepState(
		ctx, nil, result.NewCurrentEpoch, &asOf, false,
	)
	require.NoError(t, err)
	require.Equal(t, []byte(readAsOf), snapshot.DRepState)

	// k blocks into the epoch the journal no longer reaches the boundary.
	fxPruneJournal(t, f.ls, result.NewCurrentEpoch.StartSlot+10)
	reply, err := f.ls.queryShelleyGovState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	require.Equal(t, inWindow, reply)
	state := decodeGovStateReply(t, reply)
	pulsing, err := state.DecodeDRepPulsingState()
	require.NoError(t, err)
	require.Len(t, pulsing.Snapshot.DRepState, 1)
	for cred, entry := range pulsing.Snapshot.DRepState {
		require.Equal(t, drep, cred.Bytes.Bytes())
		require.Equal(t, uint64(30), entry.Expiry)
		require.Len(t, entry.Delegators, 1)
		require.Equal(t, delegator, entry.Delegators[0].Bytes.Bytes())
	}
}
