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
	"bytes"
	"context"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// Enacting a zero on a row written without a Dijkstra genesis writes the same
// bytes again. The zero is kept, and what governance did not touch still comes
// from the genesis.
func TestRehydratePersistedPParamsKeepsEnactedZero(t *testing.T) {
	t.Parallel()

	const (
		forkEpoch, forkSlot       = uint64(10), uint64(1000)
		ratifiedEpoch, enactEpoch = uint64(11), uint64(12)
		ratifiedSlot, enactSlot   = uint64(1100), uint64(1200)
	)
	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	db, _ := newTallyTestDB(t)

	conwayParams := mockledger.NewMockConwayProtocolParams()
	stored, err := eras.HardForkDijkstra(nil, &conwayParams)
	require.NoError(t, err)
	forkRow, err := cbor.Encode(stored)
	require.NoError(t, err)

	zero := uint32(0)
	update := gdijkstra.DijkstraProtocolParameterUpdate{
		MaxEndorserBlockTxsSize: &zero,
	}
	enacted, err := eras.PParamsUpdateDijkstra(stored, update)
	require.NoError(t, err)
	enactedRow, err := cbor.Encode(enacted)
	require.NoError(t, err)
	require.Equal(t, forkRow, enactedRow)

	require.NoError(t, db.SetPParams(
		forkRow, forkSlot, forkEpoch, eras.DijkstraEraDesc.Id, nil,
	))
	require.NoError(t, db.SetPParams(
		enactedRow, enactSlot, enactEpoch, eras.DijkstraEraDesc.Id, nil,
	))
	actionCbor, err := cbor.Encode(
		&gdijkstra.DijkstraParameterChangeGovAction{
			Type:        uint(lcommon.GovActionTypeParameterChange),
			ParamUpdate: update,
			PolicyHash:  bytes.Repeat([]byte{0xaa}, lcommon.Blake2b224Size),
		},
	)
	require.NoError(t, err)
	require.NoError(t, db.SetGovernanceProposal(
		context.Background(),
		&models.GovernanceProposal{
			TxHash:        testBytes(32, 0xE1),
			ActionType:    uint8(lcommon.GovActionTypeParameterChange),
			ProposedEpoch: forkEpoch,
			ExpiresEpoch:  20,
			GovActionCbor: actionCbor,
			RatifiedEpoch: new(ratifiedEpoch),
			RatifiedSlot:  new(ratifiedSlot),
			EnactedEpoch:  new(enactEpoch),
			EnactedSlot:   new(enactSlot),
			AddedSlot:     1050,
			AnchorURL:     "https://example.invalid/zero",
			AnchorHash:    testBytes(32, 0xE2),
			ReturnAddress: testBytes(29, 0xE3),
		},
		nil,
	))

	read := func(epoch uint64) *gdijkstra.DijkstraProtocolParameters {
		t.Helper()
		pparams, err := db.GetPParams(
			epoch,
			eras.DijkstraEraDesc.Id,
			eras.DijkstraEraDesc.DecodePParamsFunc,
			nil,
		)
		require.NoError(t, err)
		got, err := RehydratePersistedPParams(
			context.Background(), dbadapter.New(db), nil, cfg, epoch, pparams,
		)
		require.NoError(t, err)
		return got.(*gdijkstra.DijkstraProtocolParameters)
	}

	after := read(enactEpoch)
	require.Zero(t, after.MaxEndorserBlockTxsSize)
	require.Equal(t, uint16(600), after.LeiosCommitteeSize)
	require.Zero(t, after.LeiosQuorumStakeThreshold.Cmp(big.NewRat(3, 4)))

	// The zero is not in force before the epoch that enacted it.
	before := read(ratifiedEpoch)
	require.Equal(t, uint32(260000), before.MaxEndorserBlockTxsSize)
	require.Equal(t, uint16(600), before.LeiosCommitteeSize)
}
