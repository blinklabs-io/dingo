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

package utxorpc

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

// eraSummaryLedgerStub holds Conway epochs 0 and 1 and, when next is set, a
// known transition into the next era at the start of epoch 2.
type eraSummaryLedgerStub struct {
	UtxorpcLedgerState

	next bool
}

func (s *eraSummaryLedgerStub) SystemStart() (time.Time, error) {
	return time.Unix(1_000, 0), nil
}

func (s *eraSummaryLedgerStub) GetEpochs() ([]models.Epoch, error) {
	return []models.Epoch{
		{
			EpochId:       0,
			StartSlot:     0,
			EraId:         eras.ConwayEraDesc.Id,
			SlotLength:    1_000,
			LengthInSlots: 100,
		},
		{
			EpochId:       1,
			StartSlot:     100,
			EraId:         eras.ConwayEraDesc.Id,
			SlotLength:    1_000,
			LengthInSlots: 100,
		},
	}, nil
}

func (s *eraSummaryLedgerStub) GetPParamsForEpoch(
	uint64, eras.EraDesc,
) (lcommon.ProtocolParameters, error) {
	return nil, nil
}

func (s *eraSummaryLedgerStub) NextEraStart(
	context.Context,
) (uint, hardfork.Bound, bool, error) {
	if !s.next {
		return 0, hardfork.Bound{}, false, nil
	}
	return eras.DijkstraEraDesc.Id, hardfork.Bound{
		RelativeTime: 200 * time.Second, Slot: 200, Epoch: 2,
	}, true, nil
}

// Once the transition into the next era is known, ReadEraSummary ends the
// current era at its bound and lists the next era from there, as
// cardano-node does before the chain reaches it.
func TestReadEraSummary_ListsAnnouncedNextEra(t *testing.T) {
	t.Parallel()
	srv := newByronQueryServer(t, &eraSummaryLedgerStub{next: true})
	out, err := srv.ReadEraSummary(
		t.Context(), connect.NewRequest(&query.ReadEraSummaryRequest{}),
	)
	require.NoError(t, err)
	summaries := out.Msg.GetCardano().GetSummaries()
	require.Len(t, summaries, 2)
	conway, dijkstra := summaries[0], summaries[1]
	assert.Equal(t, "conway", conway.GetName())
	require.NotNil(t, conway.GetEnd())
	assert.Equal(t, uint64(200), conway.GetEnd().GetSlot())
	assert.Equal(t, uint64(2), conway.GetEnd().GetEpoch())
	assert.Equal(t, uint64(1_000_000+200_000), conway.GetEnd().GetTime())
	assert.Equal(t, "dijkstra", dijkstra.GetName())
	assert.Equal(t, conway.GetEnd().GetSlot(), dijkstra.GetStart().GetSlot())
	assert.Equal(t, conway.GetEnd().GetEpoch(), dijkstra.GetStart().GetEpoch())
	assert.Equal(t, conway.GetEnd().GetTime(), dijkstra.GetStart().GetTime())
	assert.Nil(t, dijkstra.GetEnd())
}

// While the transition is not known the current era stays open and is the
// last summary.
func TestReadEraSummary_UnknownTransitionLeavesEraOpen(t *testing.T) {
	t.Parallel()
	srv := newByronQueryServer(t, &eraSummaryLedgerStub{})
	out, err := srv.ReadEraSummary(
		t.Context(), connect.NewRequest(&query.ReadEraSummaryRequest{}),
	)
	require.NoError(t, err)
	summaries := out.Msg.GetCardano().GetSummaries()
	require.Len(t, summaries, 1)
	assert.Nil(t, summaries[0].GetEnd())
}
