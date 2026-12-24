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
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newEraMismatchLedger(t *testing.T, era eras.EraDesc) *LedgerState {
	t.Helper()
	ls := newPoolDistr2Ledger(t, newTestDB(t))
	ls.currentEra = era
	ls.currentEpoch = models.Epoch{EpochId: 1502, EraId: era.Id}
	ls.publishSnapshotsLocked()
	return ls
}

func encodedQueryReply(t *testing.T, result any) string {
	t.Helper()
	encoded, err := cbor.Encode(&result)
	require.NoError(t, err)
	return hex.EncodeToString(encoded)
}

// TestQueryShelley_AnswersOnlyInTheLedgerEra pins the reference node's
// QueryIfCurrent: an era-specific query is answered only when its era is
// the ledger's, and otherwise gets the era mismatch, the query's era and
// the ledger's, each as [era index, era name].
func TestQueryShelley_AnswersOnlyInTheLedgerEra(t *testing.T) {
	t.Parallel()
	ls := newEraMismatchLedger(t, eras.ConwayEraDesc)
	query := func(era uint, leaf any) *olocalstatequery.BlockQuery {
		return &olocalstatequery.BlockQuery{
			Query: &olocalstatequery.ShelleyQuery{Era: era, Query: leaf},
		}
	}

	result, err := ls.Query(t.Context(),
		query(eras.ConwayEraDesc.Id, &olocalstatequery.ShelleyEpochNoQuery{}),
		QueryPoint{},
	)
	require.NoError(t, err)
	assert.Equal(t, "811905de", encodedQueryReply(t, result), "[1502]")

	for _, tc := range []struct {
		era  uint
		leaf any
		want string
	}{
		// [[5,"Babbage"],[6,"Conway"]]
		{5, &olocalstatequery.ShelleyEpochNoQuery{},
			"8282056742616262616765820666436f6e776179"},
		// [[1,"Shelley"],[6,"Conway"]]
		{1, &olocalstatequery.ShelleyEpochNoQuery{},
			"828201675368656c6c6579820666436f6e776179"},
		// [[7,"Dijkstra"],[6,"Conway"]]
		{7, &olocalstatequery.ShelleyEpochNoQuery{},
			"8282076844696a6b73747261820666436f6e776179"},
		{5, &olocalstatequery.ShelleyCurrentProtocolParamsQuery{},
			"8282056742616262616765820666436f6e776179"},
	} {
		result, err := ls.Query(t.Context(), query(tc.era, tc.leaf), QueryPoint{})
		require.NoError(t, err, "era %d", tc.era)
		assert.Equal(t, tc.want, encodedQueryReply(t, result), "era %d", tc.era)
	}
}

// TestQueryShelley_RejectsAnEraWithNoShelleyQuery covers the era indexes the
// reference node cannot decode a Shelley-based query for, Byron's and those
// past the last era it knows: it closes the connection rather than reply.
func TestQueryShelley_RejectsAnEraWithNoShelleyQuery(t *testing.T) {
	t.Parallel()
	ls := newEraMismatchLedger(t, eras.ConwayEraDesc)
	for _, era := range []uint{eras.ByronEraDesc.Id, 8, 9} {
		_, err := ls.Query(t.Context(), &olocalstatequery.BlockQuery{
			Query: &olocalstatequery.ShelleyQuery{
				Era:   era,
				Query: &olocalstatequery.ShelleyEpochNoQuery{},
			},
		}, QueryPoint{})
		require.Error(t, err, "era %d", era)
	}
}

// TestEraMismatchMatchesReferenceGolden pins the mismatch encoding to the
// reference implementation's golden reply for a Byron-era query against a
// Shelley ledger (ouroboros-consensus Result_EraMismatchShelley).
func TestEraMismatchMatchesReferenceGolden(t *testing.T) {
	t.Parallel()
	assert.Equal(t,
		"828200654279726f6e8201675368656c6c6579",
		encodedQueryReply(t, eraMismatchResult(
			&eras.ByronEraDesc, &eras.ShelleyEraDesc,
		)),
	)
}

// testQueryEra is the era index the query fixtures send their Shelley-based
// queries in. The fixture ledgers are Conway ledgers unless a test says
// otherwise.
const testQueryEra = 6

// seedQueryEraEpoch gives a fixture ledger one long Conway epoch from slot
// 0, so a query pinned at any of its points resolves the ledger era it is
// answered in.
func seedQueryEraEpoch(t *testing.T, ls *LedgerState) {
	t.Helper()
	require.NoError(t, seedDB(t, ls.db).SetEpoch(
		0, 0, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 1_000_000, nil,
	))
}

// inLedgerEra sets query's era to the one ls answers unpinned queries in,
// for a test that covers the answer rather than the era check.
func inLedgerEra(
	t *testing.T,
	ls *LedgerState,
	query *olocalstatequery.BlockQuery,
) *olocalstatequery.BlockQuery {
	t.Helper()
	era, err := ls.queryLedgerEra(t.Context(), QueryPoint{}, nil)
	require.NoError(t, err)
	query.Query.(*olocalstatequery.ShelleyQuery).Era = era.Id
	return query
}
