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
	"fmt"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func queryEraStartResult(
	t *testing.T,
	ls *LedgerState,
	era uint,
) ([]byte, olocalstatequery.EraStartResult) {
	t.Helper()
	result, err := ls.queryInTxn(t.Context(), &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.AnytimeQuery{
			Era:   era,
			Query: &olocalstatequery.AnytimeEraStartQuery{},
		},
	}, QueryPoint{}, 0, nil)
	require.NoError(t, err, "era %d", era)
	encoded, err := cbor.Encode(result)
	require.NoError(t, err, "era %d", era)
	var decoded olocalstatequery.EraStartResult
	_, err = cbor.Decode(encoded, &decoded)
	require.NoError(t, err, "era %d", era)
	return encoded, decoded
}

// TestQueryAnytimeEraStart_AnswersEveryEra covers the era-start query on a
// chain laid out as Preview is, first epoch already Alonzo: the reference
// node answers Just the era's start bound, with Peras round zero, for every
// era the chain has entered, and Nothing for an era it has not.
func TestQueryAnytimeEraStart_AnswersEveryEra(t *testing.T) {
	t.Parallel()
	const epochLen = uint(432_000)
	ls := eraHistoryLedgerState(
		t, newTestEraHistoryCfg(t), eras.ConwayEraDesc, 2*432_000+100,
		[]eraHistoryRow{
			{eras.AlonzoEraDesc.Id, 0, 0, 1_000, epochLen},
			{eras.BabbageEraDesc.Id, 1, 432_000, 1_000, epochLen},
			{eras.ConwayEraDesc.Id, 2, 2 * 432_000, 1_000, epochLen},
		},
	)

	for era := range uint(5) {
		encoded, _ := queryEraStartResult(t, ls, era)
		// Just [relTime 0, slot 0, epoch 0, Peras round 0], as the reference
		// node encodes it.
		assert.Equal(t, "818400000000", hex.EncodeToString(encoded), "era %d", era)
	}

	for _, tc := range []struct {
		era   uint
		slot  int
		epoch int
	}{
		{eras.BabbageEraDesc.Id, 432_000, 1},
		{eras.ConwayEraDesc.Id, 2 * 432_000, 2},
	} {
		_, decoded := queryEraStartResult(t, ls, tc.era)
		require.NotNil(t, decoded.Bound, "era %d", tc.era)
		rel := new(big.Int).Mul(
			big.NewInt(int64(tc.slot)), big.NewInt(1_000_000_000_000),
		)
		assert.Equal(t, rel.String(), fmt.Sprint(decoded.Bound.Timespan),
			"era %d", tc.era)
		assert.Equal(t, tc.slot, decoded.Bound.SlotNo, "era %d", tc.era)
		assert.Equal(t, tc.epoch, decoded.Bound.EpochNo, "era %d", tc.era)
		require.NotNil(t, decoded.Bound.PerasRound, "era %d", tc.era)
		assert.Zero(t, *decoded.Bound.PerasRound, "era %d", tc.era)
	}

	// Dijkstra is in the era list but has not started.
	encoded, decoded := queryEraStartResult(t, ls, eras.DijkstraEraDesc.Id)
	assert.Nil(t, decoded.Bound)
	assert.Equal(t, "80", hex.EncodeToString(encoded))
}

// TestQueryAnytimeEraStart_RejectsAnEraOutsideTheList covers era indexes
// past the network's era list. The reference node cannot decode a
// QueryAnytime for such an index and closes the connection, so the query
// fails rather than answer Nothing, which would claim the era is merely
// not yet entered.
func TestQueryAnytimeEraStart_RejectsAnEraOutsideTheList(t *testing.T) {
	t.Parallel()
	const epochLen = uint(432_000)
	ls := eraHistoryLedgerState(
		t, newTestEraHistoryCfg(t), eras.ConwayEraDesc, 2*432_000+100,
		[]eraHistoryRow{
			{eras.AlonzoEraDesc.Id, 0, 0, 1_000, epochLen},
			{eras.BabbageEraDesc.Id, 1, 432_000, 1_000, epochLen},
			{eras.ConwayEraDesc.Id, 2, 2 * 432_000, 1_000, epochLen},
		},
	)
	for _, era := range []uint{
		eras.DijkstraEraDesc.Id + 1, 9, 10, 23, 100, 65535,
	} {
		result, err := ls.queryInTxn(t.Context(), &olocalstatequery.BlockQuery{
			Query: &olocalstatequery.AnytimeQuery{
				Era:   era,
				Query: &olocalstatequery.AnytimeEraStartQuery{},
			},
		}, QueryPoint{}, 0, nil)
		require.Error(t, err, "era %d", era)
		assert.Nil(t, result, "era %d", era)
	}
}

// TestQueryAnytimeEraStart_UnheldEarlierEraIsAnError covers rows that begin
// after the chain's start, as below a ledger state import: an earlier era did
// start, so answering Nothing would be wrong, and the start is not held.
func TestQueryAnytimeEraStart_UnheldEarlierEraIsAnError(t *testing.T) {
	t.Parallel()
	const epochLen = uint(432_000)
	ls := eraHistoryLedgerState(
		t, newTestEraHistoryCfg(t), eras.ConwayEraDesc, 11*432_000+100,
		[]eraHistoryRow{
			{eras.BabbageEraDesc.Id, 10, 10 * 432_000, 1_000, epochLen},
			{eras.ConwayEraDesc.Id, 11, 11 * 432_000, 1_000, epochLen},
		},
	)
	_, err := ls.queryInTxn(t.Context(), &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.AnytimeQuery{
			Era:   eras.ByronEraDesc.Id,
			Query: &olocalstatequery.AnytimeEraStartQuery{},
		},
	}, QueryPoint{}, 0, nil)
	require.ErrorIs(t, err, ErrHistoricalStateUnavailable)

	_, decoded := queryEraStartResult(t, ls, eras.ConwayEraDesc.Id)
	require.NotNil(t, decoded.Bound)
	assert.Equal(t, 11*432_000, decoded.Bound.SlotNo)
}
