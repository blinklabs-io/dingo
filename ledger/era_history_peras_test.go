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
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dijkstraAnnouncedLedgerState is a ledger state in the last Conway epoch
// before a known hard fork to Dijkstra at epoch 3.
func dijkstraAnnouncedLedgerState(t *testing.T) *LedgerState {
	t.Helper()
	const epochLen = uint(432_000)
	ls := eraHistoryLedgerState(
		t, newTestEraHistoryCfg(t), eras.ConwayEraDesc, 2*432_000+100,
		[]eraHistoryRow{
			{eras.AlonzoEraDesc.Id, 0, 0, 1_000, epochLen},
			{eras.BabbageEraDesc.Id, 1, 432_000, 1_000, epochLen},
			{eras.ConwayEraDesc.Id, 2, 2 * 432_000, 1_000, epochLen},
		},
	)
	ls.config.EnableDijkstra = true
	ls.activeEras = eras.ActiveEras(true)
	ls.transitionInfo = hardfork.NewTransitionKnown(3)
	ls.publishSnapshotsLocked()
	return ls
}

// Once a hard fork to Dijkstra is known, cardano-node's era history ends
// Conway with Peras round 0 and gives Dijkstra the Peras round length in its
// era parameters and, at its end, the next Peras round: the era's slots over
// the round length.
func TestQueryHardForkEraHistory_DijkstraCarriesPerasRounds(t *testing.T) {
	t.Parallel()
	ls := dijkstraAnnouncedLedgerState(t)
	result, err := ls.queryHardForkEraHistory(t.Context(), nil)
	require.NoError(t, err)
	encoded, err := cbor.Encode(result)
	require.NoError(t, err)
	var decoded []any
	_, err = cbor.Decode(encoded, &decoded)
	require.NoError(t, err)
	require.Len(t, decoded, 8, "Byron through Dijkstra")

	for i, raw := range decoded[:7] {
		start, end, params := eraHistoryEntry(t, raw)
		assert.Equal(t, uint64(0), start.([]any)[3], "summary %d start", i)
		assert.Equal(t, uint64(0), end.([]any)[3], "summary %d end", i)
		assert.Len(t, params, 4, "summary %d has no Peras round length", i)
	}

	start, end, params := eraHistoryEntry(t, decoded[7])
	startBound, endBound := start.([]any), end.([]any)
	require.Len(t, startBound, 4)
	require.Len(t, endBound, 4)
	startSlot, endSlot := startBound[1].(uint64), endBound[1].(uint64)
	assert.Equal(t, uint64(3*432_000), startSlot)
	assert.Equal(t, uint64(3), startBound[2])
	assert.Equal(t, uint64(0), startBound[3])
	require.Greater(t, endSlot, startSlot)
	assert.Equal(t,
		(endSlot-startSlot)/cardano.DijkstraPerasRoundLength,
		endBound[3], "next Peras round at the Dijkstra end")
	require.Len(t, params, 5)
	assert.Equal(t, uint64(cardano.DijkstraPerasRoundLength), params[4])
}

// The era start query writes the Peras round its bound has in the era
// history.
func TestQueryAnytimeEraStart_DijkstraStartsAtPerasRoundZero(t *testing.T) {
	t.Parallel()
	ls := dijkstraAnnouncedLedgerState(t)
	_, decoded := queryEraStartResult(t, ls, eras.DijkstraEraDesc.Id)
	require.NotNil(t, decoded.Bound)
	assert.Equal(t, 3*432_000, decoded.Bound.SlotNo)
	require.NotNil(t, decoded.Bound.PerasRound)
	assert.Zero(t, *decoded.Bound.PerasRound)
}

// previewEraHistoryBeforeDijkstra is cardano-node 11.2.1's GetInterpreter
// reply on Preview at slot 131759954, in epoch 1524, with the hard fork to
// protocol 12 enacted for epoch 1525.
const previewEraHistoryBeforeDijkstra = "9f838400000000840000000084191" +
	"0e0194e20830019036081001903608384000000008400000000841a000151801903e8" +
	"830019654081001965408384000000008400000000841a000151801903e8830019654" +
	"081001965408384000000008400000000841a000151801903e8830019654081001965" +
	"40838400000000841b0398dd06d5c800001a0003f4800300841a000151801903e8830" +
	"0196540810019654083841b0398dd06d5c800001a0003f480030084c2490306949515" +
	"279000001a0353a90019028600841a000151801903e88300196540810019654083" +
	"84c2490306949515279000001a0353a9001902860084c2490724898de7d57800001a" +
	"07da7f801905f500841a000151801903e8830019654081001965408384c249072489" +
	"8de7d57800001a07da7f801905f50084c2490725bc823f721000001a07dbd1001905" +
	"f61903c0851a000151801903e883001965408100196540185aff"

// The era history on Preview's layout, Alonzo from epoch 0, Babbage from 3
// and Conway from 646, one epoch before the enacted hard fork to Dijkstra,
// is cardano-node's byte for byte.
func TestQueryHardForkEraHistory_MatchesPreviewBeforeDijkstra(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS, "preview/config.json",
	)
	require.NoError(t, err)
	const epochLen = 86_400
	rows := make([]eraHistoryRow, 0, 1525)
	for epoch := range uint64(1525) {
		era := eras.AlonzoEraDesc.Id
		switch {
		case epoch >= 646:
			era = eras.ConwayEraDesc.Id
		case epoch >= 3:
			era = eras.BabbageEraDesc.Id
		}
		rows = append(rows, eraHistoryRow{
			era, epoch, epoch * epochLen, 1_000, epochLen,
		})
	}
	ls := eraHistoryLedgerState(t, cfg, eras.ConwayEraDesc, 131_759_954, rows)
	ls.config.EnableDijkstra = true
	ls.activeEras = eras.ActiveEras(true)
	ls.transitionInfo = hardfork.NewTransitionKnown(1525)
	ls.publishSnapshotsLocked()

	result, err := ls.queryHardForkEraHistory(t.Context(), nil)
	require.NoError(t, err)
	encoded, err := cbor.Encode(result)
	require.NoError(t, err)
	assert.Equal(t, previewEraHistoryBeforeDijkstra, hex.EncodeToString(encoded))
}

// NextEraStart reports the announced era and its start, the bound the era
// history ends the current era at.
func TestNextEraStart_ReportsAnnouncedEra(t *testing.T) {
	t.Parallel()
	ls := dijkstraAnnouncedLedgerState(t)
	eraID, start, ok, err := ls.NextEraStart(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, eras.DijkstraEraDesc.Id, eraID)
	assert.Equal(t, uint64(3*432_000), start.Slot)
	assert.Equal(t, uint64(3), start.Epoch)
	assert.Equal(t, 3*432_000*time.Second, start.RelativeTime)
}

// Without a known transition there is no next era to report.
func TestNextEraStart_UnknownTransition(t *testing.T) {
	t.Parallel()
	ls := dijkstraAnnouncedLedgerState(t)
	ls.transitionInfo = hardfork.NewTransitionUnknown()
	ls.publishSnapshotsLocked()
	_, _, ok, err := ls.NextEraStart(t.Context())
	require.NoError(t, err)
	assert.False(t, ok)
}
