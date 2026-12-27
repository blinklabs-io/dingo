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
	"io"
	"log/slog"
	"math/big"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type eraHistoryRow struct {
	era        uint
	epoch      uint64
	startSlot  uint64
	slotLenMs  uint
	lengthSlot uint
}

func eraHistoryForRows(
	t *testing.T,
	current eras.EraDesc,
	tipSlot uint64,
	rows []eraHistoryRow,
) cbor.IndefLengthList {
	t.Helper()
	return eraHistoryForRowsWithConfig(
		t, newTestEraHistoryCfg(t), current, tipSlot, rows,
	)
}

func eraHistoryForRowsWithConfig(
	t *testing.T,
	cfg *cardano.CardanoNodeConfig,
	current eras.EraDesc,
	tipSlot uint64,
	rows []eraHistoryRow,
) cbor.IndefLengthList {
	t.Helper()
	ls := eraHistoryLedgerState(t, cfg, current, tipSlot, rows)
	result, err := ls.queryHardForkEraHistory(t.Context(), nil)
	require.NoError(t, err)
	list, ok := result.(cbor.IndefLengthList)
	require.True(t, ok)
	return list
}

// eraHistoryLedgerState builds a ledger state at tipSlot in era current whose
// database holds rows.
func eraHistoryLedgerState(
	t *testing.T,
	cfg *cardano.CardanoNodeConfig,
	current eras.EraDesc,
	tipSlot uint64,
	rows []eraHistoryRow,
) *LedgerState {
	t.Helper()
	db := newTestDB(t)
	for _, row := range rows {
		require.NoError(t, seedDB(t, db).SetEpoch(
			row.startSlot, row.epoch, nil, nil, nil, nil,
			row.era, row.slotLenMs, row.lengthSlot, nil,
		))
	}
	ls := &LedgerState{
		db:         db,
		currentEra: current,
		currentTip: ochainsync.Tip{
			Point: ocommon.NewPoint(tipSlot, []byte("tip")),
		},
		transitionInfo: hardfork.NewTransitionUnknown(),
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	return ls
}

// eraHistoryBound decodes one [relTime, slot, epoch, perasRound] bound.
func eraHistoryBound(t *testing.T, raw any) (string, uint64, uint64) {
	t.Helper()
	bound, ok := raw.([]any)
	require.True(t, ok, "bound is %T", raw)
	require.Len(t, bound, 4)
	rel, ok := bound[0].(*big.Int)
	require.True(t, ok, "relTime is %T", bound[0])
	slot, ok := bound[1].(uint64)
	require.True(t, ok, "slot is %T", bound[1])
	epoch, ok := bound[2].(uint64)
	require.True(t, ok, "epoch is %T", bound[2])
	return rel.String(), slot, epoch
}

func eraHistoryEntry(t *testing.T, raw any) (start, end any, params []any) {
	t.Helper()
	entry, ok := raw.([]any)
	require.True(t, ok)
	require.Len(t, entry, 3)
	params, ok = entry[2].([]any)
	require.True(t, ok)
	return entry[0], entry[1], params
}

// TestQueryHardForkEraHistory_EmitsLeadingZeroLengthEras covers a chain whose
// first epoch is already Alonzo, as on Preview: the reference node answers
// one summary per era from Byron, each zero-length era bounded at the slot
// it would have started at and carrying its own era parameters, because
// clients map the n-th summary to era n.
func TestQueryHardForkEraHistory_EmitsLeadingZeroLengthEras(t *testing.T) {
	t.Parallel()
	const epochLen = uint(432_000)
	list := eraHistoryForRows(t, eras.ConwayEraDesc, 2*432_000+100, []eraHistoryRow{
		{eras.AlonzoEraDesc.Id, 0, 0, 1_000, epochLen},
		{eras.BabbageEraDesc.Id, 1, 432_000, 1_000, epochLen},
		{eras.ConwayEraDesc.Id, 2, 2 * 432_000, 1_000, epochLen},
	})
	require.Len(t, list, 7, "Byron through Conway")

	for i := range 4 {
		start, end, params := eraHistoryEntry(t, list[i])
		rel, slot, epoch := eraHistoryBound(t, start)
		assert.Equal(t, "0", rel, "era %d start", i)
		assert.Zero(t, slot, "era %d start", i)
		assert.Zero(t, epoch, "era %d start", i)
		rel, slot, epoch = eraHistoryBound(t, end)
		assert.Equal(t, "0", rel, "era %d end", i)
		assert.Zero(t, slot, "era %d end", i)
		assert.Zero(t, epoch, "era %d end", i)
		if i == 0 {
			// Byron: ten k slots of twenty seconds.
			assert.Equal(t, uint(4_320), params[0])
			assert.Equal(t, uint(20_000), params[1])
		} else {
			assert.Equal(t, uint(432_000), params[0], "era %d", i)
			assert.Equal(t, uint(1_000), params[1], "era %d", i)
		}
	}
	alonzoStart, alonzoEnd, _ := eraHistoryEntry(t, list[4])
	_, slot, epoch := eraHistoryBound(t, alonzoStart)
	assert.Zero(t, slot)
	assert.Zero(t, epoch)
	_, slot, epoch = eraHistoryBound(t, alonzoEnd)
	assert.Equal(t, uint64(432_000), slot)
	assert.Equal(t, uint64(1), epoch)
}

// A client asks for the era history in every session, and a chain holds
// hundreds of epoch rows, so one answer lists them once and not once for every
// era.
func TestQueryHardForkEraHistory_ListsTheEpochsOnce(t *testing.T) {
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
	var lists atomic.Int32
	ls.config.UtxoSet = FaultLiveSetForTest(
		t, ls.config.UtxoSet, &SetFaultsForTest{
			TamperEpochs: func(epochs []models.Epoch) []models.Epoch {
				lists.Add(1)
				return epochs
			},
		},
	)
	_, err := ls.queryHardForkEraHistory(t.Context(), nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, lists.Load())
}

// TestQueryHardForkEraHistory_EmitsZeroLengthEraBetweenEras covers an era
// skipped in one hard fork, here Shelley between Byron and Allegra: it is
// reported at the boundary, start equal to end equal to Byron's end.
func TestQueryHardForkEraHistory_EmitsZeroLengthEraBetweenEras(t *testing.T) {
	t.Parallel()
	list := eraHistoryForRows(t, eras.AllegraEraDesc, 4_320+100, []eraHistoryRow{
		{eras.ByronEraDesc.Id, 0, 0, 20_000, 4_320},
		{eras.AllegraEraDesc.Id, 1, 4_320, 1_000, 432_000},
	})
	require.Len(t, list, 3, "Byron, Shelley, Allegra")
	_, byronEnd, _ := eraHistoryEntry(t, list[0])
	shelleyStart, shelleyEnd, shelleyParams := eraHistoryEntry(t, list[1])
	allegraStart, _, _ := eraHistoryEntry(t, list[2])
	assert.Equal(t, byronEnd, shelleyStart)
	assert.Equal(t, byronEnd, shelleyEnd)
	assert.Equal(t, byronEnd, allegraStart)
	_, slot, epoch := eraHistoryBound(t, shelleyStart)
	assert.Equal(t, uint64(4_320), slot)
	assert.Equal(t, uint64(1), epoch)
	assert.Equal(t, uint(432_000), shelleyParams[0])
}

// TestQueryHardForkEraHistory_BoundsEraSkippedByEmptyEpochs covers an era
// with no epoch rows that is not zero-length: Allegra is scheduled at epoch 3
// and Mary at epoch 6, Shelley's rows end at epoch 2, and the next row is
// Mary's at epoch 6, because a jump across empty epochs stores only its
// target. Allegra spans epochs 3 to 6 and Mary starts at 6.
func TestQueryHardForkEraHistory_BoundsEraSkippedByEmptyEpochs(t *testing.T) {
	t.Parallel()
	const epochLen = uint(432_000)
	cfg := newTestEraHistoryCfg(t)
	allegraAt, maryAt := uint64(3), uint64(6)
	cfg.TestShelleyHardForkAtEpoch = new(uint64)
	cfg.TestAllegraHardForkAtEpoch = &allegraAt
	cfg.TestMaryHardForkAtEpoch = &maryAt
	list := eraHistoryForRowsWithConfig(
		t, cfg, eras.MaryEraDesc, 6*432_000+100, []eraHistoryRow{
			{eras.ShelleyEraDesc.Id, 0, 0, 1_000, epochLen},
			{eras.ShelleyEraDesc.Id, 1, 432_000, 1_000, epochLen},
			{eras.ShelleyEraDesc.Id, 2, 2 * 432_000, 1_000, epochLen},
			{eras.MaryEraDesc.Id, 6, 6 * 432_000, 1_000, epochLen},
		},
	)
	require.Len(t, list, 4, "Byron, Shelley, Allegra, Mary")

	_, shelleyEnd, _ := eraHistoryEntry(t, list[1])
	allegraStart, allegraEnd, _ := eraHistoryEntry(t, list[2])
	maryStart, _, _ := eraHistoryEntry(t, list[3])
	assert.Equal(t, shelleyEnd, allegraStart)
	assert.Equal(t, allegraEnd, maryStart)

	rel, slot, epoch := eraHistoryBound(t, allegraStart)
	assert.Equal(t, "1296000000000000000", rel)
	assert.Equal(t, uint64(3*432_000), slot)
	assert.Equal(t, uint64(3), epoch)
	rel, slot, epoch = eraHistoryBound(t, allegraEnd)
	assert.Equal(t, "2592000000000000000", rel)
	assert.Equal(t, uint64(6*432_000), slot)
	assert.Equal(t, uint64(6), epoch)
}

// TestQueryHardForkEraHistory_SkippedEraScheduledWithNextIsZeroLength is the
// counterpart: Allegra and Mary both scheduled at epoch 3, so across the same
// gap Allegra is zero-length at 3 and Mary starts there.
func TestQueryHardForkEraHistory_SkippedEraScheduledWithNextIsZeroLength(t *testing.T) {
	t.Parallel()
	const epochLen = uint(432_000)
	cfg := newTestEraHistoryCfg(t)
	forkAt := uint64(3)
	cfg.TestShelleyHardForkAtEpoch = new(uint64)
	cfg.TestAllegraHardForkAtEpoch = &forkAt
	cfg.TestMaryHardForkAtEpoch = &forkAt
	list := eraHistoryForRowsWithConfig(
		t, cfg, eras.MaryEraDesc, 6*432_000+100, []eraHistoryRow{
			{eras.ShelleyEraDesc.Id, 0, 0, 1_000, epochLen},
			{eras.ShelleyEraDesc.Id, 2, 2 * 432_000, 1_000, epochLen},
			{eras.MaryEraDesc.Id, 6, 6 * 432_000, 1_000, epochLen},
		},
	)
	require.Len(t, list, 4, "Byron, Shelley, Allegra, Mary")
	_, shelleyEnd, _ := eraHistoryEntry(t, list[1])
	allegraStart, allegraEnd, _ := eraHistoryEntry(t, list[2])
	maryStart, _, _ := eraHistoryEntry(t, list[3])
	assert.Equal(t, shelleyEnd, allegraStart)
	assert.Equal(t, allegraStart, allegraEnd)
	assert.Equal(t, allegraEnd, maryStart)
	_, slot, epoch := eraHistoryBound(t, maryStart)
	assert.Equal(t, uint64(3*432_000), slot)
	assert.Equal(t, uint64(3), epoch)
}

// TestQueryHardForkEraHistory_BoundsCarryPerasRound pins the wire form of
// every Bound to cardano-node's: [relTime, slot, epoch, perasRound], with
// the round 0 while Peras is not enabled. The reference decoder still accepts
// a 3-field bound, so a client round-trip would not catch the shorter form.
func TestQueryHardForkEraHistory_BoundsCarryPerasRound(t *testing.T) {
	t.Parallel()
	const epochLen = uint(432_000)
	list := eraHistoryForRows(t, eras.ConwayEraDesc, 2*432_000+100, []eraHistoryRow{
		{eras.AlonzoEraDesc.Id, 0, 0, 1_000, epochLen},
		{eras.BabbageEraDesc.Id, 1, 432_000, 1_000, epochLen},
		{eras.ConwayEraDesc.Id, 2, 2 * 432_000, 1_000, epochLen},
	})
	require.Len(t, list, 7, "Byron through Conway")

	encoded, err := cbor.Encode(list)
	require.NoError(t, err)
	var decoded []any
	_, err = cbor.Decode(encoded, &decoded)
	require.NoError(t, err)
	require.Len(t, decoded, 7)
	for i, raw := range decoded {
		summary, ok := raw.([]any)
		require.True(t, ok, "summary %d is %T", i, raw)
		require.Len(t, summary, 3, "summary %d", i)
		for j, name := range []string{"start", "end"} {
			bound, ok := summary[j].([]any)
			require.True(t, ok, "summary %d %s is %T", i, name, summary[j])
			require.Len(t, bound, 4, "summary %d %s", i, name)
			assert.Equal(t, uint64(0), bound[3],
				"summary %d %s Peras round", i, name)
		}
	}
}
