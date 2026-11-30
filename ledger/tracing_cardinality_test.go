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

package ledger_test

import (
	"encoding/hex"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func diagnosticAttrs(
	span sdktrace.ReadOnlySpan,
) map[attribute.Key]attribute.Value {
	ret := map[attribute.Key]attribute.Value{}
	for _, attr := range span.Attributes() {
		ret[attr.Key] = attr.Value
	}
	return ret
}

func TestNativeLedgerCardinalityMatchesHistoricalQueriesAndRollback(
	t *testing.T,
) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, set.Close()) })
	scenario := ledger.RunUtxoSetScenarioForTest(
		t,
		types.StorageModeCore,
		nil,
		set,
		func(*database.Database) {},
	)
	checked := 0
	check := func(spans []sdktrace.ReadOnlySpan) {
		t.Helper()
		for _, span := range spans {
			if span.Name() != "ledger.view.published" {
				continue
			}
			attrs := diagnosticAttrs(span)
			if !attrs["ledger.utxo_count.available"].AsBool() {
				continue
			}
			slot, err := strconv.ParseUint(
				attrs["ledger.new_tip.slot"].AsString(),
				10,
				64,
			)
			require.NoError(t, err)
			hash, err := hex.DecodeString(
				attrs["ledger.new_tip.hash"].AsString(),
			)
			require.NoError(t, err)
			if len(hash) == 0 {
				continue
			}
			raw, err := scenario.UtxoWhole(slot, hash)
			require.NoError(t, err, "same-point query at slot %d", slot)
			var response []map[olocalstatequery.UtxoId]cbor.RawMessage
			_, err = cbor.DecodeExact(raw, &response)
			require.NoError(t, err)
			require.Len(t, response, 1)
			require.Equal(
				t,
				strconv.Itoa(len(response[0])),
				attrs["ledger.utxo_count"].AsString(),
				"cardinality at slot %d",
				slot,
			)
			require.True(
				t,
				attrs["ledger.density.available"].AsBool(),
				"density at slot %d",
				slot,
			)
			require.Equal(
				t,
				attrs["ledger.new_tip.slot"],
				attrs["ledger.density.window_end.slot"],
			)
			require.Equal(
				t,
				attrs["ledger.new_tip.hash"],
				attrs["ledger.density.window_end.hash"],
			)
			checked++
		}
	}
	initial := recorder.Ended()
	check(initial)
	require.Positive(t, checked, "no real applied-state sample was checked")
	require.Greater(t, len(scenario.Points), 1)
	require.NoError(t, scenario.Rollback(scenario.Points[0]))
	afterRollback := recorder.Ended()[len(initial):]
	checked = 0
	check(afterRollback)
	require.Positive(t, checked, "rollback emitted no same-state sample")
	point, ok, err := set.Tip()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, scenario.Points[0], point)
	// A genesis rewind must retain a faithful sample of the now-empty chain.
	require.NoError(t, scenario.Rollback(ocommon.Point{}))
	all := recorder.Ended()
	var genesis bool
	for _, span := range all[len(initial):] {
		if span.Name() != "ledger.view.published" {
			continue
		}
		attrs := diagnosticAttrs(span)
		if attrs["ledger.new_tip.slot"].AsString() != "0" ||
			attrs["ledger.new_tip.hash"].AsString() != "" {
			continue
		}
		require.True(t, attrs["ledger.utxo_count.available"].AsBool())
		count, err := set.Count()
		require.NoError(t, err)
		require.Equal(
			t,
			strconv.FormatUint(count, 10),
			attrs["ledger.utxo_count"].AsString(),
		)
		require.Equal(t, "genesis", attrs["ledger.density.source"].AsString())
		genesis = true
	}
	require.True(t, genesis, "genesis rewind emitted no diagnostic sample")
}
