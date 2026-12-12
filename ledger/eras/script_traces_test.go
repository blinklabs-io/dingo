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

package eras

import (
	"context"
	"errors"
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/stretchr/testify/require"
)

// traceSpendScripts returns a spend validator taking params arguments that
// traces "hello-trace" and succeeds, and one that traces "boom-trace" and
// fails, as the given Plutus language version.
func traceSpendScripts(
	t *testing.T,
	version string,
	params int,
) ([]byte, []byte) {
	t.Helper()
	lams, closes := "", ""
	for i := range params {
		lams += "(lam a" + string(rune('0'+i)) + " "
		closes += ")"
	}
	pass := `[(force (builtin trace)) (con string "hello-trace") (con unit ())]`
	fail := `(force [(force (builtin trace)) (con string "boom-trace") (delay (error))])`
	return plutusProgramBytes(
			t,
			"(program "+version+" "+lams+pass+closes+")",
		), plutusProgramBytes(
			t,
			"(program "+version+" "+lams+fail+closes+")",
		)
}

// requireScriptTracesRecorded evaluates a tracing spend 0 that succeeds and a
// tracing spend 1 that fails, and requires each redeemer's trace messages in
// the recorder the evaluation context carries.
func requireScriptTracesRecorded(
	t *testing.T,
	pass, fail lcommon.Script,
	eval func(lcommon.Transaction, lcommon.LedgerState) error,
) {
	t.Helper()
	tx, mockLS := newSpendOutcomeTx(t, []lcommon.Script{pass, fail})
	ctx, traces := WithScriptTraces(context.Background())
	err := eval(tx, &activeEvaluationLedgerState{
		mockLedgerState: mockLS,
		ctx:             ctx,
	})
	_, ok := errors.AsType[*RedeemerEvaluationError](err)
	require.True(t, ok, "want *RedeemerEvaluationError, got %T: %v", err, err)
	require.Equal(
		t,
		map[lcommon.RedeemerKey][]string{
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: {"hello-trace"},
			{Tag: lcommon.RedeemerTagSpend, Index: 1}: {"boom-trace"},
		},
		traces.Logs(),
	)
}

func TestEvaluateTxRecordsScriptTraces(t *testing.T) {
	t.Parallel()
	maxUnits := lcommon.ExUnits{Memory: 10_000_000, Steps: 1_000_000_000}
	t.Run("conway v3", func(t *testing.T) {
		t.Parallel()
		pp := &conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: lcommon.ProtocolVersionVanRossem,
			},
			CostModels: map[uint][]int64{
				2: defaultMachineCostModel(t, lang.LanguageVersionV3),
			},
			MaxTxExUnits: maxUnits,
		}
		pass, fail := traceSpendScripts(t, "1.1.0", 1)
		requireScriptTracesRecorded(
			t,
			lcommon.PlutusV3Script(pass),
			lcommon.PlutusV3Script(fail),
			func(tx lcommon.Transaction, ls lcommon.LedgerState) error {
				_, _, _, err := EvaluateTxConway(tx, ls, pp)
				return err
			},
		)
	})
	babbagePP := &babbage.BabbageProtocolParameters{
		ProtocolMajor: 7,
		MaxTxExUnits:  maxUnits,
		CostModels: map[uint][]int64{
			0: defaultMachineCostModel(t, lang.LanguageVersionV1),
			1: defaultMachineCostModel(t, lang.LanguageVersionV2),
		},
	}
	evalBabbage := func(tx lcommon.Transaction, ls lcommon.LedgerState) error {
		_, _, _, err := EvaluateTxBabbage(tx, ls, babbagePP)
		return err
	}
	t.Run("babbage v1", func(t *testing.T) {
		t.Parallel()
		pass, fail := traceSpendScripts(t, "1.0.0", 2)
		requireScriptTracesRecorded(
			t,
			lcommon.PlutusV1Script(pass),
			lcommon.PlutusV1Script(fail),
			evalBabbage,
		)
	})
	t.Run("babbage v2", func(t *testing.T) {
		t.Parallel()
		pass, fail := traceSpendScripts(t, "1.0.0", 2)
		requireScriptTracesRecorded(
			t,
			lcommon.PlutusV2Script(pass),
			lcommon.PlutusV2Script(fail),
			evalBabbage,
		)
	})
	t.Run("alonzo v1", func(t *testing.T) {
		t.Parallel()
		pp := &alonzo.AlonzoProtocolParameters{
			ProtocolMajor: 6,
			MaxTxExUnits:  maxUnits,
			CostModels: map[uint][]int64{
				0: defaultMachineCostModel(t, lang.LanguageVersionV1),
			},
		}
		pass, fail := traceSpendScripts(t, "1.0.0", 2)
		requireScriptTracesRecorded(
			t,
			lcommon.PlutusV1Script(pass),
			lcommon.PlutusV1Script(fail),
			func(tx lcommon.Transaction, ls lcommon.LedgerState) error {
				_, _, _, err := EvaluateTxAlonzo(tx, ls, pp)
				return err
			},
		)
	})
}

func TestEvaluateTxDijkstraRecordsScriptTraces(t *testing.T) {
	// Not t.Parallel: withoutDijkstraPhase1 replaces a package-level rule list.
	withoutDijkstraPhase1(t)
	params := dijkstraEvaluateTestParams(t)
	pass, _ := traceSpendScripts(t, "1.1.0", 1)
	tx := newDijkstraPlutusLevelTx(
		t,
		v4TopLevelMint,
		lcommon.PlutusV3Script(pass),
		lcommon.ExUnits{},
	)
	ctx, traces := WithScriptTraces(context.Background())
	_, _, _, err := EvaluateTxDijkstra(
		tx,
		&activeEvaluationLedgerState{
			mockLedgerState: newMockLedgerState(),
			ctx:             ctx,
		},
		params,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		map[lcommon.RedeemerKey][]string{
			{Tag: lcommon.RedeemerTagMint, Index: 0}: {"hello-trace"},
		},
		traces.Logs(),
	)
}

// A failing Dijkstra redeemer's traces travel on its PlutusScriptFailedError.
// They are recorded when the failure belongs to the top-level transaction,
// and not when it belongs to a sub-transaction, whose redeemer keys the
// top-level transaction's keys would collide with.
func TestEvaluateTxDijkstraRecordsFailedScriptTraces(t *testing.T) {
	// Not t.Parallel: withoutDijkstraPhase1 replaces a package-level rule list.
	withoutDijkstraPhase1(t)
	params := dijkstraEvaluateTestParams(t)
	_, fail := traceSpendScripts(t, "1.1.0", 1)
	for _, tc := range []struct {
		name  string
		level v4TestLevel
		want  map[lcommon.RedeemerKey][]string
	}{
		{
			name:  "top level",
			level: v4TopLevelMint,
			want: map[lcommon.RedeemerKey][]string{
				{Tag: lcommon.RedeemerTagMint, Index: 0}: {"boom-trace"},
			},
		},
		{
			name:  "sub-transaction",
			level: v4ChildLevel,
			want:  map[lcommon.RedeemerKey][]string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := newDijkstraPlutusLevelTx(
				t,
				tc.level,
				lcommon.PlutusV4Script(fail),
				lcommon.ExUnits{},
			)
			ctx, traces := WithScriptTraces(context.Background())
			_, _, _, err := EvaluateTxDijkstra(
				tx,
				&activeEvaluationLedgerState{
					mockLedgerState: newMockLedgerState(),
					ctx:             ctx,
				},
				params,
			)
			_, ok := errors.AsType[lcommon.PlutusScriptFailedError](err)
			require.True(t, ok, "want PlutusScriptFailedError, got %T: %v", err, err)
			require.Equal(t, tc.want, traces.Logs())
		})
	}
}
