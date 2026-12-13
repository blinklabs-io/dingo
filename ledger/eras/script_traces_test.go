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
	"bytes"
	"context"
	"errors"
	"math/big"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/plutigo/data"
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

// dijkstraMintLevel returns a mint of one token under each script's policy and
// a witness set carrying the scripts and one mint redeemer per script. keys[i]
// is the redeemer key of scripts[i], whose index is its policy's position in
// byte order.
func dijkstraMintLevel(
	t *testing.T,
	scripts ...lcommon.Script,
) (
	*lcommon.MultiAsset[lcommon.MultiAssetTypeMint],
	gdijkstra.DijkstraTransactionWitnessSet,
	[]lcommon.RedeemerKey,
) {
	t.Helper()
	policies := make([]lcommon.Blake2b224, 0, len(scripts))
	assets := make(
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint,
		len(scripts),
	)
	var v3 []lcommon.PlutusV3Script
	var v4 []lcommon.PlutusV4Script
	for _, script := range scripts {
		policies = append(policies, script.Hash())
		assets[script.Hash()] = map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			cbor.NewByteString([]byte("t")): big.NewInt(1),
		}
		switch s := script.(type) {
		case lcommon.PlutusV3Script:
			v3 = append(v3, s)
		case lcommon.PlutusV4Script:
			v4 = append(v4, s)
		default:
			t.Fatalf("unsupported script type %T", script)
		}
	}
	sorted := slices.Clone(policies)
	slices.SortFunc(sorted, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a.Bytes(), b.Bytes())
	})
	keys := make([]lcommon.RedeemerKey, len(scripts))
	redeemers := make(map[lcommon.RedeemerKey]lcommon.RedeemerValue)
	for i, policy := range policies {
		keys[i] = lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTagMint,
			Index: uint32(slices.Index(sorted, policy)), //nolint:gosec // test fixture holds a handful of policies
		}
		redeemers[keys[i]] = lcommon.RedeemerValue{
			Data: lcommon.Datum{Data: data.NewConstr(0)},
		}
	}
	ws := gdijkstra.DijkstraTransactionWitnessSet{
		WsRedeemers: gdijkstra.DijkstraRedeemers{Redeemers: redeemers},
	}
	if len(v3) > 0 {
		ws.WsPlutusV3Scripts = cbor.NewSetType(v3, false)
	}
	if len(v4) > 0 {
		ws.WsPlutusV4Scripts = cbor.NewSetType(v4, false)
	}
	mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](assets)
	return &mint, ws, keys
}

// dijkstraSubTransaction is a sub-transaction minting under each script's
// policy, with the scripts' redeemer keys.
func dijkstraSubTransaction(
	t *testing.T,
	scripts ...lcommon.Script,
) (gdijkstra.DijkstraSubTransaction, []lcommon.RedeemerKey) {
	t.Helper()
	mint, ws, keys := dijkstraMintLevel(t, scripts...)
	return gdijkstra.DijkstraSubTransaction{
		Body:       gdijkstra.DijkstraSubTransactionBody{TxMint: mint},
		WitnessSet: ws,
	}, keys
}

// When a Dijkstra script fails, the traces of the top-level scripts that
// succeeded before it are recorded with its own, and no sub-transaction's
// traces are: a sub-transaction's redeemer keys can equal the top-level
// transaction's, and evaluation runs every sub-transaction before the
// top-level transaction.
func TestEvaluateTxDijkstraRecordsTracesBeforeFailure(t *testing.T) {
	// Not t.Parallel: withoutDijkstraPhase1 replaces a package-level rule list.
	withoutDijkstraPhase1(t)
	params := dijkstraEvaluateTestParams(t)
	passSource, failSource := traceSpendScripts(t, "1.1.0", 1)
	passV3 := lcommon.PlutusV3Script(passSource)
	passV4 := lcommon.PlutusV4Script(passSource)
	failV4 := lcommon.PlutusV4Script(failSource)
	mintKey0 := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagMint, Index: 0}

	evaluate := func(
		t *testing.T,
		tx *gdijkstra.DijkstraTransaction,
	) (map[lcommon.RedeemerKey][]string, error) {
		t.Helper()
		ctx, traces := WithScriptTraces(context.Background())
		_, _, _, err := EvaluateTxDijkstra(
			tx,
			&activeEvaluationLedgerState{
				mockLedgerState: newMockLedgerState(),
				ctx:             ctx,
			},
			params,
		)
		return traces.Logs(), err
	}
	requireLevelFailure := func(t *testing.T, err error, subTx *uint32) {
		t.Helper()
		failure, ok := errors.AsType[gdijkstra.PlutusScriptLevelFailedError](err)
		require.True(
			t,
			ok,
			"want PlutusScriptLevelFailedError, got %T: %v",
			err,
			err,
		)
		require.Equal(t, subTx, failure.SubTransactionIndex)
	}

	t.Run("top-level success then top-level failure", func(t *testing.T) {
		// The V1-V3 scripts of a level run before its V4 scripts.
		mint, ws, keys := dijkstraMintLevel(t, passV3, failV4)
		logs, err := evaluate(t, &gdijkstra.DijkstraTransaction{
			Body:       gdijkstra.DijkstraTransactionBody{TxMint: mint},
			WitnessSet: ws,
			TxIsValid:  true,
		})
		requireLevelFailure(t, err, nil)
		require.Equal(t, map[lcommon.RedeemerKey][]string{
			keys[0]: {"hello-trace"},
			keys[1]: {"boom-trace"},
		}, logs)
	})

	t.Run("top-level failure sharing a sub-transaction key", func(t *testing.T) {
		sub, subKeys := dijkstraSubTransaction(t, passV4)
		mint, ws, keys := dijkstraMintLevel(t, failV4)
		require.Equal(t, []lcommon.RedeemerKey{mintKey0}, subKeys)
		require.Equal(t, []lcommon.RedeemerKey{mintKey0}, keys)
		logs, err := evaluate(t, &gdijkstra.DijkstraTransaction{
			Body: gdijkstra.DijkstraTransactionBody{
				TxMint: mint,
				TxSubTransactions: cbor.NewSetType(
					[]gdijkstra.DijkstraSubTransaction{sub},
					false,
				),
			},
			WitnessSet: ws,
			TxIsValid:  true,
		})
		requireLevelFailure(t, err, nil)
		require.Equal(t, map[lcommon.RedeemerKey][]string{
			mintKey0: {"boom-trace"},
		}, logs)
	})

	t.Run("sub-transaction failure after a sub-transaction success", func(t *testing.T) {
		passed, _ := dijkstraSubTransaction(t, passV4)
		failed, _ := dijkstraSubTransaction(t, failV4)
		mint, ws, keys := dijkstraMintLevel(t, passV3)
		require.Equal(t, []lcommon.RedeemerKey{mintKey0}, keys)
		logs, err := evaluate(t, &gdijkstra.DijkstraTransaction{
			Body: gdijkstra.DijkstraTransactionBody{
				TxMint: mint,
				TxSubTransactions: cbor.NewSetType(
					[]gdijkstra.DijkstraSubTransaction{passed, failed},
					false,
				),
			},
			WitnessSet: ws,
			TxIsValid:  true,
		})
		requireLevelFailure(t, err, new(uint32(1)))
		require.Empty(t, logs)
	})
}
