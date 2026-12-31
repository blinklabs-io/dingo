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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	pdata "github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/blinklabs-io/plutigo/syn"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	betasubmit "github.com/utxorpc/go-codegen/utxorpc/v1beta/submit"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type evalTxLedgerStub struct {
	UtxorpcLedgerState

	redeemers map[lcommon.RedeemerKey]lcommon.ExUnits
	// traces are recorded as the evaluated scripts' trace messages.
	traces map[lcommon.RedeemerKey][]string
	err    error
	// evaluate, when set, replaces the canned results with a real evaluation.
	evaluate func(context.Context) error
}

func (s *evalTxLedgerStub) EvaluateTxContext(
	ctx context.Context,
	_ lcommon.Transaction,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	if s.evaluate != nil {
		return 0, lcommon.ExUnits{}, nil, s.evaluate(ctx)
	}
	for key, logs := range s.traces {
		eras.RecordScriptTraces(ctx, key, logs)
	}
	if s.err != nil {
		return 0, lcommon.ExUnits{}, nil, s.err
	}
	return 1, lcommon.ExUnits{Memory: 3, Steps: 3}, s.redeemers, nil
}

// UTxO RPC has no purpose for a Dijkstra guarding redeemer. cardano-node
// reports it with purpose UNSPECIFIED and its index, after the other
// purposes, in the redeemers, errors and traces of an evaluation.
func TestEvalTxReportsGuardingRedeemerAsUnspecified(t *testing.T) {
	t.Parallel()
	spend := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 0}
	guard := func(i uint32) lcommon.RedeemerKey {
		return lcommon.RedeemerKey{Tag: lcommon.RedeemerTagGuarding, Index: i}
	}
	alpha, beta := evalTxWithStub(t, &evalTxLedgerStub{
		traces: map[lcommon.RedeemerKey][]string{
			guard(1): {"guard-trace"},
		},
		err: &eras.RedeemerEvaluationError{
			Failures: []eras.RedeemerFailure{{
				Key: guard(2),
				Err: errors.New("execute script: error explicitly called"),
			}},
			Evaluated: map[lcommon.RedeemerKey]lcommon.ExUnits{
				guard(1): {Memory: 2, Steps: 2},
				spend:    {Memory: 1, Steps: 1},
			},
		},
	})

	require.Len(t, alpha.GetRedeemers(), 2)
	require.Equal(
		t,
		cardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
		alpha.GetRedeemers()[0].GetPurpose(),
	)
	require.Equal(
		t,
		cardano.RedeemerPurpose_REDEEMER_PURPOSE_UNSPECIFIED,
		alpha.GetRedeemers()[1].GetPurpose(),
	)
	require.Equal(t, uint32(1), alpha.GetRedeemers()[1].GetIndex())
	require.Equal(t, uint64(2), alpha.GetRedeemers()[1].GetExUnits().GetSteps())

	require.Len(t, beta.GetRedeemers(), 2)
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_UNSPECIFIED,
		beta.GetRedeemers()[1].GetPurpose(),
	)
	require.Equal(t, uint32(1), beta.GetRedeemers()[1].GetIndex())

	require.Len(t, beta.GetErrors(), 1)
	require.NotNil(t, beta.GetErrors()[0].Purpose)
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_UNSPECIFIED,
		beta.GetErrors()[0].GetPurpose(),
	)
	require.NotNil(t, beta.GetErrors()[0].Index)
	require.Equal(t, uint32(2), beta.GetErrors()[0].GetIndex())

	require.Len(t, beta.GetTraces(), 1)
	require.NotNil(t, beta.GetTraces()[0].Purpose)
	require.NotNil(t, beta.GetTraces()[0].Index)
	require.Equal(t, uint32(1), beta.GetTraces()[0].GetIndex())
}

// buildThreeSpendRedeemerTx returns a Conway transaction with three spend
// redeemers whose witness map lists them out of index order, and the CBOR of
// each redeemer's data by index.
func buildThreeSpendRedeemerTx(t *testing.T) ([]byte, [][]byte) {
	t.Helper()
	inputs := make([]any, 0, 3)
	for i := range 3 {
		txHash := make([]byte, 32)
		txHash[0] = byte(0x40 + i)
		inputs = append(inputs, []any{txHash, uint64(0)})
	}
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: inputs},
		1: []any{[]any{
			append([]byte{0x61}, make([]byte, 28)...),
			uint64(1000000),
		}},
		2: uint64(200000),
	})
	require.NoError(t, err)

	dataCbor := make([][]byte, 3)
	for i := range dataCbor {
		dataCbor[i], err = pdata.Encode(
			pdata.NewByteString([]byte{byte(0x10 + i), 0x01}),
		)
		require.NoError(t, err)
	}
	redeemerMapCbor := []byte{0xa3}
	for _, idx := range []uint64{2, 0, 1} {
		keyCbor, err := cbor.Encode([]uint64{0, idx})
		require.NoError(t, err)
		valCbor, err := cbor.Encode([]any{
			cbor.RawMessage(dataCbor[idx]),
			[]any{uint64(1_000), uint64(50_000)},
		})
		require.NoError(t, err)
		redeemerMapCbor = append(redeemerMapCbor, keyCbor...)
		redeemerMapCbor = append(redeemerMapCbor, valCbor...)
	}

	txCbor := []byte{0x84}
	txCbor = append(txCbor, bodyCbor...)
	txCbor = append(txCbor, 0xa1, 0x05)
	txCbor = append(txCbor, redeemerMapCbor...)
	txCbor = append(txCbor, 0xf5, 0xf6)
	return txCbor, dataCbor
}

// cardano-node lists EvalTx redeemers in (purpose, index) order on every
// call and carries each redeemer's data CBOR as original_cbor.
func TestEvalTxRedeemersOrderedWithOriginalCbor(t *testing.T) {
	t.Parallel()
	txCbor, dataCbor := buildThreeSpendRedeemerTx(t)
	stub := &evalTxLedgerStub{
		redeemers: map[lcommon.RedeemerKey]lcommon.ExUnits{
			{Tag: lcommon.RedeemerTagMint, Index: 0}:  {Memory: 4, Steps: 4},
			{Tag: lcommon.RedeemerTagSpend, Index: 2}: {Memory: 3, Steps: 3},
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: {Memory: 1, Steps: 1},
			{Tag: lcommon.RedeemerTagSpend, Index: 1}: {Memory: 2, Steps: 2},
		},
	}
	srv := &submitServiceServer{utxorpc: NewUtxorpc(UtxorpcConfig{
		Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
		LedgerState:   stub,
		QueryDatabase: stubQueryDB(stub),
	})}

	// Go randomizes map iteration, so a single call can pass by chance.
	for range 32 {
		out, err := srv.EvalTx(
			context.Background(),
			connect.NewRequest(&submit.EvalTxRequest{
				Tx: &submit.AnyChainTx{
					Type: &submit.AnyChainTx_Raw{Raw: txCbor},
				},
			}),
		)
		require.NoError(t, err)
		redeemers := out.Msg.GetReport().GetCardano().GetRedeemers()
		require.Len(t, redeemers, 4)
		for i, r := range redeemers[:3] {
			require.Equal(
				t,
				cardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
				r.GetPurpose(),
			)
			require.Equal(t, uint32(i), r.GetIndex()) // #nosec G115
			require.Equal(t, uint64(i+1), r.GetExUnits().GetSteps())
			require.Equal(t, dataCbor[i], r.GetOriginalCbor())
		}
		require.Equal(
			t,
			cardano.RedeemerPurpose_REDEEMER_PURPOSE_MINT,
			redeemers[3].GetPurpose(),
		)
		// The transaction carries no mint redeemer, so there is no data.
		require.Empty(t, redeemers[3].GetOriginalCbor())
	}
}

// evalTxWithError runs EvalTx with an evaluator failing with evalErr and
// returns the report in both schema versions.
func evalTxWithError(
	t *testing.T,
	evalErr error,
) (*cardano.TxEval, *betacardano.TxEval) {
	t.Helper()
	return evalTxWithStub(t, &evalTxLedgerStub{err: evalErr})
}

// evalTxWithStub evaluates a transaction against stub over v1alpha and
// v1beta and returns each version's report.
func evalTxWithStub(
	t *testing.T,
	stub *evalTxLedgerStub,
) (*cardano.TxEval, *betacardano.TxEval) {
	t.Helper()
	return evalTxWithLimit(t, stub, 0)
}

// evalTxWithLimit is evalTxWithStub under a MaxResponseBytes limit.
func evalTxWithLimit(
	t *testing.T,
	stub *evalTxLedgerStub,
	maxResponseBytes int64,
) (*cardano.TxEval, *betacardano.TxEval) {
	t.Helper()
	txCbor, _ := buildThreeSpendRedeemerTx(t)
	var alpha *cardano.TxEval
	var beta *betacardano.TxEval
	for _, version := range []wireVersion{wireV1Alpha, wireV1Beta} {
		srv := &submitServiceServer{
			utxorpc: NewUtxorpc(UtxorpcConfig{
				Logger: slog.New(
					slog.NewJSONHandler(io.Discard, nil),
				),
				LedgerState:      stub,
				QueryDatabase:    stubQueryDB(stub),
				MaxResponseBytes: maxResponseBytes,
			}),
			version: version,
		}
		out, err := srv.EvalTx(
			context.Background(),
			connect.NewRequest(&submit.EvalTxRequest{
				Tx: &submit.AnyChainTx{
					Type: &submit.AnyChainTx_Raw{Raw: txCbor},
				},
			}),
		)
		require.NoError(t, err)
		if version == wireV1Alpha {
			alpha = out.Msg.GetReport().GetCardano()
			continue
		}
		converted, err := alphaToBetaMessage(out.Msg)
		require.NoError(t, err)
		resp, ok := converted.(*betasubmit.EvalTxResponse)
		require.True(t, ok, "converted to %T", converted)
		beta = resp.GetReport().GetCardano()
	}
	return alpha, beta
}

// cardano-node evaluates every redeemer: a failure is reported against the
// redeemer that failed, and the redeemers that succeeded keep their units.
func TestEvalTxReportsFailedRedeemerAndEvaluatedRedeemers(t *testing.T) {
	t.Parallel()
	spend := func(i uint32) lcommon.RedeemerKey {
		return lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: i}
	}
	alpha, beta := evalTxWithError(t, fmt.Errorf(
		"TX abc failed evaluation: %w",
		&eras.RedeemerEvaluationError{
			Failures: []eras.RedeemerFailure{{
				Key: spend(1),
				Err: errors.New("execute script: error explicitly called"),
			}},
			Evaluated: map[lcommon.RedeemerKey]lcommon.ExUnits{
				spend(0): {Memory: 500, Steps: 64100},
			},
		},
	))

	require.Len(t, alpha.GetErrors(), 1)
	require.Contains(t, alpha.GetErrors()[0].GetMsg(), "spend redeemer 1: ")
	require.Contains(
		t,
		alpha.GetErrors()[0].GetMsg(),
		"error explicitly called",
	)
	require.Len(t, alpha.GetRedeemers(), 1)
	require.Equal(
		t,
		cardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
		alpha.GetRedeemers()[0].GetPurpose(),
	)
	require.Zero(t, alpha.GetRedeemers()[0].GetIndex())
	require.Equal(
		t,
		uint64(64100),
		alpha.GetRedeemers()[0].GetExUnits().GetSteps(),
	)
	require.Equal(
		t,
		uint64(500),
		alpha.GetRedeemers()[0].GetExUnits().GetMemory(),
	)

	require.Len(t, beta.GetErrors(), 1)
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
		beta.GetErrors()[0].GetPurpose(),
	)
	require.Equal(t, uint32(1), beta.GetErrors()[0].GetIndex())
	require.Contains(t, beta.GetErrors()[0].GetMsg(), "error explicitly called")
	require.Len(t, beta.GetRedeemers(), 1)
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
		beta.GetRedeemers()[0].GetPurpose(),
	)
	require.Zero(t, beta.GetRedeemers()[0].GetIndex())
	require.Equal(
		t,
		uint64(64100),
		beta.GetRedeemers()[0].GetExUnits().GetSteps(),
	)
}

func TestEvalTxReportsSingleFailedSpend(t *testing.T) {
	t.Parallel()
	alpha, beta := evalTxWithError(t, &eras.RedeemerEvaluationError{
		Failures: []eras.RedeemerFailure{{
			Key: lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 0},
			Err: errors.New("execute script: error explicitly called"),
		}},
	})

	require.Len(t, alpha.GetErrors(), 1)
	require.Contains(t, alpha.GetErrors()[0].GetMsg(), "spend redeemer 0: ")
	require.Empty(t, alpha.GetRedeemers())
	require.Len(t, beta.GetErrors(), 1)
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
		beta.GetErrors()[0].GetPurpose(),
	)
	require.Zero(t, beta.GetErrors()[0].GetIndex())
	require.Empty(t, beta.GetRedeemers())
}

// An evaluation error no redeemer caused stays unattributed.
func TestEvalTxNonRedeemerErrorIsUnspecified(t *testing.T) {
	t.Parallel()
	alpha, beta := evalTxWithError(t, errors.New("input not found"))

	require.Len(t, alpha.GetErrors(), 1)
	require.Equal(t, "input not found", alpha.GetErrors()[0].GetMsg())
	require.Len(t, beta.GetErrors(), 1)
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_UNSPECIFIED,
		beta.GetErrors()[0].GetPurpose(),
	)
	require.Empty(t, beta.GetRedeemers())
}

// cardano-node reports the fee and the succeeded redeemers' total units of a
// transaction whose redeemers do not all succeed, alongside the errors.
func TestEvalTxReportsFeeWhenRedeemersFail(t *testing.T) {
	t.Parallel()
	spend := func(i uint32) lcommon.RedeemerKey {
		return lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: i}
	}
	alpha, beta := evalTxWithError(t, &eras.RedeemerEvaluationError{
		Failures: []eras.RedeemerFailure{
			{
				Key: spend(0),
				Err: errors.New("script context: redeemer points to nothing"),
			},
			{
				Key: spend(5),
				Err: errors.New("redeemer points to nothing"),
			},
		},
		Fee: 170035,
	})
	require.Len(t, alpha.GetErrors(), 2)
	require.Equal(t, int64(170035), alpha.GetFee().GetInt())
	require.NotNil(t, alpha.GetExUnits())
	require.Zero(t, alpha.GetExUnits().GetSteps())
	require.Len(t, beta.GetErrors(), 2)
	require.Equal(t, int64(170035), beta.GetFee().GetInt())
	require.NotNil(t, beta.GetExUnits())

	alpha, beta = evalTxWithError(t, &eras.RedeemerEvaluationError{
		Failures: []eras.RedeemerFailure{{
			Key: spend(1),
			Err: errors.New("execute script: error explicitly called"),
		}},
		Evaluated: map[lcommon.RedeemerKey]lcommon.ExUnits{
			spend(0): {Memory: 500, Steps: 64100},
		},
		Fee:     180000,
		ExUnits: lcommon.ExUnits{Memory: 500, Steps: 64100},
	})
	require.Equal(t, int64(180000), alpha.GetFee().GetInt())
	require.Equal(t, uint64(64100), alpha.GetExUnits().GetSteps())
	require.Equal(t, uint64(500), alpha.GetExUnits().GetMemory())
	require.Len(t, alpha.GetRedeemers(), 1)
	require.Equal(t, int64(180000), beta.GetFee().GetInt())
	require.Equal(t, uint64(64100), beta.GetExUnits().GetSteps())
	require.Equal(t, uint64(500), beta.GetExUnits().GetMemory())
	require.Len(t, beta.GetRedeemers(), 1)
}

// A failure no redeemer caused leaves nothing to price.
func TestEvalTxNonRedeemerErrorHasNoFee(t *testing.T) {
	t.Parallel()
	alpha, beta := evalTxWithError(t, errors.New("input not found"))
	require.Nil(t, alpha.GetFee())
	require.Nil(t, alpha.GetExUnits())
	require.Nil(t, beta.GetFee())
	require.Nil(t, beta.GetExUnits())
}

// cardano-node returns each redeemer's trace messages, in (purpose, index)
// order and then in emission order, whether its script succeeded or failed.
func TestEvalTxReturnsScriptTraces(t *testing.T) {
	t.Parallel()
	spend := func(i uint32) lcommon.RedeemerKey {
		return lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: i}
	}
	mint := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagMint, Index: 0}
	type trace struct {
		msg     string
		purpose betacardano.RedeemerPurpose
		index   uint32
	}
	betaSpend := betacardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND
	betaMint := betacardano.RedeemerPurpose_REDEEMER_PURPOSE_MINT
	dijkstraEvaluate, dijkstraKeys := dijkstraTracingFailureEval(t)
	for _, tc := range []struct {
		name string
		stub *evalTxLedgerStub
		want []trace
	}{
		{
			name: "succeeded",
			stub: &evalTxLedgerStub{
				redeemers: map[lcommon.RedeemerKey]lcommon.ExUnits{
					spend(0): {Memory: 1, Steps: 1},
					spend(2): {Memory: 1, Steps: 1},
				},
				traces: map[lcommon.RedeemerKey][]string{
					spend(2): {"third"},
					spend(0): {"first", "second"},
				},
			},
			want: []trace{
				{"first", betaSpend, 0},
				{"second", betaSpend, 0},
				{"third", betaSpend, 2},
			},
		},
		{
			name: "failed",
			stub: &evalTxLedgerStub{
				traces: map[lcommon.RedeemerKey][]string{
					mint:     {"boom-trace"},
					spend(1): {"hello-trace"},
				},
				err: &eras.RedeemerEvaluationError{
					Failures: []eras.RedeemerFailure{{
						Key: mint,
						Err: errors.New("execute script: error explicitly called"),
					}},
					Evaluated: map[lcommon.RedeemerKey]lcommon.ExUnits{
						spend(1): {Memory: 500, Steps: 64100},
					},
				},
			},
			want: []trace{
				{"hello-trace", betaSpend, 1},
				{"boom-trace", betaMint, 0},
			},
		},
		{
			// Dijkstra reports a failed script as a plain error, after the
			// scripts that succeeded before it.
			name: "dijkstra failure",
			stub: &evalTxLedgerStub{evaluate: dijkstraEvaluate},
			want: []trace{
				{"first", betaMint, dijkstraKeys[0].Index},
				{"boom", betaMint, dijkstraKeys[1].Index},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			alpha, beta := evalTxWithStub(t, tc.stub)
			alphaMsgs := make([]string, 0, len(alpha.GetTraces()))
			for _, tr := range alpha.GetTraces() {
				alphaMsgs = append(alphaMsgs, tr.GetMsg())
			}
			betaTraces := make([]trace, 0, len(beta.GetTraces()))
			wantMsgs := make([]string, 0, len(tc.want))
			for _, tr := range beta.GetTraces() {
				betaTraces = append(
					betaTraces,
					trace{tr.GetMsg(), tr.GetPurpose(), tr.GetIndex()},
				)
			}
			for _, tr := range tc.want {
				wantMsgs = append(wantMsgs, tr.msg)
			}
			require.Equal(t, wantMsgs, alphaMsgs)
			require.Equal(t, tc.want, betaTraces)
		})
	}
}

// Plutus trace has a constant cost, so a small script can emit traces whose
// total size dwarfs the request. With MaxResponseBytes unset EvalTx returns
// every trace; with it set EvalTx returns the longest ordered prefix whose
// encoding within the report fits the limit, counting each list element's tag
// and length prefix as well as its message.
func TestEvalTxBoundsScriptTraceBytes(t *testing.T) {
	t.Parallel()
	spend := func(i uint32) lcommon.RedeemerKey {
		return lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: i}
	}
	const bigSize = 400 << 10
	big := func(c byte) string { return strings.Repeat(string(c), bigSize) }
	bigTraces := [][]string{{big('a'), big('b'), big('c')}, {"tail"}}
	// Empty messages isolate the per-trace protobuf overhead.
	emptyTraces := [][]string{make([]string, 100), {"tail"}}
	for _, tc := range []struct {
		name             string
		traces           [][]string
		maxResponseBytes int64
		// wantLen is the number of v1alpha and of v1beta traces returned.
		wantLen [2]int
	}{
		{
			name:    "unset limit returns every trace",
			traces:  bigTraces,
			wantLen: [2]int{4, 4},
		},
		{
			name:             "response limit",
			traces:           bigTraces,
			maxResponseBytes: bigSize * 3 / 2,
			wantLen:          [2]int{1, 1},
		},
		{
			name:             "list encoding overhead",
			traces:           emptyTraces,
			maxResponseBytes: 100,
			// A v1alpha trace with an empty message is 2 bytes, its tag and
			// length; v1beta adds 2 bytes each for its spend purpose and
			// explicitly present zero index.
			wantLen: [2]int{50, 16},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stub := &evalTxLedgerStub{
				redeemers: map[lcommon.RedeemerKey]lcommon.ExUnits{},
				traces:    map[lcommon.RedeemerKey][]string{},
			}
			var all []string
			for i, logs := range tc.traces {
				key := spend(uint32(i)) // nolint:gosec
				stub.redeemers[key] = lcommon.ExUnits{Memory: 1, Steps: 1}
				stub.traces[key] = logs
				all = append(all, logs...)
			}
			alpha, beta := evalTxWithLimit(t, stub, tc.maxResponseBytes)
			for _, report := range []proto.Message{alpha, beta} {
				requireTracePrefixWithin(t, report, all, tc.maxResponseBytes)
			}
			require.Len(t, alpha.GetTraces(), tc.wantLen[0])
			require.Len(t, beta.GetTraces(), tc.wantLen[1])
		})
	}
}

// requireTracePrefixWithin requires that report's traces are an ordered
// prefix of all, every one of them when limit is unset, and otherwise that
// their encoding as the report's traces field fits within limit.
func requireTracePrefixWithin(
	t *testing.T,
	report proto.Message,
	all []string,
	limit int64,
) {
	t.Helper()
	field := report.ProtoReflect().Descriptor().Fields().ByName("traces")
	traces := report.ProtoReflect().Get(field).List()
	require.LessOrEqual(t, traces.Len(), len(all))
	encodedSize := func(n int) int64 {
		size := 0
		for i := range n {
			elem := traces.Get(i).Message().Interface()
			size += protowire.SizeTag(field.Number()) +
				protowire.SizeBytes(proto.Size(elem))
		}
		return int64(size)
	}
	for i := range traces.Len() {
		msg := traces.Get(i).Message().Interface().(interface{ GetMsg() string })
		require.Equal(t, all[i], msg.GetMsg(), "trace %d", i)
	}
	if limit <= 0 {
		require.Equal(t, len(all), traces.Len())
		return
	}
	require.LessOrEqual(t, encodedSize(traces.Len()), limit)
}

func traceMsgs[T interface{ GetMsg() string }](traces []T) []string {
	ret := make([]string, 0, len(traces))
	for _, tr := range traces {
		ret = append(ret, tr.GetMsg())
	}
	return ret
}

// tracingMintScript is a minting policy, as a Plutus V3 or V4 script, that
// traces msg and then succeeds or fails.
func tracingMintScript(
	t *testing.T,
	msg string,
	fail bool,
	v4 bool,
) lcommon.Script {
	t.Helper()
	body := `[(force (builtin trace)) (con string "` + msg + `") (con unit ())]`
	if fail {
		body = `(force [(force (builtin trace)) (con string "` + msg +
			`") (delay (error))])`
	}
	named, err := syn.Parse("(program 1.1.0 (lam ctx " + body + "))")
	require.NoError(t, err)
	program, err := syn.NameToDeBruijn(named)
	require.NoError(t, err)
	flat, err := syn.Encode(program)
	require.NoError(t, err)
	encoded, err := cbor.Encode(flat)
	require.NoError(t, err)
	if v4 {
		return lcommon.PlutusV4Script(encoded)
	}
	return lcommon.PlutusV3Script(encoded)
}

type evaluationContextLedgerState struct {
	*mockledger.MockLedgerState
	ctx context.Context
}

func (ls evaluationContextLedgerState) EvaluationContext() context.Context {
	return ls.ctx
}

// dijkstraTracingFailureEval returns an evaluation, through
// eras.EvaluateTxDijkstra, of a Dijkstra transaction whose top-level V3 mint
// policy traces "first" and succeeds and whose top-level V4 mint policy then
// traces "boom" and fails, with the two policies' redeemer keys.
func dijkstraTracingFailureEval(
	t *testing.T,
) (func(context.Context) error, [2]lcommon.RedeemerKey) {
	t.Helper()
	scripts := [2]lcommon.Script{
		tracingMintScript(t, "first", false, false),
		tracingMintScript(t, "boom", true, true),
	}
	sorted := []lcommon.Blake2b224{scripts[0].Hash(), scripts[1].Hash()}
	slices.SortFunc(sorted, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a.Bytes(), b.Bytes())
	})
	var keys [2]lcommon.RedeemerKey
	assets := map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{}
	redeemers := map[lcommon.RedeemerKey]lcommon.RedeemerValue{}
	for i, script := range scripts {
		keys[i] = lcommon.RedeemerKey{
			Tag: lcommon.RedeemerTagMint,
			Index: uint32(
				slices.Index(sorted, script.Hash()),
			), //nolint:gosec // two policies
		}
		assets[script.Hash()] = map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			cbor.NewByteString([]byte("t")): big.NewInt(1),
		}
		redeemers[keys[i]] = lcommon.RedeemerValue{
			Data: lcommon.Datum{Data: pdata.NewConstr(0)},
		}
	}
	mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](assets)
	tx := &gdijkstra.DijkstraTransaction{
		Body: gdijkstra.DijkstraTransactionBody{TxMint: &mint},
		WitnessSet: gdijkstra.DijkstraTransactionWitnessSet{
			WsRedeemers: gdijkstra.DijkstraRedeemers{Redeemers: redeemers},
			WsPlutusV3Scripts: cbor.NewSetType(
				[]lcommon.PlutusV3Script{scripts[0].(lcommon.PlutusV3Script)},
				false,
			),
			WsPlutusV4Scripts: cbor.NewSetType(
				[]lcommon.PlutusV4Script{scripts[1].(lcommon.PlutusV4Script)},
				false,
			),
		},
		TxIsValid: true,
	}
	costModels := map[uint][]int64{}
	for key, version := range map[uint]lang.LanguageVersion{
		2: lang.LanguageVersionV3,
		3: lang.LanguageVersionV4,
	} {
		// Every cost is a small constant, well within the budget below.
		model := make([]int64, len(lang.GetParamNamesForVersion(version)))
		for i := range model {
			model[i] = 100
		}
		costModels[key] = model
	}
	pp := &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra,
			},
			CostModels: costModels,
			MaxTxExUnits: lcommon.ExUnits{
				Memory: 10_000_000,
				Steps:  10_000_000,
			},
		},
	}
	return func(ctx context.Context) error {
		_, _, _, err := eras.EvaluateTxDijkstra(
			tx,
			evaluationContextLedgerState{
				MockLedgerState: mockledger.NewLedgerStateBuilder().Build(),
				ctx:             ctx,
			},
			pp,
		)
		if err == nil {
			return errors.New("want a script failure")
		}
		return err
	}, keys
}
