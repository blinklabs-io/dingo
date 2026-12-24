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

package forging

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// overlayPanicValidator panics while re-validating the transaction bad.
type overlayPanicValidator struct {
	mockTxValidator

	bad string
}

func (v *overlayPanicValidator) ValidateTxWithOverlay(
	tx ledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	if tx.Hash().String() == v.bad {
		panic("validation rule panicked")
	}

	return nil
}

// nilPanicOverlayValidator panics with a nil value on every transaction but
// good.
type nilPanicOverlayValidator struct {
	mockTxValidator

	good string
}

func (v *nilPanicOverlayValidator) ValidateTxWithOverlay(
	tx ledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	if tx.Hash().String() != v.good {
		panic(nil)
	}

	return nil
}

// serialPanicProvider is the serial prepared-selection provider with a panic
// while validating the block transaction bad.
type serialPanicProvider struct {
	*sessionMockTxValidator

	inner serialPartitionTestProvider
	bad   []byte
}

func (p serialPanicProvider) WithPreparedLeiosSelection(
	ctx context.Context,
	parent []byte,
	slot uint64,
	fn func(
		func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func([]byte) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	return p.inner.WithPreparedLeiosSelection(ctx, parent, slot, func(
		validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		measure TxRefScriptSizeFunc,
		admit func([]byte) error,
		stillCurrent func() bool,
	) error {
		return fn(func(
			raw []byte,
			consumed map[utxoref.Key]struct{},
			created map[utxoref.Key]lcommon.Utxo,
		) (lcommon.Transaction, error) {
			if bytes.Equal(raw, p.bad) {
				panic("validation rule panicked")
			}

			return validate(raw, consumed, created)
		}, measure, admit, stillCurrent)
	})
}

// parallelPanicProvider is the parallel prepared-selection provider with a
// panic while validating the block transaction bad.
type parallelPanicProvider struct {
	*sessionMockTxValidator
	parallelPartitionTestProvider

	bad []byte
}

func (p parallelPanicProvider) WithParallelLeiosSelection(
	ctx context.Context,
	parent []byte,
	slot uint64,
	fn func(
		func([]byte) (PreparedLeiosTransaction, error),
		func(PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func(PreparedLeiosTransaction) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	return p.parallelPartitionTestProvider.WithParallelLeiosSelection(ctx, parent, slot, func(
		prepare func([]byte) (PreparedLeiosTransaction, error),
		validate func(PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		measure TxRefScriptSizeFunc,
		admit func(PreparedLeiosTransaction) error,
		stillCurrent func() bool,
	) error {
		return fn(prepare, func(
			prepared PreparedLeiosTransaction,
			consumed map[utxoref.Key]struct{},
			created map[utxoref.Key]lcommon.Utxo,
		) (lcommon.Transaction, error) {
			if bytes.Equal(prepared.BlockTransactionCbor(), p.bad) {
				panic("validation rule panicked")
			}

			return validate(prepared, consumed, created)
		}, measure, admit, stillCurrent)
	})
}

// threeEndorserCandidates returns three candidates, their block-transaction
// bytes, and the transaction id of the second.
func threeEndorserCandidates(
	t *testing.T,
) ([]MempoolTransaction, [][]byte, string) {
	t.Helper()
	txs := leiosCandidateTxs(t, 3)
	bodies := make([][]byte, 0, len(txs))
	for _, tx := range txs {
		body, err := leiosBlockTransactionCbor(tx.Cbor)
		require.NoError(t, err)
		bodies = append(bodies, body)
	}
	bad, err := conway.NewConwayTransactionFromCbor(txs[1].Cbor)
	require.NoError(t, err)

	return txs, bodies, bad.Hash().String()
}

// requireOnlyPanickingTxDropped prepares an endorser block from txs through
// validator and checks that just the second candidate is missing, and that
// its panic was logged with its stack and counted.
func requireOnlyPanickingTxDropped(
	t *testing.T,
	validator TxValidator,
	txs []MempoolTransaction,
	bodies [][]byte,
) {
	t.Helper()
	logs := &bytes.Buffer{}
	forger := &BlockForger{
		logger:         slog.New(slog.NewTextHandler(logs, nil)),
		now:            time.Now,
		metrics:        initForgingMetrics(prometheus.NewRegistry()),
		leiosMempool:   forgerTestMempoolProvider{txs: txs},
		leiosValidator: validator,
	}
	var receipt LeiosValidationReceipt

	var (
		prepared *preparedLeiosEndorserBlock
		err      error
	)
	require.NotPanics(t, func() {
		prepared, err = forger.prepareLeiosEndorserBlock(
			t.Context(),
			10,
			leiosSelectionBasis{parentHash: []byte{0x01}, receipt: &receipt},
			leiosEBCaps{},
			time.Now().Add(time.Hour),
		)
	})

	require.NoError(t, err)
	require.NotNil(t, prepared)
	require.Equal(t, [][]byte{bodies[0], bodies[2]}, prepared.bodies)
	require.InDelta(t, 1, testutil.ToFloat64(
		forger.metrics.forgePanicRecovered.WithLabelValues("tx_validation"),
	), 0)
	require.Contains(t, logs.String(), "validation rule panicked")
	require.Contains(t, logs.String(), "transaction "+txs[1].Hash)
	require.Contains(t, logs.String(), "tx_validation_panic_test.go")
}

func TestEndorserSelectionDropsOnlyTheTxThatPanics(t *testing.T) {
	t.Parallel()
	txs, bodies, bad := threeEndorserCandidates(t)

	requireOnlyPanickingTxDropped(
		t, &overlayPanicValidator{bad: bad}, txs, bodies,
	)
}

func TestSerialPreparedSelectionDropsOnlyTheTxThatPanics(t *testing.T) {
	t.Parallel()
	txs, bodies, _ := threeEndorserCandidates(t)

	requireOnlyPanickingTxDropped(t, serialPanicProvider{
		sessionMockTxValidator: &sessionMockTxValidator{},
		bad:                    bodies[1],
	}, txs, bodies)
}

func TestParallelPreparedSelectionDropsOnlyTheTxThatPanics(t *testing.T) {
	t.Parallel()
	txs, bodies, _ := threeEndorserCandidates(t)

	requireOnlyPanickingTxDropped(t, parallelPanicProvider{
		sessionMockTxValidator: &sessionMockTxValidator{},
		bad:                    bodies[1],
	}, txs, bodies)
}

// Selection called with no forger to report to still drops the transaction.
func TestSelectionWithoutReporterDropsTheTxThatPanics(t *testing.T) {
	t.Parallel()
	txs, _, bad := threeEndorserCandidates(t)

	var (
		selected []MempoolTransaction
		err      error
	)
	require.NotPanics(t, func() {
		selected, _, err = selectValidLeiosTransactions(
			t.Context(),
			txs,
			&overlayPanicValidator{bad: bad},
			leiosSelectionLimits{},
			leiosSelectionBasis{},
		)
	})

	require.NoError(t, err)
	require.Equal(t, []MempoolTransaction{txs[0], txs[2]}, selected)
}

// A nil panic value must not read as a successful validation.
func TestSelectionDropsTheTxThatPanicsWithNil(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	txs, _, _ := threeEndorserCandidates(t)
	good, err := conway.NewConwayTransactionFromCbor(txs[0].Cbor)
	require.NoError(t, err)

	selected, _, err := selectValidLeiosTransactions(
		t.Context(),
		txs,
		&nilPanicOverlayValidator{good: good.Hash().String()},
		leiosSelectionLimits{},
		leiosSelectionBasis{},
	)

	require.NoError(t, err)
	require.Equal(t, []MempoolTransaction{txs[0]}, selected)
}

// panickingPoolBuilder returns a builder over one pooled transaction whose
// re-validation panics.
func panickingPoolBuilder(
	t *testing.T,
	logger *slog.Logger,
) *DefaultBlockBuilder {
	t.Helper()
	raw := makeMinimalTxCbor(t, 0x01, 0)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	builder, err := NewDefaultBlockBuilder(BlockBuilderConfig{
		Logger: logger,
		Mempool: &mockMempool{transactions: []MempoolTransaction{{
			Hash: tx.Hash().String(),
			Cbor: raw,
			Type: conway.TxTypeConway,
		}}},
		PParamsProvider: &mockPParamsProvider{
			pparams: &conway.ConwayProtocolParameters{
				MaxTxSize:        16384,
				MaxBlockBodySize: 90112,
				MaxBlockExUnits: lcommon.ExUnits{
					Memory: 62000000,
					Steps:  20000000000,
				},
			},
		},
		ChainTip: &mockChainTip{tip: ochainsync.Tip{
			Point:       ocommon.Point{Slot: 1000, Hash: make([]byte, 32)},
			BlockNumber: 100,
		}},
		EpochNonce:  &mockEpochNonceProvider{epoch: 1, nonce: make([]byte, 32)},
		Credentials: setupTestCredentials(t),
		TxValidator: &overlayPanicValidator{bad: tx.Hash().String()},
	})
	require.NoError(t, err)

	return builder
}

func TestBuilderAloneLogsAValidationPanicWithItsStack(t *testing.T) {
	t.Parallel()
	logs := &bytes.Buffer{}
	builder := panickingPoolBuilder(
		t, slog.New(slog.NewTextHandler(logs, nil)),
	)

	var (
		block ledger.Block
		err   error
	)
	require.NotPanics(t, func() {
		block, _, err = builder.BuildBlock(t.Context(), 1001, 0)
	})

	require.NoError(t, err)
	require.Empty(t, block.Transactions())
	require.Contains(t, logs.String(), "validation rule panicked")
	require.Contains(t, logs.String(), "tx_validation_panic_test.go")

	// The panic names the transaction it came from, so the log must carry
	// that transaction's hash, the same hash panickingPoolBuilder poisons.
	tx, err := conway.NewConwayTransactionFromCbor(makeMinimalTxCbor(t, 0x01, 0))
	require.NoError(t, err)
	require.Contains(t, logs.String(), tx.Hash().String())
}

func TestForgerCountsAPanicInBlockRevalidation(t *testing.T) {
	t.Parallel()
	builder := panickingPoolBuilder(t, slog.New(slog.DiscardHandler))
	forger, err := NewBlockForger(ForgerConfig{
		Logger:       slog.New(slog.DiscardHandler),
		BlockBuilder: builder,
		PromRegistry: prometheus.NewRegistry(),
	})
	require.NoError(t, err)

	require.NotPanics(t, func() {
		_, _, err = builder.BuildBlock(t.Context(), 1001, 0)
	})

	require.NoError(t, err)
	require.InDelta(t, 1, testutil.ToFloat64(
		forger.metrics.forgePanicRecovered.WithLabelValues("tx_validation"),
	), 0)
}
