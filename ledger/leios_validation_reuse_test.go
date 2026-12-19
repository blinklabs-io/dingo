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
	"context"
	"crypto/sha256"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestLeiosValidationReusesInterruptedPrefix(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t, nil, pathSignerKey,
		[]pathTx{{}, leiosBasisSpend(leiosBasisFirstTxHash(t))},
	)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(
		func() { require.NoError(t, provider.Shutdown(context.Background())) },
	)
	firstCtx, firstSpan := provider.Tracer("test").Start(t.Context(), "first")
	ctx, cancel := context.WithCancel(firstCtx)
	defer cancel()
	original := eras.DijkstraEraDesc
	era := original
	calls := 0
	era.ValidateTxFunc = func(
		tx lcommon.Transaction, slot uint64,
		state lcommon.LedgerState, pp lcommon.ProtocolParameters,
	) error {
		calls++
		if calls == 2 {
			cancel()
			return context.Canceled
		}
		return original.ValidateTxFunc(tx, slot, state, pp)
	}
	f.ls.currentEra = era
	f.ls.activeEras = []eras.EraDesc{era}
	f.ls.publishSnapshotsLocked()
	block, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, f.originHash, false, true,
	)
	txs := [][]byte{f.ebTxs[0], f.ebTxs[1]}
	require.ErrorIs(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		ctx, block.Header(), f.originHash, txs,
	), context.Canceled)
	firstSpan.End()
	require.Contains(t, recorder.Ended()[0].Attributes(),
		attribute.Int("leios.validation.transactions_completed", 1))
	require.Equal(t, 2, calls)
	retryCtx, retrySpan := provider.Tracer("test").Start(t.Context(), "retry")
	require.NoError(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		retryCtx, block.Header(), f.originHash, txs,
	))
	retrySpan.End()
	require.Contains(t, recorder.Ended()[1].Attributes(),
		attribute.Int("leios.validation.transactions_completed", 2))
	require.Contains(t, recorder.Ended()[1].Attributes(),
		attribute.Int("leios.validation.transactions_reused", 1))
	// The second transaction spends the first one's output, proving that
	// reuse still reconstructs the successful prefix's ledger effects.
	require.Equal(t, 3, calls)
	require.NoError(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(), block.Header(), f.originHash, txs,
	))
	require.Equal(t, 3, calls)
	for _, tx := range f.txs {
		_, found, err := f.ls.ledgerDB().GetTransactionSlotByHash(
			t.Context(), tx.Hash().Bytes(), nil,
		)
		require.NoError(t, err)
		require.False(t, found, "validation persisted a transaction")
	}

	// Returning to the same hash after another publication cannot inherit
	// results from the abandoned snapshot's state or protocol parameters.
	f.ls.publishSnapshotsLocked()
	require.NoError(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(), block.Header(), f.originHash, txs,
	))
	require.Equal(t, 5, calls)
}

func TestLeiosValidationReuseRejectsChangedWitness(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	block, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, f.originHash, false, true,
	)
	require.NoError(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(), block.Header(), f.originHash,
		[][]byte{f.ebTx.Cbor()},
	))
	txID := f.ebTx.Hash()
	f.corruptEndorserWitness()
	require.Equal(t, txID, f.ebTx.Hash())
	require.ErrorIs(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(), block.Header(), f.originHash,
		[][]byte{f.ebTx.Cbor()},
	), ErrInvalidLeiosEndorserBlockTransactions)
}

func TestLeiosValidationReuseBindsRankingPrefix(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	block, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, f.originHash, false, true,
	)
	first := newLeiosValidationReuse(
		block.Header(),
		f.originHash,
		[][]byte{{0x81, 0x01}},
		[][]byte{f.ebTxs[0]},
	)
	second := newLeiosValidationReuse(
		block.Header(),
		f.originHash,
		[][]byte{{0x81, 0x02}},
		[][]byte{f.ebTxs[0]},
	)
	require.NotEqual(t, first.key, second.key)
}

func TestLeiosValidationPrefixCacheBoundsAndGenerations(t *testing.T) {
	t.Parallel()
	var cache leiosValidationPrefixCache
	var first [sha256.Size]byte
	for i := 0; i <= leiosValidationPrefixLimit; i++ {
		key := sha256.Sum256([]byte{byte(i), byte(i >> 8)})
		if i == 0 {
			first = key
		}
		cache.record(10, key, 1)
	}
	require.LessOrEqual(t, len(cache.prefixes), leiosValidationPrefixLimit)
	require.Zero(t, cache.prefix(10, first))
	cache.record(11, first, 2)
	cache.record(10, first, 3)
	require.Equal(t, 2, cache.prefix(11, first))
	require.Zero(t, cache.prefix(10, first))
	cache.record(11, first, 1)
	require.Equal(t, 2, cache.prefix(11, first))
}

func TestLeiosValidationPrefixCacheConcurrentProgress(t *testing.T) {
	t.Parallel()
	var cache leiosValidationPrefixCache
	key := sha256.Sum256([]byte("ordered payload"))
	var wg sync.WaitGroup
	for i := 1; i <= 32; i++ {
		wg.Go(func() {
			cache.record(1, key, i)
			_ = cache.prefix(1, key)
		})
	}
	wg.Wait()
	require.Equal(t, 32, cache.prefix(1, key))
}
