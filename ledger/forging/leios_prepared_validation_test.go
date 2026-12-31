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
	"errors"
	"math"
	"testing"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

type serialPartitionTestProvider struct {
	refScriptBytes uint64
}

func (p serialPartitionTestProvider) WithPreparedLeiosSelection(
	ctx context.Context,
	_ []byte,
	_ uint64,
	fn func(
		func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func([]byte) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	var last []byte
	validate := func(
		raw []byte,
		_ map[utxoref.Key]struct{},
		_ map[utxoref.Key]lcommon.Utxo,
	) (lcommon.Transaction, error) {
		tx, err := safedecode.DijkstraBlockTransaction(raw)
		if err == nil {
			last = bytes.Clone(raw)
		}
		return tx, err
	}
	measure := func(
		lcommon.Transaction,
		map[utxoref.Key]struct{},
		map[utxoref.Key]lcommon.Utxo,
	) (uint64, error) {
		return p.refScriptBytes, nil
	}
	admit := func(raw []byte) error {
		if !bytes.Equal(raw, last) {
			return errors.New("admission does not match validation")
		}
		last = nil
		return nil
	}
	if err := fn(validate, measure, admit, func() bool {
		return ctx.Err() == nil
	}); err != nil {
		return nil, err
	}
	return partitionTestReceipt{}, nil
}

type parallelPartitionTestProvider struct {
	refScriptBytes uint64
}

func testDijkstraRankingLimits(
	t *testing.T,
	maxTxSize uint,
	maxRefScriptSize uint32,
) *pparamsLimits {
	t.Helper()
	limits, err := extractPParamsLimits(&dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			MaxTxSize:        maxTxSize,
			MaxBlockBodySize: 1 << 20,
			MaxBlockExUnits: lcommon.ExUnits{
				Memory: math.MaxInt64,
				Steps:  math.MaxInt64,
			},
		},
		MaxRefScriptSizePerBlock: maxRefScriptSize,
	})
	require.NoError(t, err)
	return &limits
}

func (parallelPartitionTestProvider) WithPreparedLeiosSelection(
	context.Context,
	[]byte,
	uint64,
	func(
		func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func([]byte) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	return nil, errors.New("parallel prepared selection was not used")
}

func (p parallelPartitionTestProvider) WithParallelLeiosSelection(
	ctx context.Context,
	_ []byte,
	_ uint64,
	fn func(
		func([]byte) (PreparedLeiosTransaction, error),
		func(PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func(PreparedLeiosTransaction) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	var last PreparedLeiosTransaction
	prepare := func(raw []byte) (PreparedLeiosTransaction, error) {
		tx, err := safedecode.DijkstraBlockTransaction(raw)
		if err != nil {
			return nil, err
		}
		return &partitionTestPreparedTransaction{
			tx:  tx,
			raw: bytes.Clone(raw),
		}, nil
	}
	validate := func(
		prepared PreparedLeiosTransaction,
		_ map[utxoref.Key]struct{},
		_ map[utxoref.Key]lcommon.Utxo,
	) (lcommon.Transaction, error) {
		last = prepared
		return prepared.Transaction(), nil
	}
	measure := func(
		lcommon.Transaction,
		map[utxoref.Key]struct{},
		map[utxoref.Key]lcommon.Utxo,
	) (uint64, error) {
		return p.refScriptBytes, nil
	}
	admit := func(prepared PreparedLeiosTransaction) error {
		if prepared == nil || prepared != last {
			return errors.New("admission does not match validation")
		}
		last = nil
		return nil
	}
	if err := fn(prepare, validate, measure, admit, func() bool {
		return ctx.Err() == nil
	}); err != nil {
		return nil, err
	}
	return partitionTestReceipt{}, nil
}

func TestPreparedLeiosPartitionOffersRankingLimitMissToEndorser(
	t *testing.T,
) {
	t.Parallel()
	tx := leiosCandidateTxs(t, 1)[0]
	for _, tc := range []struct {
		name     string
		provider PreparedLeiosSelectionProvider
	}{
		{"serial", serialPartitionTestProvider{}},
		{"parallel", parallelPartitionTestProvider{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ranking, endorser, _, _, err := selectPreparedLeiosTransactions(
				t.Context(),
				[]MempoolTransaction{tx},
				tc.provider,
				leiosSelectionLimits{ranking: testDijkstraRankingLimits(
					t,
					uint(len(tx.Cbor)-1),
					1<<20,
				)},
				leiosSelectionBasis{},
			)
			require.NoError(t, err)
			require.Empty(t, ranking)
			require.Equal(t, []MempoolTransaction{tx}, endorser)
		})
	}
}

func TestPreparedLeiosBoundedResultCapacity(t *testing.T) {
	t.Parallel()
	txs := preparationCandidates(t, 128)
	for _, tc := range []struct {
		name     string
		provider PreparedLeiosSelectionProvider
	}{
		{"serial", serialPartitionTestProvider{}},
		{"parallel", parallelPartitionTestProvider{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var bodies [][]byte
			ranking, endorser, _, _, err := selectPreparedLeiosTransactions(
				t.Context(),
				txs,
				tc.provider,
				leiosSelectionLimits{caps: leiosEBCaps{maxRefs: 1}},
				leiosSelectionBasis{preparedBodies: &bodies},
			)
			require.NoError(t, err)
			require.Empty(t, ranking)
			require.Len(t, endorser, 1)
			require.Equal(t, 1, cap(endorser))
			require.Len(t, bodies, 1)
			require.Equal(t, 1, cap(bodies))
		})
	}
}

func TestPreparedLeiosPartitionResultIsolation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		provider PreparedLeiosSelectionProvider
	}{
		{"serial", serialPartitionTestProvider{refScriptBytes: 1}},
		{"parallel", parallelPartitionTestProvider{refScriptBytes: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			txs := leiosCandidateTxs(t, 2)
			var rankingBodies, endorserBodies [][]byte
			basis := leiosSelectionBasis{
				rankingBodies:  &rankingBodies,
				preparedBodies: &endorserBodies,
			}
			ranking, endorser, _, _, err := selectPreparedLeiosTransactions(
				t.Context(),
				txs,
				test.provider,
				leiosSelectionLimits{ranking: testDijkstraRankingLimits(
					t, 1<<20, 1,
				)},
				basis,
			)
			require.NoError(t, err)
			require.Equal(t, txs[:1], ranking)
			require.Equal(t, txs[1:], endorser)
			require.Len(t, rankingBodies, 1)
			require.Len(t, endorserBodies, 1)
			wantRanking, err := leiosBlockTransactionCbor(txs[0].Cbor)
			require.NoError(t, err)
			wantEndorser, err := leiosBlockTransactionCbor(txs[1].Cbor)
			require.NoError(t, err)
			require.Equal(t, wantRanking, rankingBodies[0])
			require.Equal(t, wantEndorser, endorserBodies[0])

			ranking = append(ranking, MempoolTransaction{Hash: "other"})
			rankingBodies = append(rankingBodies, []byte("other"))
			require.Equal(t, txs[1], endorser[0])
			require.Equal(t, wantEndorser, endorserBodies[0])

			ranking, endorser, _, _, err = selectPreparedLeiosTransactions(
				t.Context(), nil, test.provider, leiosSelectionLimits{}, basis,
			)
			require.NoError(t, err)
			require.NotNil(t, ranking)
			require.NotNil(t, endorser)
			require.NotNil(t, rankingBodies)
			require.NotNil(t, endorserBodies)
		})
	}
}

func TestPreparedLeiosPartitionEnforcesRankingReferenceScriptBudget(
	t *testing.T,
) {
	t.Parallel()
	tx := leiosCandidateTxs(t, 1)[0]
	for _, tc := range []struct {
		name     string
		provider PreparedLeiosSelectionProvider
	}{
		{"serial", serialPartitionTestProvider{refScriptBytes: 2}},
		{"parallel", parallelPartitionTestProvider{refScriptBytes: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ranking, endorser, _, _, err := selectPreparedLeiosTransactions(
				t.Context(),
				[]MempoolTransaction{tx},
				tc.provider,
				leiosSelectionLimits{ranking: testDijkstraRankingLimits(
					t,
					1<<20,
					1,
				)},
				leiosSelectionBasis{},
			)
			require.NoError(t, err)
			require.Empty(t, ranking)
			require.Equal(t, []MempoolTransaction{tx}, endorser)
		})
	}
}
