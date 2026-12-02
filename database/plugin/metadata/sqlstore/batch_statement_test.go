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

package sqlstore

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// TestBatchResolvesEachBlockIdentityOnce pins that a batch resolves a
// block's identity row once, however many of its transactions it applies,
// and that every transaction still refers to that row.
func TestBatchResolvesEachBlockIdentityOnce(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	_, block := witnessTx(t, 1, 1)
	for seed := byte(1); seed <= 4; seed++ {
		tx, _ := witnessTx(t, seed, 1)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, block, uint32(seed), nil, true, true, acc, txn, 0,
		))
	}
	require.NoError(t, store.FlushBatch(acc, txn))
	statements := histogramSampleCount(t, reg, "select", "GetBlockIdentityID") +
		histogramSampleCount(t, reg, "insert", "InsertBlockIdentity")
	require.LessOrEqual(t, statements, uint64(2),
		"one block's identity must be resolved once per batch")
	require.NoError(t, txn.Commit())
	got, err := store.GetTransactionsByBlockHash(block.Hash, nil)
	require.NoError(t, err)
	require.Len(t, got, 4)
}
