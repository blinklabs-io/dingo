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

package node

import (
	"cmp"
	"context"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/indexer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// replayBenchChunks is the immutable chunks the replay benchmark loads: the
// whole preview fixture, whose transactions all lie past the first third of
// its blocks.
const replayBenchChunks = 300

var replayBenchTemplate = &storeTemplate{chunks: replayBenchChunks}

// batchProbe counts the IndexBlocks calls, and the blocks in them, of one
// replay.
type batchProbe struct {
	*Backfill
	batches int
	blocks  int
}

func (p *batchProbe) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch indexer.PreparedBlocks,
	blocks []models.Block,
) error {
	p.batches++
	p.blocks += len(blocks)
	return p.Backfill.IndexBlocks(ctx, txn, batch, blocks)
}

// sqlStatements sums the store's statement counter over every class.
func sqlStatements(tb testing.TB, reg *prometheus.Registry) float64 {
	tb.Helper()
	families, err := reg.Gather()
	require.NoError(tb, err)
	var total float64
	for _, f := range families {
		if !strings.HasSuffix(f.GetName(), "sql_operations_total") {
			continue
		}
		for _, m := range f.GetMetric() {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

// statementsByQuery counts the store's statements by operation and query
// name, from the duration histogram's sample counts.
func statementsByQuery(
	tb testing.TB,
	reg *prometheus.Registry,
) map[string]uint64 {
	tb.Helper()
	families, err := reg.Gather()
	require.NoError(tb, err)
	out := make(map[string]uint64)
	for _, f := range families {
		if !strings.HasSuffix(f.GetName(), "sql_query_duration_seconds") {
			continue
		}
		for _, m := range f.GetMetric() {
			var key []string
			for _, l := range m.GetLabel() {
				key = append(key, l.GetValue())
			}
			out[strings.Join(key, " ")] += m.GetHistogram().GetSampleCount()
		}
	}
	return out
}

// logStatementBreakdown logs the statements per batch of each query that
// ran between before and after, largest first.
func logStatementBreakdown(
	tb testing.TB,
	before, after map[string]uint64,
	batches int,
) {
	tb.Helper()
	type row struct {
		key string
		n   uint64
	}
	var rows []row
	for k, v := range after {
		if d := v - before[k]; d > 0 {
			rows = append(rows, row{k, d})
		}
	}
	slices.SortFunc(rows, func(a, b row) int { return cmp.Compare(b.n, a.n) })
	for _, r := range rows {
		tb.Logf("%10.1f/batch %s", float64(r.n)/float64(batches), r.key)
	}
}

// replayStatements replays the loaded preview chain into a fresh IndexerDB
// and returns the statements the writer ran, the batches it committed and
// the blocks it indexed.
func replayStatements(
	tb testing.TB,
	startTimer func(),
	stopTimer func(),
) (statements float64, batches, blocks int) {
	tb.Helper()
	consensus := replayBenchTemplate.openEquivalence(tb)
	reg := prometheus.NewRegistry()
	idx, _ := newMeteredEquivalenceIndexer(tb, consensus, nil, reg)
	store, bf, d := deriveParts(tb, idx)
	probe := &batchProbe{Backfill: bf}
	w := deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), probe, bf, d,
		indexer.DefaultBatchBlocks,
	)
	before := sqlStatements(tb, reg)
	byQuery := statementsByQuery(tb, reg)
	startTimer()
	require.NoError(tb, w.CatchUp(context.Background()))
	stopTimer()
	logStatementBreakdown(tb, byQuery, statementsByQuery(tb, reg), probe.batches)
	return sqlStatements(tb, reg) - before, probe.batches, probe.blocks
}

// iterationTB scopes the cleanups and temporary directories of one
// benchmark iteration, which testing.B would otherwise hold until every
// iteration has run: each replay opens two stores over copies of the chain.
type iterationTB struct {
	testing.TB
	cleanups []func()
}

func (t *iterationTB) Cleanup(f func()) {
	t.cleanups = append(t.cleanups, f)
}

func (t *iterationTB) TempDir() string {
	t.Helper()
	dir, err := os.MkdirTemp("", "dingo-replay-bench-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	return dir
}

// close runs the iteration's cleanups, last registered first.
func (t *iterationTB) close() {
	for _, cleanup := range slices.Backward(t.cleanups) {
		cleanup()
	}
	t.cleanups = nil
}

// BenchmarkIndexerReplay replays the repository's preview blocks into an
// IndexerDB, reporting blocks per second and statements per batch.
func BenchmarkIndexerReplay(b *testing.B) {
	var statements float64
	var batches, blocks int
	for range b.N {
		b.StopTimer()
		iteration := &iterationTB{TB: b}
		s, bt, bl := replayStatements(iteration, b.StartTimer, b.StopTimer)
		iteration.close()
		statements, batches, blocks = s, bt, bl
	}
	b.ReportMetric(float64(blocks)*float64(b.N)/b.Elapsed().Seconds(), "blocks/s")
	b.ReportMetric(statements/float64(batches), "stmts/batch")
}

// TestIndexerReplayResolvesIdentitiesAhead pins that a replay resolves every
// transaction's identity row before applying it, including a batch the
// writer indexes in several calls across epoch boundaries, and writes the
// application rows together.
func TestIndexerReplayResolvesIdentitiesAhead(t *testing.T) {
	t.Parallel()
	consensus := chainStoreTemplate.openEquivalence(t)
	reg := prometheus.NewRegistry()
	idx, _ := newMeteredEquivalenceIndexer(t, consensus, nil, reg)
	w, _ := deriveWriter(t, consensus, idx)
	require.NoError(t, w.CatchUp(context.Background()))
	byQuery := statementsByQuery(t, reg)
	require.Positive(t, byQuery["insert InsertTransactionIdentities indexer"],
		"the replay must resolve identities ahead")
	require.Positive(t,
		byQuery["insert UpsertAppliedTransactionBatch indexer"],
		"the replay must write its application rows together")
	// A stored identity the replay did not resolve for the call applying
	// it is read back.
	require.Zero(t, byQuery["select GetTransactionIdentityID indexer"])
	// The genesis transaction is written once, outside a batch; every
	// other row comes from the batched statements above.
	for _, query := range []string{
		"insert InsertTransactionIdentity indexer",
		"insert InsertAppliedTransaction indexer",
		"insert InsertBlockIdentity indexer",
	} {
		require.LessOrEqual(t, byQuery[query], uint64(1), query)
	}
}
