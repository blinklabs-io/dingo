//go:build linux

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

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// writeSummaryRun is writeRun with a complete trace on every node, plus the
// extra pool1 log lines given.
func writeSummaryRun(t *testing.T, headerSize int, poolLines ...string) *run {
	t.Helper()
	dir := writeRun(t, true, headerSize)
	f, err := os.OpenFile(filepath.Join(dir, "logs", "pool1.out"), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteString(spanJSON(t, "observation.finalize", time.Now(), 0, map[string]any{
		"observation.complete": "true", "observation.recording_failures": "0",
		"observation.export_failures": "0",
	}))
	require.NoError(t, err)
	for _, line := range poolLines {
		_, err = f.WriteString(line + "\n")
		require.NoError(t, err)
	}
	require.NoError(t, f.Close())
	require.NoError(t, os.WriteFile(filepath.Join(dir, "db-sizes.csv"),
		[]byte("pool1,3000000\nrelay,1000000\n"), 0o644))
	r, err := loadRun(dir)
	require.NoError(t, err)
	return r
}

func TestSummaryAveragesValidRunsAndExcludesPartitionedOnes(t *testing.T) {
	t.Parallel()
	partitioned := `{"time":"x","level":"WARN","msg":"` + msgKRejection + `"}`
	groups := []group{{label: "praos", runs: []*run{
		writeSummaryRun(t, 1000),
		writeSummaryRun(t, 3000),
		writeSummaryRun(t, 99000, partitioned),
	}}}
	var out, js bytes.Buffer
	require.NoError(t, writeSummary(&out, groups, &js))
	report := out.String()

	require.Contains(t, report, "praos (2 of 3 runs)")
	// 1000 and 3000 average to 2000; the partitioned run's 99000 is left out.
	requireRow(t, report, "| Header size (B) |", "| 2000 |")
	requireRow(t, report, "| Database size per node at the end (MB) |", "| 2.00 |")
	require.Contains(t, report, "| 1000 – 3000 |")
	require.Contains(t, report, "1 rollbacks rejected for exceeding k (a partition)")

	var parsed map[string][]runResult
	require.NoError(t, json.Unmarshal(js.Bytes(), &parsed))
	require.Len(t, parsed["praos"], 3)
	require.False(t, parsed["praos"][2].Valid)
	require.InDelta(t, 99000, parsed["praos"][2].Metrics["Header size (B)"], 0)
}

func TestSummaryRequiresEveryPoolToReloadRotatedCredentials(t *testing.T) {
	t.Parallel()
	r := writeSummaryRun(t, 1000,
		`{"time":"x","level":"ERROR","msg":"`+msgReloadFail+`"}`)
	r.meta.RotateKESPeriod = 40
	r.rotatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p := problems(collect(r))
	require.Contains(t, p, "pool1: rotated credentials not reloaded")
	require.Contains(t, p, "pool1: issue-1 certificate not on chain")

	ok := writeSummaryRun(t, 1000, `{"time":"x","level":"INFO","msg":"`+msgReloaded+`"}`)
	ok.meta.RotateKESPeriod = 40
	ok.rotatedAt = r.rotatedAt
	ok.nodes[0].metrics["dingo_forge_opcert_counter_onchain"] = 1
	require.Empty(t, problems(collect(ok)))
}

func TestSummaryCountsIncludedTransactionsAndThroughput(t *testing.T) {
	t.Parallel()
	r := writeSummaryRun(t, 1000)
	t0 := time.Now()
	mutations := spanJSON(t, "mempool.mutation", t0, 0, map[string]any{
		"mempool.mutation.cause": "admitted", "mempool.mutation.tx_ids": []string{"t1", "t2", "t3"},
	}) + spanJSON(t, "mempool.mutation", t0.Add(2*time.Second), 0, map[string]any{
		"mempool.mutation.cause": "included", "mempool.mutation.tx_ids": []string{"t1", "t2", "t3"},
	})
	f, err := os.OpenFile(filepath.Join(r.dir, "logs", "relay.out"), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteString(mutations)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, os.WriteFile(filepath.Join(r.dir, "pump.csv"), []byte(
		"unix_time,submitted,accepted,rejected,conn_errors,rej_inputs,rejected_other\n"+
			"100,6,6,0,0,0,0\n"), 0o644))
	r, err = loadRun(r.dir)
	require.NoError(t, err)

	var out bytes.Buffer
	require.NoError(t, writeSummary(&out, []group{{label: "praos", runs: []*run{r}}}, nil))
	report := out.String()
	requireRow(t, report, "| Transactions included |", "| 3.00 |")
	requireRow(t, report, "| Transactions included (%) |", "| 50.0 |")
	// 3 transactions over the fixture's 60-second run.
	requireRow(t, report, "| Included throughput (tx/s) |", "| 0.05 |")
}

func TestThroughputCountsFirstInclusionInTheSecondHalfAndBestMinute(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_000_000, 0)
	st := &stats{
		run:        &run{meta: runMeta{Duration: 600, SystemStart: start.Unix()}},
		includedAt: map[string]time.Time{},
	}
	add := func(id string, at time.Duration) { st.includedAt[id] = start.Add(at) }
	// First half: a burst of 4 within 30 s, which is the best minute.
	for i, at := range []time.Duration{100, 110, 120, 130} {
		add("a"+strconv.Itoa(i), at*time.Second)
	}
	// Second half, from 300 s up to 600 s: 3 transactions, and one after the
	// run that does not count.
	for i, at := range []time.Duration{300, 450, 599, 600} {
		add("b"+strconv.Itoa(i), at*time.Second)
	}

	v, ok := st.secondHalfThroughput()
	require.True(t, ok)
	require.InDelta(t, 3.0/300, v, 1e-9)

	v, ok = st.peakThroughput(time.Minute)
	require.True(t, ok)
	require.InDelta(t, 4.0/60, v, 1e-9)

	st.run.meta.SystemStart = 0
	_, ok = st.secondHalfThroughput()
	require.False(t, ok, "without a start time the halves are unknown")
	_, ok = (&stats{run: st.run, includedAt: map[string]time.Time{}}).peakThroughput(time.Minute)
	require.False(t, ok)
}

func TestLoadRunReadsZstdCompressedNodeLogs(t *testing.T) {
	t.Parallel()
	plain := writeSummaryRun(t, 1000)
	r := writeSummaryRun(t, 1000)
	for _, n := range r.nodes {
		path := filepath.Join(r.dir, "logs", n.name+".out")
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		zw, err := zstd.NewWriter(nil)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path+".zst", zw.EncodeAll(raw, nil), 0o644))
		require.NoError(t, zw.Close())
		require.NoError(t, os.Remove(path))
	}
	r, err := loadRun(r.dir)
	require.NoError(t, err)
	require.Len(t, r.nodes, len(plain.nodes))
	for i, n := range r.nodes {
		require.Equal(t, plain.nodes[i].name, n.name)
		require.Equal(t, len(plain.nodes[i].spans), len(n.spans), n.name)
	}
	require.Empty(t, problems(collect(r)))
}

func TestAuthShareCountsHeadersLargerByTheColdKeyAndSignature(t *testing.T) {
	t.Parallel()
	share, ok := authShare(summary{24000, 24003, 25650, 25650, 24001, 25652, 24000, 25649})
	require.True(t, ok)
	require.InDelta(t, 50, share, 0.001)

	share, ok = authShare(summary{24000, 24001, 24003})
	require.True(t, ok)
	require.Zero(t, share, "every header is the same size: none carries auth")

	_, ok = authShare(nil)
	require.False(t, ok)
}
