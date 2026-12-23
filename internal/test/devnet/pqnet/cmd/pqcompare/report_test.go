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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func spanJSON(
	t *testing.T, name string, start time.Time, dur time.Duration,
	attrs map[string]any,
) string {
	t.Helper()
	var list []map[string]any
	for k, v := range attrs {
		list = append(list, map[string]any{
			"Key": k, "Value": map[string]any{"Type": "STRING", "Value": v},
		})
	}
	data, err := json.MarshalIndent(map[string]any{
		"Name":       name,
		"StartTime":  start.Format(time.RFC3339Nano),
		"EndTime":    start.Add(dur).Format(time.RFC3339Nano),
		"Attributes": list,
	}, "", "\t")
	require.NoError(t, err)
	return string(data) + "\n"
}

func writeRun(t *testing.T, pq bool, headerSize int) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "logs"), 0o755))
	meta, err := json.Marshal(map[string]any{
		"pq": pq, "leios": false, "duration_seconds": 60,
		"clock_ticks_per_second": 100,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "run.json"), meta, 0o644))

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const hash = "aa"
	// A pretty-printed span, an slog line and a second span share one
	// stream, as they do on a node's stdout.
	pool := spanJSON(t, "block.forge", t0.Add(-100*time.Millisecond), 100*time.Millisecond, nil) +
		spanJSON(t, "block.forge.self_adopted", t0, 0, map[string]any{"block.hash": hash}) +
		`{"time":"x","level":"WARN","msg":"slot battle detected","name":"not-a-span"}` + "\n"
	relay := spanJSON(t, "block.header.decode", t0.Add(10*time.Millisecond), time.Millisecond,
		map[string]any{"block.hash": hash, "header.size": headerSize}) +
		spanJSON(t, "block.commit", t0.Add(40*time.Millisecond), 10*time.Millisecond,
			map[string]any{"block.hash": hash, "block.outcome": "adopted"}) +
		spanJSON(t, "observation.finalize", t0.Add(time.Minute), 0, map[string]any{
			"observation.complete": "true", "observation.recording_failures": "0",
			"observation.export_failures": "0",
		})
	require.NoError(t, os.WriteFile(filepath.Join(dir, "logs", "pool1.out"), []byte(pool), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "logs", "relay.out"), []byte(relay), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "resources.csv"),
		[]byte("unix_time,node,cpu_ticks,rss_kb\n1,pool1,100,2048\n2,pool1,350,4096\n"), 0o644))
	return dir
}

func TestReportComparesRunsSideBySide(t *testing.T) {
	t.Parallel()
	pq, err := loadRun(writeRun(t, true, 14000))
	require.NoError(t, err)
	classical, err := loadRun(writeRun(t, false, 800))
	require.NoError(t, err)

	var out bytes.Buffer
	writeReport(&out, []*run{pq, classical})
	report := out.String()

	require.Contains(t, report, "|  | PQ | classical |")
	requireRow(t, report, "| header size (bytes) |",
		"mean 14000 / p50 14000 / p95 14000 / max 14000 (n=1)", "mean 800 / p50 800")
	// Adoption on the relay is 50 ms after the producer adopted the block.
	requireRow(t, report, "| propagation: adopted on another node, from producer adoption |",
		"mean 50 / p50 50 / p95 50 / max 50 (n=1)")
	requireRow(t, report, "| forge, whole `block.forge` span |", "mean 100 / p50 100")
	requireRow(t, report, "| blocks forged (all pools) |", "| 1 | 1 |")
	// The slog line carries a "name" attribute and must stay a log.
	requireRow(t, report, "| WARN slot battle detected |", "| 1 | 1 |")
	requireRow(t, report, "| nodes with a final tracing record |", "1 of 2")
	// 250 ticks at 100 per second.
	require.Contains(t, report, "| pool1 | 1 | 0 | 2.50 | 4 |")
}

func requireRow(t *testing.T, report, prefix string, contains ...string) {
	t.Helper()
	for line := range strings.SplitSeq(report, "\n") {
		if strings.HasPrefix(line, prefix) {
			for _, want := range contains {
				require.Contains(t, line, want)
			}
			return
		}
	}
	require.Failf(t, "row not found", "%q in\n%s", prefix, report)
}

func TestPercentileUsesNearestRank(t *testing.T) {
	t.Parallel()
	sorted := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	require.InDelta(t, 5, percentile(sorted, 50), 0)
	require.InDelta(t, 10, percentile(sorted, 95), 0)
	require.InDelta(t, 1, percentile(sorted, 0), 0)
}

func TestReportTransactions(t *testing.T) {
	t.Parallel()
	dir := writeRun(t, true, 14000)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// The relay admits two transactions, then drops one as included 2 s
	// later and the other 4 s later. Identifiers arrive as the JSON arrays
	// the tracer exports.
	mutations := spanJSON(t, "mempool.mutation", t0, 0, map[string]any{
		"mempool.mutation.cause": "admitted", "mempool.mutation.tx_ids": []string{"t1", "t2"},
	}) + spanJSON(t, "mempool.mutation", t0.Add(2*time.Second), 0, map[string]any{
		"mempool.mutation.cause": "included", "mempool.mutation.tx_ids": []string{"t1"},
	}) + spanJSON(t, "mempool.mutation", t0.Add(4*time.Second), 0, map[string]any{
		"mempool.mutation.cause": "included", "mempool.mutation.tx_ids": []string{"t2"},
	})
	f, err := os.OpenFile(filepath.Join(dir, "logs", "relay.out"), os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, err = f.WriteString(mutations)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pump.csv"), []byte(
		"unix_time,submitted,accepted,rejected,conn_errors,rej_inputs,rej_other\n"+
			"100,5,5,0,0,0,0\n110,50,48,2,0,2,0\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pump-txs.csv"), []byte(
		"unix_ms,node,tx_id,size_bytes,witness_bytes,fee,result\n"+
			"1,relay,t1,4000,3800,300000,accepted\n"+
			"2,relay,t2,2000,1800,200000,accepted\n"+
			"3,relay,t3,2000,1800,200000,rejected_inputs\n"), 0o644))

	r, err := loadRun(dir)
	require.NoError(t, err)
	var out bytes.Buffer
	writeReport(&out, []*run{r})
	report := out.String()

	requireRow(t, report, "| submitted |", "| 50 |")
	requireRow(t, report, "| accepted by a node |", "| 48 |")
	requireRow(t, report, "| rejected |", "2 (inputs 2)")
	requireRow(t, report, "| achieved submit rate (tx/s) |", "| 5 |")
	requireRow(t, report, "| included in a block (unique, seen in a mempool) |", "| 2 |")
	requireRow(t, report, "| mempool to block, same node (ms) |",
		"mean 3000 / p50 2000 / p95 4000 / max 4000 (n=2)")
	requireRow(t, report, "| accepted tx size (bytes) |", "mean 3000 / p50 2000 / p95 4000")
	// 5600 witness bytes of 6000 accepted transaction bytes.
	requireRow(t, report, "| witness share of tx bytes |", "93.3%")
}

func TestReportQuorumLatency(t *testing.T) {
	t.Parallel()
	dir := writeRun(t, true, 14000)
	meta, err := json.Marshal(map[string]any{
		"pq": true, "leios": true, "duration_seconds": 60, "clock_ticks_per_second": 100,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "run.json"), meta, 0o644))
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// Slot 7 is validated first at t0+1s and later at t0+2s elsewhere; the
	// relay's quorum line lands 3 s after the first validation. Slot 8 has a
	// quorum line but no validation span and must not produce a sample.
	pool := spanJSON(t, "leios.vote_validation", t0, time.Second,
		map[string]any{"block.slot": "7"})
	relay := spanJSON(t, "leios.vote_validation", t0, 2*time.Second,
		map[string]any{"block.slot": "7"}) +
		`{"time":"` + t0.Add(4*time.Second).Format(time.RFC3339Nano) +
		`","level":"INFO","msg":"` + quorumMessage + `","slot":7}` + "\n" +
		`{"time":"` + t0.Add(5*time.Second).Format(time.RFC3339Nano) +
		`","level":"INFO","msg":"` + quorumMessage + `","slot":8}` + "\n"
	for name, content := range map[string]string{"pool1.out": pool, "relay.out": relay} {
		f, err := os.OpenFile(filepath.Join(dir, "logs", name), os.O_APPEND|os.O_WRONLY, 0o644)
		require.NoError(t, err)
		_, err = f.WriteString(content)
		require.NoError(t, err)
		require.NoError(t, f.Close())
	}
	r, err := loadRun(dir)
	require.NoError(t, err)
	var out bytes.Buffer
	writeReport(&out, []*run{r})
	requireRow(t, out.String(),
		"| endorser block first validated to stake quorum, per node (ms) |",
		"mean 3000 / p50 3000 / p95 3000 / max 3000 (n=1)")
}

func TestReportCountsEmbeddedCertificatesAndMasksHashes(t *testing.T) {
	t.Parallel()
	dir := writeRun(t, true, 14000)
	meta, err := json.Marshal(map[string]any{
		"pq": true, "leios": true, "duration_seconds": 60, "clock_ticks_per_second": 100,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "run.json"), meta, 0o644))
	hashA := strings.Repeat("a", 64)
	hashB := strings.Repeat("b", 64)
	content := `{"time":"x","level":"INFO","msg":"` + certEmbeddedMessage + `"}` + "\n" +
		`{"time":"x","level":"INFO","msg":"` + certEmbeddedMessage + `"}` + "\n" +
		`{"time":"x","level":"ERROR","msg":"bad tx ` + hashA + ` at slot=5"}` + "\n" +
		`{"time":"x","level":"ERROR","msg":"bad tx ` + hashB + ` at slot=9"}` + "\n"
	f, err := os.OpenFile(filepath.Join(dir, "logs", "pool1.out"), os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, err = f.WriteString(content)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	r, err := loadRun(dir)
	require.NoError(t, err)
	var out bytes.Buffer
	writeReport(&out, []*run{r})
	requireRow(t, out.String(),
		"| certificates put into forged ranking blocks (log, sum over nodes) |", "2")
	requireRow(t, out.String(), "| ERROR bad tx <hash> at slot=<n> |", "2")
}

// writeLeiosVoteRun is a Leios run of the given vote scheme whose nodes
// report the vote and certificate figures the report reads.
func writeLeiosVoteRun(t *testing.T, votes string, certBytes ...int) string {
	t.Helper()
	dir := writeRun(t, true, 14000)
	meta, err := json.Marshal(map[string]any{
		"pq": true, "leios": true, "leios_votes": votes,
		"duration_seconds": 60, "clock_ticks_per_second": 100,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "run.json"), meta, 0o644))
	var lines string
	for i, size := range certBytes {
		lines += `{"time":"x","level":"INFO","msg":"` + quorumMessage +
			`","slot":` + strconv.Itoa(i+1) + `,"certificate_bytes":` +
			strconv.Itoa(size) + `}` + "\n"
	}
	f, err := os.OpenFile(filepath.Join(dir, "logs", "pool1.out"), os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, err = f.WriteString(lines)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "metrics"), 0o755))
	// Two nodes' scrapes; the report sums them.
	prom := "# scrape 1\n" +
		"dingo_metrics_leios_vote_bytes_sum 1400\n" +
		"dingo_metrics_leios_vote_bytes_count 2\n" +
		"dingo_metrics_leios_vote_received_bytes_total 700\n" +
		"dingo_metrics_leios_vote_emitted_bytes_total 700\n" +
		"dingo_leios_votes_sent_bytes_total 2100\n" +
		"dingo_metrics_leios_vote_sign_seconds_sum 0.004\n" +
		"dingo_metrics_leios_vote_sign_seconds_count 2\n" +
		"dingo_metrics_leios_vote_verify_seconds_sum 0.0003\n" +
		"dingo_metrics_leios_vote_verify_seconds_count 3\n" +
		"dingo_metrics_leios_certificate_verify_seconds_sum 0.006\n" +
		"dingo_metrics_leios_certificate_verify_seconds_count 2\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "metrics", "pool1.prom"), []byte(prom), 0o644))
	return dir
}

func TestReportLeiosVoteAndCertificateRows(t *testing.T) {
	t.Parallel()
	fndsa, err := loadRun(writeLeiosVoteRun(t, "fn-dsa-512", 2000, 4000))
	require.NoError(t, err)
	bls, err := loadRun(writeLeiosVoteRun(t, "bls"))
	require.NoError(t, err)
	var out bytes.Buffer
	writeReport(&out, []*run{fndsa, bls})
	report := out.String()

	require.Contains(t, report, "|  | PQ + Leios (FN-DSA votes) | PQ + Leios (BLS votes) |")
	requireRow(t, report, "| vote size (bytes, metric mean) |", "700 over 2")
	requireRow(t, report, "| vote bytes received from peers (metric, sum over nodes) |", "700")
	requireRow(t, report, "| vote bytes emitted locally (metric, sum over nodes) |", "700")
	requireRow(t, report, "| vote bytes sent to peers (metric, sum over nodes) |", "2100")
	requireRow(t, report, "| vote signing (ms, metric mean) |", "2 over 2")
	requireRow(t, report, "| vote verification (ms, metric mean) |", "0.10 over 3")
	requireRow(t, report, "| certificate verification (ms, metric mean) |", "3 over 2")
	requireRow(t, report, "| certificate size (bytes) |",
		"mean 3000 / p50 2000 / p95 4000 / max 4000 (n=2)")
}

func TestSummaryReportsLeiosVoteAndCertificateFigures(t *testing.T) {
	t.Parallel()
	r, err := loadRun(writeLeiosVoteRun(t, "fn-dsa-512", 2000, 4000))
	require.NoError(t, err)
	got := map[string]metric{}
	for _, m := range headline(collect(r)) {
		got[m.name] = m
	}
	for name, want := range map[string]float64{
		"Leios vote size (B)":                 700,
		"Leios certificate size, mean (B)":    3000,
		"Leios certificate size, max (B)":     4000,
		"Leios vote signing (ms)":             2,
		"Leios vote verification (ms)":        0.1,
		"Leios certificate verification (ms)": 3,
	} {
		m, ok := got[name]
		require.True(t, ok, "no %q row", name)
		require.True(t, m.ok, "%q has no value", name)
		require.InDelta(t, want, m.value, 1e-9, name)
	}
}

func writeKESRun(t *testing.T, pq bool, scheme string) string {
	t.Helper()
	dir := writeRun(t, pq, 14000)
	meta, err := json.Marshal(map[string]any{
		"pq": pq, "leios": false, "kes_scheme": scheme,
		"duration_seconds": 60, "clock_ticks_per_second": 100,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "run.json"), meta, 0o644))
	return dir
}

func TestReportShowsTheKESSchemeAndSignatureSize(t *testing.T) {
	t.Parallel()
	var runs []*run
	for _, tc := range []struct {
		pq     bool
		scheme string
	}{
		{false, ""},
		{true, ""},
		{true, "sum6-fn-dsa-512"},
		{true, "hashed-compact-sum6-fn-dsa-512"},
		{true, "sum6-ml-dsa-44"},
		{true, "hashed-compact-sum6-ml-dsa-44"},
	} {
		r, err := loadRun(writeKESRun(t, tc.pq, tc.scheme))
		require.NoError(t, err)
		runs = append(runs, r)
	}
	var out bytes.Buffer
	writeReport(&out, runs)
	report := out.String()
	requireRow(t, report, "| KES scheme |",
		"| Sum6KES-Ed25519 | Sum6KES-FN-DSA-512 | Sum6KES-FN-DSA-512 | HashedCompactSum6KES-FN-DSA-512 | Sum6KES-ML-DSA-44 | HashedCompactSum6KES-ML-DSA-44 |")
	requireRow(t, report, "| KES signature (bytes) |", "| 448 | 2780 | 2780 | 1755 | 5364 | 3924 |")
}

func TestLabelNamesTheConsensus(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		meta runMeta
		want string
	}{
		{runMeta{PQ: true}, "PQ"},
		{runMeta{PQ: false, Tachys: "off"}, "classical"},
		{runMeta{PQ: true, Tachys: "vrf"}, "PQ + Tachys"},
		{runMeta{PQ: false, Tachys: "vrf"}, "classical + Tachys"},
		{runMeta{PQ: true, Tachys: "vrf-free"}, "PQ + Tachys (no VRF)"},
		{runMeta{PQ: false, Tachys: "vrf-free"}, "classical + Tachys (no VRF)"},
	} {
		require.Equal(t, tc.want, (&run{meta: tc.meta}).label())
	}
}

// The VRF key, output and proof of a header: 32, 64 and 80 bytes classical,
// a 6148-byte key object, a 128-byte output and a 13994-byte proof object
// post-quantum, and nothing without a VRF.
func TestVRFBytesInHeader(t *testing.T) {
	t.Parallel()
	require.Equal(t, 176, runMeta{PQ: false}.vrfBytes())
	require.Equal(t, 20270, runMeta{PQ: true}.vrfBytes())
	require.Equal(t, 176, runMeta{PQ: false, Tachys: "vrf"}.vrfBytes())
	require.Equal(t, 20270, runMeta{PQ: true, Tachys: "vrf"}.vrfBytes())
	require.Zero(t, runMeta{PQ: false, Tachys: "vrf-free"}.vrfBytes())
	require.Zero(t, runMeta{PQ: true, Tachys: "vrf-free"}.vrfBytes())
}

func TestReportShowsConsensusAndVRFBytes(t *testing.T) {
	t.Parallel()
	free, err := loadRun(writeRun(t, true, 4000))
	require.NoError(t, err)
	free.meta.Tachys = "vrf-free"
	vrf, err := loadRun(writeRun(t, true, 24800))
	require.NoError(t, err)
	vrf.meta.Tachys = "vrf"

	var out bytes.Buffer
	writeReport(&out, []*run{free, vrf})
	report := out.String()
	require.Contains(t, report, "|  | PQ + Tachys (no VRF) | PQ + Tachys |")
	requireRow(t, report, "| consensus |", "vrf-free", "vrf")
	requireRow(t, report, "| VRF bytes in header (key, output, proof) |", "| 0 | 20270 |")
}

// stdouttrace 1.48 writes each attribute as a one-key object rather than a
// Key/Value pair; a run traced by either exporter must load the same way.
func TestLoadRunReadsSingleKeySpanAttributes(t *testing.T) {
	t.Parallel()
	dir := writeRun(t, false, 800)
	t0 := time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)
	data, err := json.Marshal(map[string]any{
		"Name":      "observation.finalize",
		"StartTime": t0.Format(time.RFC3339Nano),
		"EndTime":   t0.Format(time.RFC3339Nano),
		"Attributes": []map[string]any{
			{"observation.complete": true},
			{"observation.recording_failures": "0"},
			{"observation.export_failures": "0"},
		},
	})
	require.NoError(t, err)
	path := filepath.Join(dir, "logs", "pool1.out")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, err = f.Write(append(data, '\n'))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	r, err := loadRun(dir)
	require.NoError(t, err)
	for _, n := range r.nodes {
		require.Truef(t, traceComplete(n), "%s trace not complete", n.name)
	}
}
