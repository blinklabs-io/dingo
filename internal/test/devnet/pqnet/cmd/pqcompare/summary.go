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
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// group is one scenario's repeated runs, averaged together in the summary.
type group struct {
	label string
	runs  []*run
}

// metric is one headline figure of a run; ok is false when the run has no
// data for it (a Leios figure of a Praos run, say).
type metric struct {
	name  string
	value float64
	ok    bool
}

// runResult is what the summary keeps of one run.
type runResult struct {
	Dir      string             `json:"dir"`
	Valid    bool               `json:"valid"`
	Problems []string           `json:"problems"`
	Metrics  map[string]float64 `json:"metrics"`
	order    []string
}

// waitingLoopLimit is how many 30-second "waiting" lines a run tolerates.
// A connection that registers late logs one or two; a connection whose
// state a stale close tore down logs one every 30 seconds until the run
// ends.
const waitingLoopLimit = 4

const (
	msgKRejection = "rejecting rollback that exceeds security parameter K"
	msgStalled    = "chain selection stalled: no selectable peer"
	msgWaiting    = "outbound: inbound from same peer address exists before negotiation completes, waiting"
	msgReloaded   = "block producer credentials reloaded"
	msgReloadFail = "block producer credential reload failed; keeping the loaded credentials"
)

func mean(s summary) (float64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	var sum float64
	for _, v := range s {
		sum += v
	}
	return sum / float64(len(s)), true
}

func pct(s summary, p float64) (float64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	sorted := slices.Clone(s)
	sort.Float64s(sorted)
	return percentile(sorted, p), true
}

func pools(r *run) []*node {
	var out []*node
	for _, n := range r.nodes {
		if strings.HasPrefix(n.name, "pool") {
			out = append(out, n)
		}
	}
	return out
}

func traceComplete(n *node) bool {
	return n.finalize != nil && n.finalize.attrs["observation.complete"] == "true" &&
		n.finalize.attrs["observation.recording_failures"] == "0" &&
		n.finalize.attrs["observation.export_failures"] == "0"
}

// headline derives a run's figures, in the order the summary prints them.
func headline(st *stats) []metric {
	r := st.run
	var out []metric
	add := func(name string, v float64, ok bool) {
		out = append(out, metric{name, v, ok})
	}
	addSummary := func(name, key string) {
		v, ok := mean(st.rows[key])
		add(name+", mean", v, ok)
		v, ok = pct(st.rows[key], 50)
		add(name+", p50", v, ok)
		v, ok = pct(st.rows[key], 95)
		add(name+", p95", v, ok)
	}

	v, ok := mean(st.rows["header size (bytes)"])
	add("Header size (B)", v, ok)
	if r.meta.OpCertReuse {
		share, ok := authShare(st.rows["header size (bytes)"])
		add("Headers carrying cold auth, inferred from size (%)", share, ok)
	}
	v, ok = mean(st.rows["block size (bytes)"])
	add("Ranking block size, mean (KB)", v/1000, ok)
	if p := r.pump; p != nil {
		v, ok = mean(p.txSize)
		add("Transaction size (B)", v, ok)
		add("Witness share of transaction bytes (%)", 100*p.witnessTotal/p.sizeTotal, p.sizeTotal > 0)
	}
	add("Header bytes via chainsync, all nodes (MB)", st.headerRecv/1e6, true)
	add("Block bytes via blockfetch, all nodes (MB)", st.bodyRecv/1e6, true)
	forged := float64(len(st.forgedBy))
	add("Ranking blocks forged", forged, true)
	add("Forged blocks nobody adopted (%)", 100*float64(st.orphaned())/forged, forged > 0)
	if p := r.pump; p != nil {
		add("Transactions submitted", p.submitted, true)
		add("Transactions included", float64(len(st.confirmed)), true)
		add("Transactions included (%)", 100*float64(len(st.confirmed))/p.submitted, p.submitted > 0)
		add("Included throughput (tx/s)", float64(len(st.confirmed))/float64(r.meta.Duration), r.meta.Duration > 0)
		v, ok = st.secondHalfThroughput()
		add("Included throughput, second half (tx/s)", v, ok)
		v, ok = st.peakThroughput(time.Minute)
		add("Included throughput, best minute (tx/s)", v, ok)
	}
	v, ok = pct(st.rows["mempool to block (ms)"], 50)
	add("Mempool to block, p50 (s)", v/1000, ok)
	addSummary("Forge (ms)", "block.forge (ms)")
	addSummary("Forge: sign (ms)", "block.forge.sign (ms)")
	addSummary("Header validation (ms)", "header validation (ms)")
	addSummary("Block apply (ms)", "block apply (ms)")
	v, ok = pct(st.rows["body received (ms)"], 50)
	add("Body received after producer adoption, p50 (ms)", v, ok)
	v, ok = pct(st.rows["body received (ms)"], 95)
	add("Body received after producer adoption, p95 (ms)", v, ok)
	v, ok = pct(st.rows["adopted on another node (ms)"], 50)
	add("Adopted on another node, p50 (ms)", v, ok)
	v, ok = pct(st.rows["adopted on another node (ms)"], 95)
	add("Adopted on another node, p95 (ms)", v, ok)

	var poolCPU, relayCPU, peak, db float64
	var dbNodes int
	ps := pools(r)
	for _, n := range r.nodes {
		peak = max(peak, n.peakRSSKB/1024)
		if n.dbBytes > 0 {
			db += n.dbBytes
			dbNodes++
		}
		if strings.HasPrefix(n.name, "pool") {
			poolCPU += n.cpuSeconds
		} else {
			relayCPU += n.cpuSeconds
		}
	}
	add("CPU seconds per pool, mean", poolCPU/float64(len(ps)), len(ps) > 0)
	add("CPU seconds, relay", relayCPU, true)
	add("Peak RSS, largest node (MiB)", peak, peak > 0)
	add("Database size per node at the end (MB)", db/float64(max(dbNodes, 1))/1e6, dbNodes > 0)

	if r.meta.Leios {
		add("Endorser blocks forged", st.sum("dingo_metrics_leios_forge_eb_forged_total"), true)
		var largest, applied float64
		for _, n := range r.nodes {
			applied = max(applied, float64(len(n.ebTxs)))
			for _, tx := range n.ebTxs {
				largest = max(largest, tx)
			}
		}
		add("Largest endorser block applied (tx)", largest, applied > 0)
		add("Endorser blocks applied through a certificate", applied, true)
		v, ok = pct(st.rows["endorser block validated to quorum (ms)"], 50)
		add("Validation to quorum, p50 (s)", v/1000, ok)
		histMean := func(name, metric string, scale float64) {
			count := st.sum(metric + "_count")
			add(name, scale*st.sum(metric+"_sum")/count, count > 0)
		}
		histMean("Leios vote size (B)", "dingo_metrics_leios_vote_bytes", 1)
		v, ok = mean(st.rows["certificate size (bytes)"])
		add("Leios certificate size, mean (B)", v, ok)
		var largestCert float64
		for _, size := range st.rows["certificate size (bytes)"] {
			largestCert = max(largestCert, size)
		}
		add("Leios certificate size, max (B)", largestCert, largestCert > 0)
		histMean("Leios vote signing (ms)", "dingo_metrics_leios_vote_sign_seconds", 1000)
		histMean("Leios vote verification (ms)", "dingo_metrics_leios_vote_verify_seconds", 1000)
		histMean("Leios certificate verification (ms)", "dingo_metrics_leios_certificate_verify_seconds", 1000)
		add("Leios vote bytes sent to peers, all nodes (KB)",
			st.sum("dingo_leios_votes_sent_bytes_total")/1000,
			st.hasMetric("dingo_leios_votes_sent_bytes_total"))
		add("Leios vote bytes received from peers, all nodes (KB)",
			st.sum("dingo_metrics_leios_vote_received_bytes_total")/1000,
			st.hasMetric("dingo_metrics_leios_vote_received_bytes_total"))
	}

	if r.meta.RotateKESPeriod > 0 {
		var maxKES, after, afterAdopted float64
		var reloaded, onChain int
		for _, n := range ps {
			for _, s := range n.spans["block.forge.kes_advance"] {
				if v, ok := attrFloat(s, "forge.kes_period"); ok {
					maxKES = max(maxKES, v)
				}
			}
			if n.watched[msgReloaded] > 0 {
				reloaded++
			}
			if n.metrics["dingo_forge_opcert_counter_onchain"] >= 1 {
				onChain++
			}
		}
		for h, t := range st.forgedAt {
			if r.rotatedAt.IsZero() || !t.After(r.rotatedAt) {
				continue
			}
			after++
			for name, set := range st.adoptedAt {
				if _, ok := set[h]; ok && name != st.forgedBy[h] {
					afterAdopted++
					break
				}
			}
		}
		add("Highest KES period forged in", maxKES, true)
		add("Pools that reloaded rotated credentials", float64(reloaded), true)
		add("Pools whose issue-1 certificate is on chain", float64(onChain), true)
		add("Blocks forged after rotation", after, true)
		add("Blocks forged after rotation that another node adopted (%)", 100*afterAdopted/after, after > 0)
	}
	return out
}

// problems lists why a run's figures cannot be trusted; empty means valid.
func problems(st *stats) []string {
	r := st.run
	var out []string
	var waiting, kReject int
	for _, n := range r.nodes {
		if !traceComplete(n) {
			out = append(out, n.name+": incomplete trace")
		}
		waiting += n.watched[msgWaiting]
		kReject += n.watched[msgKRejection]
	}
	if kReject > 0 {
		out = append(out, fmt.Sprintf("%d rollbacks rejected for exceeding k (a partition)", kReject))
	}
	if waiting >= waitingLoopLimit {
		out = append(out, fmt.Sprintf("%d waits on a peer that never registered", waiting))
	}
	if r.meta.TxRate > 0 && (r.pump == nil || r.pump.submitted == 0) {
		out = append(out, "no transactions submitted")
	}
	if r.meta.RotateKESPeriod > 0 {
		ps := pools(r)
		if r.rotatedAt.IsZero() {
			out = append(out, "no rotation recorded")
		}
		for _, n := range ps {
			if n.watched[msgReloadFail] > 0 || n.watched[msgReloaded] == 0 {
				out = append(out, n.name+": rotated credentials not reloaded")
			}
			if n.metrics["dingo_forge_opcert_counter_onchain"] < 1 {
				out = append(out, n.name+": issue-1 certificate not on chain")
			}
			for _, s := range n.spans["block.forge.kes_advance"] {
				if s.attrs["forge.phase.failed"] == "true" {
					out = append(out, n.name+": KES evolution failed")
					break
				}
			}
		}
	}
	return out
}

func result(r *run) runResult {
	st := collect(r)
	res := runResult{Dir: r.dir, Metrics: map[string]float64{}, Problems: problems(st)}
	res.Valid = len(res.Problems) == 0
	for _, m := range headline(st) {
		res.order = append(res.order, m.name)
		if m.ok && !math.IsNaN(m.value) && !math.IsInf(m.value, 0) {
			res.Metrics[m.name] = m.value
		}
	}
	return res
}

// short prints a figure to three significant digits, without exponent.
func short(v float64) string {
	a := math.Abs(v)
	switch {
	case a == 0:
		return "0"
	case a >= 100:
		return strconv.FormatFloat(math.Round(v), 'f', 0, 64)
	case a >= 10:
		return strconv.FormatFloat(v, 'f', 1, 64)
	case a >= 1:
		return strconv.FormatFloat(v, 'f', 2, 64)
	default:
		return strconv.FormatFloat(v, 'g', 3, 64)
	}
}

// writeSummary averages each group's valid runs and reports every run's
// validity. jsonOut, when not nil, receives every run's figures.
func writeSummary(w io.Writer, groups []group, jsonOut io.Writer) error {
	results := make([][]runResult, len(groups))
	var order []string
	seen := map[string]bool{}
	for i, g := range groups {
		for _, r := range g.runs {
			res := result(r)
			results[i] = append(results[i], res)
			for _, name := range res.order {
				if !seen[name] {
					seen[name] = true
					order = append(order, name)
				}
			}
		}
	}

	fmt.Fprintln(w, "# pqnet summary")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "## Runs")
	fmt.Fprintln(w)
	runs := &table{head: []string{"scenario", "directory", "valid", "problems"}}
	for i, g := range groups {
		for _, res := range results[i] {
			p := strings.Join(res.Problems, "; ")
			if p == "" {
				p = "-"
			}
			runs.add(g.label, "`"+res.Dir+"`", strconv.FormatBool(res.Valid), p)
		}
	}
	runs.write(w)

	head := make([]string, 1, 1+len(groups))
	for i, g := range groups {
		valid := 0
		for _, res := range results[i] {
			if res.Valid {
				valid++
			}
		}
		head = append(head, fmt.Sprintf("%s (%d of %d runs)", g.label, valid, len(results[i])))
	}
	means := &table{head: head}
	spread := &table{head: head}
	for _, name := range order {
		mrow, srow := []string{name}, []string{name}
		for i := range groups {
			var vals []float64
			for _, res := range results[i] {
				if v, ok := res.Metrics[name]; ok && res.Valid {
					vals = append(vals, v)
				}
			}
			if len(vals) == 0 {
				mrow, srow = append(mrow, "-"), append(srow, "-")
				continue
			}
			m, _ := mean(vals)
			mrow = append(mrow, short(m))
			srow = append(srow, short(slices.Min(vals))+" – "+short(slices.Max(vals)))
		}
		means.add(mrow...)
		spread.add(srow...)
	}
	fmt.Fprintln(w, "## Mean of the valid runs")
	fmt.Fprintln(w)
	means.write(w)
	fmt.Fprintln(w, "## Range of the valid runs (min – max)")
	fmt.Fprintln(w)
	spread.write(w)

	if jsonOut == nil {
		return nil
	}
	out := map[string][]runResult{}
	for i, g := range groups {
		out[g.label] = results[i]
	}
	enc := json.NewEncoder(jsonOut)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

// authMinBytes is a floor on what cold_auth adds to a header: the
// FN-DSA-512 key and signature objects are about 1.6 KB, and no other header
// field varies by a tenth of that.
const authMinBytes = 1000

// authShare is the share, in percent, of headers that carry cold_auth under
// operational certificate reuse. The trace records a header's size, not its
// contents, so a header counts when it is larger than the smallest by at least
// authMinBytes.
func authShare(sizes summary) (float64, bool) {
	if len(sizes) == 0 {
		return 0, false
	}
	smallest := slices.Min(sizes)
	var with int
	for _, size := range sizes {
		if size-smallest >= authMinBytes {
			with++
		}
	}
	return 100 * float64(with) / float64(len(sizes)), true
}

// secondHalfThroughput is the transactions first included in the second half
// of the run per second of it. The first half carries the pump's start and
// the first epoch, so under a load above capacity the second half is what the
// network sustains.
func (st *stats) secondHalfThroughput() (float64, bool) {
	r := st.run
	if r.meta.Duration <= 0 || r.meta.SystemStart == 0 {
		return 0, false
	}
	half := time.Duration(r.meta.Duration) * time.Second / 2
	from := time.Unix(r.meta.SystemStart, 0).Add(half)
	until := from.Add(half)
	n := 0
	for _, t := range st.includedAt {
		if !t.Before(from) && t.Before(until) {
			n++
		}
	}
	return float64(n) / half.Seconds(), true
}

// peakThroughput is the most transactions first included in any window of
// the given length, per second. Windows start at each inclusion time, so the
// peak does not depend on where a fixed grid happens to fall.
func (st *stats) peakThroughput(window time.Duration) (float64, bool) {
	if len(st.includedAt) == 0 {
		return 0, false
	}
	ts := make([]time.Time, 0, len(st.includedAt))
	for _, t := range st.includedAt {
		ts = append(ts, t)
	}
	slices.SortFunc(ts, time.Time.Compare)
	best, j := 0, 0
	for i := range ts {
		for j < len(ts) && ts[j].Before(ts[i].Add(window)) {
			j++
		}
		best = max(best, j-i)
	}
	return float64(best) / window.Seconds(), true
}
