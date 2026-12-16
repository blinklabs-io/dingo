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
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// summary is the distribution of one sample set.
type summary []float64

func (s summary) String() string {
	if len(s) == 0 {
		return "-"
	}
	sorted := slices.Clone(s)
	sort.Float64s(sorted)
	var sum float64
	for _, v := range sorted {
		sum += v
	}
	return fmt.Sprintf(
		"mean %s / p50 %s / p95 %s / max %s (n=%d)",
		num(sum/float64(len(sorted))), num(percentile(sorted, 50)),
		num(percentile(sorted, 95)), num(sorted[len(sorted)-1]), len(sorted),
	)
}

// percentile is the nearest-rank percentile of sorted samples.
func percentile(sorted []float64, p float64) float64 {
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	return sorted[min(max(rank, 1), len(sorted))-1]
}

func num(v float64) string {
	if v == math.Trunc(v) && math.Abs(v) < 1e12 {
		return strconv.FormatFloat(v, 'f', 0, 64)
	}
	return strconv.FormatFloat(v, 'f', 2, 64)
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func attrFloat(s span, key string) (float64, bool) {
	v, err := strconv.ParseFloat(s.attrs[key], 64)
	return v, err == nil && s.attrs[key] != ""
}

// stats is everything the report derives from one run.
type stats struct {
	run *run
	// forgedBy maps a block hash to the node that forged it and when it
	// adopted the block locally.
	forgedBy   map[string]string
	forgedAt   map[string]time.Time
	adoptedAt  map[string]map[string]time.Time // node -> hash -> time
	headerSize map[string]float64              // hash -> bytes
	blockSize  map[string]float64
	rows       map[string]summary
	perNode    map[string]*nodeStats
	headerRecv float64
	bodyRecv   float64
}

type nodeStats struct {
	forged, adopted int
}

func (st *stats) add(key string, v float64) { st.rows[key] = append(st.rows[key], v) }

func collect(r *run) *stats {
	st := &stats{
		run:        r,
		forgedBy:   map[string]string{},
		forgedAt:   map[string]time.Time{},
		adoptedAt:  map[string]map[string]time.Time{},
		headerSize: map[string]float64{},
		blockSize:  map[string]float64{},
		rows:       map[string]summary{},
		perNode:    map[string]*nodeStats{},
	}
	for _, n := range r.nodes {
		st.perNode[n.name] = &nodeStats{}
		st.adoptedAt[n.name] = map[string]time.Time{}
		for _, s := range n.spans["block.forge.self_adopted"] {
			h := s.attrs["block.hash"]
			st.forgedBy[h] = n.name
			st.forgedAt[h] = s.start
			st.perNode[n.name].forged++
		}
		for _, s := range n.spans["block.commit"] {
			if s.attrs["block.outcome"] != "adopted" {
				continue
			}
			h := s.attrs["block.hash"]
			if _, dup := st.adoptedAt[n.name][h]; !dup {
				st.adoptedAt[n.name][h] = s.end
				st.perNode[n.name].adopted++
			}
			st.add("block commit (ms)", ms(s.duration()))
		}
		for _, name := range []string{
			"block.forge", "block.forge.leader_check", "block.forge.pre_build",
			"block.forge.build", "block.forge.sign", "block.forge.validate",
			"block.forge.adopt",
		} {
			for _, s := range n.spans[name] {
				// Leader checks of slots that did not lead say nothing about
				// producing a block.
				if name == "block.forge.leader_check" &&
					s.attrs["forge.leader"] != "true" {
					continue
				}
				st.add(name+" (ms)", ms(s.duration()))
			}
		}
		for _, s := range n.spans["block.header_validated"] {
			st.add("header validation (ms)", ms(s.duration()))
		}
		for _, s := range n.spans["block.apply"] {
			st.add("block apply (ms)", ms(s.duration()))
		}
		for _, s := range n.spans["block.header.decode"] {
			if v, ok := attrFloat(s, "header.size"); ok {
				if _, seen := st.headerSize[s.attrs["block.hash"]]; !seen {
					st.headerSize[s.attrs["block.hash"]] = v
				}
				st.headerRecv += v
			}
		}
		for _, name := range []string{"block.body_received", "block.body.send_call"} {
			for _, s := range n.spans[name] {
				v, ok := attrFloat(s, "block.size")
				if !ok {
					continue
				}
				if _, seen := st.blockSize[s.attrs["block.hash"]]; !seen {
					st.blockSize[s.attrs["block.hash"]] = v
				}
				if name == "block.body_received" {
					st.bodyRecv += v
				}
			}
		}
	}
	for _, v := range st.headerSize {
		st.add("header size (bytes)", v)
	}
	for _, v := range st.blockSize {
		st.add("block size (bytes)", v)
	}
	// Propagation is measured on the host clock shared by all nodes, from
	// the producer adopting its own block to the event on another node.
	for _, n := range r.nodes {
		for _, s := range n.spans["block.header_received"] {
			h := s.attrs["block.hash"]
			if t0, ok := st.forgedAt[h]; ok && st.forgedBy[h] != n.name {
				st.add("header received (ms)", ms(s.start.Sub(t0)))
			}
		}
		for _, s := range n.spans["block.body_received"] {
			h := s.attrs["block.hash"]
			if t0, ok := st.forgedAt[h]; ok && st.forgedBy[h] != n.name {
				st.add("body received (ms)", ms(s.start.Sub(t0)))
			}
		}
		for h, t := range st.adoptedAt[n.name] {
			if t0, ok := st.forgedAt[h]; ok && st.forgedBy[h] != n.name {
				st.add("adopted on another node (ms)", ms(t.Sub(t0)))
			}
		}
	}
	return st
}

func (st *stats) sum(metric string) float64 {
	var total float64
	for _, n := range st.run.nodes {
		total += n.metrics[metric]
	}
	return total
}

func (st *stats) maxMetric(metric string) float64 {
	var m float64
	for _, n := range st.run.nodes {
		m = max(m, n.metrics[metric])
	}
	return m
}

func (st *stats) rollbacks() (sent, applied int) {
	for _, n := range st.run.nodes {
		for _, s := range n.spans["block.rollback.send_call"] {
			if s.attrs["point.slot"] != "0" {
				sent++
			}
		}
		for _, s := range n.spans["ledger.rollback.attempt"] {
			if s.attrs["rollback.committed"] == "true" {
				applied++
			}
		}
	}
	return sent, applied
}

// orphaned counts forged blocks that no node other than the producer adopted.
func (st *stats) orphaned() int {
	count := 0
	for h, producer := range st.forgedBy {
		adopted := false
		for name, set := range st.adoptedAt {
			if _, ok := set[h]; ok && name != producer {
				adopted = true
			}
		}
		if !adopted {
			count++
		}
	}
	return count
}

func (st *stats) leiosSpanRows() map[string]summary {
	out := map[string]summary{}
	for _, n := range st.run.nodes {
		for name, spans := range n.spans {
			if !strings.HasPrefix(name, "leios") {
				continue
			}
			for _, s := range spans {
				out[name] = append(out[name], ms(s.duration()))
			}
		}
	}
	return out
}

type table struct {
	head []string
	rows [][]string
}

func (t *table) add(cells ...string) { t.rows = append(t.rows, cells) }

func (t *table) write(w io.Writer) {
	fmt.Fprintf(w, "| %s |\n", strings.Join(t.head, " | "))
	fmt.Fprintf(w, "|%s\n", strings.Repeat("---|", len(t.head)))
	for _, row := range t.rows {
		fmt.Fprintf(w, "| %s |\n", strings.Join(row, " | "))
	}
	fmt.Fprintln(w)
}

func writeReport(w io.Writer, runs []*run) {
	all := make([]*stats, len(runs))
	head := make([]string, 1, 1+len(runs))
	for i, r := range runs {
		all[i] = collect(r)
		head = append(head, r.label())
	}
	col := func(f func(*stats) string) []string {
		cells := make([]string, len(all))
		for i, st := range all {
			cells[i] = f(st)
		}
		return cells
	}
	section := func(title string, build func(t *table)) {
		fmt.Fprintf(w, "## %s\n\n", title)
		t := &table{head: head}
		build(t)
		t.write(w)
	}
	row := func(t *table, name string, f func(*stats) string) {
		t.add(append([]string{name}, col(f)...)...)
	}
	rowSummary := func(t *table, name, key string) {
		row(t, name, func(st *stats) string { return st.rows[key].String() })
	}

	fmt.Fprintln(w, "# pqnet comparison")
	fmt.Fprintln(w)
	section("Configuration", func(t *table) {
		row(t, "directory", func(st *stats) string { return "`" + st.run.dir + "`" })
		row(t, "post-quantum", func(st *stats) string { return strconv.FormatBool(st.run.meta.PQ) })
		row(t, "Leios", func(st *stats) string { return strconv.FormatBool(st.run.meta.Leios) })
		row(t, "duration (s)", func(st *stats) string { return strconv.Itoa(st.run.meta.Duration) })
		row(t, "dingo commit", func(st *stats) string {
			c := st.run.meta.Commit
			if len(c) > 12 {
				c = c[:12]
			}
			if st.run.meta.Dirty {
				c += " (dirty)"
			}
			return c
		})
		row(t, "go", func(st *stats) string { return st.run.meta.GoVersion })
		row(t, "nproc", func(st *stats) string { return strconv.Itoa(st.run.meta.Nproc) })
		row(t, "loadavg start / end", func(st *stats) string {
			return st.run.meta.LoadAvgStart + " / " + st.run.meta.LoadAvgEnd
		})
	})
	section("Chain", func(t *table) {
		row(t, "blocks forged (all pools)", func(st *stats) string { return strconv.Itoa(len(st.forgedBy)) })
		row(t, "forged blocks no other node adopted", func(st *stats) string { return strconv.Itoa(st.orphaned()) })
		row(t, "rollbacks sent to peers (point slot > 0)", func(st *stats) string {
			sent, _ := st.rollbacks()
			return strconv.Itoa(sent)
		})
		row(t, "rollbacks applied to a ledger", func(st *stats) string {
			_, applied := st.rollbacks()
			return strconv.Itoa(applied)
		})
		row(t, "forks (metric, max over nodes)", func(st *stats) string {
			return num(st.maxMetric("cardano_node_metrics_forks_int"))
		})
		row(t, "slot battle outcomes (metric, sum)", func(st *stats) string {
			return num(st.sum("dingo_forge_slot_battle_outcomes_total"))
		})
	})
	section("Sizes", func(t *table) {
		rowSummary(t, "header size (bytes)", "header size (bytes)")
		rowSummary(t, "block size (bytes)", "block size (bytes)")
		row(t, "header bytes received via chainsync (all nodes)", func(st *stats) string { return num(st.headerRecv) })
		row(t, "block bytes received via blockfetch (all nodes)", func(st *stats) string { return num(st.bodyRecv) })
	})
	section("Latency (ms)", func(t *table) {
		rowSummary(t, "forge, whole `block.forge` span", "block.forge (ms)")
		rowSummary(t, "forge: leader check (leading slots)", "block.forge.leader_check (ms)")
		rowSummary(t, "forge: pre-build", "block.forge.pre_build (ms)")
		rowSummary(t, "forge: build", "block.forge.build (ms)")
		rowSummary(t, "forge: sign", "block.forge.sign (ms)")
		rowSummary(t, "forge: self-validate", "block.forge.validate (ms)")
		rowSummary(t, "forge: adopt", "block.forge.adopt (ms)")
		rowSummary(t, "header validation", "header validation (ms)")
		rowSummary(t, "block apply (ledger validation and apply)", "block apply (ms)")
		rowSummary(t, "block commit", "block commit (ms)")
		rowSummary(t, "propagation: header received, from producer adoption", "header received (ms)")
		rowSummary(t, "propagation: body received, from producer adoption", "body received (ms)")
		rowSummary(t, "propagation: adopted on another node, from producer adoption", "adopted on another node (ms)")
	})

	for _, st := range all {
		fmt.Fprintf(w, "## Per node: %s\n\n", st.run.label())
		t := &table{head: []string{
			"node", "blocks forged", "blocks adopted", "CPU seconds",
			"peak RSS (MiB)", "header validation (ms)", "block apply (ms)",
		}}
		for _, n := range st.run.nodes {
			var hv, ba summary
			for _, s := range n.spans["block.header_validated"] {
				hv = append(hv, ms(s.duration()))
			}
			for _, s := range n.spans["block.apply"] {
				ba = append(ba, ms(s.duration()))
			}
			ns := st.perNode[n.name]
			t.add(
				n.name, strconv.Itoa(ns.forged), strconv.Itoa(ns.adopted),
				num(n.cpuSeconds), num(n.peakRSSKB/1024), hv.String(), ba.String(),
			)
		}
		t.write(w)
	}

	if slices.ContainsFunc(runs, func(r *run) bool { return r.meta.Leios }) {
		section("Leios", func(t *table) {
			for _, m := range []struct{ label, metric string }{
				{"endorser blocks forged", "dingo_metrics_leios_forge_eb_forged_total"},
				{"endorser blocks observed", "dingo_metrics_leios_pipeline_eb_observed_total"},
				{"endorser blocks certified", "dingo_metrics_leios_pipeline_eb_certified_total"},
				{"endorser blocks that reached quorum", "dingo_metrics_leios_eb_quorum_reached_total"},
				{"votes received", "dingo_metrics_leios_votes_received_total"},
				{"votes rejected", "dingo_metrics_leios_votes_rejected_total"},
				{"votes not emitted", "dingo_metrics_leios_votes_not_emitted_total"},
				{"certificates built", "dingo_metrics_leios_certificates_built_total"},
				{"certificates rejected", "dingo_metrics_leios_pipeline_certs_rejected_total"},
				{"endorser block forges failed", "dingo_metrics_leios_forge_eb_failed_total"},
				{"endorser block forges skipped", "dingo_metrics_leios_forge_eb_skipped_total"},
			} {
				row(t, m.label+" (metric, sum over nodes)", func(st *stats) string {
					if !st.run.meta.Leios {
						return "-"
					}
					return num(st.sum(m.metric))
				})
			}
			for _, h := range []struct{ label, metric string }{
				{"vote validation (s)", "dingo_leios_vote_validation_seconds"},
				{"endorser block arrival delay (s)", "dingo_leios_eb_arrival_delay_seconds"},
				{"endorser block wait (s)", "dingo_metrics_leios_eb_wait_seconds"},
			} {
				row(t, h.label+" (metric mean)", func(st *stats) string {
					count := st.sum(h.metric + "_count")
					if !st.run.meta.Leios || count == 0 {
						return "-"
					}
					return fmt.Sprintf("%s over %s", num(st.sum(h.metric+"_sum")/count), num(count))
				})
			}
			names := map[string]bool{}
			for _, st := range all {
				for name := range st.leiosSpanRows() {
					names[name] = true
				}
			}
			for _, name := range slices.Sorted(maps.Keys(names)) {
				row(t, "span `"+name+"` (ms)", func(st *stats) string {
					return st.leiosSpanRows()[name].String()
				})
			}
		})
	}

	fmt.Fprintln(w, "## Warnings and errors by message")
	fmt.Fprintln(w)
	messages := map[string]bool{}
	for _, r := range runs {
		for _, n := range r.nodes {
			for m := range n.logs {
				messages[m] = true
			}
		}
	}
	lt := &table{head: head}
	for _, m := range slices.Sorted(maps.Keys(messages)) {
		row(lt, m, func(st *stats) string {
			total := 0
			for _, n := range st.run.nodes {
				total += n.logs[m]
			}
			return strconv.Itoa(total)
		})
	}
	if len(lt.rows) == 0 {
		fmt.Fprintln(w, "None.")
		fmt.Fprintln(w)
	} else {
		lt.write(w)
	}

	section("Recording validity", func(t *table) {
		row(t, "nodes with a final tracing record", func(st *stats) string {
			ok := 0
			for _, n := range st.run.nodes {
				if n.finalize != nil && n.finalize.attrs["observation.complete"] == "true" &&
					n.finalize.attrs["observation.recording_failures"] == "0" &&
					n.finalize.attrs["observation.export_failures"] == "0" {
					ok++
				}
			}
			return fmt.Sprintf("%d of %d", ok, len(st.run.nodes))
		})
	})

	fmt.Fprint(w, `## Not sourced

- Bytes on the wire: there is no cumulative byte counter for chainsync or
  blockfetch in the metrics, so the byte rows above sum the header and block
  sizes of decoded messages, which excludes protocol framing.
- Forge latency is the duration of the `+"`block.forge`"+` span; the traces carry no
  separate leader-check start before it, so the sub-span rows show the phases.
- Propagation compares wall-clock span times of different processes on one
  host; it is not a network latency.
- CPU seconds are process user plus system time between the first and last
  sample, so a node's startup before the first sample is excluded.
- An endorser block is forged only when the mempool holds transactions, and
  the harness has no transaction source: an idle Leios run reports skipped
  forges (reason `+"`no_transactions`"+`) and no endorser blocks, votes or
  certificates.
- Vote to certificate latency needs a per-endorser-block vote and certificate
  timestamp; it is shown only through the Leios span rows when the traces
  carry such spans.
`)
}
