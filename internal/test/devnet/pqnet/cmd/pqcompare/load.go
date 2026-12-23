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
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/klauspost/compress/zstd"
)

type runMeta struct {
	PQ    bool `json:"pq"`
	Leios bool `json:"leios"`
	// LeiosVotes is "bls" or "fn-dsa-512"; empty in a run recorded before
	// the vote scheme was.
	LeiosVotes string `json:"leios_votes"`
	// KESScheme is the genesis pqCrypto.kes name of a post-quantum run; empty
	// is Sum6KES-FN-DSA-512, including in a run recorded before it existed.
	KESScheme string `json:"kes_scheme"`
	// OpCertReuse is whether headers use operational certificate reuse.
	OpCertReuse bool `json:"opcert_reuse"`
	// Tachys is "off", "vrf" or "vrf-free"; empty in a run recorded before
	// the consensus was.
	Tachys       string  `json:"tachys"`
	TxRate       float64 `json:"tx_rate"`
	Duration     int     `json:"duration_seconds"`
	Commit       string  `json:"dingo_commit"`
	Dirty        bool    `json:"dingo_tree_dirty"`
	GoVersion    string  `json:"go_version"`
	Nproc        int     `json:"nproc"`
	ClockTicks   int     `json:"clock_ticks_per_second"`
	LoadAvgStart string  `json:"loadavg_start"`
	// RotateKESPeriod is the KES period at which run.sh swapped in each
	// pool's second KES key and certificate; zero when it did not.
	RotateKESPeriod uint64 `json:"rotate_kes_period"`
	SlotsPerKES     uint64 `json:"slots_per_kes_period"`
	SystemStart     int64  `json:"system_start"`
	LoadAvgEnd      string `json:"loadavg_end"`
}

// span holds the fields of one exported trace span the report uses.
type span struct {
	name       string
	start, end time.Time
	attrs      map[string]string
}

func (s span) duration() time.Duration { return s.end.Sub(s.start) }

type node struct {
	name  string
	spans map[string][]span
	// logs counts WARN and ERROR lines by "LEVEL message", with hashes and
	// slot numbers masked so one cause is one row.
	logs map[string]int
	// certsEmbedded counts the certificates this node put into a ranking
	// block it forged.
	certsEmbedded int
	// quorums maps an endorser block's slot to when this node saw its votes
	// reach quorum.
	quorums map[string]time.Time
	// certBytes is the CBOR size of every certificate this node built when
	// its votes reached quorum.
	certBytes []float64
	// finalize is the observation.finalize span, nil when the node did not
	// shut down gracefully.
	finalize *span
	// cpuSeconds and peakRSSKB come from resources.csv.
	cpuSeconds float64
	peakRSSKB  float64
	// metrics holds the last scrape's series, summed over their labels.
	metrics map[string]float64
	// watched counts log lines of any level whose message is in
	// watchedMessages.
	watched map[string]int
	// ebTxs is the transaction count of every endorser block this node
	// applied through a certificate.
	ebTxs []float64
	// dbBytes is the size of the node's database directory after shutdown,
	// from db-sizes.csv; zero when the run did not record it.
	dbBytes float64
}

// watchedMessages are the log lines the summary checks a run's health and
// credential rotation with, whatever their level.
var watchedMessages = map[string]bool{
	"rejecting rollback that exceeds security parameter K":                                  true,
	"chain selection stalled: no selectable peer":                                           true,
	"outbound: inbound from same peer address exists before negotiation completes, waiting": true,
	"block producer credentials reloaded":                                                   true,
	"block producer credential reload failed; keeping the loaded credentials":               true,
}

// ebAppliedMessage is the log line a node writes when a certifying ranking
// block brings an endorser block's transactions into its ledger.
const ebAppliedMessage = "applied Leios endorser block transactions"

type run struct {
	dir   string
	meta  runMeta
	nodes []*node
	// pump is nil when the run had no transaction pump.
	pump *pumpData
	// rotatedAt is when run.sh swapped in the second credentials (the
	// earliest rotation.log entry); zero when it did not.
	rotatedAt time.Time
}

// kesScheme returns the name and signature size of the run's KES scheme.
func (m runMeta) kesScheme() (string, int) {
	switch {
	case !m.PQ:
		return "Sum6KES-Ed25519", kes.CardanoKesSignatureSize
	case m.KESScheme == "sum6-ml-dsa-44":
		return "Sum6KES-ML-DSA-44", kes.Sum6MLDSA44.SignatureSize()
	case m.KESScheme == "hashed-compact-sum6-ml-dsa-44":
		return "HashedCompactSum6KES-ML-DSA-44", kes.HashedCompactSum6MLDSA44.SignatureSize()
	case m.KESScheme == "hashed-compact-sum6-fn-dsa-512":
		return "HashedCompactSum6KES-FN-DSA-512", kes.HashedCompactSum6FNDSA512.SignatureSize()
	default:
		return "Sum6KES-FN-DSA-512", kes.Sum6FNDSA512.SignatureSize()
	}
}

// vrfBytes is the size in bytes of the VRF key, output and proof in a header
// of the run: 32, 64 and 80 classical; a 6148-byte key object, a 128-byte
// output and a 13994-byte proof object post-quantum; zero without a VRF.
func (m runMeta) vrfBytes() int {
	switch {
	case m.Tachys == "vrf-free":
		return 0
	case m.PQ:
		return 6148 + 128 + 13994
	default:
		return 32 + 64 + 80
	}
}

func (r *run) label() string {
	pq := "classical"
	if r.meta.PQ {
		pq = "PQ"
	}
	switch r.meta.Tachys {
	case "vrf":
		pq += " + Tachys"
	case "vrf-free":
		pq += " + Tachys (no VRF)"
	}
	if r.meta.Leios {
		switch r.meta.LeiosVotes {
		case "bls":
			return pq + " + Leios (BLS votes)"
		case "fn-dsa-512":
			return pq + " + Leios (FN-DSA votes)"
		}
		return pq + " + Leios"
	}
	return pq
}

func loadRun(dir string) (*run, error) {
	r := &run{dir: dir}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	data, err := root.ReadFile("run.json")
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &r.meta); err != nil {
		return nil, fmt.Errorf("run.json: %w", err)
	}
	outs, err := fs.Glob(root.FS(), "logs/*.out")
	if err != nil {
		return nil, err
	}
	// run.sh -Z 1 writes each node's stdout through zstd.
	zsts, err := fs.Glob(root.FS(), "logs/*.out.zst")
	if err != nil {
		return nil, err
	}
	outs = append(outs, zsts...)
	if len(outs) == 0 {
		return nil, errors.New("no logs/*.out or logs/*.out.zst files")
	}
	sort.Strings(outs)
	for _, path := range outs {
		name := strings.TrimSuffix(
			strings.TrimSuffix(filepath.Base(path), ".zst"), ".out",
		)
		n, err := loadNode(root, name, path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		n.metrics = lastScrape(root, "metrics/"+name+".prom")
		r.nodes = append(r.nodes, n)
	}
	loadResources(root, "resources.csv", r)
	r.pump = loadPump(root)
	sizes := readNameValues(root, "db-sizes.csv")
	for _, n := range r.nodes {
		n.dbBytes = sizes[n.name]
	}
	if data, err := root.ReadFile("rotation.log"); err == nil {
		for line := range strings.Lines(string(data)) {
			unix, err := strconv.ParseInt(strings.Fields(line + " ")[0], 10, 64)
			if err == nil && (r.rotatedAt.IsZero() || unix < r.rotatedAt.Unix()) {
				r.rotatedAt = time.Unix(unix, 0)
			}
		}
	}
	return r, nil
}

// record is one JSON value of a node's stdout: either a trace span (Name) or
// a slog line (msg).
type record struct {
	Name       string    `json:"Name"`
	StartTime  time.Time `json:"StartTime"`
	EndTime    time.Time `json:"EndTime"`
	Attributes spanAttrs `json:"Attributes"`
	Msg        string    `json:"msg"`
	Level      string    `json:"level"`
	Time       string    `json:"time"`
	Slot       any       `json:"slot"`
	EbTxs      any       `json:"eb_txs"`
	// CertificateBytes is on the quorum log line.
	CertificateBytes any `json:"certificate_bytes"`
}

// quorumMessage is the log line a node writes when an endorser block's votes
// reach the stake quorum, which is the moment its certificate can be built.
const quorumMessage = "leios endorser block reached stake quorum"

// certEmbeddedMessage is the log line a forger writes when it puts an
// endorser block's certificate into the ranking block it is building; the
// metrics only count certificates built, not ones that reached the chain.
const certEmbeddedMessage = "leios endorser block certificate selected for ranking block"

var (
	hashPattern = regexp.MustCompile(`\b[0-9a-f]{64}\b`)
	slotPattern = regexp.MustCompile(`\bslot=[0-9]+\b`)
)

func maskMessage(msg string) string {
	return slotPattern.ReplaceAllString(hashPattern.ReplaceAllString(msg, "<hash>"), "slot=<n>")
}

// keptSpans are the span names the report reads, besides every leios.* one.
var keptSpans = map[string]bool{
	"block.forge": true, "block.forge.self_adopted": true,
	"block.forge.leader_check": true, "block.forge.pre_build": true,
	"block.forge.build": true, "block.forge.sign": true,
	"block.forge.validate": true, "block.forge.adopt": true,
	"block.forge.attempt": true, "block.forge.kes_advance": true,
	"block.header.decode": true, "block.header_received": true,
	"block.header_validated": true, "block.body_received": true,
	"block.body.send_call": true, "block.apply": true, "block.commit": true,
	"block.rollback.send_call": true, "ledger.rollback.attempt": true,
	"observation.finalize": true, "mempool.mutation": true,
}

// spanAttrs reads a span's attribute list in either stdouttrace layout:
// {"Key":k,"Value":{"Type":t,"Value":v}} before 1.48, {k:v} from 1.48.
type spanAttrs map[string]any

func (a *spanAttrs) UnmarshalJSON(data []byte) error {
	var list []map[string]json.RawMessage
	if err := json.Unmarshal(data, &list); err != nil {
		return err
	}
	out := make(spanAttrs, len(list))
	for _, item := range list {
		if rawKey, ok := item["Key"]; ok && len(item) == 2 {
			var key string
			var val struct {
				Value any `json:"Value"`
			}
			if json.Unmarshal(rawKey, &key) == nil &&
				json.Unmarshal(item["Value"], &val) == nil {
				out[key] = val.Value
				continue
			}
		}
		for k, raw := range item {
			var v any
			if err := json.Unmarshal(raw, &v); err != nil {
				return err
			}
			out[k] = v
		}
	}
	*a = out
	return nil
}

func attrString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	default:
		return fmt.Sprint(x)
	}
}

func loadNode(root *os.Root, name, path string) (*node, error) {
	f, err := root.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var in io.Reader = f
	if strings.HasSuffix(path, ".zst") {
		zr, err := zstd.NewReader(f)
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		in = zr
	}
	n := &node{
		name:    name,
		spans:   map[string][]span{},
		logs:    map[string]int{},
		metrics: map[string]float64{},
		quorums: map[string]time.Time{},
		watched: map[string]int{},
	}
	dec := json.NewDecoder(bufio.NewReaderSize(in, 1<<20))
	for {
		var rec record
		if err := dec.Decode(&rec); err != nil {
			if errors.Is(err, io.EOF) {
				return n, nil
			}
			// A node killed mid-write leaves a torn last value; everything
			// before it is still valid.
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return n, nil
			}
			return nil, err
		}
		// A log attribute named "name" also fills Name, but only logs carry
		// a message.
		if rec.Msg != "" || rec.Name == "" {
			if rec.Msg == quorumMessage && rec.Slot != nil {
				slot := attrString(rec.Slot)
				t, err := time.Parse(time.RFC3339Nano, rec.Time)
				if _, dup := n.quorums[slot]; !dup && err == nil {
					n.quorums[slot] = t
				}
				if rec.CertificateBytes != nil {
					if v, err := strconv.ParseFloat(attrString(rec.CertificateBytes), 64); err == nil && v > 0 {
						n.certBytes = append(n.certBytes, v)
					}
				}
			}
			if rec.Msg == certEmbeddedMessage {
				n.certsEmbedded++
			}
			if watchedMessages[rec.Msg] {
				n.watched[rec.Msg]++
			}
			if rec.Msg == ebAppliedMessage && rec.EbTxs != nil {
				if v, err := strconv.ParseFloat(attrString(rec.EbTxs), 64); err == nil {
					n.ebTxs = append(n.ebTxs, v)
				}
			}
			if rec.Level == "WARN" || rec.Level == "ERROR" {
				n.logs[rec.Level+" "+maskMessage(rec.Msg)]++
			}
			continue
		}
		if !keptSpans[rec.Name] && !strings.HasPrefix(rec.Name, "leios") {
			continue
		}
		s := span{
			name: rec.Name, start: rec.StartTime, end: rec.EndTime,
			attrs: make(map[string]string, len(rec.Attributes)),
		}
		for k, v := range rec.Attributes {
			s.attrs[k] = attrString(v)
		}
		if rec.Name == "observation.finalize" {
			n.finalize = &s
			continue
		}
		n.spans[rec.Name] = append(n.spans[rec.Name], s)
	}
}

func loadResources(root *os.Root, path string, r *run) {
	f, err := root.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	ticks := float64(r.meta.ClockTicks)
	if ticks <= 0 {
		ticks = 100
	}
	first := map[string]float64{}
	last := map[string]float64{}
	peak := map[string]float64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		parts := strings.Split(sc.Text(), ",")
		if len(parts) != 4 || parts[0] == "unix_time" {
			continue
		}
		cpu, err1 := strconv.ParseFloat(parts[2], 64)
		rss, err2 := strconv.ParseFloat(parts[3], 64)
		if err1 != nil || err2 != nil {
			continue
		}
		if _, ok := first[parts[1]]; !ok {
			first[parts[1]] = cpu
		}
		last[parts[1]] = cpu
		peak[parts[1]] = max(peak[parts[1]], rss)
	}
	for _, n := range r.nodes {
		n.cpuSeconds = (last[n.name] - first[n.name]) / ticks
		n.peakRSSKB = peak[n.name]
	}
}

// lastScrape parses the final "# scrape" block of a metrics file. Series that
// differ only in labels are summed; histogram buckets are skipped.
func lastScrape(root *os.Root, path string) map[string]float64 {
	out := map[string]float64{}
	f, err := root.Open(path)
	if err != nil {
		return out
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "# scrape") {
			out = map[string]float64{}
			continue
		}
		if line == "" || line[0] == '#' || strings.Contains(line, "_bucket") {
			continue
		}
		name, value, ok := strings.CutLast(line, " ")
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			continue
		}
		if i := strings.IndexByte(name, '{'); i >= 0 {
			name = name[:i]
		}
		out[name] += v
	}
	return out
}

// pumpData is what pqpump recorded.
type pumpData struct {
	// first and last are the unix times of the first and last tally row.
	first, last                int64
	submitted, accepted        float64
	rejected, connErrors       float64
	rejectedBy                 map[string]float64
	txSize, witnessBytes, fees summary
	witnessTotal, sizeTotal    float64
}

// loadPump reads pump.csv and pump-txs.csv; it returns nil without them.
func loadPump(root *os.Root) *pumpData {
	f, err := root.Open("pump.csv")
	if err != nil {
		return nil
	}
	defer f.Close()
	p := &pumpData{rejectedBy: map[string]float64{}}
	var header []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		parts := strings.Split(sc.Text(), ",")
		if header == nil {
			header = parts
			continue
		}
		if len(parts) != len(header) {
			continue
		}
		vals := make([]float64, len(parts))
		for i, v := range parts {
			vals[i], _ = strconv.ParseFloat(v, 64)
		}
		if p.first == 0 {
			p.first = int64(vals[0])
		}
		p.last = int64(vals[0])
		// Rows are cumulative, so the last one holds the totals.
		for i, name := range header {
			switch name {
			case "submitted":
				p.submitted = vals[i]
			case "accepted":
				p.accepted = vals[i]
			case "rejected":
				p.rejected = vals[i]
			case "conn_errors":
				p.connErrors = vals[i]
			default:
				if kind, ok := strings.CutPrefix(name, "rej_"); ok {
					p.rejectedBy[kind] = vals[i]
				}
			}
		}
	}
	txs, err := root.Open("pump-txs.csv")
	if err != nil {
		return p
	}
	defer txs.Close()
	sc = bufio.NewScanner(txs)
	for sc.Scan() {
		parts := strings.Split(sc.Text(), ",")
		if len(parts) != 7 || parts[0] == "unix_ms" || parts[6] != "accepted" {
			continue
		}
		size, err1 := strconv.ParseFloat(parts[3], 64)
		wit, err2 := strconv.ParseFloat(parts[4], 64)
		fee, err3 := strconv.ParseFloat(parts[5], 64)
		if err1 != nil || err2 != nil || err3 != nil {
			continue
		}
		p.txSize = append(p.txSize, size)
		p.witnessBytes = append(p.witnessBytes, wit)
		p.fees = append(p.fees, fee)
		p.sizeTotal += size
		p.witnessTotal += wit
	}
	return p
}

// idList parses a string-slice attribute as attrString renders it.
func idList(v string) []string {
	return strings.Fields(strings.Trim(v, "[]"))
}

// readNameValues reads "name,value" lines; a missing file or a malformed line
// contributes nothing.
func readNameValues(root *os.Root, path string) map[string]float64 {
	out := map[string]float64{}
	data, err := root.ReadFile(path)
	if err != nil {
		return out
	}
	for line := range strings.Lines(string(data)) {
		name, value, ok := strings.Cut(strings.TrimSpace(line), ",")
		if v, err := strconv.ParseFloat(value, 64); ok && err == nil {
			out[name] = v
		}
	}
	return out
}
