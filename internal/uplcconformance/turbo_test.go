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

package uplcconformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/plutigo/cek"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/blinklabs-io/plutigo/syn"
	"github.com/fxamacker/cbor/v2"
)

func TestMeasureTurboCaseEvaluatesClosureWithoutMaterializingResult(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	body := "(lam y y)"
	for range 22 {
		body = "[(lam x (lam y [x x])) " + body + "]"
	}
	named, err := syn.Parse("(program 1.0.0 " + body + ")")
	if err != nil {
		t.Fatal(err)
	}
	program, err := syn.NameToDeBruijn(named)
	if err != nil {
		t.Fatal(err)
	}
	flat, err := syn.Encode(program)
	if err != nil {
		t.Fatal(err)
	}
	samples, err := measureTurboCase(turboCase{
		version:       lang.LanguageVersionV2,
		protocolMajor: 8,
	}, flat, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 2 || samples[0].budget != samples[1].budget ||
		samples[0].budget.Cpu <= 0 {
		t.Fatalf("expected identical positive evaluation budgets: %+v", samples)
	}
}

func TestGenerateTurboReportMeasuresFlatPrograms(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	if runtime.GOOS != "linux" {
		t.Skip("UPLC turbo reports are Linux-only")
	}
	root := t.TempDir()
	named, err := syn.Parse(referenceAddInteger)
	if err != nil {
		t.Fatalf("parse source program: %v", err)
	}
	program, err := syn.NameToDeBruijn(named)
	if err != nil {
		t.Fatalf("convert source program: %v", err)
	}
	encoded, err := syn.Encode(program)
	if err != nil {
		t.Fatalf("encode Flat program: %v", err)
	}
	wrapped, err := cbor.Marshal(encoded)
	if err != nil {
		t.Fatalf("wrap Flat program in CBOR: %v", err)
	}
	epochDir := filepath.Join(root, "484")
	if err := os.MkdirAll(epochDir, 0o700); err != nil {
		t.Fatalf("create epoch directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(epochDir, "addInteger-v1.flat"), wrapped, 0o600); err != nil {
		t.Fatalf("write Flat program: %v", err)
	}

	report, err := GenerateTurboReport(
		root,
		2,
		0,
		time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatalf("generate turbo report: %v", err)
	}
	if report.Scenario != "uplc-turbo" {
		t.Fatalf("report scenario = %q, want uplc-turbo", report.Scenario)
	}
	if len(report.Benchmarks) != 1 ||
		report.Benchmarks[0].SizeBytes != len(encoded) {
		t.Fatalf("benchmarks = %+v", report.Benchmarks)
	}
	if report.Benchmarks[0].Bench != "addInteger-v1.flat" {
		t.Fatalf("benchmark ID = %q, want bare corpus filename", report.Benchmarks[0].Bench)
	}
	if report.Benchmarks[0].ProtocolVersion != "8.0" {
		t.Fatalf("protocol version = %q, want 8.0 for epoch 484", report.Benchmarks[0].ProtocolVersion)
	}
	if report.Benchmarks[0].BudgetCPU == nil ||
		report.Benchmarks[0].BudgetMem == nil {
		t.Fatalf("consumed budget is missing: %+v", report.Benchmarks[0])
	}
	// Pin the pre-Chang (protocol 8) variant A costs for this program. The
	// report's published budgets must match the cardano-node reference, and a
	// change to plutigo's default cost model must not silently shift them.
	if *report.Benchmarks[0].BudgetCPU != 321577 ||
		*report.Benchmarks[0].BudgetMem != 602 {
		t.Fatalf(
			"consumed budget = cpu %d mem %d, want cpu 321577 mem 602",
			*report.Benchmarks[0].BudgetCPU,
			*report.Benchmarks[0].BudgetMem,
		)
	}
	reportPath := filepath.Join(t.TempDir(), "report.json")
	if err := WriteTurboReport(reportPath, report); err != nil {
		t.Fatalf("write turbo report: %v", err)
	}
	reportJSON, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read turbo report: %v", err)
	}
	if !json.Valid(reportJSON) {
		t.Fatal("turbo report is not valid JSON")
	}
	reportFields := assertTurboJSONFields(
		t,
		reportJSON,
		"version",
		"scenario",
		"generated_at",
		"implementation",
		"machine",
		"benchmarks",
	)
	var implementation json.RawMessage
	if err := json.Unmarshal(reportFields["implementation"], &implementation); err != nil {
		t.Fatalf("decode implementation: %v", err)
	}
	assertTurboJSONFields(t, implementation, "name")
	var machine json.RawMessage
	if err := json.Unmarshal(reportFields["machine"], &machine); err != nil {
		t.Fatalf("decode machine: %v", err)
	}
	assertTurboJSONFields(t, machine, "os", "architecture", "logical_cores")
	var benchmarks []json.RawMessage
	if err := json.Unmarshal(reportFields["benchmarks"], &benchmarks); err != nil {
		t.Fatalf("decode benchmarks: %v", err)
	}
	if len(benchmarks) != 1 {
		t.Fatalf("benchmarks = %d, want 1", len(benchmarks))
	}
	benchmarkFields := assertTurboJSONFields(
		t,
		benchmarks[0],
		"bench",
		"plutus_version",
		"protocol_version",
		"budget_cpu",
		"budget_mem",
		"cpu_us",
		"mem_bytes",
	)
	for _, field := range []string{"cpu_us", "mem_bytes"} {
		var value float64
		if err := json.Unmarshal(benchmarkFields[field], &value); err != nil {
			t.Fatalf("decode benchmark %s: %v", field, err)
		}
		if value < 0 {
			t.Fatalf("benchmark %s = %v, want non-negative", field, value)
		}
	}
	if bytes.Contains(reportJSON, []byte(`"passed"`)) ||
		bytes.Contains(reportJSON, []byte(`"failed"`)) {
		t.Fatalf(
			"performance report exposes conformance outcomes: %s",
			reportJSON,
		)
	}
}

func assertTurboJSONFields(
	t *testing.T,
	raw json.RawMessage,
	expected ...string,
) map[string]json.RawMessage {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode object: %v", err)
	}
	if len(fields) != len(expected) {
		t.Fatalf("object fields = %v, want exactly %v", fields, expected)
	}
	for _, field := range expected {
		if _, ok := fields[field]; !ok {
			t.Fatalf("object is missing field %q", field)
		}
	}
	return fields
}

func TestMakeTurboBenchmarkSeparatesEvaluationAndFlatTimes(t *testing.T) {
	t.Parallel()
	budget := cek.ExBudget{Cpu: 100, Mem: 20}
	benchmark, err := makeTurboBenchmark(
		turboCase{name: "example-v1.flat", group: "V1", protocolMajor: 8},
		42,
		[]turboSample{
			{
				evaluationDuration: 2 * time.Millisecond,
				flatDuration:       time.Millisecond,
				memBytes:           100,
				budget:             budget,
			},
			{
				evaluationDuration: 6 * time.Millisecond,
				flatDuration:       time.Millisecond,
				memBytes:           200,
				budget:             budget,
			},
		},
	)
	if err != nil {
		t.Fatalf("make turbo benchmark: %v", err)
	}
	if benchmark.CPUUS == nil || *benchmark.CPUUS != 4_000 ||
		benchmark.FlatUS == nil || *benchmark.FlatUS != 1_000 {
		t.Fatalf(
			"cpu/flat times = %v/%v us, want 4000/1000 us",
			benchmark.CPUUS,
			benchmark.FlatUS,
		)
	}
}

func TestTurboProtocolMajorByEpoch(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		epoch int
		want  int
	}{
		{epoch: 0, want: 8},
		{epoch: 506, want: 8},
		{epoch: 507, want: 9},
		{epoch: 536, want: 9},
		{epoch: 537, want: 10},
		{epoch: 643, want: 10},
		{epoch: 644, want: 11},
	} {
		t.Run(strconv.Itoa(test.epoch), func(t *testing.T) {
			t.Parallel()
			if got := protocolMajorForEpoch(test.epoch); got != test.want {
				t.Fatalf("protocol major = %d, want %d", got, test.want)
			}
		})
	}
}

func TestDiscoverTurboCasesUsesProtocolMajorFromFilename(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, name := range []string{
		"510/script-v1.flat",
		"510/script-v2-p6.flat",
	} {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatalf("create program directory: %v", err)
		}
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatalf("write program placeholder: %v", err)
		}
	}

	cases, err := discoverTurboCases(root)
	if err != nil {
		t.Fatalf("discover turbo cases: %v", err)
	}
	if len(cases) != 2 {
		t.Fatalf("discovered %d cases, want 2", len(cases))
	}
	if cases[0].protocolMajor != 9 {
		t.Errorf("legacy filename protocol major = %d, want 9", cases[0].protocolMajor)
	}
	if cases[1].protocolMajor != 6 {
		t.Errorf("explicit filename protocol major = %d, want 6", cases[1].protocolMajor)
	}
}

func TestMakeTurboBenchmarkUsesBestThirtySamples(t *testing.T) {
	t.Parallel()
	budget := cek.ExBudget{Cpu: 100, Mem: 20}
	samples := make([]turboSample, 50)
	for i := range samples {
		duration := time.Duration(i+1) * time.Millisecond
		samples[i] = turboSample{
			evaluationDuration: duration,
			flatDuration:       time.Second - 2*duration,
			budget:             budget,
		}
	}
	benchmark, err := makeTurboBenchmark(
		turboCase{name: "example-v1.flat", group: "V1", protocolMajor: 8},
		42,
		samples,
	)
	if err != nil {
		t.Fatalf("make turbo benchmark: %v", err)
	}
	if benchmark.CPUUS == nil || *benchmark.CPUUS != 15_500 {
		t.Fatalf("cpu time = %v us, want mean of best 30 samples (15500 us)", benchmark.CPUUS)
	}
}

func TestGenerateTurboReportOmitsFailedBenchmarks(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	if runtime.GOOS != "linux" {
		t.Skip("UPLC turbo reports are Linux-only")
	}
	root := t.TempDir()
	epochDir := filepath.Join(root, "484")
	if err := os.MkdirAll(epochDir, 0o700); err != nil {
		t.Fatalf("create epoch directory: %v", err)
	}
	path := filepath.Join(epochDir, "invalid-v1.flat")
	if err := writeTurboTestProgram(path, []byte{0xff, 0xff}); err != nil {
		t.Fatalf("write invalid Flat program: %v", err)
	}
	if err := os.WriteFile(
		filepath.Join(epochDir, "unwrapped-v1.flat"),
		[]byte{0xff},
		0o600,
	); err != nil {
		t.Fatalf("write invalid CBOR wrapper: %v", err)
	}

	report, err := GenerateTurboReport(
		root,
		1,
		0,
		time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC),
	)
	if err == nil {
		t.Fatal("generate turbo report succeeded for an invalid Flat program")
	}
	if len(report.Benchmarks) != 0 {
		t.Fatalf("benchmarks = %d, want failed benchmarks omitted", len(report.Benchmarks))
	}
	if !strings.Contains(err.Error(), "decode Flat program") ||
		!strings.Contains(err.Error(), "decode CBOR byte string") ||
		strings.Contains(err.Error(), root) {
		t.Fatalf("generation error does not preserve safe diagnostics: %v", err)
	}
	reportPath := filepath.Join(t.TempDir(), "report.json")
	if writeErr := WriteTurboReport(reportPath, report); writeErr != nil {
		t.Fatalf("write partial turbo report: %v", writeErr)
	}
	reportJSON, readErr := os.ReadFile(reportPath)
	if readErr != nil {
		t.Fatalf("read partial turbo report: %v", readErr)
	}
	var decoded struct {
		Benchmarks []map[string]json.RawMessage `json:"benchmarks"`
	}
	if unmarshalErr := json.Unmarshal(reportJSON, &decoded); unmarshalErr != nil {
		t.Fatalf("decode partial turbo report: %v", unmarshalErr)
	}
	if len(decoded.Benchmarks) != 0 {
		t.Fatalf("failed benchmark JSON = %s", reportJSON)
	}
}

func TestDiscoverTurboCasesRejectsDuplicateBenchmarkIDs(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, epoch := range []string{"484", "485"} {
		path := filepath.Join(root, epoch, "duplicate-v1.flat")
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatalf("create epoch directory: %v", err)
		}
		if err := os.WriteFile(path, []byte{0x80}, 0o600); err != nil {
			t.Fatalf("write benchmark: %v", err)
		}
	}

	if _, err := discoverTurboCases(root); err == nil ||
		!strings.Contains(err.Error(), "duplicate benchmark ID") {
		t.Fatalf("duplicate benchmark IDs error = %v", err)
	}
}

func writeTurboTestProgram(path string, program []byte) error {
	encoded, err := cbor.Marshal(program)
	if err != nil {
		return err
	}
	return os.WriteFile(path, encoded, 0o600)
}

func TestWriteTurboReportOmitsFailedProgramFromPartialReport(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	if runtime.GOOS != "linux" {
		t.Skip("UPLC turbo reports are Linux-only")
	}
	root := t.TempDir()
	epochDir := filepath.Join(root, "484")
	if err := os.MkdirAll(epochDir, 0o700); err != nil {
		t.Fatalf("create epoch directory: %v", err)
	}
	encoded, err := cbor.Marshal([]byte{0xff, 0xff})
	if err != nil {
		t.Fatalf("encode invalid Flat program: %v", err)
	}
	if err := os.WriteFile(filepath.Join(epochDir, "invalid-v1.flat"), encoded, 0o600); err != nil {
		t.Fatalf("write invalid Flat program: %v", err)
	}

	reportPath := filepath.Join(t.TempDir(), "report.json")
	generateErr := generateTurboReportFile(t, root, reportPath, 1, 0)
	if generateErr == nil {
		t.Fatal("generate report succeeded for an invalid Flat program")
	}
	if !strings.Contains(generateErr.Error(), "benchmark invalid-v1.flat") {
		t.Fatalf("generation error = %v", generateErr)
	}
	reportJSON, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read partial report: %v", err)
	}
	var report struct {
		Scenario   string `json:"scenario"`
		Benchmarks []struct {
			BudgetCPU *int64   `json:"budget_cpu"`
			BudgetMem *int64   `json:"budget_mem"`
			MemBytes  *float64 `json:"mem_bytes"`
			CPUUS     *float64 `json:"cpu_us"`
		} `json:"benchmarks"`
	}
	if err := json.Unmarshal(reportJSON, &report); err != nil {
		t.Fatalf("decode partial report: %v", err)
	}
	if report.Scenario != "uplc-turbo" || len(report.Benchmarks) != 0 {
		t.Fatalf("partial report = %+v", report)
	}
	if strings.Contains(string(reportJSON), root) {
		t.Fatalf("partial report leaks corpus path: %s", reportJSON)
	}
}

// bigSquareBody returns a program body for 3^(2^squarings), an integer of about
// 1.6*2^squarings bits.
func bigSquareBody(squarings int) string {
	body := "(con integer 3)"
	for range squarings {
		body = "[(lam a [(builtin multiplyInteger) a a]) " + body + "]"
	}
	return body
}

func flatForBody(t *testing.T, body string) []byte {
	t.Helper()
	named, err := syn.Parse("(program 1.0.0 " + body + ")")
	if err != nil {
		t.Fatal(err)
	}
	program, err := syn.NameToDeBruijn(named)
	if err != nil {
		t.Fatal(err)
	}
	flat, err := syn.Encode(program)
	if err != nil {
		t.Fatal(err)
	}
	return flat
}

func measureTurboMemory(t *testing.T, body string) []turboSample {
	t.Helper()
	samples, err := measureTurboCase(turboCase{
		version:       lang.LanguageVersionV2,
		protocolMajor: 8,
	}, flatForBody(t, body), 3)
	if err != nil {
		t.Fatal(err)
	}
	return samples
}

func TestMeasureTurboCaseMemoryExcludesTransientGarbage(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	// 3^(2^18) is about 52 KiB; each square allocates ~100 KiB that is dead
	// as soon as equalsInteger returns. 60 of them allocate ~6 MiB in total
	// while the live heap stays near 150 KiB.
	const rounds = 60
	body := "(con bool True)"
	for range rounds {
		body = "[(lam b " + body + ") [(builtin equalsInteger) [(builtin multiplyInteger) x x] (con integer 0)]]"
	}
	body = "[(lam x " + body + ") " + bigSquareBody(18) + "]"
	samples := measureTurboMemory(t, body)
	got := samples[0].memBytes
	if got > 1<<20 {
		t.Fatalf("memory = %d bytes, want live heap (< 1 MiB) not cumulative allocation", got)
	}
}

func TestMeasureTurboCaseMemoryCountsLiveData(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	// Forty products of ~100 KiB are all still referenced by the final sum.
	const kept = 40
	sum := "(con integer 0)"
	for i := range kept {
		sum = "[(builtin addInteger) p" + strconv.Itoa(i) + " " + sum + "]"
	}
	body := sum
	for i := kept - 1; i >= 0; i-- {
		body = "[(lam p" + strconv.Itoa(i) + " " + body + ") [(builtin multiplyInteger) x x]]"
	}
	body = "[(lam x " + body + ") " + bigSquareBody(18) + "]"
	samples := measureTurboMemory(t, body)
	got := samples[0].memBytes
	if got < 3<<20 {
		t.Fatalf("memory = %d bytes, want at least the ~4 MiB kept live", got)
	}
}

// recursionBody returns a program body that sums depth..0 by non-tail
// recursion, so every level keeps its environment and frame in the machine's
// arenas until the recursion unwinds.
func recursionBody(depth int) string {
	return `[ [ (lam f [(lam x [f (lam v [[x x] v])]) (lam x [f (lam v [[x x] v])])])
	(lam rec (lam n (force [[[(force (builtin ifThenElse)) [[(builtin equalsInteger) n] (con integer 0)]]
	(delay (con integer 0))] (delay [[(builtin addInteger) n] [rec [[(builtin subtractInteger) n] (con integer 1)]]])]))) ]
	(con integer ` + strconv.Itoa(depth) + `) ]`
}

func TestMeasureTurboCaseMemoryCountsMachineArenas(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	// Recursion 2000 deep needs about 1.5 MiB of arenas. A machine warmed by
	// the timed samples already holds them, so measuring on it reports
	// nothing.
	samples := measureTurboMemory(t, recursionBody(2000))
	got := samples[0].memBytes
	if got < 512<<10 {
		t.Fatalf("memory = %d bytes, want the arena memory a fresh evaluation needs", got)
	}
}

func TestMeasureTurboPeakHeapIgnoresPooledArenas(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	// The evaluator returns a new machine's env chunks to a process-wide
	// pool when its first run ends, and the next new machine takes them. A
	// measurement that let its machine take chunks pooled by an earlier
	// evaluation would not count about 400 KiB this program needs.
	//
	// A reading can only be inflated by allocation that overlaps a collection
	// cycle, never deflated by it, so each side takes the smallest of several
	// measurements to keep one inflated reading from deciding the comparison.
	const measurements = 12
	tc := turboCase{version: lang.LanguageVersionV2, protocolMajor: 8}
	flat := flatForBody(t, recursionBody(1000))
	program, err := syn.Decode[syn.DeBruijn](flat)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := cek.PrepareDecodedProgram(program, syn.ProgramContext{
		LedgerLanguage: tc.version,
		ProtocolMajor:  uint(tc.protocolMajor),
	})
	if err != nil {
		t.Fatal(err)
	}
	var unpooled, afterPooling uint64
	for i := range measurements {
		peak, err := measureTurboPeakHeap(tc, flat)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 || peak < unpooled {
			unpooled = peak
		}
		machine := newTurboMachine(tc)
		machine.ExBudget = cek.ExBudget{Cpu: math.MaxInt64, Mem: math.MaxInt64}
		if _, err := cek.RunPreparedScriptContext(
			context.Background(),
			machine,
			prepared,
		); err != nil {
			t.Fatal(err)
		}
		peak, err = measureTurboPeakHeap(tc, flat)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 || peak < afterPooling {
			afterPooling = peak
		}
	}
	if afterPooling*10 < unpooled*9 {
		t.Fatalf(
			"memory after an earlier evaluation = %d bytes, want about the %d bytes measured without one",
			afterPooling,
			unpooled,
		)
	}
}

func TestMeasureTurboCaseMemoryCountsEvaluationShorterThanCycle(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	// Recursion 500 deep needs about 340 KiB of arenas and finishes before a
	// collection cycle started during it can complete, so the sampled gauge
	// never moves above the baseline.
	for range 5 {
		samples := measureTurboMemory(t, recursionBody(500))
		if got := samples[0].memBytes; got < 128<<10 {
			t.Fatalf("memory = %d bytes, want the arenas still held after evaluation", got)
		}
	}
}

func TestSmallestTurboPeak(t *testing.T) {
	t.Parallel()
	errMeasure := errors.New("measure failed")
	tests := []struct {
		name    string
		peaks   []uint64
		errAt   int
		want    uint64
		wantErr bool
	}{
		{name: "smallest is not first or last", peaks: []uint64{5, 3, 9}, errAt: -1, want: 3},
		{name: "smallest is last", peaks: []uint64{7, 8, 2}, errAt: -1, want: 2},
		{name: "all equal", peaks: []uint64{4, 4, 4}, errAt: -1, want: 4},
		{name: "zero peak", peaks: []uint64{6, 0, 1}, errAt: -1, want: 0},
		{name: "error stops the runs", peaks: []uint64{5, 3, 9}, errAt: 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			got, err := smallestTurboPeak(len(tt.peaks), func() (uint64, error) {
				i := calls
				calls++
				if i == tt.errAt {
					return 0, errMeasure
				}
				return tt.peaks[i], nil
			})
			if tt.wantErr {
				if !errors.Is(err, errMeasure) {
					t.Fatalf("err = %v, want %v", err, errMeasure)
				}
				if calls != tt.errAt+1 {
					t.Fatalf("measured %d times, want to stop after the error", calls)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("smallest peak = %d, want %d", got, tt.want)
			}
			if calls != len(tt.peaks) {
				t.Fatalf("measured %d times, want %d", calls, len(tt.peaks))
			}
		})
	}
}

func TestMeasureTurboPeakHeapRestoresGCPercentUnderConcurrency(t *testing.T) {
	// Not t.Parallel: measures process-wide heap and changes the GC percent.
	// Overlapping measurements each save the GC percent the other set, so the
	// last to restore leaves the process at 1 unless they are serialized.
	const want = 137
	original := debug.SetGCPercent(want)
	t.Cleanup(func() { debug.SetGCPercent(original) })
	tc := turboCase{version: lang.LanguageVersionV2, protocolMajor: 8}
	flat := flatForBody(t, recursionBody(300))
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			for range 5 {
				if _, err := measureTurboPeakHeap(tc, flat); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := debug.SetGCPercent(want); got != want {
		t.Fatalf("GC percent after concurrent measurements = %d, want %d", got, want)
	}
}
