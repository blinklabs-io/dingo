// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	testDatasetCommit        = "0123456789abcdef0123456789abcdef01234567"
	testImplementationCommit = "89abcdef0123456789abcdef0123456789abcdef"

	validCredentialHex = "8200581c00000000000000000000000000000000000000000000000000000000"
)

func mustHex(t *testing.T, value string) []byte {
	t.Helper()
	data, err := hex.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func writeCorpusFile(t *testing.T, corpus, name string, data []byte) {
	t.Helper()
	file := filepath.Join(corpus, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// makeCompleteCorpus gives every rule of the era one rejected sample, the
// least a corpus must hold.
func makeCompleteCorpus(t *testing.T, era Era, corpus string) {
	t.Helper()
	writeCorpusFile(t, corpus, "corpus.json", []byte(`{"seed":123}`))
	for _, rule := range era.rules() {
		writeCorpusFile(
			t,
			corpus,
			path.Join(rule, "invalid-zap-1", "complete.input.cbor"),
			[]byte{0xff},
		)
	}
}

func testReport(t *testing.T, era Era, corpus string) Report {
	t.Helper()
	report, err := generateReport(
		era,
		corpus,
		testDatasetCommit,
		testImplementationCommit,
		"",
	)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func requireResult(t *testing.T, report Report, sample string, want Result) {
	t.Helper()
	got, ok := report.Results[sample]
	if !ok {
		t.Fatalf("report has no result for %s", sample)
	}
	if got != want {
		t.Fatalf("result for %s = %q, want %q", sample, got, want)
	}
}

func requireFailure(
	t *testing.T,
	report Report,
	sample, category, message string,
) {
	t.Helper()
	got, ok := report.Results[sample]
	if !ok {
		t.Fatalf("report has no result for %s", sample)
	}
	if !strings.HasPrefix(string(got), category) ||
		!strings.Contains(string(got), message) {
		t.Fatalf(
			"result for %s = %q, want %q failure containing %q",
			sample,
			got,
			category,
			message,
		)
	}
}

func completeCoverageMetadata(era Era) corpusCoverage {
	rules := era.rules()
	coverageRules := make([]corpusCoverageRule, 0, len(rules))
	for _, rule := range rules {
		coverageRules = append(coverageRules, corpusCoverageRule{
			Name:     rule,
			Coverage: corpusCoverageCounts{Fulfilled: 1},
			Obligations: []corpusCoverageObligation{{
				Verdict: "fulfilled",
				Witness: path.Join(rule, "invalid-zap-1", "complete"),
			}},
		})
	}
	return corpusCoverage{Rules: coverageRules, Samples: len(rules)}
}

func writeCoverageMetadata(
	t *testing.T,
	corpus string,
	coverage corpusCoverage,
) {
	t.Helper()
	data, err := json.Marshal(coverage)
	if err != nil {
		t.Fatal(err)
	}
	writeCorpusFile(t, corpus, "coverage.json", data)
}

func TestGenerateReport(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	valid := mustHex(t, validCredentialHex)
	writeCorpusFile(t, corpus, "credential/valid/00001-valid.input.cbor", valid)
	writeCorpusFile(
		t,
		corpus,
		"credential/valid/00001-valid.expected.cbor",
		valid,
	)
	writeCorpusFile(
		t,
		corpus,
		"credential/manual-valid/manual.input.cbor",
		valid,
	)
	writeCorpusFile(
		t,
		corpus,
		"credential/manual-valid/manual.expected.cbor",
		valid,
	)
	writeCorpusFile(
		t,
		corpus,
		"credential/invalid-zap-0/00001-invalid.input.cbor",
		[]byte{0xf6},
	)
	writeCorpusFile(
		t,
		corpus,
		"credential/manual-invalid/manual.input.cbor",
		[]byte{0x80},
	)

	report := testReport(t, EraConway, corpus)

	if want := len(EraConway.rules()) + 4; len(report.Results) != want {
		t.Fatalf("report has %d results, want %d", len(report.Results), want)
	}
	for sample, result := range report.Results {
		if result != "" {
			t.Errorf("result for %s = %q, want a pass", sample, result)
		}
	}
	requireResult(t, report, "credential/valid/00001-valid.input.cbor", "")
	requireResult(t, report, "credential/manual-valid/manual.input.cbor", "")
	requireResult(
		t,
		report,
		"credential/invalid-zap-0/00001-invalid.input.cbor",
		"",
	)
	requireResult(t, report, "credential/manual-invalid/manual.input.cbor", "")
}

func TestGenerateReportFailureCategories(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	valid := mustHex(t, validCredentialHex)
	other := mustHex(
		t,
		"8201581c00000000000000000000000000000000000000000000000000000000",
	)
	writeCorpusFile(t, corpus, "credential/valid/accepted.input.cbor", valid)
	writeCorpusFile(t, corpus, "credential/valid/accepted.expected.cbor", other)
	writeCorpusFile(
		t,
		corpus,
		"credential/valid/rejected.input.cbor",
		[]byte{0x80},
	)
	writeCorpusFile(t, corpus, "credential/valid/rejected.expected.cbor", valid)
	for _, category := range []string{"invalid-zap-0", "invalid-zap-2", "invalid-zap-3", "manual-invalid"} {
		writeCorpusFile(
			t,
			corpus,
			path.Join("credential", category, "accepted.input.cbor"),
			valid,
		)
	}

	report := testReport(t, EraConway, corpus)

	requireFailure(
		t,
		report,
		"credential/valid/accepted.input.cbor",
		"encode: ",
		"differs from the expected output",
	)
	requireFailure(
		t,
		report,
		"credential/valid/rejected.input.cbor",
		"decode: ",
		"",
	)
	for _, category := range []string{"invalid-zap-0", "invalid-zap-2", "invalid-zap-3", "manual-invalid"} {
		requireFailure(
			t,
			report,
			path.Join("credential", category, "accepted.input.cbor"),
			"decode: ",
			"succeeded when expected to fail",
		)
	}
}

func TestGenerateReportAcceptsByteExactRules(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	valid := mustHex(t, validCredentialHex)
	writeCorpusFile(t, corpus, "native-script/valid/valid.input.cbor", valid)
	writeCorpusFile(t, corpus, "native-script/valid/valid.expected.cbor", valid)

	report := testReport(t, EraConway, corpus)

	requireResult(t, report, "native-script/valid/valid.input.cbor", "")
}

func TestGenerateReportComparesByteExactReferenceWithoutNormalization(
	t *testing.T,
) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	input := append([]byte{0x9f, 0x00, 0x58, 0x1c}, make([]byte, 28)...)
	input = append(input, 0xff)
	expected := append([]byte{0x82, 0x00, 0x58, 0x1c}, make([]byte, 28)...)
	writeCorpusFile(t, corpus, "native-script/valid/valid.input.cbor", input)
	writeCorpusFile(
		t,
		corpus,
		"native-script/valid/valid.expected.cbor",
		expected,
	)

	report := testReport(t, EraConway, corpus)

	requireFailure(
		t,
		report,
		"native-script/valid/valid.input.cbor",
		"encode: ",
		"differs from the expected output",
	)
}

func TestGenerateReportAcceptsMatchingRawByteExactReference(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	input := append([]byte{0x9f, 0x00, 0x58, 0x1c}, make([]byte, 28)...)
	input = append(input, 0xff)
	writeCorpusFile(t, corpus, "native-script/valid/valid.input.cbor", input)
	writeCorpusFile(t, corpus, "native-script/valid/valid.expected.cbor", input)

	report := testReport(t, EraConway, corpus)

	requireResult(t, report, "native-script/valid/valid.input.cbor", "")
}

func TestGenerateReportNormalizesNonByteExactReference(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	canonical := append([]byte{0x82, 0x00, 0x58, 0x1c}, make([]byte, 28)...)
	indefinite := append([]byte{0x9f, 0x00, 0x58, 0x1c}, make([]byte, 28)...)
	indefinite = append(indefinite, 0xff)
	writeCorpusFile(t, corpus, "credential/valid/valid.input.cbor", canonical)
	writeCorpusFile(
		t,
		corpus,
		"credential/valid/valid.expected.cbor",
		indefinite,
	)

	report := testReport(t, EraConway, corpus)

	requireResult(t, report, "credential/valid/valid.input.cbor", "")
}

func TestGenerateReportComparesReducedRationals(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	// 2/4 as written, 1/2 as the ledger re-encodes it.
	writeCorpusFile(
		t,
		corpus,
		"unit-interval/valid/valid.input.cbor",
		mustHex(t, "d81e820204"),
	)
	writeCorpusFile(
		t,
		corpus,
		"unit-interval/valid/valid.expected.cbor",
		mustHex(t, "d81e820102"),
	)

	report := testReport(t, EraConway, corpus)

	requireResult(t, report, "unit-interval/valid/valid.input.cbor", "")
}

func TestGenerateReportRejectsIncompleteCorpusInventory(t *testing.T) {
	t.Parallel()
	for _, mutation := range []string{"missing sample", "altered sample"} {
		t.Run(mutation, func(t *testing.T) {
			t.Parallel()
			corpus := filepath.Join(t.TempDir(), "conway")
			makeCompleteCorpus(t, EraConway, corpus)
			expectedInventory, err := corpusInventorySHA256(os.DirFS(corpus))
			if err != nil {
				t.Fatal(err)
			}
			samplePath := filepath.Join(
				corpus,
				"credential",
				"invalid-zap-1",
				"complete.input.cbor",
			)
			if mutation == "missing sample" {
				err = os.Remove(samplePath)
			} else {
				err = os.WriteFile(samplePath, []byte{0x01}, 0o644)
			}
			if err != nil {
				t.Fatal(err)
			}
			_, err = generateReport(
				EraConway,
				corpus,
				testDatasetCommit,
				testImplementationCommit,
				expectedInventory,
			)
			if err == nil ||
				!strings.Contains(err.Error(), "inventory mismatch") {
				t.Fatalf(
					"generateReport error = %v, want inventory mismatch",
					err,
				)
			}
		})
	}
}

func TestPortableRuleName(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]string{
		"%constr<plutus_data>":       "constr-plutus-data",
		"%multiasset<positive_coin>": "multiasset-positive-coin",
		"addr_keyhash":               "addr-keyhash",
		"hash28":                     "hash28",
	} {
		if got := portableRuleName(name); got != want {
			t.Errorf("portableRuleName(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestGenerateReportMapsCoverageRuleNames(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	coverage := completeCoverageMetadata(EraConway)
	for index := range coverage.Rules {
		switch coverage.Rules[index].Name {
		case "constr-plutus-data":
			coverage.Rules[index].Name = "%constr<plutus_data>"
		case "multiasset-positive-coin":
			coverage.Rules[index].Name = "%multiasset<positive_coin>"
		default:
			coverage.Rules[index].Name = strings.ReplaceAll(
				coverage.Rules[index].Name,
				"-",
				"_",
			)
		}
	}
	writeCoverageMetadata(t, corpus, coverage)

	testReport(t, EraConway, corpus)
}

func TestGenerateReportRejectsMalformedCoverageMetadata(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	writeCorpusFile(t, corpus, "coverage.json", []byte(`{"rules":`))
	if _, err := generateReport(
		EraConway, corpus, testDatasetCommit, testImplementationCommit, "",
	); err == nil || !strings.Contains(err.Error(), "decode corpus coverage metadata") {
		t.Fatalf(
			"generateReport error = %v, want malformed coverage metadata",
			err,
		)
	}
}

func TestGenerateReportRejectsUnknownCoverageWitness(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	coverage := completeCoverageMetadata(EraConway)
	coverage.Rules[0].Obligations[0].Witness = coverage.Rules[0].Name + "/valid/missing"
	writeCoverageMetadata(t, corpus, coverage)
	if _, err := generateReport(
		EraConway, corpus, testDatasetCommit, testImplementationCommit, "",
	); err == nil || !strings.Contains(err.Error(), "references unknown witness") {
		t.Fatalf(
			"generateReport error = %v, want unknown coverage witness",
			err,
		)
	}
}

func TestGenerateReportRejectsOrphanExpectedOutput(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	valid := mustHex(t, validCredentialHex)
	writeCorpusFile(t, corpus, "credential/valid/paired.input.cbor", valid)
	writeCorpusFile(t, corpus, "credential/valid/paired.expected.cbor", valid)
	writeCorpusFile(t, corpus, "credential/valid/orphan.expected.cbor", valid)
	_, err := generateReport(
		EraConway,
		corpus,
		testDatasetCommit,
		testImplementationCommit,
		"",
	)
	if err == nil || !strings.Contains(err.Error(), "orphan.expected.cbor") {
		t.Fatalf(
			"generateReport error = %v, want orphan expected output error",
			err,
		)
	}
}

func TestGenerateReportRejectsUnknownLayout(t *testing.T) {
	t.Parallel()
	for name, sample := range map[string]string{
		"unknown rule":      "unknown-rule/invalid-zap-1/input.input.cbor",
		"underscored rule":  "addr_keyhash/invalid-zap-1/input.input.cbor",
		"nested invalid":    "credential/invalid/zap-1/input.input.cbor",
		"unknown category":  "credential/invalid-zap-4/input.input.cbor",
		"legacy sample":     "credential/invalid-zap-1/input.cbor",
		"expected rejected": "credential/invalid-zap-1/input.expected.cbor",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			corpus := filepath.Join(t.TempDir(), "conway")
			makeCompleteCorpus(t, EraConway, corpus)
			writeCorpusFile(t, corpus, sample, []byte{0xff})
			if _, err := generateReport(
				EraConway, corpus, testDatasetCommit, testImplementationCommit, "",
			); err == nil {
				t.Fatalf("generateReport accepted %s", sample)
			}
		})
	}
}

func TestGenerateReportRejectsEmptyRule(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	if err := os.Remove(filepath.Join(corpus, "credential", "invalid-zap-1", "complete.input.cbor")); err != nil {
		t.Fatal(err)
	}
	_, err := generateReport(
		EraConway,
		corpus,
		testDatasetCommit,
		testImplementationCommit,
		"",
	)
	if err == nil ||
		!strings.Contains(err.Error(), "contains no CBOR samples") {
		t.Fatalf("generateReport error = %v, want empty rule directory", err)
	}
}

func TestGenerateReportRejectsSampleSymlink(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	corpus := filepath.Join(root, "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	valid := mustHex(t, validCredentialHex)
	outside := filepath.Join(root, "outside.cbor")
	if err := os.WriteFile(outside, valid, 0o644); err != nil {
		t.Fatal(err)
	}
	validDir := filepath.Join(corpus, "credential", "valid")
	if err := os.MkdirAll(validDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(validDir, "escape.input.cbor")); err != nil {
		t.Fatal(err)
	}
	writeCorpusFile(t, corpus, "credential/valid/escape.expected.cbor", valid)

	report := testReport(t, EraConway, corpus)

	requireFailure(
		t,
		report,
		"credential/valid/escape.input.cbor",
		"decode: ",
		"cannot read sample",
	)
}

func TestGenerateReportRejectsOversizedSample(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	writeCorpusFile(t, corpus, "credential/valid/oversized.input.cbor", nil)
	if err := os.Truncate(
		filepath.Join(corpus, "credential", "valid", "oversized.input.cbor"),
		maxSampleBytes+1,
	); err != nil {
		t.Fatal(err)
	}
	writeCorpusFile(
		t,
		corpus,
		"credential/valid/oversized.expected.cbor",
		[]byte{0xf6},
	)

	report := testReport(t, EraConway, corpus)

	requireFailure(
		t,
		report,
		"credential/valid/oversized.input.cbor",
		"decode: ",
		"sample limit",
	)
}

func TestGenerateReportRejectsInvalidCommits(t *testing.T) {
	t.Parallel()
	for name, commits := range map[string][2]string{
		"branch dataset":         {"main", testImplementationCommit},
		"uppercase dataset":      {strings.ToUpper(testDatasetCommit), testImplementationCommit},
		"short implementation":   {testDatasetCommit, "89abcde"},
		"missing implementation": {testDatasetCommit, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := GenerateReport(
				EraConway,
				t.TempDir(),
				commits[0],
				commits[1],
			)
			if err == nil || !strings.Contains(err.Error(), "full commit SHA") {
				t.Fatalf(
					"GenerateReport error = %v, want full commit SHA error",
					err,
				)
			}
		})
	}
}

func TestGenerateReportRequiresRecordedCorpusInventory(t *testing.T) {
	t.Parallel()
	_, err := GenerateReport(
		EraConway,
		t.TempDir(),
		testDatasetCommit,
		testImplementationCommit,
	)
	if err == nil ||
		!strings.Contains(err.Error(), "no corpus inventory is recorded") {
		t.Fatalf(
			"GenerateReport error = %v, want missing corpus inventory error",
			err,
		)
	}
}

func TestReportJSONFollowsVersionTwoSchema(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	writeCorpusFile(
		t,
		corpus,
		"credential/invalid-zap-1/accepted.input.cbor",
		mustHex(t, validCredentialHex),
	)
	before := time.Now().UnixMilli()
	report := testReport(t, EraConway, corpus)
	after := time.Now().UnixMilli()

	output := filepath.Join(t.TempDir(), "report.json")
	if err := WriteReport(output, report); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 6 {
		t.Fatalf("report has %d fields, want 6: %s", len(fields), data)
	}
	var version, protocol, datasetCommit, implementationCommit string
	var generatedAt int64
	for field, target := range map[string]any{
		"version":               &version,
		"protocol_version":      &protocol,
		"dataset_commit":        &datasetCommit,
		"implementation_commit": &implementationCommit,
		"generated_at":          &generatedAt,
	} {
		raw, ok := fields[field]
		if !ok {
			t.Fatalf("report has no %s field", field)
		}
		if err := json.Unmarshal(raw, target); err != nil {
			t.Fatalf("%s: %v", field, err)
		}
	}
	if version != "2" || protocol != "11.0" ||
		datasetCommit != testDatasetCommit || implementationCommit != testImplementationCommit {
		t.Fatalf("report header = %s", data)
	}
	if generatedAt < before || generatedAt > after {
		t.Fatalf(
			"generated_at = %d, want milliseconds within [%d, %d]",
			generatedAt,
			before,
			after,
		)
	}
	var results map[string]any
	if err := json.Unmarshal(fields["results"], &results); err != nil {
		t.Fatal(err)
	}
	if got := results["credential/invalid-zap-1/complete.input.cbor"]; got != true {
		t.Fatalf("passing sample = %v, want true", got)
	}
	got, _ := results["credential/invalid-zap-1/accepted.input.cbor"].(string)
	if got != "decode: succeeded when expected to fail" {
		t.Fatalf(
			"failing sample = %v, want its decode message",
			results["credential/invalid-zap-1/accepted.input.cbor"],
		)
	}
}

func TestGenerateReportDijkstra(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "dijkstra")
	makeCompleteCorpus(t, EraDijkstra, corpus)
	chunked := append([]byte{0x5f, 0x58, 0x1c}, make([]byte, 28)...)
	chunked = append(chunked, 0xff)
	canonical := append([]byte{0x58, 0x1c}, make([]byte, 28)...)
	writeCorpusFile(t, corpus, "hash28/valid/chunked.input.cbor", chunked)
	writeCorpusFile(t, corpus, "hash28/valid/chunked.expected.cbor", canonical)

	report := testReport(t, EraDijkstra, corpus)

	if report.ProtocolVersion != "12.0" {
		t.Fatalf("protocol version = %q, want 12.0", report.ProtocolVersion)
	}
	// The reference decodes a byte string in definite-length form only,
	// from protocol version 12 as before it.
	requireFailure(
		t,
		report,
		"hash28/valid/chunked.input.cbor",
		"decode: ",
		"indefinite-length",
	)
	if _, ok := report.Results["block-body/invalid-zap-1/complete.input.cbor"]; !ok {
		t.Fatal("report omits a Dijkstra rule")
	}

	conwayCorpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, conwayCorpus)
	writeCorpusFile(t, conwayCorpus, "hash28/valid/chunked.input.cbor", chunked)
	writeCorpusFile(
		t,
		conwayCorpus,
		"hash28/valid/chunked.expected.cbor",
		canonical,
	)
	requireFailure(
		t,
		testReport(t, EraConway, conwayCorpus),
		"hash28/valid/chunked.input.cbor",
		"decode: ",
		"indefinite-length",
	)
}

func TestGenerateReportRejectsOtherEraRule(t *testing.T) {
	t.Parallel()
	corpus := filepath.Join(t.TempDir(), "conway")
	makeCompleteCorpus(t, EraConway, corpus)
	writeCorpusFile(
		t,
		corpus,
		"block-body/invalid-zap-1/input.input.cbor",
		[]byte{0xff},
	)
	if _, err := generateReport(
		EraConway, corpus, testDatasetCommit, testImplementationCommit, "",
	); err == nil || !strings.Contains(err.Error(), "unknown conway rule directory") {
		t.Fatalf("generateReport error = %v, want unknown rule directory", err)
	}
}

func TestReencodeAcceptsIndefiniteCostModelMap(t *testing.T) {
	t.Parallel()
	if _, err := reencode(EraConway, "cost-models", []byte{0xbf, 0x03, 0x80, 0xff}); err != nil {
		t.Fatalf("reencode indefinite-length cost-model map: %v", err)
	}
}

func TestReencodeAcceptsIndefiniteBoundedBytes(t *testing.T) {
	t.Parallel()
	if _, err := reencode(EraConway, "bounded-bytes", []byte{0x5f, 0x41, 'a', 0xff}); err != nil {
		t.Fatalf("rejected an indefinite bounded byte string: %v", err)
	}
	if _, err := reencode(EraConway, "asset-name", []byte{0x5f, 0x41, 'a', 0xff}); err == nil {
		t.Fatal("accepted an indefinite byte string for an asset name")
	}
}

func TestValidateConwayCostModelLanguageIDs(t *testing.T) {
	t.Parallel()
	for _, language := range []uint{0, 1, 2, 3, 255} {
		if err := validateConwayCostModelLanguageIDs(map[uint][]int64{language: {}}); err != nil {
			t.Errorf("language ID %d: %v", language, err)
		}
	}
	if err := validateConwayCostModelLanguageIDs(map[uint][]int64{256: {}}); err == nil {
		t.Error("language ID 256 was accepted, want uint8 range enforcement")
	}
	if _, err := reencode(EraConway, "cost-models", []byte{0xa1, 0x00, 0xf6}); err == nil {
		t.Error("cost model with a null parameter list was accepted")
	}
}

// A rule the decoder has no case for must fail its samples: rejecting an
// invalid sample because the rule is unknown is not a decoder verdict.
func TestEvaluateSampleFailsRulesWithoutADecoder(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(
		filepath.Join(dir, "sample.cbor"),
		[]byte{0x00},
		0o600,
	); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	for _, exp := range []expectation{mustDecode, mustReject} {
		result := evaluateSample(EraConway, root, sample{
			rule:        "no-such-rule",
			key:         "no-such-rule/sample.cbor",
			path:        "sample.cbor",
			expectation: exp,
		})
		if result == "" {
			t.Fatalf("expectation %v: a rule without a decoder passed", exp)
		}
	}
}

func TestGenerateReportRejectsUnknownEra(t *testing.T) {
	t.Parallel()
	_, err := generateReport(
		Era("shelley"),
		t.TempDir(),
		strings.Repeat("a", 40),
		strings.Repeat("b", 40),
		"",
	)
	if err == nil || !strings.Contains(err.Error(), "shelley") {
		t.Fatalf("generateReport accepted an unknown era: %v", err)
	}
}
