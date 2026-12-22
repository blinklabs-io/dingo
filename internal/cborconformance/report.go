// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	schemaVersion    = "2"
	maxCorpusSamples = 100_000
	maxSampleBytes   = int64(16 << 20)

	// Update the revision together with CBOR_DATASET_REVISION in the release
	// workflow and the inventories together with the corpus they describe.
	primaryCorpusRevision          = "f7833369f2354697099138ce086c98ee9f96419d"
	primaryConwayCorpusInventory   = "4526b9374d6a3f9a5e50b31e6824f9d1efd034afea18d10eaa6585c76b8dad98"
	primaryDijkstraCorpusInventory = "80ef318706b8fb53c7a90da6310f5f08333e19f2a7c3c320576ffdeba826a005"
)

// Era names a corpus of the cardano-cbor-dataset and the ledger era whose
// decoders are held to it.
type Era string

const (
	EraConway   Era = "conway"
	EraDijkstra Era = "dijkstra"
)

func (e Era) protocolVersion() string {
	if e == EraDijkstra {
		return "12.0"
	}
	return "11.0"
}

func (e Era) rules() []string {
	if e == EraDijkstra {
		return dijkstraRules
	}
	return conwayRules
}

func (e Era) inventory() string {
	if e == EraDijkstra {
		return primaryDijkstraCorpusInventory
	}
	return primaryConwayCorpusInventory
}

// Result is the outcome of one sample. The zero value means the sample met
// its expectation; any other value is the "<category>: <message>" failure.
type Result string

// MarshalJSON encodes a passing sample as true and a failing one as its
// message.
func (r Result) MarshalJSON() ([]byte, error) {
	if r == "" {
		return []byte("true"), nil
	}
	return json.Marshal(string(r))
}

// Report is the version 2 cbor-decoding report of the node diversity
// conformance project: one Result per sample, keyed by the sample path
// relative to the corpus.
type Report struct {
	Version              string            `json:"version"`
	GeneratedAt          int64             `json:"generated_at"`
	ProtocolVersion      string            `json:"protocol_version"`
	DatasetCommit        string            `json:"dataset_commit"`
	ImplementationCommit string            `json:"implementation_commit"`
	Results              map[string]Result `json:"results"`
}

type corpusCoverage struct {
	Rules   []corpusCoverageRule `json:"rules"`
	Samples int                  `json:"samples"`
}

type corpusCoverageRule struct {
	Name        string                     `json:"name"`
	Coverage    corpusCoverageCounts       `json:"coverage"`
	Obligations []corpusCoverageObligation `json:"obligations"`
}

type corpusCoverageCounts struct {
	Fulfilled   int `json:"fulfilled"`
	Outstanding int `json:"outstanding"`
	Untested    int `json:"untested"`
	Waived      int `json:"waived"`
}

type corpusCoverageObligation struct {
	Divergence json.RawMessage `json:"divergence"`
	Verdict    string          `json:"verdict"`
	Witness    string          `json:"witness"`
}

type expectation uint8

const (
	mustDecode expectation = iota
	mustReject
)

type sample struct {
	rule        string
	key         string
	path        string
	expectPath  string
	expectation expectation
}

const (
	decodeCategory = "decode: "
	encodeCategory = "encode: "
)

// GenerateReport evaluates the corpus of an era against Dingo's ledger
// decoders and encoders, as the cardano-cbor-dataset specifies.
func GenerateReport(
	era Era,
	datasetDir, datasetCommit, implementationCommit string,
) (Report, error) {
	if err := validateCommit("dataset", datasetCommit); err != nil {
		return Report{}, err
	}
	if err := validateCommit("implementation", implementationCommit); err != nil {
		return Report{}, err
	}
	if datasetCommit != primaryCorpusRevision {
		return Report{}, fmt.Errorf(
			"no corpus inventory is recorded for revision %s",
			datasetCommit,
		)
	}
	return generateReport(
		era,
		datasetDir,
		datasetCommit,
		implementationCommit,
		era.inventory(),
	)
}

func generateReport(
	era Era,
	datasetDir, datasetCommit, implementationCommit, expectedInventory string,
) (Report, error) {
	if era != EraConway && era != EraDijkstra {
		return Report{}, fmt.Errorf("unsupported era %q", era)
	}
	if err := validateCommit("dataset", datasetCommit); err != nil {
		return Report{}, err
	}
	if err := validateCommit("implementation", implementationCommit); err != nil {
		return Report{}, err
	}
	root, err := filepath.Abs(datasetDir)
	if err != nil {
		return Report{}, fmt.Errorf("resolve dataset directory: %w", err)
	}
	corpusRoot, err := os.OpenRoot(root)
	if err != nil {
		return Report{}, fmt.Errorf("open dataset directory: %w", err)
	}
	defer func() { _ = corpusRoot.Close() }()
	info, err := corpusRoot.Stat(".")
	if err != nil {
		return Report{}, fmt.Errorf("stat dataset directory: %w", err)
	}
	if !info.IsDir() {
		return Report{}, fmt.Errorf("dataset path is not a directory: %s", root)
	}
	if expectedInventory != "" {
		actualInventory, err := corpusInventorySHA256(corpusRoot.FS())
		if err != nil {
			return Report{}, fmt.Errorf(
				"hash %s corpus inventory: %w",
				era,
				err,
			)
		}
		if actualInventory != expectedInventory {
			return Report{}, fmt.Errorf(
				"%s corpus inventory mismatch for revision %s: got %s, want %s",
				era,
				datasetCommit,
				actualInventory,
				expectedInventory,
			)
		}
	}

	entries, err := fs.ReadDir(corpusRoot.FS(), ".")
	if err != nil {
		return Report{}, fmt.Errorf("read dataset directory: %w", err)
	}
	if len(entries) == 0 {
		return Report{}, errors.New("dataset contains no rule directories")
	}

	known := make(map[string]struct{})
	for _, rule := range era.rules() {
		known[rule] = struct{}{}
	}

	var files []sample
	coveragePresent := false
	for _, entry := range entries {
		if !entry.IsDir() {
			switch entry.Name() {
			case "corpus.json":
			case "coverage.json":
				coveragePresent = true
			default:
				return Report{}, fmt.Errorf(
					"unexpected file in dataset root: %s",
					entry.Name(),
				)
			}
			info, err := corpusRoot.Lstat(entry.Name())
			if err != nil {
				return Report{}, fmt.Errorf("stat corpus metadata: %w", err)
			}
			if !info.Mode().IsRegular() {
				return Report{}, fmt.Errorf(
					"%s is not a regular file",
					entry.Name(),
				)
			}
			continue
		}
		if _, ok := known[entry.Name()]; !ok {
			return Report{}, fmt.Errorf(
				"unknown %s rule directory: %s",
				era,
				entry.Name(),
			)
		}
		ruleFiles, err := listRuleSamples(corpusRoot, entry.Name())
		if err != nil {
			return Report{}, err
		}
		if len(ruleFiles) == 0 {
			return Report{}, fmt.Errorf(
				"%s rule directory %s contains no CBOR samples",
				era,
				entry.Name(),
			)
		}
		files = append(files, ruleFiles...)
		if len(files) > maxCorpusSamples {
			return Report{}, fmt.Errorf(
				"dataset exceeds %d CBOR samples",
				maxCorpusSamples,
			)
		}
	}
	if err := validateCoverageMetadata(corpusRoot, coveragePresent, files); err != nil {
		return Report{}, err
	}
	if len(files) == 0 {
		return Report{}, errors.New("dataset contains no CBOR samples")
	}

	report := Report{
		Version:              schemaVersion,
		GeneratedAt:          time.Now().UnixMilli(),
		ProtocolVersion:      era.protocolVersion(),
		DatasetCommit:        datasetCommit,
		ImplementationCommit: implementationCommit,
		Results:              make(map[string]Result, len(files)),
	}
	for _, file := range files {
		report.Results[file.key] = evaluateSample(era, corpusRoot, file)
	}
	return report, nil
}

// evaluateSample runs one sample against its expectation.
func evaluateSample(era Era, corpusRoot *os.Root, file sample) Result {
	input, err := readCorpusFile(corpusRoot, file.path)
	if err != nil {
		return Result(decodeCategory + "cannot read sample: " + err.Error())
	}
	reencoded, err := reencode(era, file.rule, input)
	if errors.Is(err, errUnsupportedRule) {
		return Result(decodeCategory + err.Error())
	}
	if file.expectation == mustReject {
		if err != nil {
			return ""
		}
		return Result(decodeCategory + "succeeded when expected to fail")
	}
	if err != nil {
		return Result(decodeCategory + err.Error())
	}

	byteExact := isByteExactRule(file.rule)
	if byteExact && !bytes.Equal(reencoded, input) {
		return Result(
			encodeCategory + "re-encoding differs from the original bytes, which this rule hashes",
		)
	}
	if !byteExact {
		reencoded, err = NormalizeCBOR(reencoded)
		if err != nil {
			return Result(
				encodeCategory + "cannot normalize the re-encoding: " + err.Error(),
			)
		}
	}
	reference, err := readCorpusFile(corpusRoot, file.expectPath)
	if err != nil {
		return Result(
			encodeCategory + "cannot read expected output: " + err.Error(),
		)
	}
	if !byteExact {
		reference, err = NormalizeCBOR(reference)
		if err != nil {
			return Result(
				encodeCategory + "cannot normalize expected output: " + err.Error(),
			)
		}
	}
	if !byteExact {
		reencoded = orderCostModels(file.rule, reencoded)
		reference = orderCostModels(file.rule, reference)
	}
	if !bytes.Equal(reencoded, reference) {
		return Result(
			encodeCategory + "re-encoding differs from the expected output",
		)
	}
	return ""
}

func validateCoverageMetadata(
	root *os.Root,
	present bool,
	files []sample,
) error {
	if !present {
		return nil
	}
	data, err := readCorpusFile(root, "coverage.json")
	if err != nil {
		return fmt.Errorf("read corpus coverage metadata: %w", err)
	}
	var coverage corpusCoverage
	if err := json.Unmarshal(data, &coverage); err != nil {
		return fmt.Errorf("decode corpus coverage metadata: %w", err)
	}
	if len(coverage.Rules) == 0 {
		return errors.New("corpus coverage metadata contains no rules")
	}
	if coverage.Samples != len(files) {
		return fmt.Errorf(
			"corpus coverage sample count is %d, discovered %d",
			coverage.Samples,
			len(files),
		)
	}

	sampleRules := make(map[string]string, len(files))
	discoveredRules := make(map[string]struct{})
	for _, file := range files {
		witness := strings.TrimSuffix(file.path, ".input.cbor")
		witness = strings.TrimSuffix(witness, ".cbor")
		sampleRules[witness] = file.rule
		discoveredRules[file.rule] = struct{}{}
	}
	coveredRules := make(map[string]struct{}, len(coverage.Rules))
	for _, rule := range coverage.Rules {
		rule.Name = portableRuleName(rule.Name)
		if _, ok := discoveredRules[rule.Name]; !ok {
			return fmt.Errorf(
				"corpus coverage references unknown rule %q",
				rule.Name,
			)
		}
		if _, duplicate := coveredRules[rule.Name]; duplicate {
			return fmt.Errorf("corpus coverage repeats rule %q", rule.Name)
		}
		coveredRules[rule.Name] = struct{}{}
		var actual corpusCoverageCounts
		for index, obligation := range rule.Obligations {
			switch obligation.Verdict {
			case "fulfilled":
				actual.Fulfilled++
				witnessRule, ok := sampleRules[obligation.Witness]
				if !ok {
					return fmt.Errorf(
						"corpus coverage rule %q obligation %d references unknown witness %q",
						rule.Name,
						index,
						obligation.Witness,
					)
				}
				if witnessRule != rule.Name {
					return fmt.Errorf(
						"corpus coverage rule %q obligation %d witness belongs to %q",
						rule.Name,
						index,
						witnessRule,
					)
				}
			case "waived":
				actual.Waived++
				if len(obligation.Divergence) == 0 ||
					string(obligation.Divergence) == "null" {
					return fmt.Errorf(
						"corpus coverage rule %q obligation %d is waived without a divergence",
						rule.Name,
						index,
					)
				}
			case "outstanding":
				actual.Outstanding++
				return fmt.Errorf(
					"corpus coverage rule %q obligation %d is outstanding",
					rule.Name,
					index,
				)
			case "untested":
				actual.Untested++
				return fmt.Errorf(
					"corpus coverage rule %q obligation %d is untested",
					rule.Name,
					index,
				)
			default:
				return fmt.Errorf(
					"corpus coverage rule %q obligation %d has unknown verdict %q",
					rule.Name,
					index,
					obligation.Verdict,
				)
			}
		}
		if actual != rule.Coverage {
			return fmt.Errorf(
				"corpus coverage counts for rule %q are %+v, obligations yield %+v",
				rule.Name,
				rule.Coverage,
				actual,
			)
		}
	}
	for rule := range discoveredRules {
		if _, ok := coveredRules[rule]; !ok {
			return fmt.Errorf("corpus coverage omits rule %q", rule)
		}
	}
	return nil
}

// portableRuleName turns a rule name of the dataset's specification, such as
// "%constr<plutus_data>", into the directory name the corpus stores it under.
var portableRuleName = strings.NewReplacer(
	"%",
	"",
	"<",
	"-",
	">",
	"",
	"_",
	"-",
).Replace

func corpusInventorySHA256(corpus fs.FS) (string, error) {
	var files []string
	if err := fs.WalkDir(corpus, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if name == "." || entry.IsDir() {
			return nil
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			return fmt.Errorf("corpus contains a symbolic link: %s", name)
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("stat corpus file %s: %w", name, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("corpus entry is not a regular file: %s", name)
		}
		files = append(files, name)
		return nil
	}); err != nil {
		return "", fmt.Errorf("walk corpus files: %w", err)
	}
	sort.Strings(files)

	digest := sha256.New()
	for _, name := range files {
		file, err := corpus.Open(name)
		if err != nil {
			return "", fmt.Errorf("open corpus file %s: %w", name, err)
		}
		fileDigest := sha256.New()
		if _, err := io.Copy(fileDigest, file); err != nil {
			_ = file.Close()
			return "", fmt.Errorf("read corpus file %s: %w", name, err)
		}
		if err := file.Close(); err != nil {
			return "", fmt.Errorf("close corpus file %s: %w", name, err)
		}
		_, _ = io.WriteString(digest, name)
		_, _ = digest.Write([]byte{0})
		_, _ = digest.Write(fileDigest.Sum(nil))
		_, _ = digest.Write([]byte{'\n'})
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func listRuleSamples(root *os.Root, rule string) ([]sample, error) {
	entries, err := fs.ReadDir(root.FS(), rule)
	if err != nil {
		return nil, fmt.Errorf("read rule directory %s: %w", rule, err)
	}
	var files []sample
	for _, entry := range entries {
		expectation, ok := classifyCategory(entry.Name())
		if !ok || !entry.IsDir() {
			return nil, fmt.Errorf(
				"unexpected entry in rule directory %s: %s",
				rule,
				entry.Name(),
			)
		}
		categoryFiles, err := listCategoryFiles(
			root,
			rule,
			entry.Name(),
			expectation,
		)
		if err != nil {
			return nil, err
		}
		files = append(files, categoryFiles...)
	}
	return files, nil
}

// classifyCategory maps a category directory to what a node must do with its
// samples: valid and manual-valid decode and re-encode, everything else is
// rejected at every severity.
func classifyCategory(category string) (expectation, bool) {
	switch category {
	case "valid", "manual-valid":
		return mustDecode, true
	case "manual-invalid",
		"invalid-zap-0",
		"invalid-zap-1",
		"invalid-zap-2",
		"invalid-zap-3":
		return mustReject, true
	default:
		return mustReject, false
	}
}

func listCategoryFiles(
	root *os.Root,
	rule, category string,
	expectation expectation,
) ([]sample, error) {
	categoryDir := path.Join(rule, category)
	entries, err := fs.ReadDir(root.FS(), categoryDir)
	if err != nil {
		return nil, fmt.Errorf("read sample category %s: %w", categoryDir, err)
	}
	inputNames := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".input.cbor") {
			inputNames[strings.TrimSuffix(entry.Name(), ".input.cbor")] = struct{}{}
		}
	}
	files := make([]sample, 0, len(inputNames))
	for _, entry := range entries {
		filename := entry.Name()
		unexpected := fmt.Errorf(
			"unexpected sample entry in %s: %s",
			categoryDir,
			filename,
		)
		if entry.IsDir() {
			return nil, unexpected
		}
		switch {
		case strings.HasSuffix(filename, ".expected.cbor"):
			if expectation != mustDecode {
				return nil, unexpected
			}
			name := strings.TrimSuffix(filename, ".expected.cbor")
			if _, ok := inputNames[name]; !ok {
				return nil, fmt.Errorf(
					"expected output has no matching input: %s",
					path.Join(categoryDir, filename),
				)
			}
		case strings.HasSuffix(filename, ".input.cbor"):
			file := sample{
				rule:        rule,
				key:         path.Join(categoryDir, filename),
				path:        path.Join(categoryDir, filename),
				expectation: expectation,
			}
			if expectation == mustDecode {
				file.expectPath = path.Join(
					categoryDir,
					strings.TrimSuffix(
						filename,
						".input.cbor",
					)+".expected.cbor",
				)
			}
			files = append(files, file)
		default:
			return nil, unexpected
		}
	}
	return files, nil
}

func readCorpusFile(root *os.Root, name string) ([]byte, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%s is a symbolic link", name)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	if info.Size() > maxSampleBytes {
		return nil, fmt.Errorf(
			"%s exceeds the %d-byte sample limit",
			name,
			maxSampleBytes,
		)
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	openedInfo, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	if !os.SameFile(info, openedInfo) {
		return nil, fmt.Errorf("%s changed while it was opened", name)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxSampleBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxSampleBytes {
		return nil, fmt.Errorf(
			"%s exceeds the %d-byte sample limit",
			name,
			maxSampleBytes,
		)
	}
	return data, nil
}

// WriteReport writes an indented JSON report with a trailing newline.
func WriteReport(path string, report Report) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create report directory: %w", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	return nil
}

func validateCommit(name, commit string) error {
	if len(commit) != 40 || strings.ToLower(commit) != commit {
		return fmt.Errorf("%s commit must be a lowercase full commit SHA", name)
	}
	if _, err := hex.DecodeString(commit); err != nil {
		return fmt.Errorf("%s commit must be a lowercase full commit SHA", name)
	}
	return nil
}
