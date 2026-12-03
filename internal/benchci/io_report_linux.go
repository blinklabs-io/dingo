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

package benchci

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

const ioReportNumberBudget = 4096

// IOReportValue is either one scalar or one nested cross-host CDF. Numbers use
// canonical exact rational strings so equivalent JSON spellings compare equal
// without rounding through binary64.
type IOReportValue struct {
	Number *string      `json:"number,omitempty"`
	CDF    *IOReportCDF `json:"cdf,omitempty"`
}

// IOReportSample retains one centile and its scalar or nested CDF value.
type IOReportSample struct {
	Centile string        `json:"centile"`
	Value   IOReportValue `json:"value"`
}

// IOReportCDF is locli's Data.CDF JSON shape in normalized form. Median and
// range are scalar even when Average and Samples contain cross-host CDFs.
type IOReportCDF struct {
	Size    uint64           `json:"size"`
	Average IOReportValue    `json:"average"`
	Median  string           `json:"median"`
	Stddev  string           `json:"stddev"`
	Range   [2]string        `json:"range"`
	Samples []IOReportSample `json:"samples"`
}

// IOReportMetric identifies a CDF by its RFC 6901 JSON pointer in the locli
// report. The report may contain non-CDF metadata, which is not projected as a
// metric and therefore cannot accidentally satisfy a metric comparison.
type IOReportMetric struct {
	Path string      `json:"path"`
	CDF  IOReportCDF `json:"cdf"`
}

// IOReportKind identifies the stock locli report family.
type IOReportKind string

const (
	IOReportKindClusterPerformance IOReportKind = "cluster_performance"
	IOReportKindBlockPropagation   IOReportKind = "block_propagation"
)

// IOReportProducerVersion identifies the locli producer that emitted a stock
// report. It is distinct from SourceRevision, which pins the report schema
// consumed by Dingo.
type IOReportProducerVersion struct {
	GitRevision string `json:"git_revision"`
	Version     string `json:"version"`
}

// IOAnalysisReport is the normalized supported locli analysis interface.
type IOAnalysisReport struct {
	SourceRevision  string                   `json:"source_revision"`
	Kind            IOReportKind             `json:"kind,omitempty"`
	ProducerVersion *IOReportProducerVersion `json:"producer_version,omitempty"`
	Metrics         []IOReportMetric         `json:"metrics"`
}

// IOReportDifference identifies one exact incompatibility between the
// reference report and the projected report.
type IOReportDifference struct {
	Path      string `json:"path"`
	Field     string `json:"field"`
	Reference string `json:"reference"`
	Projected string `json:"projected"`
}

// IOReportComparison retains every difference. Compatible is true only when
// both reports contain the same metric paths and every normalized value agrees.
type IOReportComparison struct {
	SourceRevision string               `json:"source_revision"`
	Compatible     bool                 `json:"compatible"`
	Differences    []IOReportDifference `json:"differences"`
}

func rejectDuplicateJSONKeys(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var walk func() error
	walk = func() error {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := make(map[string]bool)
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok {
					return errors.New("JSON object key is not a string")
				}
				if seen[key] {
					return fmt.Errorf("duplicate JSON object key %q", key)
				}
				seen[key] = true
				if err := walk(); err != nil {
					return err
				}
			}
			end, err := decoder.Token()
			if err != nil {
				return err
			}
			if end != json.Delim('}') {
				return errors.New("JSON object has an invalid terminator")
			}
		case '[':
			for decoder.More() {
				if err := walk(); err != nil {
					return err
				}
			}
			end, err := decoder.Token()
			if err != nil {
				return err
			}
			if end != json.Delim(']') {
				return errors.New("JSON array has an invalid terminator")
			}
		default:
			return errors.New("JSON value has an invalid delimiter")
		}
		return nil
	}
	if err := walk(); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("JSON document contains a trailing value")
		}
		return err
	}
	return nil
}

func parseIOReportNumber(raw json.RawMessage) (string, *big.Rat, error) {
	if len(raw) == 0 || len(raw) > ioReportNumberBudget {
		return "", nil, errors.New("IO report number exceeds its reader budget")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value json.Number
	if err := decoder.Decode(&value); err != nil {
		return "", nil, errors.New("IO report value is not a number")
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return "", nil, errors.New("IO report number contains trailing JSON")
	}
	text := value.String()
	negative := false
	if strings.HasPrefix(text, "-") {
		negative = true
		text = text[1:]
	}
	exponent := int64(0)
	if at := strings.IndexAny(text, "eE"); at >= 0 {
		parsed, err := strconv.ParseInt(text[at+1:], 10, 32)
		if err != nil || parsed < -ioReportNumberBudget ||
			parsed > ioReportNumberBudget {
			return "", nil, errors.New(
				"IO report number has an invalid exponent",
			)
		}
		exponent = parsed
		text = text[:at]
	}
	fractional := int64(0)
	if at := strings.IndexByte(text, '.'); at >= 0 {
		fractional = int64(len(text) - at - 1)
		text = text[:at] + text[at+1:]
	}
	integer := new(big.Int)
	if _, ok := integer.SetString(text, 10); !ok {
		return "", nil, errors.New("IO report number has invalid digits")
	}
	if negative {
		integer.Neg(integer)
	}
	scale := fractional - exponent
	rational := new(big.Rat).SetInt(integer)
	if scale > 0 {
		denominator := new(big.Int).Exp(
			big.NewInt(10),
			big.NewInt(scale),
			nil,
		)
		rational.Quo(rational, new(big.Rat).SetInt(denominator))
	} else if scale < 0 {
		multiplier := new(big.Int).Exp(
			big.NewInt(10),
			big.NewInt(-scale),
			nil,
		)
		rational.Mul(rational, new(big.Rat).SetInt(multiplier))
	}
	return rational.RatString(), rational, nil
}

func parseIOReportSize(raw json.RawMessage) (uint64, error) {
	_, value, err := parseIOReportNumber(raw)
	if err != nil {
		return 0, err
	}
	if !value.IsInt() || value.Sign() < 0 || !value.Num().IsUint64() {
		return 0, errors.New("IO report CDF size is not a nonnegative integer")
	}
	return value.Num().Uint64(), nil
}

func parseIOReportValue(
	raw json.RawMessage,
	path string,
) (IOReportValue, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return IOReportValue{}, errors.New("IO report CDF value is empty")
	}
	if trimmed[0] == '{' {
		cdf, err := parseIOReportCDF(raw, path)
		if err != nil {
			return IOReportValue{}, err
		}
		return IOReportValue{CDF: &cdf}, nil
	}
	number, _, err := parseIOReportNumber(raw)
	if err != nil {
		return IOReportValue{}, err
	}
	return IOReportValue{Number: &number}, nil
}

func ioReportValueRepresentative(value IOReportValue) (*big.Rat, error) {
	text := value.Number
	if value.CDF != nil {
		text = &value.CDF.Median
	}
	if text == nil || value.Number != nil && value.CDF != nil {
		return nil, errors.New("IO report value has no unique representation")
	}
	parsed, ok := new(big.Rat).SetString(*text)
	if !ok {
		return nil, errors.New("IO report normalized number is invalid")
	}
	return parsed, nil
}

func parseIOReportCDF(raw json.RawMessage, path string) (IOReportCDF, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return IOReportCDF{}, fmt.Errorf(
			"decode IO report CDF %s: %w",
			path,
			err,
		)
	}
	required := []string{
		"cdfAverage", "cdfMedian", "cdfRange", "cdfSamples", "cdfSize", "cdfStddev",
	}
	if len(fields) != len(required) {
		return IOReportCDF{}, fmt.Errorf(
			"IO report CDF %s has unknown or missing fields",
			path,
		)
	}
	for _, name := range required {
		if _, ok := fields[name]; !ok {
			return IOReportCDF{}, fmt.Errorf(
				"IO report CDF %s lacks %s",
				path,
				name,
			)
		}
	}
	result := IOReportCDF{}
	var err error
	result.Size, err = parseIOReportSize(fields["cdfSize"])
	if err != nil {
		return result, fmt.Errorf("IO report CDF %s size: %w", path, err)
	}
	result.Average, err = parseIOReportValue(
		fields["cdfAverage"],
		path+"/cdfAverage",
	)
	if err != nil {
		return result, err
	}
	median, medianValue, err := parseIOReportNumber(fields["cdfMedian"])
	if err != nil {
		return result, fmt.Errorf("IO report CDF %s median: %w", path, err)
	}
	result.Median = median
	stddev, stddevValue, err := parseIOReportNumber(fields["cdfStddev"])
	if err != nil || stddevValue.Sign() < 0 {
		return result, fmt.Errorf(
			"IO report CDF %s has invalid standard deviation",
			path,
		)
	}
	result.Stddev = stddev
	var encodedRange []json.RawMessage
	if err := json.Unmarshal(fields["cdfRange"], &encodedRange); err != nil ||
		len(encodedRange) != 2 {
		return result, fmt.Errorf("IO report CDF %s has an invalid range", path)
	}
	rangeValues := [2]*big.Rat{}
	for i := range encodedRange {
		result.Range[i], rangeValues[i], err = parseIOReportNumber(
			encodedRange[i],
		)
		if err != nil {
			return result, fmt.Errorf("IO report CDF %s range: %w", path, err)
		}
	}
	if rangeValues[0].Cmp(rangeValues[1]) > 0 ||
		medianValue.Cmp(
			rangeValues[0],
		) < 0 || medianValue.Cmp(rangeValues[1]) > 0 {
		return result, fmt.Errorf(
			"IO report CDF %s has incoherent median or range",
			path,
		)
	}
	var encodedSamples []json.RawMessage
	if err := json.Unmarshal(fields["cdfSamples"], &encodedSamples); err != nil {
		return result, fmt.Errorf("IO report CDF %s samples: %w", path, err)
	}
	var previousCentile, previousValue *big.Rat
	for index, encoded := range encodedSamples {
		var pair []json.RawMessage
		if err := json.Unmarshal(encoded, &pair); err != nil || len(pair) != 2 {
			return result, fmt.Errorf(
				"IO report CDF %s sample %d is not a pair",
				path,
				index,
			)
		}
		centile, centileValue, err := parseIOReportNumber(pair[0])
		if err != nil || centileValue.Sign() < 0 ||
			centileValue.Cmp(big.NewRat(1, 1)) > 0 ||
			previousCentile != nil && centileValue.Cmp(previousCentile) <= 0 {
			return result, fmt.Errorf(
				"IO report CDF %s has invalid sample centiles",
				path,
			)
		}
		value, err := parseIOReportValue(
			pair[1],
			fmt.Sprintf("%s/cdfSamples/%d/1", path, index),
		)
		if err != nil {
			return result, err
		}
		representative, err := ioReportValueRepresentative(value)
		if err != nil || representative.Cmp(rangeValues[0]) < 0 ||
			representative.Cmp(rangeValues[1]) > 0 ||
			previousValue != nil && representative.Cmp(previousValue) < 0 {
			return result, fmt.Errorf(
				"IO report CDF %s has invalid sample values",
				path,
			)
		}
		if centileValue.Cmp(big.NewRat(1, 2)) == 0 &&
			representative.Cmp(medianValue) != 0 {
			return result, fmt.Errorf(
				"IO report CDF %s median differs from its p50 sample",
				path,
			)
		}
		result.Samples = append(
			result.Samples,
			IOReportSample{Centile: centile, Value: value},
		)
		previousCentile = centileValue
		previousValue = representative
	}
	return result, nil
}

func ioReportPointer(path, member string) string {
	member = strings.ReplaceAll(member, "~", "~0")
	member = strings.ReplaceAll(member, "/", "~1")
	return path + "/" + member
}

func collectIOReportCDFs(
	raw json.RawMessage,
	path string,
	metrics *[]IOReportMetric,
) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("IO report contains an empty JSON value")
	}
	switch trimmed[0] {
	case '{':
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			return err
		}
		cdfMember := false
		for _, name := range []string{"cdfAverage", "cdfMedian", "cdfRange", "cdfSamples", "cdfSize", "cdfStddev"} {
			if _, ok := fields[name]; ok {
				cdfMember = true
			}
		}
		if cdfMember {
			cdf, err := parseIOReportCDF(raw, path)
			if err != nil {
				return err
			}
			*metrics = append(*metrics, IOReportMetric{Path: path, CDF: cdf})
			return nil
		}
		keys := make([]string, 0, len(fields))
		for key := range fields {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			if err := collectIOReportCDFs(fields[key], ioReportPointer(path, key), metrics); err != nil {
				return err
			}
		}
	case '[':
		var values []json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return err
		}
		for index, value := range values {
			if err := collectIOReportCDFs(value, ioReportPointer(path, strconv.Itoa(index)), metrics); err != nil {
				return err
			}
		}
	}
	return nil
}

// DecodeIOAnalysisReport parses locli-compatible JSON analysis fragments at the
// pinned source revision. It rejects duplicate keys, partial CDF objects,
// reordered or duplicate centiles, non-finite substitutes and trailing JSON
// values.
func DecodeIOAnalysisReport(raw []byte) (IOAnalysisReport, error) {
	result := IOAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return result, fmt.Errorf("decode IO analysis report: %w", err)
	}
	var root json.RawMessage
	if err := json.Unmarshal(raw, &root); err != nil {
		return result, fmt.Errorf("decode IO analysis report: %w", err)
	}
	trimmed := bytes.TrimSpace(root)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return result, errors.New("IO analysis report root is not an object")
	}
	if err := collectIOReportCDFs(root, "", &result.Metrics); err != nil {
		return result, err
	}
	if len(result.Metrics) == 0 {
		return result, errors.New("IO analysis report contains no CDF metrics")
	}
	slices.SortFunc(result.Metrics, func(a, b IOReportMetric) int {
		return strings.Compare(a.Path, b.Path)
	})
	return result, nil
}

func decodeIOReportProducerVersion(
	raw json.RawMessage,
	member string,
	strict bool,
) (*IOReportProducerVersion, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf(
			"IO analysis report %s is not an object",
			member,
		)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf(
			"decode IO analysis report %s: %w",
			member,
			err,
		)
	}
	if strict && len(fields) != 2 {
		return nil, fmt.Errorf(
			"IO analysis report %s has unknown or missing fields",
			member,
		)
	}
	requiredString := func(name string) (string, error) {
		rawValue, exists := fields[name]
		if !exists {
			return "", fmt.Errorf(
				"IO analysis report %s is missing %s",
				member,
				name,
			)
		}
		valueJSON := bytes.TrimSpace(rawValue)
		if len(valueJSON) == 0 || valueJSON[0] != '"' {
			return "", fmt.Errorf(
				"IO analysis report %s %s is not a string",
				member,
				name,
			)
		}
		var value string
		if err := json.Unmarshal(rawValue, &value); err != nil {
			return "", fmt.Errorf(
				"decode IO analysis report %s %s: %w",
				member,
				name,
				err,
			)
		}
		if strict && value == "" {
			return "", fmt.Errorf(
				"IO analysis report %s %s is empty",
				member,
				name,
			)
		}
		return value, nil
	}
	gitRevision, err := requiredString("gitRev")
	if err != nil {
		return nil, err
	}
	version, err := requiredString("version")
	if err != nil {
		return nil, err
	}
	return &IOReportProducerVersion{
		GitRevision: gitRevision,
		Version:     version,
	}, nil
}

// DecodeIOStockAnalysisReport parses a stock locli ClusterPerf or BlockProp
// reference. The report kind is selected by exactly one strict producer
// metadata member: mpVersion or bpVersion.
func DecodeIOStockAnalysisReport(raw []byte) (IOAnalysisReport, error) {
	result, err := DecodeIOAnalysisReport(raw)
	if err != nil {
		return result, err
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(raw, &root); err != nil {
		return result, fmt.Errorf(
			"decode IO analysis report mpVersion: %w",
			err,
		)
	}
	mpVersion, hasMPVersion := root["mpVersion"]
	bpVersion, hasBPVersion := root["bpVersion"]
	if hasMPVersion == hasBPVersion {
		return result, errors.New(
			"IO analysis report must contain exactly one of mpVersion or bpVersion",
		)
	}
	member, version := "mpVersion", mpVersion
	result.Kind = IOReportKindClusterPerformance
	if hasBPVersion {
		member, version = "bpVersion", bpVersion
		result.Kind = IOReportKindBlockPropagation
	}
	result.ProducerVersion, err = decodeIOReportProducerVersion(
		version,
		member,
		hasBPVersion,
	)
	if err != nil {
		return result, err
	}
	if result.Kind == IOReportKindBlockPropagation {
		if err := validateIOBlockPropReference(result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// NormalizeIOAnalysisReport returns a deterministic exact-number projection of
// a locli-compatible analysis fragment. It is an interchange form for
// verification, not a replacement for locli's report schema.
func NormalizeIOAnalysisReport(raw []byte) ([]byte, error) {
	report, err := DecodeIOAnalysisReport(raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(report)
}

func addIOReportDifference(
	comparison *IOReportComparison,
	path, field, reference, projected string,
) {
	comparison.Differences = append(comparison.Differences, IOReportDifference{
		Path: path, Field: field, Reference: reference, Projected: projected,
	})
}

func compareIOReportValues(
	comparison *IOReportComparison,
	path string,
	reference, projected IOReportValue,
) {
	describe := func(value IOReportValue) string {
		switch {
		case value.Number != nil && value.CDF == nil:
			return *value.Number
		case value.Number == nil && value.CDF != nil:
			return "nested CDF"
		case value.Number == nil:
			return "unavailable"
		default:
			return "invalid scalar and nested CDF"
		}
	}
	referenceDescription := describe(reference)
	projectedDescription := describe(projected)
	if reference.Number != nil && reference.CDF == nil &&
		projected.Number != nil && projected.CDF == nil {
		if *reference.Number != *projected.Number {
			addIOReportDifference(
				comparison,
				path,
				"value",
				referenceDescription,
				projectedDescription,
			)
		}
		return
	}
	if reference.Number == nil && reference.CDF != nil &&
		projected.Number == nil && projected.CDF != nil {
		compareIOReportCDFs(comparison, path, *reference.CDF, *projected.CDF)
		return
	}
	addIOReportDifference(
		comparison,
		path,
		"value",
		referenceDescription,
		projectedDescription,
	)
}

func compareIOReportCDFs(
	comparison *IOReportComparison,
	path string,
	reference, projected IOReportCDF,
) {
	compare := func(field, a, b string) {
		if a != b {
			addIOReportDifference(comparison, path, field, a, b)
		}
	}
	compare(
		"cdfSize",
		strconv.FormatUint(reference.Size, 10),
		strconv.FormatUint(projected.Size, 10),
	)
	compare("cdfMedian", reference.Median, projected.Median)
	compare("cdfStddev", reference.Stddev, projected.Stddev)
	compare("cdfRange/0", reference.Range[0], projected.Range[0])
	compare("cdfRange/1", reference.Range[1], projected.Range[1])
	compareIOReportValues(
		comparison,
		path+"/cdfAverage",
		reference.Average,
		projected.Average,
	)
	if len(reference.Samples) != len(projected.Samples) {
		addIOReportDifference(
			comparison,
			path,
			"cdfSamples",
			strconv.Itoa(len(reference.Samples)),
			strconv.Itoa(len(projected.Samples)),
		)
	}
	for i := 0; i < min(len(reference.Samples), len(projected.Samples)); i++ {
		referenceSample := reference.Samples[i]
		projectedSample := projected.Samples[i]
		samplePath := fmt.Sprintf("%s/cdfSamples/%d", path, i)
		if referenceSample.Centile != projectedSample.Centile {
			addIOReportDifference(
				comparison,
				samplePath,
				"centile",
				referenceSample.Centile,
				projectedSample.Centile,
			)
		}
		compareIOReportValues(
			comparison,
			samplePath+"/value",
			referenceSample.Value,
			projectedSample.Value,
		)
	}
}

// CompareIOAnalysisReports compares the complete normalized metric sets. A
// missing or extra projected metric is a difference; callers must not reduce
// the reference population to the subset that happened to be projected.
func CompareIOAnalysisReports(
	reference, projected IOAnalysisReport,
) IOReportComparison {
	result := IOReportComparison{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	if reference.SourceRevision != experiment.IOProfileSourceRevision {
		addIOReportDifference(
			&result,
			"",
			"referenceSourceRevision",
			reference.SourceRevision,
			experiment.IOProfileSourceRevision,
		)
	}
	if projected.SourceRevision != experiment.IOProfileSourceRevision {
		addIOReportDifference(
			&result,
			"",
			"projectedSourceRevision",
			experiment.IOProfileSourceRevision,
			projected.SourceRevision,
		)
	}
	referenceByPath := make(map[string]IOReportCDF, len(reference.Metrics))
	projectedByPath := make(map[string]IOReportCDF, len(projected.Metrics))
	for _, metric := range reference.Metrics {
		if _, exists := referenceByPath[metric.Path]; exists {
			addIOReportDifference(
				&result,
				metric.Path,
				"referenceMetric",
				"duplicate",
				"unique required",
			)
			continue
		}
		referenceByPath[metric.Path] = metric.CDF
	}
	for _, metric := range projected.Metrics {
		if _, exists := projectedByPath[metric.Path]; exists {
			addIOReportDifference(
				&result,
				metric.Path,
				"projectedMetric",
				"unique required",
				"duplicate",
			)
			continue
		}
		projectedByPath[metric.Path] = metric.CDF
	}
	paths := make([]string, 0, len(referenceByPath)+len(projectedByPath))
	seen := make(map[string]bool)
	for path := range referenceByPath {
		paths = append(paths, path)
		seen[path] = true
	}
	for path := range projectedByPath {
		if !seen[path] {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	for _, path := range paths {
		referenceCDF, hasReference := referenceByPath[path]
		projectedCDF, hasProjected := projectedByPath[path]
		switch {
		case !hasReference:
			addIOReportDifference(&result, path, "metric", "absent", "extra")
		case !hasProjected:
			addIOReportDifference(
				&result,
				path,
				"metric",
				"present",
				"unavailable",
			)
		default:
			compareIOReportCDFs(&result, path, referenceCDF, projectedCDF)
		}
	}
	slices.SortFunc(
		result.Differences,
		func(a, b IOReportDifference) int {
			for _, comparison := range [][2]string{
				{a.Path, b.Path},
				{a.Field, b.Field},
				{a.Reference, b.Reference},
				{a.Projected, b.Projected},
			} {
				if ordering := strings.Compare(comparison[0], comparison[1]); ordering != 0 {
					return ordering
				}
			}
			return 0
		},
	)
	result.Compatible = len(result.Differences) == 0
	return result
}

// CompareIOAnalysisReportBytes parses and compares stock-compatible JSON
// reports. The second input is the Dingo projection; both inputs must expose
// every compared field in locli's pinned CDF schema.
func CompareIOAnalysisReportBytes(
	referenceRaw, projectedRaw []byte,
) (IOReportComparison, error) {
	reference, err := DecodeIOStockAnalysisReport(referenceRaw)
	if err != nil {
		return IOReportComparison{}, fmt.Errorf(
			"decode reference IO report: %w",
			err,
		)
	}
	projected, err := DecodeIOAnalysisReport(projectedRaw)
	if err != nil {
		return IOReportComparison{}, fmt.Errorf(
			"decode projected IO report: %w",
			err,
		)
	}
	return CompareIOAnalysisReports(reference, projected), nil
}
