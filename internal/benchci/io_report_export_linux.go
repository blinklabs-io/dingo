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
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

func ioReportDecimal(text string) (json.Number, error) {
	value, ok := new(big.Rat).SetString(text)
	if !ok || value.RatString() != text {
		return "", errors.New("IO report export number is not normalized")
	}
	denominator := new(big.Int).Set(value.Denom())
	two := big.NewInt(2)
	five := big.NewInt(5)
	remainder := new(big.Int)
	twos, fives := 0, 0
	for {
		remainder.Mod(denominator, two)
		if remainder.Sign() != 0 {
			break
		}
		denominator.Quo(denominator, two)
		twos++
	}
	for {
		remainder.Mod(denominator, five)
		if remainder.Sign() != 0 {
			break
		}
		denominator.Quo(denominator, five)
		fives++
	}
	if denominator.Cmp(big.NewInt(1)) != 0 {
		return "", errors.New(
			"IO report export number has no exact JSON decimal",
		)
	}
	scale := max(twos, fives)
	decimal := value.FloatString(scale)
	if strings.Contains(decimal, ".") {
		decimal = strings.TrimRight(decimal, "0")
		decimal = strings.TrimSuffix(decimal, ".")
	}
	if len(decimal) > ioReportNumberBudget {
		return "", errors.New("IO report export number exceeds its budget")
	}
	normalized, _, err := parseIOReportNumber(json.RawMessage(decimal))
	if err != nil || normalized != text {
		return "", errors.New(
			"IO report export decimal changes the normalized value",
		)
	}
	return json.Number(decimal), nil
}

func encodeIOReportValue(value IOReportValue) (any, error) {
	switch {
	case value.Number != nil && value.CDF == nil:
		return ioReportDecimal(*value.Number)
	case value.Number == nil && value.CDF != nil:
		return encodeIOReportCDF(*value.CDF)
	default:
		return nil, errors.New(
			"IO report export value has no unique representation",
		)
	}
}

func encodeIOReportCDF(cdf IOReportCDF) (map[string]any, error) {
	average, err := encodeIOReportValue(cdf.Average)
	if err != nil {
		return nil, fmt.Errorf("average: %w", err)
	}
	median, err := ioReportDecimal(cdf.Median)
	if err != nil {
		return nil, fmt.Errorf("median: %w", err)
	}
	stddev, err := ioReportDecimal(cdf.Stddev)
	if err != nil {
		return nil, fmt.Errorf("standard deviation: %w", err)
	}
	minimum, err := ioReportDecimal(cdf.Range[0])
	if err != nil {
		return nil, fmt.Errorf("range minimum: %w", err)
	}
	maximum, err := ioReportDecimal(cdf.Range[1])
	if err != nil {
		return nil, fmt.Errorf("range maximum: %w", err)
	}
	samples := make([]any, 0, len(cdf.Samples))
	for index, sample := range cdf.Samples {
		centile, err := ioReportDecimal(sample.Centile)
		if err != nil {
			return nil, fmt.Errorf("sample %d centile: %w", index, err)
		}
		value, err := encodeIOReportValue(sample.Value)
		if err != nil {
			return nil, fmt.Errorf("sample %d value: %w", index, err)
		}
		samples = append(samples, []any{centile, value})
	}
	return map[string]any{
		"cdfAverage": average,
		"cdfMedian":  median,
		"cdfRange":   []any{minimum, maximum},
		"cdfSamples": samples,
		"cdfSize":    json.Number(strconv.FormatUint(cdf.Size, 10)),
		"cdfStddev":  stddev,
	}, nil
}

func decodeIOReportPointer(path string) ([]string, error) {
	if path == "" || path[0] != '/' {
		return nil, errors.New(
			"IO report export metric path is not an object JSON pointer",
		)
	}
	encoded := strings.Split(path[1:], "/")
	result := make([]string, 0, len(encoded))
	for _, token := range encoded {
		var member strings.Builder
		for i := 0; i < len(token); i++ {
			if token[i] != '~' {
				member.WriteByte(token[i])
				continue
			}
			if i+1 >= len(token) {
				return nil, errors.New(
					"IO report export metric path has an invalid escape",
				)
			}
			i++
			switch token[i] {
			case '0':
				member.WriteByte('~')
			case '1':
				member.WriteByte('/')
			default:
				return nil, errors.New(
					"IO report export metric path has an invalid escape",
				)
			}
		}
		result = append(result, member.String())
	}
	return result, nil
}

func insertIOReportCDF(
	root map[string]any,
	path string,
	cdf IOReportCDF,
) error {
	members, err := decodeIOReportPointer(path)
	if err != nil {
		return err
	}
	encoded, err := encodeIOReportCDF(cdf)
	if err != nil {
		return fmt.Errorf("encode IO report metric %s: %w", path, err)
	}
	var container any = root
	for index, member := range members {
		last := index == len(members)-1
		switch value := container.(type) {
		case map[string]any:
			if last {
				if _, exists := value[member]; exists {
					return errors.New(
						"IO report export has duplicate or conflicting metric paths",
					)
				}
				value[member] = encoded
				return nil
			}
			next, exists := value[member]
			if !exists {
				if ioReportArrayContainer(members[:index+1]) {
					next = make([]any, 2)
				} else {
					next = make(map[string]any)
				}
				value[member] = next
			}
			if nested, ok := next.(map[string]any); ok &&
				isEncodedIOReportCDF(nested) {
				return errors.New(
					"IO report export metric paths have a prefix conflict",
				)
			}
			container = next
		case []any:
			position, err := strconv.Atoi(member)
			if err != nil || position < 0 || position >= len(value) {
				return errors.New(
					"IO report export metric path has an invalid array index",
				)
			}
			if value[position] != nil {
				return errors.New(
					"IO report export has duplicate or conflicting metric paths",
				)
			}
			if !last {
				return errors.New(
					"IO report export metric paths have a prefix conflict",
				)
			}
			value[position] = encoded
			return nil
		default:
			return errors.New(
				"IO report export metric paths have a prefix conflict",
			)
		}
	}
	return errors.New("IO report export metric path is empty")
}

func ioReportArrayContainer(members []string) bool {
	return len(members) == 2 && members[0] == "mpDomainCDFSlots" &&
		(members[1] == "ddRaw" || members[1] == "ddFiltered")
}

func validateIOReportDomainIntervals(root map[string]any) error {
	domain, exists := root["mpDomainCDFSlots"]
	if !exists {
		return nil
	}
	object, ok := domain.(map[string]any)
	if !ok {
		return errors.New("IO report slot-domain container is invalid")
	}
	for _, member := range []string{"ddRaw", "ddFiltered"} {
		value, exists := object[member]
		if !exists {
			continue
		}
		interval, ok := value.([]any)
		if !ok || len(interval) != 2 || interval[0] == nil || interval[1] == nil {
			return fmt.Errorf(
				"IO report slot-domain interval %s is incomplete",
				member,
			)
		}
	}
	return nil
}

func isEncodedIOReportCDF(value map[string]any) bool {
	for _, field := range []string{
		"cdfAverage",
		"cdfMedian",
		"cdfRange",
		"cdfSamples",
		"cdfSize",
		"cdfStddev",
	} {
		if _, ok := value[field]; !ok {
			return false
		}
	}
	return len(value) == 6
}

// EncodeIOClusterAnalysisReport emits the projected CDFs in locli's pinned
// ClusterPerf object shape. The pinned slot-domain bounds retain their
// two-element interval arrays; every other supported container is an object.
// Metrics absent from report remain absent; callers retain their unavailability
// reasons separately rather than fabricating values.
func EncodeIOClusterAnalysisReport(report IOAnalysisReport) ([]byte, error) {
	if report.SourceRevision != experiment.IOProfileSourceRevision {
		return nil, errors.New(
			"IO report export has an unsupported source revision",
		)
	}
	root := make(map[string]any)
	for _, metric := range report.Metrics {
		if _, supported := ioProjectionSpecByPath(metric.Path); !supported {
			return nil, fmt.Errorf(
				"IO report export metric path %s is unsupported",
				metric.Path,
			)
		}
		if err := insertIOReportCDF(root, metric.Path, metric.CDF); err != nil {
			return nil, err
		}
	}
	if err := validateIOReportDomainIntervals(root); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(root)
	if err != nil || len(report.Metrics) == 0 {
		return encoded, err
	}
	roundTrip, err := DecodeIOAnalysisReport(encoded)
	if err != nil {
		return nil, fmt.Errorf("validate exported IO report: %w", err)
	}
	comparison := CompareIOAnalysisReports(report, roundTrip)
	if !comparison.Compatible {
		return nil, errors.New(
			"exported IO report differs from its normalized source",
		)
	}
	return encoded, nil
}

// EncodeIOBlockPropAnalysisReport emits the exact projected block-size,
// per-host forge-statistic and battle-count CDFs when available. Other
// unavailable fields remain absent.
func EncodeIOBlockPropAnalysisReport(report IOAnalysisReport) ([]byte, error) {
	if report.SourceRevision != experiment.IOProfileSourceRevision {
		return nil, errors.New(
			"IO report export has an unsupported source revision",
		)
	}
	if report.Kind != IOReportKindBlockPropagation {
		return nil, errors.New(
			"IO BlockProp report export has an unsupported report kind",
		)
	}
	root := make(map[string]any)
	for _, metric := range report.Metrics {
		switch metric.Path {
		case "/cdfBlockSize", "/cdfBlocksChainedRatio",
			"/cdfBlocksFilteredRatio", "/cdfBlocksPerHost",
			"/cdfHeightBattle", "/cdfSlotBattle":
		default:
			return nil, fmt.Errorf(
				"IO BlockProp report export metric path %s is unsupported",
				metric.Path,
			)
		}
		if err := insertIOReportCDF(root, metric.Path, metric.CDF); err != nil {
			return nil, err
		}
	}
	encoded, err := json.Marshal(root)
	if err != nil || len(report.Metrics) == 0 {
		return encoded, err
	}
	roundTrip, err := DecodeIOAnalysisReport(encoded)
	if err != nil {
		return nil, fmt.Errorf("validate exported IO BlockProp report: %w", err)
	}
	roundTrip.Kind = IOReportKindBlockPropagation
	comparison := CompareIOAnalysisReports(report, roundTrip)
	if !comparison.Compatible {
		return nil, errors.New(
			"exported IO BlockProp report differs from its normalized source",
		)
	}
	return encoded, nil
}
