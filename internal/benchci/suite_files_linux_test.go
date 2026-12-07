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
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type suiteDeclaration struct {
	Coverage    []string               `json:"coverage"`
	Comparisons []SuiteComparison      `json:"comparisons"`
	Controls    []SuiteRejectedControl `json:"controls"`
}

func decodeSuiteDeclaration(reader io.Reader) (suiteDeclaration, error) {
	var result suiteDeclaration
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return result, err
	}
	var tail any
	if err := decoder.Decode(&tail); !errors.Is(err, io.EOF) {
		return result, errors.New("suite declaration has trailing JSON")
	}
	return result, nil
}

// TestSuiteFiles verifies the complete declared source suite and independent
// comparison populations. Its exclusive result remains available on failure.
func TestSuiteFiles(t *testing.T) {
	declaration := os.Getenv("BENCHCI_SUITE_FILE")
	output := os.Getenv("BENCHCI_SUITE_RESULT")
	if declaration == "" && output == "" {
		t.Skip("benchmark source suite not configured")
	}
	if !filepath.IsAbs(declaration) || !filepath.IsAbs(output) {
		t.Fatal(
			"BENCHCI_SUITE_FILE and BENCHCI_SUITE_RESULT must both be absolute paths",
		)
	}
	file, err := os.Open(declaration)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := decodeSuiteDeclaration(file)
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		t.Fatal(errors.Join(err, closeErr))
	}
	result, err := ReadSuiteAcceptance(
		plan.Coverage,
		plan.Comparisons,
		plan.Controls...)
	if err != nil {
		t.Fatal(err)
	}
	resultFile, err := os.OpenFile(
		output,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	encodeErr := json.NewEncoder(resultFile).Encode(result)
	closeErr = resultFile.Close()
	if encodeErr != nil || closeErr != nil {
		t.Fatal(errors.Join(encodeErr, closeErr))
	}
	t.Logf(
		"accepted=%t trials=%d observables=%d families=%d distributions=%d catalogue=%d",
		result.Accepted,
		len(result.Trials),
		len(result.ObservableTrials),
		len(result.FamilyTrials),
		len(result.DistributionTrials),
		len(result.CatalogueTrials),
	)
	if !result.Accepted {
		t.Fatalf(
			"benchmark source suite has remaining gaps: %v",
			result.Missing,
		)
	}
}

func TestSuiteDeclarationRejectsUnknownAndTrailingFields(t *testing.T) {
	for _, raw := range []string{`{"coverage":[],"comparisons":[],"controls":[],"accepted":true}`, `{"coverage":[]} {}`, `{"comparisons":[{"id":"x","configurations":[{"id":"on","directories":[],"passing":true}]}]}`} {
		if _, err := decodeSuiteDeclaration(strings.NewReader(raw)); err == nil {
			t.Fatalf("invalid suite declaration accepted: %s", raw)
		}
	}
	plan, err := decodeSuiteDeclaration(
		strings.NewReader(
			`{"coverage":["/recording"],"comparisons":[],"controls":[]}`,
		),
	)
	if err != nil || len(plan.Coverage) != 1 {
		t.Fatalf("valid suite declaration rejected: %+v %v", plan, err)
	}
}
