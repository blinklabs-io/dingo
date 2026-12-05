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
	"io"
	"os"
	"path/filepath"
	"reflect"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ReadIOAnalysisArtifact reads one published differential and independently
// rebuilds it from the replayed resource recording and the relocated,
// byte-attested stock report. An incompatible differential is valid evidence;
// only disagreement with the rebuilt result is an artifact verification error.
func ReadIOAnalysisArtifact(
	directory string,
	analysis experiment.IOAnalysisPlan,
	relocatedReferenceReport string,
	recording *ResourceRecording,
) (*IOAnalysisArtifact, error) {
	if recording == nil {
		return nil, errors.New("IO analysis artifact lacks a resource recording")
	}
	if analysis.SourceRevision != experiment.IOProfileSourceRevision ||
		!filepath.IsAbs(analysis.ReferenceReport) ||
		analysis.ReferenceReportSHA256 == "" {
		return nil, errors.New("IO analysis artifact lacks a pinned declaration")
	}
	if err := verifyRecordedIOAnalysisDeclaration(recording, analysis); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(relocatedReferenceReport) {
		return nil, errors.New("IO analysis artifact reference is not absolute")
	}
	referenceRaw, err := os.ReadFile(relocatedReferenceReport)
	if err != nil {
		return nil, err
	}

	artifact, err := decodeIOAnalysisArtifact(
		filepath.Join(directory, ioAnalysisArtifactName),
	)
	if err != nil {
		return nil, err
	}
	projectedReport, err := encodeIOProjectedReport(
		artifact.ReportKind,
		artifact.Projected.Report,
	)
	if err != nil {
		return nil, err
	}
	if err = equalIOProjectedReport(
		artifact.ProjectedReport,
		projectedReport,
	); err != nil {
		return nil, errors.New(
			"IO analysis artifact projected report differs from its normalized projection",
		)
	}

	expected, err := buildIOAnalysisArtifactFromReference(
		analysis,
		referenceRaw,
		recording,
	)
	if err != nil {
		return nil, err
	}
	if artifact.SourceRevision != expected.SourceRevision {
		return nil, errors.New("IO analysis artifact source revision mismatch")
	}
	if artifact.ReportKind != expected.ReportKind {
		return nil, errors.New("IO analysis artifact report kind mismatch")
	}
	if artifact.ReferenceInput != expected.ReferenceInput {
		return nil, errors.New("IO analysis artifact reference identity mismatch")
	}
	if !reflect.DeepEqual(artifact.Reference, expected.Reference) {
		return nil, errors.New("IO analysis artifact reference report mismatch")
	}
	if !reflect.DeepEqual(artifact.Projected, expected.Projected) {
		return nil, errors.New("IO analysis artifact projection mismatch")
	}
	if err = equalIOProjectedReport(
		artifact.ProjectedReport,
		expected.ProjectedReport,
	); err != nil {
		return nil, errors.New("IO analysis artifact projected report mismatch")
	}
	if !reflect.DeepEqual(artifact.Comparison, expected.Comparison) {
		return nil, errors.New("IO analysis artifact comparison mismatch")
	}
	return artifact, nil
}

func verifyRecordedIOAnalysisDeclaration(
	recording *ResourceRecording,
	analysis experiment.IOAnalysisPlan,
) error {
	var plan resourcePlan
	if err := json.Unmarshal(recording.Plan, &plan); err != nil {
		return err
	}
	if plan.IOAnalysis == nil {
		return errors.New("resource recording lacks its IO analysis declaration")
	}
	if *plan.IOAnalysis != analysis {
		return errors.New(
			"resource recording IO analysis declaration differs from the supplied declaration",
		)
	}
	declared := false
	for _, process := range resourcePlanProcesses(&plan) {
		digest, ok := process.InputFiles[analysis.ReferenceReport]
		if !ok {
			continue
		}
		if digest != analysis.ReferenceReportSHA256 {
			return errors.New(
				"resource recording process input differs from its IO analysis digest",
			)
		}
		declared = true
	}
	if !declared {
		return errors.New(
			"resource recording processes do not declare the IO analysis report input",
		)
	}
	return nil
}

func decodeIOAnalysisArtifact(path string) (*IOAnalysisArtifact, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var artifact IOAnalysisArtifact
	if err = decoder.Decode(&artifact); err != nil {
		return nil, err
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("IO analysis artifact has trailing JSON")
	}
	if err = rejectDuplicateJSONKeys(raw); err != nil {
		return nil, err
	}
	return &artifact, nil
}

func encodeIOProjectedReport(
	kind IOReportKind,
	report IOAnalysisReport,
) ([]byte, error) {
	switch kind {
	case IOReportKindClusterPerformance:
		return EncodeIOClusterAnalysisReport(report)
	case IOReportKindBlockPropagation:
		return EncodeIOBlockPropAnalysisReport(report)
	default:
		return nil, errors.New("IO analysis artifact has an unsupported report kind")
	}
}

func equalIOProjectedReport(actual, expected []byte) error {
	decode := func(raw []byte) (any, error) {
		if err := rejectDuplicateJSONKeys(raw); err != nil {
			return nil, err
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		var trailing any
		if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
			return nil, errors.New("projected report has trailing JSON")
		}
		return value, nil
	}
	actualValue, err := decode(actual)
	if err != nil {
		return err
	}
	expectedValue, err := decode(expected)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(actualValue, expectedValue) {
		return errors.New("projected reports differ")
	}
	return nil
}
