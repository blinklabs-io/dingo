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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

const ioAnalysisArtifactName = "io-analysis.json"

// IOAnalysisReference identifies the exact stock locli report consumed by an
// analysis artifact without retaining its machine-local path.
type IOAnalysisReference struct {
	Artifact string `json:"artifact"`
	SHA256   string `json:"sha256"`
}

// IOAnalysisArtifact is the self-contained differential result for one sealed
// trial. Reference and projected reports use the same normalized metric shape.
type IOAnalysisArtifact struct {
	SourceRevision  string                    `json:"source_revision"`
	ReportKind      IOReportKind              `json:"report_kind"`
	ReferenceInput  IOAnalysisReference       `json:"reference_input"`
	Reference       IOAnalysisReport          `json:"reference"`
	Projected       IOProjectedAnalysisReport `json:"projected"`
	ProjectedReport json.RawMessage           `json:"projected_report"`
	Comparison      IOReportComparison        `json:"comparison"`
}

// WriteTrialArtifacts writes the verified resource result and, when declared,
// its IO report projection and differential comparison. Existing result files
// are never replaced.
func WriteTrialArtifacts(
	directory string,
	analysis *experiment.IOAnalysisPlan,
) error {
	if analysis == nil {
		return WriteResourceRecording(directory)
	}
	if err := analysis.Validate(nil); err != nil {
		return err
	}
	recording, err := ReadResourceRecording(directory)
	if err != nil {
		return err
	}
	ioArtifact, err := buildIOAnalysisArtifact(*analysis, recording)
	if err != nil {
		return err
	}
	if err = writeResourceRecording(directory, recording); err != nil {
		return err
	}
	return writeIOAnalysisArtifact(directory, *ioArtifact)
}

func buildIOAnalysisArtifact(
	analysis experiment.IOAnalysisPlan,
	recording *ResourceRecording,
) (*IOAnalysisArtifact, error) {
	raw, err := os.ReadFile(analysis.ReferenceReport)
	if err != nil {
		return nil, err
	}
	return buildIOAnalysisArtifactFromReference(analysis, raw, recording)
}

func buildIOAnalysisArtifactFromReference(
	analysis experiment.IOAnalysisPlan,
	raw []byte,
	recording *ResourceRecording,
) (*IOAnalysisArtifact, error) {
	if recording == nil {
		return nil, errors.New("IO analysis lacks a resource recording")
	}
	if analysis.SourceRevision != experiment.IOProfileSourceRevision ||
		!filepath.IsAbs(analysis.ReferenceReport) ||
		analysis.ReferenceReportSHA256 == "" {
		return nil, errors.New("IO analysis lacks a pinned reference report")
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != analysis.ReferenceReportSHA256 {
		return nil, errors.New("IO analysis report digest mismatch")
	}
	reference, err := DecodeIOStockAnalysisReport(raw)
	if err != nil {
		return nil, err
	}
	nodes := make([]IOReportProjectionNode, 0, len(recording.Nodes))
	for _, node := range recording.Nodes {
		if !node.Eligible {
			continue
		}
		nodes = append(nodes, IOReportProjectionNode{
			Name:         node.Name,
			SlotCadence:  node.IOSlotCadence,
			Transactions: node.IOTransactionProjection,
			HighCPU:      node.IOHighCPUSpans,
		})
	}
	var projected IOProjectedAnalysisReport
	var projectedRaw []byte
	switch reference.Kind {
	case IOReportKindClusterPerformance:
		projected, err = ProjectIOClusterAnalysisReport(reference, nodes)
		if err == nil {
			projectedRaw, err = EncodeIOClusterAnalysisReport(projected.Report)
		}
	case IOReportKindBlockPropagation:
		projected, err = ProjectIOBlockPropAnalysisReport(reference, recording)
		if err == nil {
			projectedRaw, err = EncodeIOBlockPropAnalysisReport(projected.Report)
		}
	default:
		err = errors.New("IO analysis report has an unsupported report kind")
	}
	if err != nil {
		return nil, err
	}
	return &IOAnalysisArtifact{
		SourceRevision: experiment.IOProfileSourceRevision,
		ReportKind:     reference.Kind,
		ReferenceInput: IOAnalysisReference{
			Artifact: filepath.Base(analysis.ReferenceReport),
			SHA256:   analysis.ReferenceReportSHA256,
		},
		Reference:       reference,
		Projected:       projected,
		ProjectedReport: projectedRaw,
		Comparison:      CompareProjectedIOAnalysisReport(reference, projected),
	}, nil
}

func writeIOAnalysisArtifact(
	directory string,
	artifact IOAnalysisArtifact,
) (resultErr error) {
	file, err := os.OpenFile(
		filepath.Join(directory, ioAnalysisArtifactName),
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0o600,
	)
	if err != nil {
		return err
	}
	defer func() {
		resultErr = errors.Join(resultErr, file.Sync(), file.Close())
	}()
	return json.NewEncoder(file).Encode(artifact)
}
