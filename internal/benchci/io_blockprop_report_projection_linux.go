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
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ioBlockPropReportSpecs pins the complete BlockProp CDF interface from
// cardano-node-workbench revision a50e4069858cdd53c5dee0d56e3c443943c0390d.
// Dingo does not currently record an exact population for any of these CDFs.
var ioBlockPropReportSpecs = []IOReportProjectionSpec{
	{"/bpPropagation/cdf0.50", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.80", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.90", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.92", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.94", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.96", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.98", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf1.00", "BlockProp propagation population", "seconds", false},
	{"/cdfBlockSize", "BlockProp whole-block size estimate", "bytes", false},
	{"/cdfBlocksChainedRatio", "BlockProp chained-block population", "ratio", false},
	{"/cdfBlocksFilteredRatio", "BlockProp filtered-block population", "ratio", false},
	{"/cdfBlocksPerHost", "BlockProp per-host block population", "blocks", false},
	{"/cdfForgerAdoption", "BlockProp forger adoption population", "seconds", false},
	{"/cdfForgerAnnounce", "BlockProp forger announcement population", "seconds", false},
	{
		"/cdfForgerAnnounceCum",
		"BlockProp cumulative forger announcement population",
		"seconds",
		false,
	},
	{"/cdfForgerBlkCtx", "BlockProp forger block-context population", "seconds", false},
	{"/cdfForgerForge", "BlockProp forge population", "seconds", false},
	{"/cdfForgerLead", "BlockProp leadership population", "seconds", false},
	{"/cdfForgerLgrState", "BlockProp forger ledger-state population", "seconds", false},
	{"/cdfForgerLgrView", "BlockProp forger ledger-view population", "seconds", false},
	{"/cdfForgerMemSnap", "BlockProp forger mempool-snapshot population", "seconds", false},
	{"/cdfForgerSend", "BlockProp forger send population", "seconds", false},
	{"/cdfForgerStart", "BlockProp forger start population", "seconds", false},
	{"/cdfForgerTicked", "BlockProp forger ticked-ledger population", "seconds", false},
	{"/cdfHeightBattle", "BlockProp height-battle population", "blocks", false},
	{"/cdfPeerAdoption", "BlockProp peer adoption population", "seconds", false},
	{"/cdfPeerAnnounce", "BlockProp peer announcement population", "seconds", false},
	{"/cdfPeerFetch", "BlockProp peer fetch population", "seconds", false},
	{"/cdfPeerFetchFirst", "BlockProp first-fetch population", "seconds", false},
	{"/cdfPeerNoticeFirst", "BlockProp first-notice population", "seconds", false},
	{"/cdfPeerRequest", "BlockProp peer request population", "seconds", false},
	{"/cdfPeerSend", "BlockProp peer send population", "seconds", false},
	{"/cdfSlotBattle", "BlockProp slot-battle population", "blocks", false},
}

// IOBlockPropReportManifest returns the pinned locli BlockProp CDF path
// contract. The returned slice is independent of the package manifest.
func IOBlockPropReportManifest() []IOReportProjectionSpec {
	return slices.Clone(ioBlockPropReportSpecs)
}

func validateIOBlockPropReference(reference IOAnalysisReport) error {
	if len(reference.Metrics) != len(ioBlockPropReportSpecs) {
		return fmt.Errorf(
			"reference IO BlockProp report has %d CDF metrics; want %d",
			len(reference.Metrics),
			len(ioBlockPropReportSpecs),
		)
	}
	seen := make(map[string]bool, len(reference.Metrics))
	for _, metric := range reference.Metrics {
		if metric.Path == "" || seen[metric.Path] {
			return errors.New(
				"reference IO BlockProp report has an empty or duplicate metric path",
			)
		}
		seen[metric.Path] = true
	}
	for _, spec := range ioBlockPropReportSpecs {
		if !seen[spec.Path] {
			return fmt.Errorf(
				"reference IO BlockProp report is missing required metric %s",
				spec.Path,
			)
		}
	}
	return nil
}

func ioBlockPropUnavailable(path string) string {
	if path == "/cdfBlockSize" {
		return "recorded BodySize is body bytes rather than locli's whole-block estimate, and accepted filtered publications can be noncanonical or rolled back"
	}
	if path == "/cdfPeerAdoption" ||
		path == "/cdfPeerAnnounce" ||
		path == "/cdfPeerFetch" ||
		path == "/cdfPeerFetchFirst" ||
		path == "/cdfPeerNoticeFirst" ||
		path == "/cdfPeerRequest" ||
		path == "/cdfPeerSend" ||
		strings.HasPrefix(path, "/bpPropagation/") {
		return "recorded propagation evidence is censored and cannot reproduce the stock BlockProp population"
	}
	return "required stock BlockProp population is not recorded"
}

// ProjectIOBlockPropAnalysisReport records every pinned BlockProp CDF as
// unavailable. Censored propagation observations, body-only sizes and
// publications without canonical-chain proof are never relabeled as stock
// BlockProp populations.
func ProjectIOBlockPropAnalysisReport(
	reference IOAnalysisReport,
) (IOProjectedAnalysisReport, error) {
	result := IOProjectedAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
		Report: IOAnalysisReport{
			SourceRevision: experiment.IOProfileSourceRevision,
			Kind:           IOReportKindBlockPropagation,
		},
	}
	if reference.SourceRevision != experiment.IOProfileSourceRevision {
		return result, errors.New(
			"reference IO report has an unsupported source revision",
		)
	}
	if reference.Kind != IOReportKindBlockPropagation {
		return result, errors.New(
			"reference IO report is not a BlockProp report",
		)
	}
	if err := validateIOBlockPropReference(reference); err != nil {
		return result, err
	}
	for _, spec := range ioBlockPropReportSpecs {
		field := IOReportProjectionField{
			Path:   spec.Path,
			Source: spec.Source,
			Unit:   spec.Unit,
		}
		field.Unavailable = ioBlockPropUnavailable(spec.Path)
		result.Fields = append(result.Fields, field)
	}
	return result, nil
}
