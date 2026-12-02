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

package experiment

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func ioProfileFixture(t *testing.T) (IOProfileResolution, map[string]string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "resolved-profile.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"name":"fast"}`), 0o600))
	digest, err := FileSHA256(path)
	require.NoError(t, err)
	inputs := make(map[string]IOProfileInput, len(ioProfileRequiredInputs))
	for _, name := range ioProfileRequiredInputs {
		inputs[name] = IOProfileInput{
			Disposition: "artifact",
			Path:        path,
			SHA256:      digest,
		}
	}
	delay := int64(0)
	return IOProfileResolution{
		SourceRevision:     IOProfileSourceRevision,
		Name:               "fast",
		Family:             "empty",
		PopulationIdentity: IOProfilePopulationDefined,
		MeasurementNS:      60_000_000_000,
		Inputs:             inputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": IOProfileSourceRevision,
		},
		NodeSettings: map[string]IOProfileNodeSettings{
			"node-0": {
				TransactionSubmissionStartupNS: &delay,
				StorageBackend:                 "immutable-db",
				RuntimeOptions:                 []string{},
				TracingMode:                    "structured",
				SnapshotPolicy:                 "disabled",
			},
		},
	}, map[string]string{path: digest}
}

func TestIOProfileResolutionRequiresCompletePinnedInputsAndSettings(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	delete(profile.Inputs, "filters")
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "lacks filters applicability")
}

func TestIOProfileResolutionRejectsUnattestedOrChangedArtifacts(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	input := profile.Inputs["dataset"]
	input.SHA256 = "different"
	profile.Inputs["dataset"] = input
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "not a declared process input")

	profile, declared = ioProfileFixture(t)
	input = profile.Inputs["dataset"]
	require.NoError(t, os.WriteFile(input.Path, []byte("changed"), 0o600))
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "digest mismatch")
}

func TestIOProfileResolutionPreservesApplicabilityAndEffectiveSettings(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	profile.Inputs["generator"] = IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "profile has no transaction workload",
	}
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	settings := profile.NodeSettings["node-0"]
	settings.RuntimeOptions = nil
	profile.NodeSettings["node-0"] = settings
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "incomplete effective node settings")
}

func TestIOProfileResolutionMatchesMeasuredPopulationAndDuration(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS+1,
		[]string{"node-0"},
		declared,
	), "duration differs")
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0", "node-1"},
		declared,
	), "lacks effective settings for node-1")

	profile.SourceRevision = "main"
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "unknown or unpinned")
}
