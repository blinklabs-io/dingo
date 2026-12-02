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
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func ioProfileFixture(t *testing.T) (IOProfileResolution, map[string]string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "resolved-profile.json")
	require.NoError(t, os.WriteFile(path, []byte(`{
		"name":"fast",
		"genesis":{
			"slot_duration":1,
			"epoch_length":600,
			"active_slots_coeff":0.050,
			"parameter_k":3,
			"utxo":4000000,
			"dreps":1000
		},
		"derived":{
			"delegators_effective":1000000,
			"utxo_stuffed":4000000,
			"genesis_future_offset":100.25
		}
	}`), 0o600))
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
		Genesis: IOProfileGenesis{
			SlotDurationNS:         1_000_000_000,
			EpochLength:            600,
			ActiveSlotsCoefficient: "1/20",
			SecurityParameter:      3,
			UTxO:                   4_000_000,
			StakeDelegators:        1_000_000,
			DReps:                  1_000,
			FutureOffsetNS:         100_250_000_000,
		},
		Inputs: inputs,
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

	profile, declared = ioProfileFixture(t)
	profile.Inputs["resolved-profile"] = IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "missing resolved profile",
	}
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "must be an artifact")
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

func TestIOProfileResolutionPinsResolvedGenesisGeometry(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	changes := map[string]func(*IOProfileGenesis){
		"slot duration":          func(g *IOProfileGenesis) { g.SlotDurationNS++ },
		"epoch length":           func(g *IOProfileGenesis) { g.EpochLength++ },
		"active slots":           func(g *IOProfileGenesis) { g.ActiveSlotsCoefficient = "1/10" },
		"security parameter":     func(g *IOProfileGenesis) { g.SecurityParameter++ },
		"UTxO population":        func(g *IOProfileGenesis) { g.UTxO++ },
		"delegator population":   func(g *IOProfileGenesis) { g.StakeDelegators++ },
		"DRep population":        func(g *IOProfileGenesis) { g.DReps++ },
		"future-start allowance": func(g *IOProfileGenesis) { g.FutureOffsetNS++ },
	}
	for name, change := range changes {
		name, change := name, change
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			candidate := profile
			change(&candidate.Genesis)
			require.ErrorContains(t, candidate.Validate(
				candidate.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "genesis geometry differs")
		})
	}
}

func TestIOProfileResolutionRejectsMalformedResolvedGeometry(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(map[string]any){
		"name mismatch": func(profile map[string]any) {
			profile["name"] = "ci-test"
		},
		"fractional epoch": func(profile map[string]any) {
			profile["genesis"].(map[string]any)["epoch_length"] = 1.5
		},
		"UTxO disagreement": func(profile map[string]any) {
			profile["derived"].(map[string]any)["utxo_stuffed"] = 3_999_999
		},
		"inexact nanoseconds": func(profile map[string]any) {
			profile["genesis"].(map[string]any)["slot_duration"] = 0.0000000001
		},
	} {
		name, mutate := name, mutate
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			path := profile.Inputs["resolved-profile"].Path
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			mutate(document)
			raw, err = json.Marshal(document)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, raw, 0o600))
			digest, err := FileSHA256(path)
			require.NoError(t, err)
			declared[path] = digest
			for key, input := range profile.Inputs {
				if input.Path == path {
					input.SHA256 = digest
					profile.Inputs[key] = input
				}
			}
			require.Error(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			))
		})
	}
}
