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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIOProfileCatalogMatchesPinnedRegistry(t *testing.T) {
	wantFamilies := map[string]int{
		"empty":        17,
		"miniature":    20,
		"forge-stress": 30,
		"plutuscall":   13,
		"k3":           3,
		"model":        4,
		"scenario":     7,
		"legacy":       5,
		"scaling":      7,
		"cloud":        38,
	}
	gotFamilies := make(map[string]int, len(wantFamilies))
	gotNames := make(map[string]bool, 144)
	for _, entry := range IOProfileCatalog() {
		require.False(t, gotNames[entry.Name], "duplicate profile %s", entry.Name)
		gotNames[entry.Name] = true
		gotFamilies[entry.Family]++
		require.NotEmpty(t, entry.Source)
		require.Contains(t, []string{
			IOProfilePopulationDefined,
			IOProfilePopulationSuppliedBaseline,
			IOProfilePopulationLaterCurrent,
		}, entry.PopulationIdentity)
	}
	require.Len(t, gotNames, 144)
	require.Equal(t, wantFamilies, gotFamilies)
}

func TestIOProfileCatalogKeepsSuppliedBaselineDistinct(t *testing.T) {
	supplied := ioProfileCatalogByName["forge-stress-pre"]
	later := ioProfileCatalogByName["forge-stress"]
	require.Equal(t, IOProfilePopulationSuppliedBaseline, supplied.PopulationIdentity)
	require.Equal(t, IOProfilePopulationLaterCurrent, later.PopulationIdentity)
	require.NotEqual(t, supplied.PopulationIdentity, later.PopulationIdentity)
	require.Equal(t,
		IOProfilePopulationSuppliedBaseline,
		ioProfileCatalogByName["value-nomadperf"].PopulationIdentity,
	)
}

func TestIOProfileInventoryRequiresEveryReasonedApplicabilityDecision(t *testing.T) {
	inventory := completeIOProfileInventory()
	inventory.Profiles["tracer-only"] = IOProfileApplicability{
		Disposition: IOProfileApplicabilityNotApplicable,
		Reason:      "forwarding-only profile has no measured node workload",
	}
	inventory.Profiles["forge-stress-pre-rtsA4m"] = IOProfileApplicability{
		Disposition: IOProfileApplicabilityNotApplicable,
		Reason:      "GHC runtime tuning is implementation-specific",
	}
	require.NoError(t, inventory.Validate())

	delete(inventory.Profiles, "tracer-only")
	require.ErrorContains(t, inventory.Validate(), "lacks applicability for tracer-only")

	inventory = completeIOProfileInventory()
	inventory.Profiles["trace-bench"] = IOProfileApplicability{
		Disposition: IOProfileApplicabilityInScope,
	}
	require.ErrorContains(t, inventory.Validate(), "trace-bench: missing reason")

	inventory = completeIOProfileInventory()
	inventory.Profiles["invented-profile"] = IOProfileApplicability{
		Disposition: IOProfileApplicabilityNotApplicable,
		Reason:      "not registered",
	}
	require.ErrorContains(t, inventory.Validate(), "unknown profile invented-profile")
}

func TestIOProfileResolutionRequiresCatalogIdentity(t *testing.T) {
	profile, declared := ioProfileFixture(t)

	profile.Name = "invented-profile"
	err := profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	)
	if err == nil {
		t.Fatal("unregistered IO profile was accepted")
	}
	require.ErrorContains(t, err, "unknown or unpinned")

	profile, declared = ioProfileFixture(t)
	profile.Family = "cloud"
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "unknown or unpinned")

	profile, declared = ioProfileFixture(t)
	profile.PopulationIdentity = IOProfilePopulationSuppliedBaseline
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "unknown or unpinned")
}

func completeIOProfileInventory() IOProfileInventory {
	profiles := make(map[string]IOProfileApplicability, len(ioProfileCatalog))
	for _, entry := range ioProfileCatalog {
		profiles[entry.Name] = IOProfileApplicability{
			Disposition: IOProfileApplicabilityInScope,
			Reason:      "matched execution required",
		}
	}
	return IOProfileInventory{
		SourceRevision: IOProfileSourceRevision,
		Profiles:       profiles,
	}
}
