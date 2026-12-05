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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIOProfileCatalogMatchesPinnedRegistry(t *testing.T) {
	wantFamilies := map[string]int{
		"profilesEmpty":        17,
		"profilesMiniature":    20,
		"profilesForgeStress":  30,
		"profilesPlutuscall":   13,
		"profilesK3":           3,
		"profilesModel":        4,
		"profilesChainsync":    4,
		"profilesIdle":         2,
		"profilesTracerOnly":   1,
		"profilesDense":        1,
		"profilesDish":         4,
		"profilesScalingLocal": 1,
		"profilesScalingCloud": 6,
		"profilesCloud":        38,
	}
	wantApplicability := map[string]map[string]int{
		"profilesEmpty": {IOProfileApplicabilityInScope: 17},
		"profilesMiniature": {
			IOProfileApplicabilityInScope:       19,
			IOProfileApplicabilityNotApplicable: 1,
		},
		"profilesForgeStress": {
			IOProfileApplicabilityInScope:       22,
			IOProfileApplicabilityNotApplicable: 8,
		},
		"profilesPlutuscall":   {IOProfileApplicabilityInScope: 13},
		"profilesK3":           {IOProfileApplicabilityInScope: 3},
		"profilesModel":        {IOProfileApplicabilityInScope: 4},
		"profilesChainsync":    {IOProfileApplicabilityInScope: 4},
		"profilesIdle":         {IOProfileApplicabilityInScope: 2},
		"profilesTracerOnly":   {IOProfileApplicabilityNotApplicable: 1},
		"profilesDense":        {IOProfileApplicabilityInScope: 1},
		"profilesDish":         {IOProfileApplicabilityInScope: 4},
		"profilesScalingLocal": {IOProfileApplicabilityInScope: 1},
		"profilesScalingCloud": {
			IOProfileApplicabilityInScope:       5,
			IOProfileApplicabilityNotApplicable: 1,
		},
		"profilesCloud": {
			IOProfileApplicabilityInScope:       36,
			IOProfileApplicabilityNotApplicable: 2,
		},
	}
	wantResolution := map[string]map[string]int{
		"profilesEmpty": {IOProfileResolutionInputsRepresented: 17},
		"profilesMiniature": {
			IOProfileResolutionInputsRepresented: 19,
			IOProfileResolutionNotApplicable:     1,
		},
		"profilesForgeStress": {
			IOProfileResolutionInputsRepresented: 22,
			IOProfileResolutionNotApplicable:     8,
		},
		"profilesPlutuscall":   {IOProfileResolutionInputsRepresented: 13},
		"profilesK3":           {IOProfileResolutionInputsRepresented: 3},
		"profilesModel":        {IOProfileResolutionInputsRepresented: 4},
		"profilesChainsync":    {IOProfileResolutionInputsRepresented: 4},
		"profilesIdle":         {IOProfileResolutionInputsRepresented: 2},
		"profilesTracerOnly":   {IOProfileResolutionNotApplicable: 1},
		"profilesDense":        {IOProfileResolutionInputsRepresented: 1},
		"profilesDish":         {IOProfileResolutionInputsRepresented: 4},
		"profilesScalingLocal": {IOProfileResolutionInputsRepresented: 1},
		"profilesScalingCloud": {
			IOProfileResolutionInputsRepresented: 5,
			IOProfileResolutionNotApplicable:     1,
		},
		"profilesCloud": {
			IOProfileResolutionInputsRepresented: 36,
			IOProfileResolutionNotApplicable:     2,
		},
	}
	wantScenarios := map[string]string{
		"profilesChainsync":  "chainsync",
		"profilesIdle":       "idle",
		"profilesTracerOnly": "tracer-only",
	}
	gotFamilies := make(map[string]int, len(wantFamilies))
	gotApplicability := make(map[string]map[string]int, len(wantFamilies))
	gotResolution := make(map[string]map[string]int, len(wantFamilies))
	gotNames := make(map[string]bool, 144)
	for _, entry := range IOProfileCatalog() {
		require.False(
			t,
			gotNames[entry.Name],
			"duplicate profile %s",
			entry.Name,
		)
		gotNames[entry.Name] = true
		gotFamilies[entry.Family]++
		if gotApplicability[entry.Family] == nil {
			gotApplicability[entry.Family] = make(map[string]int)
		}
		gotApplicability[entry.Family][entry.Applicability.Disposition]++
		if gotResolution[entry.Family] == nil {
			gotResolution[entry.Family] = make(map[string]int)
		}
		gotResolution[entry.Family][entry.ResolutionInputContract.State]++
		require.NotEmpty(t, entry.Source)
		wantScenario := wantScenarios[entry.Family]
		if wantScenario == "" {
			wantScenario = "fixed-loaded"
		}
		require.Equal(t, wantScenario, entry.Scenario)
		require.NoError(t, validateIOProfileScenario("catalog", entry.Scenario))
		require.NoError(t, entry.Applicability.validate())
		require.NoError(
			t,
			entry.ResolutionInputContract.validate(entry.Applicability),
		)
		require.Contains(t, []string{
			IOProfilePopulationDefined,
			IOProfilePopulationSuppliedBaseline,
			IOProfilePopulationLaterCurrent,
		}, entry.PopulationIdentity)
	}
	require.Len(t, gotNames, 144)
	require.Equal(t, wantFamilies, gotFamilies)
	require.Equal(t, wantApplicability, gotApplicability)
	require.Equal(t, wantResolution, gotResolution)
}

func TestIOProfileCatalogRepresentsOnlyPinnedCloudDeployments(t *testing.T) {
	want := []string{
		"ci-bench-nomadperf",
		"ci-test-nomadperf",
		"default-nomadperf",
		"fast-nomadperf",
		"fast-nomadperfssd",
		"latency-nomadperf",
		"latency-nomadperfssd",
		"plutus-drep100k-nomadperf",
		"plutus-drep10k-nomadperf",
		"plutus-drep1k-nomadperf",
		"plutus-nomadperf",
		"plutus-secp-ecdsa-nomadperf",
		"plutus-secp-schnorr-nomadperf",
		"plutus-volt-memx15-nomadperf",
		"plutus-volt-memx2-nomadperf",
		"plutus-volt-nomadperf",
		"plutus-voting-double-volt-nomadperf",
		"plutus-voting-utxo-volt-nomadperf",
		"plutus-voting-volt-nomadperf",
		"plutus24-nomadperf",
		"plutusv3-blst-nomadperf",
		"plutusv3-blst-stepx15-nomadperf",
		"plutusv3-blst-stepx2-nomadperf",
		"plutusv3-expmod-nomadperf",
		"plutusv3-ripemd-nomadperf",
		"plutusv3-ripemd-stepx15-nomadperf",
		"plutusv3-ripemd-stepx2-nomadperf",
		"plutusv3-volt-nomadperf",
		"plutusv3-voltv11-nomadperf",
		"utxoscale-solo-12M64G-nomadperfssd",
		"utxoscale-solo-24M64G-nomadperfssd",
		"value-drep100k-nomadperf",
		"value-drep10k-nomadperf",
		"value-drep1k-nomadperf",
		"value-nomadperf",
		"value-nomadperfssd",
		"value-volt-cgmem-nomadperf",
		"value-volt-nomadperf",
		"value-voting-double-volt-nomadperf",
		"value-voting-utxo-volt-nomadperf",
		"value-voting-volt-nomadperf",
	}
	got := make([]string, 0, len(want))
	for _, entry := range IOProfileCatalog() {
		if entry.ResolutionInputContract.RequiresDeployment {
			require.Equal(
				t,
				IOProfileResolutionInputsRepresented,
				entry.ResolutionInputContract.State,
			)
			require.Equal(
				t,
				IOProfileApplicabilityInScope,
				entry.Applicability.Disposition,
			)
			got = append(got, entry.Name)
		}
	}
	slices.Sort(got)
	require.Equal(t, want, got)
}

func TestIOProfileCatalogKeepsSuppliedBaselineDistinct(t *testing.T) {
	supplied := ioProfileCatalogByName["forge-stress-pre"]
	later := ioProfileCatalogByName["forge-stress"]
	require.Equal(
		t,
		IOProfilePopulationSuppliedBaseline,
		supplied.PopulationIdentity,
	)
	require.Equal(t, IOProfilePopulationLaterCurrent, later.PopulationIdentity)
	require.NotEqual(t, supplied.PopulationIdentity, later.PopulationIdentity)
	require.Equal(t,
		IOProfilePopulationSuppliedBaseline,
		ioProfileCatalogByName["value-nomadperf"].PopulationIdentity,
	)
}

func TestIOProfileInventoryRequiresEveryReasonedApplicabilityDecision(
	t *testing.T,
) {
	inventory := PinnedIOProfileInventory()
	require.NoError(t, inventory.Validate())
	require.Equal(t,
		tracerOnlyProfileApplicability,
		inventory.Profiles["tracer-only"],
	)
	require.Equal(t,
		rtsProfileApplicability,
		inventory.Profiles["forge-stress-pre-rtsA4m"],
	)
	require.Equal(t,
		requiredProfileApplicability,
		inventory.Profiles["value-nomadperf"],
	)
	delete(inventory.Profiles, "tracer-only")
	require.ErrorContains(
		t,
		inventory.Validate(),
		"lacks applicability for tracer-only",
	)

	inventory = PinnedIOProfileInventory()
	inventory.Profiles["trace-bench"] = IOProfileApplicability{
		Disposition: IOProfileApplicabilityInScope,
	}
	require.ErrorContains(
		t,
		inventory.Validate(),
		"trace-bench: missing reason",
	)

	inventory = PinnedIOProfileInventory()
	inventory.Profiles["invented-profile"] = IOProfileApplicability{
		Disposition: IOProfileApplicabilityNotApplicable,
		Reason:      "not registered",
	}
	require.ErrorContains(
		t,
		inventory.Validate(),
		"unknown profile invented-profile",
	)
}

func TestIOProfileInventoryRejectsDecisionDrift(t *testing.T) {
	inventory := PinnedIOProfileInventory()
	decision := inventory.Profiles["trace-bench"]
	decision.Reason = "different non-empty reason"
	inventory.Profiles["trace-bench"] = decision
	require.ErrorContains(
		t,
		inventory.Validate(),
		"trace-bench differs from pinned catalog decision",
	)
}

func TestIOProfileAnalysisInventoryPinsEveryStandardReport(t *testing.T) {
	t.Parallel()
	inventory := PinnedIOProfileAnalysisInventory()
	require.NoError(t, inventory.Validate())
	require.Len(t, inventory.Profiles, 144)

	standard := 0
	performance := 0
	off := 0
	outOfScope := 0
	for _, entry := range IOProfileCatalog() {
		contract := inventory.Profiles[entry.Name]
		switch contract.Disposition {
		case IOProfileAnalysisRequired:
			switch contract.Mode {
			case IOProfileAnalysisModeStandard:
				standard++
				require.ElementsMatch(t, []string{
					IOProfileAnalysisClusterPerformance,
					IOProfileAnalysisBlockPropagation,
				}, contract.ReportKinds, entry.Name)
			case IOProfileAnalysisModePerformance:
				performance++
				require.Equal(t, []string{
					IOProfileAnalysisClusterPerformance,
				}, contract.ReportKinds, entry.Name)
			default:
				t.Fatalf(
					"profile %s has unknown required analysis mode %s",
					entry.Name,
					contract.Mode,
				)
			}
			require.Equal(
				t,
				ioProfileRequiredInputs,
				contract.RequiredInputs,
				entry.Name,
			)
		case IOProfileAnalysisNotApplicable:
			require.Empty(t, contract.ReportKinds, entry.Name)
			require.Empty(t, contract.RequiredInputs, entry.Name)
			if entry.Name == "devops" {
				off++
				require.Equal(
					t,
					IOProfileAnalysisModeOff,
					contract.Mode,
				)
			} else {
				outOfScope++
				require.Empty(t, contract.Mode, entry.Name)
				require.Equal(
					t,
					IOProfileApplicabilityNotApplicable,
					entry.Applicability.Disposition,
					entry.Name,
				)
			}
		default:
			t.Fatalf(
				"profile %s has unknown analysis disposition %s",
				entry.Name,
				contract.Disposition,
			)
		}
	}
	require.Equal(t, 126, standard)
	require.Equal(t, 4, performance)
	require.Equal(t, 1, off)
	require.Equal(t, 13, outOfScope)
}

func TestIOProfileAnalysisInventoryReturnsIndependentContracts(t *testing.T) {
	t.Parallel()
	inventory := PinnedIOProfileAnalysisInventory()
	contract := inventory.Profiles["fast-solo"]
	contract.ReportKinds[0] = "changed"
	contract.RequiredInputs[0] = "changed"
	inventory.Profiles["fast-solo"] = contract

	fresh := PinnedIOProfileAnalysisInventory()
	require.Equal(
		t,
		IOProfileAnalysisClusterPerformance,
		fresh.Profiles["fast-solo"].ReportKinds[0],
	)
	require.Equal(
		t,
		ioProfileRequiredInputs[0],
		fresh.Profiles["fast-solo"].RequiredInputs[0],
	)

	catalog := IOProfileCatalog()
	catalog[0].Analysis.ReportKinds[0] = "changed"
	require.Equal(
		t,
		IOProfileAnalysisClusterPerformance,
		IOProfileCatalog()[0].Analysis.ReportKinds[0],
	)
}

func TestIOProfileAnalysisInventoryPinsProfileOverrides(t *testing.T) {
	t.Parallel()
	t.Run("devops analysisOff", func(t *testing.T) {
		inventory := PinnedIOProfileAnalysisInventory()
		devops := inventory.Profiles["devops"]
		require.Equal(t, IOProfileAnalysisNotApplicable, devops.Disposition)
		require.Equal(t, IOProfileAnalysisModeOff, devops.Mode)
		require.Empty(t, devops.ReportKinds)
		require.Empty(t, devops.RequiredInputs)
		require.Equal(
			t,
			"profile explicitly disables IO analysis",
			devops.Reason,
		)

		inventory.Profiles["devops"] = cloneIOProfileAnalysisContract(
			standardProfileAnalysis,
		)
		require.ErrorContains(
			t,
			inventory.Validate(),
			"standard analysis mode does not match the pinned profile",
		)
	})
	t.Run("idle analysisStandard", func(t *testing.T) {
		idle := PinnedIOProfileAnalysisInventory().Profiles["idle"]
		require.Equal(t, IOProfileAnalysisRequired, idle.Disposition)
		require.Equal(t, IOProfileAnalysisModeStandard, idle.Mode)
		require.ElementsMatch(t, []string{
			IOProfileAnalysisClusterPerformance,
			IOProfileAnalysisBlockPropagation,
		}, idle.ReportKinds)
	})

	chainSyncProfiles := []string{
		"chainsync-early-byron",
		"chainsync-early-byron-notracer",
		"chainsync-early-alonzo",
		"chainsync-early-alonzo-notracer",
	}
	for _, name := range chainSyncProfiles {
		t.Run(name+" analysisPerformance", func(t *testing.T) {
			inventory := PinnedIOProfileAnalysisInventory()
			contract := inventory.Profiles[name]
			require.Equal(
				t,
				IOProfileAnalysisRequired,
				contract.Disposition,
			)
			require.Equal(
				t,
				IOProfileAnalysisModePerformance,
				contract.Mode,
			)
			require.Equal(t, []string{
				IOProfileAnalysisClusterPerformance,
			}, contract.ReportKinds)
			require.Equal(
				t,
				ioProfileRequiredInputs,
				contract.RequiredInputs,
			)
			require.Equal(
				t,
				"ChainSync analysisPerformance requires a ClusterPerf report",
				contract.Reason,
			)

			contract.ReportKinds = append(
				contract.ReportKinds,
				IOProfileAnalysisBlockPropagation,
			)
			inventory.Profiles[name] = contract
			require.ErrorContains(
				t,
				inventory.Validate(),
				"performance analysis requires its complete report set",
			)
		})
	}
}

func TestIOProfileAnalysisInventoryRejectsIncompleteContracts(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		mutate func(*IOProfileAnalysisInventory)
		want   string
	}{
		"source revision": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				inventory.SourceRevision = "changed"
			},
			want: "unknown or unpinned",
		},
		"missing profile": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				delete(inventory.Profiles, "fast-solo")
			},
			want: "lacks fast-solo",
		},
		"unknown profile": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				inventory.Profiles["invented"] = standardProfileAnalysis
			},
			want: "unknown profile invented",
		},
		"missing reason": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["fast-solo"]
				contract.Reason = ""
				inventory.Profiles["fast-solo"] = contract
			},
			want: "fast-solo: missing reason",
		},
		"changed reason": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["fast-solo"]
				contract.Reason = "different non-empty reason"
				inventory.Profiles["fast-solo"] = contract
			},
			want: "differs from the pinned catalog decision",
		},
		"missing report kind": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["fast-solo"]
				contract.ReportKinds = contract.ReportKinds[:1]
				inventory.Profiles["fast-solo"] = contract
			},
			want: "standard analysis requires its complete report set",
		},
		"duplicate report kind": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["fast-solo"]
				contract.ReportKinds[1] = contract.ReportKinds[0]
				inventory.Profiles["fast-solo"] = contract
			},
			want: "duplicate report kind",
		},
		"invalid report kind": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["fast-solo"]
				contract.ReportKinds[0] = "invented"
				inventory.Profiles["fast-solo"] = contract
			},
			want: "unknown report kind invented",
		},
		"missing required input": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["fast-solo"]
				contract.RequiredInputs = contract.RequiredInputs[:len(contract.RequiredInputs)-1]
				inventory.Profiles["fast-solo"] = contract
			},
			want: "lacks complete resolved profile inputs",
		},
		"duplicate required input": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["fast-solo"]
				contract.RequiredInputs[len(contract.RequiredInputs)-1] =
					contract.RequiredInputs[0]
				inventory.Profiles["fast-solo"] = contract
			},
			want: "duplicate required profile input",
		},
		"standard analysis on ChainSync": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				inventory.Profiles["chainsync-early-byron"] =
					cloneIOProfileAnalysisContract(standardProfileAnalysis)
			},
			want: "standard analysis mode does not match the pinned profile",
		},
		"reports on non-applicable profile": {
			mutate: func(inventory *IOProfileAnalysisInventory) {
				contract := inventory.Profiles["tracer-only"]
				contract.ReportKinds = []string{
					IOProfileAnalysisClusterPerformance,
				}
				inventory.Profiles["tracer-only"] = contract
			},
			want: "retains reports or required inputs",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			inventory := PinnedIOProfileAnalysisInventory()
			test.mutate(&inventory)
			require.ErrorContains(t, inventory.Validate(), test.want)
		})
	}
}

func TestIOProfileResolutionUsesApplicabilityAndInputContracts(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		profile     string
		family      string
		population  string
		disposition string
		resolution  string
		reason      string
	}{
		{
			name: "chainsync tracer scenario", profile: "chainsync-early-byron",
			family: "profilesChainsync", population: IOProfilePopulationDefined,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
		{
			name: "chainsync Dingo-only scenario", profile: "chainsync-early-byron-notracer",
			family: "profilesChainsync", population: IOProfilePopulationDefined,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
		{
			name: "tracer-only scenario", profile: "tracer-only",
			family: "profilesTracerOnly", population: IOProfilePopulationDefined,
			disposition: IOProfileApplicabilityNotApplicable, resolution: IOProfileResolutionNotApplicable,
			reason: "no measured node process",
		},
		{
			name: "GHC runtime options", profile: "forge-stress-pre-rtsA4m",
			family: "profilesForgeStress", population: IOProfilePopulationSuppliedBaseline,
			disposition: IOProfileApplicabilityNotApplicable, resolution: IOProfileResolutionNotApplicable,
			reason: "GHC runtime options do not apply",
		},
		{
			name: "cardano-node LSMT", profile: "ci-bench-lsmt",
			family: "profilesMiniature", population: IOProfilePopulationDefined,
			disposition: IOProfileApplicabilityNotApplicable, resolution: IOProfileResolutionNotApplicable,
			reason: "LSMT UTxO storage does not apply",
		},
		{
			name: "multi-pool host", profile: "ci-test-dense10",
			family: "profilesDense", population: IOProfilePopulationDefined,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
		{
			name: "cloud deployment", profile: "value-nomadperf",
			family: "profilesCloud", population: IOProfilePopulationSuppliedBaseline,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
		{
			name: "scaling cloud deployment", profile: "value-nomadperfssd",
			family: "profilesScalingCloud", population: IOProfilePopulationSuppliedBaseline,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
		{
			name: "latency scenario", profile: "latency-nomadperf",
			family: "profilesCloud", population: IOProfilePopulationDefined,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
		{
			name: "voting scenario", profile: "value-voting-volt-nomadperf",
			family: "profilesCloud", population: IOProfilePopulationSuppliedBaseline,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
		{
			name: "cgroup scenario", profile: "value-volt-cgmem-nomadperf",
			family: "profilesCloud", population: IOProfilePopulationSuppliedBaseline,
			disposition: IOProfileApplicabilityInScope, resolution: IOProfileResolutionInputsRepresented,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			entry := ioProfileCatalogByName[test.profile]
			require.Equal(t, test.disposition, entry.Applicability.Disposition)
			require.Equal(
				t,
				test.resolution,
				entry.ResolutionInputContract.State,
			)
			if test.resolution == IOProfileResolutionInputsRepresented {
				return
			}
			if test.resolution == IOProfileResolutionMissingContract {
				profile, declared := ioChainSyncProfileFixture(t, test.profile)
				require.ErrorContains(t, profile.Validate(
					0,
					nil,
					declared,
				), test.reason)
				return
			}
			profile, declared := ioProfileFixture(t)
			profile.Name = test.profile
			profile.Family = test.family
			profile.PopulationIdentity = test.population
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), test.reason)
		})
	}
}

func TestChainSyncInventoryRepresentsTracerBackedInputs(t *testing.T) {
	t.Parallel()
	want := map[string]IOProfileResolutionInputContract{
		"chainsync-early-byron":           chainsyncTracerProfileResolution,
		"chainsync-early-byron-notracer":  chainsyncProfileResolution,
		"chainsync-early-alonzo":          chainsyncTracerProfileResolution,
		"chainsync-early-alonzo-notracer": chainsyncProfileResolution,
	}
	for _, entry := range IOProfileCatalog() {
		contract, ok := want[entry.Name]
		if !ok {
			continue
		}
		require.Equal(t, contract, entry.ResolutionInputContract)
		delete(want, entry.Name)
	}
	require.Empty(t, want)
}

func TestIOProfileCatalogPinsChainSyncReferenceCoordinates(t *testing.T) {
	t.Parallel()
	want := map[string]IOProfileChainSyncReference{
		"chainsync-early-byron":          chainSyncReference(10, 237_599, 0, 0),
		"chainsync-early-byron-notracer": chainSyncReference(10, 237_599, 0, 0),
		"chainsync-early-alonzo": chainSyncReference(
			1_800, 38_901_589, 1_799, 37_173_650,
		),
		"chainsync-early-alonzo-notracer": chainSyncReference(
			1_800, 38_901_589, 1_799, 37_173_650,
		),
	}
	for name, reference := range want {
		entry := ioProfileCatalogByName[name]
		require.True(t, reference.equal(entry.ChainSyncReference), name)
		require.Equal(t, "chainsync", entry.Scenario, name)
		require.Equal(
			t,
			IOProfileResolutionInputsRepresented,
			entry.ResolutionInputContract.State,
			name,
		)
		require.Equal(
			t,
			reference.ChainDBServer.MainnetChunk,
			reference.ChainDBServer.CertifiedPrefix.LastImmutable,
			name,
		)
		require.Equal(
			t,
			reference.Explorer.MainnetChunk,
			reference.Explorer.CertifiedPrefix.LastImmutable,
			name,
		)
		require.NotZero(t, reference.Explorer.CertifiedPrefix.Tip.Slot, name)
	}
}

func TestIOProfileCatalogPinsCertifiedChainSyncBoundaries(t *testing.T) {
	t.Parallel()
	type boundary struct {
		chunk uint64
		slot  uint64
		hash  string
	}
	tests := map[string]struct {
		server   boundary
		explorer boundary
	}{
		"chainsync-early-byron": {
			server: boundary{
				chunk: 10,
				slot:  237_599,
				hash:  "2a5fd14ba10583ba912ec75e03f24179d187ab7f37dcf769558952c954af2b22",
			},
			explorer: boundary{
				chunk: 0,
				slot:  21_599,
				hash:  "3bd04916b6bc2ad849d519cfae4ffe3b1a1660c098dbcd3e884073dd54bc8911",
			},
		},
		"chainsync-early-alonzo": {
			server: boundary{
				chunk: 1_800,
				slot:  38_901_589,
				hash:  "2a972ef4ed1fb04df21cca2a28f77a7698d154d16cccacc95cacc6b2dd5ea589",
			},
			explorer: boundary{
				chunk: 1_799,
				slot:  38_879_990,
				hash:  "50a8ddda37f14e1aff56a6276224b30d1299f4cc7b5a4878fed8a907c3983f40",
			},
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reference := ioProfileChainSyncReferences[name]
			for _, role := range []struct {
				got  IOProfileChainSyncRole
				want boundary
			}{
				{got: reference.ChainDBServer, want: test.server},
				{got: reference.Explorer, want: test.explorer},
			} {
				require.Equal(
					t,
					role.want.chunk,
					role.got.CertifiedPrefix.LastImmutable,
				)
				require.Equal(
					t,
					role.want.slot,
					role.got.CertifiedPrefix.Tip.Slot,
				)
				require.Equal(
					t,
					role.want.hash,
					role.got.CertifiedPrefix.Tip.Hash,
				)
				require.Equal(
					t,
					"mainnet",
					role.got.CertifiedPrefix.Artifact.Network,
				)
				require.Equal(
					t,
					"789ab6b326f81513a40e521b2f0b853b4003b2b65b18424217345ea95b571205",
					role.got.CertifiedPrefix.Artifact.Digest,
				)
				require.Equal(
					t,
					"b730a5fe5e8419db523f95e91abda83f09b7539fcdeb9cd50527c20e8917e370",
					role.got.CertifiedPrefix.Artifact.CertificateHash,
				)
				require.Equal(
					t,
					"6b28c0efb6b704ef23719197d566da202a64a48609cfb5728f2f3fa568a8f28d",
					role.got.CertifiedPrefix.MerkleRoot,
				)
			}
		})
	}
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
