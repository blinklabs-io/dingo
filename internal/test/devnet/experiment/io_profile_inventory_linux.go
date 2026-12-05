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
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
)

const (
	// IOProfilePopulationSuppliedBaseline is the datasetOct2021 population
	// supplied by the pinned registry: 4M UTxOs and 1M delegators.
	IOProfilePopulationSuppliedBaseline = "dataset-oct-2021-4m-utxo-1m-delegators"
	// IOProfilePopulationLaterCurrent is the distinct datasetCurrent population:
	// 10M UTxOs and 1.3M delegators.
	IOProfilePopulationLaterCurrent = "dataset-current-10m-utxo-1.3m-delegators"
	// IOProfilePopulationDefined means that the named profile defines another
	// population. Its resolved dataset remains a required checksummed input.
	IOProfilePopulationDefined = "profile-defined"

	IOProfileApplicabilityInScope       = "in-scope"
	IOProfileApplicabilityNotApplicable = "not-applicable"

	IOProfileResolutionInputsRepresented = "inputs-represented"
	IOProfileResolutionMissingContract   = "missing-contract"
	IOProfileResolutionNotApplicable     = "not-applicable"

	// IOProfileAnalysisRequired marks profiles that require stock report
	// analysis for compatibility acceptance.
	IOProfileAnalysisRequired = "required"
	// IOProfileAnalysisNotApplicable marks profiles and scenarios for which the
	// standard stock reports cannot establish Dingo compatibility.
	IOProfileAnalysisNotApplicable = "not-applicable"

	// IOProfileAnalysisModeStandard identifies workbench standard analysis.
	IOProfileAnalysisModeStandard = "standard"
	// IOProfileAnalysisModePerformance identifies workbench performance-only
	// analysis.
	IOProfileAnalysisModePerformance = "performance"
	// IOProfileAnalysisModeOff identifies profiles that explicitly disable
	// workbench analysis.
	IOProfileAnalysisModeOff = "off"

	// IOProfileAnalysisClusterPerformance identifies locli's ClusterPerf report.
	IOProfileAnalysisClusterPerformance = "cluster_performance"
	// IOProfileAnalysisBlockPropagation identifies locli's BlockProp report.
	IOProfileAnalysisBlockPropagation = "block_propagation"
)

// IOProfileApplicability records whether a pinned profile belongs in the
// Dingo controlled-network benchmark's scope. Resolution support is recorded
// separately so an unimplemented registry shape remains required work.
type IOProfileApplicability struct {
	Disposition string `json:"disposition"`
	Reason      string `json:"reason"`
}

// IOProfileResolutionInputContract records whether IOProfileResolution can
// faithfully bind an applicable profile's required resolved inputs. It does
// not establish that the current preparer topology or generic runner can
// execute the profile.
type IOProfileResolutionInputContract struct {
	State              string `json:"state"`
	Reason             string `json:"reason"`
	RequiresDeployment bool   `json:"requires_deployment"`
}

// IOProfileAnalysisContract records the stock reports and resolved profile
// input decisions required to establish analysis compatibility for one
// profile. RequiredInputs names complete resolved-profile declarations, each
// of which still retains its own artifact or non-applicability disposition. A
// profile can remain in execution scope while generic IO analysis is not
// applicable to its scenario.
type IOProfileAnalysisContract struct {
	Disposition    string   `json:"disposition"`
	Mode           string   `json:"mode,omitempty"`
	ReportKinds    []string `json:"report_kinds"`
	RequiredInputs []string `json:"required_inputs"`
	Reason         string   `json:"reason"`
}

// IOProfileCatalogEntry is one statically registered profile at
// IOProfileSourceRevision. Source names the defining module under
// bench/cardano-profile/src/Cardano/Benchmarking/Profile.
type IOProfileCatalogEntry struct {
	Name                    string                           `json:"name"`
	Family                  string                           `json:"family"`
	Scenario                string                           `json:"scenario"`
	PopulationIdentity      string                           `json:"population_identity"`
	Source                  string                           `json:"source"`
	Applicability           IOProfileApplicability           `json:"applicability"`
	ResolutionInputContract IOProfileResolutionInputContract `json:"resolution_input_contract"`
	Analysis                IOProfileAnalysisContract        `json:"analysis"`
	ChainSyncReference      *IOProfileChainSyncReference     `json:"chainsync_reference,omitempty"`
}

const (
	emptyProfileSource       = "Builtin/Empty.hs"
	miniatureProfileSource   = "Builtin/Miniature.hs"
	forgeStressProfileSource = "Builtin/ForgeStress.hs"
	plutuscallProfileSource  = "Builtin/Plutuscall.hs"
	k3ProfileSource          = "Builtin/K3.hs"
	modelProfileSource       = "Builtin/Model.hs"
	chainsyncProfileSource   = "Builtin/Scenario/Chainsync.hs"
	idleProfileSource        = "Builtin/Scenario/Idle.hs"
	tracerOnlyProfileSource  = "Builtin/Scenario/TracerOnly.hs"
	denseProfileSource       = "Builtin/Legacy/Dense.hs"
	dishProfileSource        = "Builtin/Legacy/Dish.hs"
	scalingProfileSource     = "Extra/Scaling.hs"
	cloudProfileSource       = "Builtin/Cloud.hs"
)

var (
	standardProfileAnalysis = IOProfileAnalysisContract{
		Disposition: IOProfileAnalysisRequired,
		Mode:        IOProfileAnalysisModeStandard,
		ReportKinds: []string{
			IOProfileAnalysisClusterPerformance,
			IOProfileAnalysisBlockPropagation,
		},
		RequiredInputs: slices.Clone(ioProfileRequiredInputs),
		Reason:         "standard IO analysis requires ClusterPerf and BlockProp reports",
	}
	chainSyncProfileAnalysis = IOProfileAnalysisContract{
		Disposition: IOProfileAnalysisRequired,
		Mode:        IOProfileAnalysisModePerformance,
		ReportKinds: []string{
			IOProfileAnalysisClusterPerformance,
		},
		RequiredInputs: slices.Clone(ioProfileRequiredInputs),
		Reason:         "ChainSync analysisPerformance requires a ClusterPerf report",
	}
	offProfileAnalysis = IOProfileAnalysisContract{
		Disposition: IOProfileAnalysisNotApplicable,
		Mode:        IOProfileAnalysisModeOff,
		Reason:      "profile explicitly disables IO analysis",
	}
	requiredProfileApplicability = IOProfileApplicability{
		Disposition: IOProfileApplicabilityInScope,
		Reason:      "required IO benchmark profile",
	}
	rtsProfileApplicability = IOProfileApplicability{
		Disposition: IOProfileApplicabilityNotApplicable,
		Reason:      "GHC runtime options do not apply to Dingo",
	}
	lsmtProfileApplicability = IOProfileApplicability{
		Disposition: IOProfileApplicabilityNotApplicable,
		Reason:      "cardano-node LSMT UTxO storage does not apply to Dingo",
	}
	tracerOnlyProfileApplicability = IOProfileApplicability{
		Disposition: IOProfileApplicabilityNotApplicable,
		Reason:      "tracer-only scenario has no measured node process",
	}
	representedProfileResolution = IOProfileResolutionInputContract{
		State:  IOProfileResolutionInputsRepresented,
		Reason: "required resolved inputs are represented",
	}
	cloudProfileResolution = IOProfileResolutionInputContract{
		State:              IOProfileResolutionInputsRepresented,
		Reason:             "required resolved inputs are represented",
		RequiresDeployment: true,
	}
	chainsyncProfileResolution = IOProfileResolutionInputContract{
		State:  IOProfileResolutionInputsRepresented,
		Reason: "required no-tracer ChainSync inputs are represented",
	}
	chainsyncTracerProfileResolution = IOProfileResolutionInputContract{
		State:  IOProfileResolutionInputsRepresented,
		Reason: "required tracer-backed ChainSync inputs are represented",
	}
	idleProfileResolution = IOProfileResolutionInputContract{
		State:  IOProfileResolutionInputsRepresented,
		Reason: "required resolved inputs are represented",
	}
	latencyProfileResolution = IOProfileResolutionInputContract{
		State:              IOProfileResolutionInputsRepresented,
		Reason:             "required resolved inputs are represented",
		RequiresDeployment: true,
	}
	votingProfileResolution = IOProfileResolutionInputContract{
		State:              IOProfileResolutionInputsRepresented,
		Reason:             "required resolved inputs are represented",
		RequiresDeployment: true,
	}
	cgroupProfileResolution = IOProfileResolutionInputContract{
		State:              IOProfileResolutionInputsRepresented,
		Reason:             "required resolved inputs are represented",
		RequiresDeployment: true,
	}
	notApplicableProfileResolution = IOProfileResolutionInputContract{
		State:  IOProfileResolutionNotApplicable,
		Reason: "profile does not apply to Dingo resolution",
	}
)

var ioProfileChainSyncReferences = map[string]IOProfileChainSyncReference{
	"chainsync-early-byron":          chainSyncReference(10, 237_599, 0, 0),
	"chainsync-early-byron-notracer": chainSyncReference(10, 237_599, 0, 0),
	"chainsync-early-alonzo": chainSyncReference(
		1_800, 38_901_589, 1_799, 37_173_650,
	),
	"chainsync-early-alonzo-notracer": chainSyncReference(
		1_800, 38_901_589, 1_799, 37_173_650,
	),
}

func chainSyncReference(
	serverChunk uint64,
	serverSnapshot uint64,
	explorerChunk uint64,
	explorerSnapshot uint64,
) IOProfileChainSyncReference {
	return IOProfileChainSyncReference{
		Preset: "mainnet",
		ChainDBServer: IOProfileChainSyncRole{
			Role:               IOProfileChainSyncRoleChainDBServer,
			MainnetChunk:       serverChunk,
			LedgerSnapshotSlot: serverSnapshot,
			CertifiedPrefix:    chainSyncCertifiedPrefix(serverChunk),
		},
		Explorer: IOProfileChainSyncRole{
			Role:               IOProfileChainSyncRoleExplorer,
			MainnetChunk:       explorerChunk,
			LedgerSnapshotSlot: explorerSnapshot,
			CertifiedPrefix:    chainSyncCertifiedPrefix(explorerChunk),
		},
		ShutdownOnSlotSynced: serverSnapshot,
	}
}

var chainSyncCertifiedArtifact = mithrilidentity.Artifact{
	Backend:         mithrilidentity.BackendV2,
	Network:         "mainnet",
	Digest:          "789ab6b326f81513a40e521b2f0b853b4003b2b65b18424217345ea95b571205",
	Epoch:           671,
	LastImmutable:   9_476,
	CertificateHash: "b730a5fe5e8419db523f95e91abda83f09b7539fcdeb9cd50527c20e8917e370",
}

func chainSyncCertifiedPrefix(
	lastImmutable uint64,
) mithrilidentity.Prefix {
	points := map[uint64]mithrilidentity.Point{
		0: {
			Slot: 21_599,
			Hash: "3bd04916b6bc2ad849d519cfae4ffe3b1a1660c098dbcd3e884073dd54bc8911",
		},
		10: {
			Slot: 237_599,
			Hash: "2a5fd14ba10583ba912ec75e03f24179d187ab7f37dcf769558952c954af2b22",
		},
		1_799: {
			Slot: 38_879_990,
			Hash: "50a8ddda37f14e1aff56a6276224b30d1299f4cc7b5a4878fed8a907c3983f40",
		},
		1_800: {
			Slot: 38_901_589,
			Hash: "2a972ef4ed1fb04df21cca2a28f77a7698d154d16cccacc95cacc6b2dd5ea589",
		},
	}
	point, ok := points[lastImmutable]
	if !ok {
		panic(fmt.Sprintf(
			"missing certified ChainSync boundary for chunk %d",
			lastImmutable,
		))
	}
	return mithrilidentity.Prefix{
		Artifact:      chainSyncCertifiedArtifact,
		MerkleRoot:    "6b28c0efb6b704ef23719197d566da202a64a48609cfb5728f2f3fa568a8f28d",
		LastImmutable: lastImmutable,
		Tip:           point,
	}
}

var ioProfileCatalog = catalogEntries(
	// profilesEmpty
	profileNames(
		"profilesEmpty",
		IOProfilePopulationDefined,
		emptyProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"fast-solo",
		"fast",
		"fast-notracer",
		"fast-plutus",
		"ci-test",
		"ci-test-notracer",
		"ci-test-plutus",
		"ci-test-v12",
		"ci-test-hydra",
		"trace-bench",
		"trace-bench-notracer",
		"trace-full",
		"default",
		"plutus",
		"plutus-secp-ecdsa",
		"plutus-secp-schnorr",
		"epoch-transition",
	),
	// profilesMiniature
	profileNames(
		"profilesMiniature",
		IOProfilePopulationDefined,
		miniatureProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"ci-bench",
		"ci-bench-notracer",
		"ci-bench-drep",
		"ci-bench-plutus",
		"ci-bench-v11-plutus",
		"ci-bench-v11-plutusv3",
		"ci-bench-plutus24",
		"ci-bench-plutus-secp-ecdsa",
		"ci-bench-plutus-secp-schnorr",
		"ci-bench-plutusv3-blst",
		"ci-bench-plutusv3-ripemd",
		"ci-bench-plutusv3-ripemd-step2x",
		"10",
		"10-notracer",
		"10-plutus",
		"6-dense",
		"6-dense-1h",
		"6-dense-1h-timeseries",
		"6-dense-4h",
	),
	profileNames(
		"profilesMiniature",
		IOProfilePopulationDefined,
		miniatureProfileSource,
		lsmtProfileApplicability,
		notApplicableProfileResolution,
		"ci-bench-lsmt",
	),
	// profilesForgeStress using datasetCurrent.
	profileNames(
		"profilesForgeStress",
		IOProfilePopulationLaterCurrent,
		forgeStressProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"forge-stress-solo-xs",
		"forge-stress-solo",
		"forge-stress-plutus-solo",
		"forge-stress-plutusv3-solo",
		"forge-stress",
		"forge-stress-notracer",
		"forge-stress-plutus",
		"forge-stress-large",
	),
	// profilesForgeStress using the supplied datasetOct2021 baseline.
	profileNames(
		"profilesForgeStress",
		IOProfilePopulationSuppliedBaseline,
		forgeStressProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"forge-stress-pre-solo-xs",
		"forge-stress-pre-solo",
		"forge-stress-pre-solo-xl",
		"forge-stress-pre-plutus-solo",
		"fschain-768k-xs",
		"fschain-768k",
		"fschain-6912k-xs",
		"fschain-6912k",
		"fschain-6912k-replay",
		"fschain-8io",
		"forge-stress-pre",
		"forge-stress-pre-notracer",
		"forge-stress-pre-plutus",
		"forge-stress-pre-large",
	),
	profileNames(
		"profilesForgeStress",
		IOProfilePopulationSuppliedBaseline,
		forgeStressProfileSource,
		rtsProfileApplicability,
		notApplicableProfileResolution,
		"forge-stress-pre-rtsA4m",
		"forge-stress-pre-rtsA64m",
		"forge-stress-pre-rtsN3",
		"forge-stress-pre-rtsA4mN3",
		"forge-stress-pre-rtsA64mN3",
		"forge-stress-pre-rtsxn",
		"forge-stress-pre-large-rtsN3",
		"forge-stress-pre-large-rtsN4",
	),
	// profilesPlutuscall
	profileNames(
		"profilesPlutuscall",
		IOProfilePopulationDefined,
		plutuscallProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"plutuscall-loop",
		"plutuscall-loop-memx2",
		"plutuscall-secp-ecdsa",
		"plutuscall-secp-ecdsa-stepx2",
		"plutuscall-secp-schnorr",
		"plutuscall-secp-schnorr-stepx2",
		"plutuscall-volt-loop",
		"plutuscall-volt-blst",
		"plutuscall-volt-ripemd",
		"plutuscall-voltv11-ripemd",
		"plutuscall-voltv11-schnorrv3",
		"plutuscall-voltv11-mscalmul",
		"plutuscall-voltv11-expmod",
	),
	// profilesK3
	profileNames(
		"profilesK3",
		IOProfilePopulationLaterCurrent,
		k3ProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"k3-3ep-5kTx-10000kU-1300kD-64kbs-fixed-loaded",
		"k3-3ep-9kTx-10000kU-1300kD-64kbs-5tps-fixed-loaded",
		"k3-3ep-18kTx-10000kU-1300kD-64kbs-10tps-fixed-loaded",
	),
	// profilesModel using datasetCurrent.
	profileNames(
		"profilesModel",
		IOProfilePopulationLaterCurrent,
		modelProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"model-secp-ecdsa-stepx2",
		"model-secp-ecdsa",
		"model-value",
	),
	profileNames(
		"profilesModel",
		IOProfilePopulationDefined,
		modelProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"model-value-test",
	),
	// profilesChainsync, profilesIdle, and profilesTracerOnly.
	chainSyncProfileNames(
		"chainsync",
		"profilesChainsync",
		IOProfilePopulationDefined,
		chainsyncProfileSource,
		requiredProfileApplicability,
		chainsyncProfileResolution,
		"chainsync-early-byron",
		"chainsync-early-byron-notracer",
		"chainsync-early-alonzo",
		"chainsync-early-alonzo-notracer",
	),
	profileNamesForScenario(
		"idle",
		"profilesIdle",
		IOProfilePopulationDefined,
		idleProfileSource,
		requiredProfileApplicability,
		idleProfileResolution,
		"devops",
		"idle",
	),
	profileNamesForScenario(
		"tracer-only",
		"profilesTracerOnly",
		IOProfilePopulationDefined,
		tracerOnlyProfileSource,
		tracerOnlyProfileApplicability,
		notApplicableProfileResolution,
		"tracer-only",
	),
	// profilesDense and profilesDish.
	profileNames(
		"profilesDense",
		IOProfilePopulationDefined,
		denseProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"ci-test-dense10",
	),
	profileNames(
		"profilesDish",
		IOProfilePopulationDefined,
		dishProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"dish",
		"dish-10M",
		"dish-plutus",
		"dish-10M-plutus",
	),
	// profilesScalingLocal and profilesScalingCloud. The last profile uses the
	// supplied baseline; the other profiles have distinct explicit populations.
	profileNames(
		"profilesScalingLocal",
		IOProfilePopulationDefined,
		scalingProfileSource,
		requiredProfileApplicability,
		representedProfileResolution,
		"faststartup-24M",
	),
	profileNames(
		"profilesScalingCloud",
		IOProfilePopulationDefined,
		scalingProfileSource,
		requiredProfileApplicability,
		cloudProfileResolution,
		"utxoscale-solo-12M64G-nomadperfssd",
		"utxoscale-solo-24M64G-nomadperfssd",
		"fast-nomadperfssd",
	),
	profileNames(
		"profilesScalingCloud",
		IOProfilePopulationDefined,
		scalingProfileSource,
		rtsProfileApplicability,
		notApplicableProfileResolution,
		// The pinned definition distinguishes this profile with both
		// rtsHeapLimit 16384 and heapLimit 16384.
		"utxoscale-solo-12M16G-nomadperfssd",
	),
	profileNames(
		"profilesScalingCloud",
		IOProfilePopulationDefined,
		scalingProfileSource,
		requiredProfileApplicability,
		latencyProfileResolution,
		"latency-nomadperfssd",
	),
	profileNames(
		"profilesScalingCloud",
		IOProfilePopulationSuppliedBaseline,
		scalingProfileSource,
		requiredProfileApplicability,
		cloudProfileResolution,
		"value-nomadperfssd",
	),
	// profilesCloud release and voting profiles use datasetOct2021.
	profileNames(
		"profilesCloud",
		IOProfilePopulationSuppliedBaseline,
		cloudProfileSource,
		requiredProfileApplicability,
		cloudProfileResolution,
		"value-nomadperf",
		"value-drep1k-nomadperf",
		"value-drep10k-nomadperf",
		"value-drep100k-nomadperf",
		"value-volt-nomadperf",
		"plutus-nomadperf",
		"plutus-drep1k-nomadperf",
		"plutus-drep10k-nomadperf",
		"plutus-drep100k-nomadperf",
		"plutus24-nomadperf",
		"plutus-secp-ecdsa-nomadperf",
		"plutus-secp-schnorr-nomadperf",
		"plutus-volt-nomadperf",
		"plutusv3-volt-nomadperf",
		"plutusv3-voltv11-nomadperf",
		"plutus-volt-memx15-nomadperf",
		"plutus-volt-memx2-nomadperf",
		"plutusv3-blst-nomadperf",
		"plutusv3-blst-stepx15-nomadperf",
		"plutusv3-blst-stepx2-nomadperf",
		"plutusv3-ripemd-nomadperf",
		"plutusv3-ripemd-stepx15-nomadperf",
		"plutusv3-ripemd-stepx2-nomadperf",
		"plutusv3-expmod-nomadperf",
	),
	profileNames(
		"profilesCloud",
		IOProfilePopulationSuppliedBaseline,
		cloudProfileSource,
		lsmtProfileApplicability,
		notApplicableProfileResolution,
		"value-volt-lsmt-nomadperf",
		"plutus-volt-lsmt-nomadperf",
	),
	profileNames(
		"profilesCloud",
		IOProfilePopulationSuppliedBaseline,
		cloudProfileSource,
		requiredProfileApplicability,
		cgroupProfileResolution,
		"value-volt-cgmem-nomadperf",
	),
	profileNames(
		"profilesCloud",
		IOProfilePopulationSuppliedBaseline,
		cloudProfileSource,
		requiredProfileApplicability,
		votingProfileResolution,
		"value-voting-utxo-volt-nomadperf",
		"value-voting-volt-nomadperf",
		"value-voting-double-volt-nomadperf",
		"plutus-voting-utxo-volt-nomadperf",
		"plutus-voting-volt-nomadperf",
		"plutus-voting-double-volt-nomadperf",
	),
	profileNames(
		"profilesCloud",
		IOProfilePopulationDefined,
		cloudProfileSource,
		requiredProfileApplicability,
		cloudProfileResolution,
		"fast-nomadperf",
		"ci-test-nomadperf",
		"default-nomadperf",
		"ci-bench-nomadperf",
	),
	profileNames(
		"profilesCloud",
		IOProfilePopulationDefined,
		cloudProfileSource,
		requiredProfileApplicability,
		latencyProfileResolution,
		"latency-nomadperf",
	),
)

var ioProfileCatalogByName = func() map[string]IOProfileCatalogEntry {
	ret := make(map[string]IOProfileCatalogEntry, len(ioProfileCatalog))
	for _, entry := range ioProfileCatalog {
		ret[entry.Name] = entry
	}
	return ret
}()

// IOProfileCatalog returns a copy of the exact pinned static profile catalog.
func IOProfileCatalog() []IOProfileCatalogEntry {
	ret := slices.Clone(ioProfileCatalog)
	for index := range ret {
		ret[index].Analysis = cloneIOProfileAnalysisContract(
			ret[index].Analysis,
		)
		if ret[index].ChainSyncReference != nil {
			reference := *ret[index].ChainSyncReference
			ret[index].ChainSyncReference = &reference
		}
	}
	return ret
}

// IOProfileInventory binds one applicability decision to every catalog member.
// A partial or extended inventory is invalid. Catalog completeness does not
// establish that any in-scope profile has been executed.
type IOProfileInventory struct {
	SourceRevision string                            `json:"source_revision"`
	Profiles       map[string]IOProfileApplicability `json:"profiles"`
}

// Validate requires a reasoned applicability decision for exactly every
// profile registered at IOProfileSourceRevision.
func (i IOProfileInventory) Validate() error {
	if i.SourceRevision != IOProfileSourceRevision {
		return errors.New("unknown or unpinned IO profile inventory")
	}
	for _, entry := range ioProfileCatalog {
		decision, ok := i.Profiles[entry.Name]
		if !ok {
			return fmt.Errorf(
				"IO profile inventory lacks applicability for %s",
				entry.Name,
			)
		}
		if err := decision.validate(); err != nil {
			return fmt.Errorf(
				"IO profile inventory applicability for %s: %w",
				entry.Name,
				err,
			)
		}
		if decision != entry.Applicability {
			return fmt.Errorf(
				"IO profile inventory applicability for %s differs from pinned catalog decision",
				entry.Name,
			)
		}
		if err := validateIOProfileScenario("catalog", entry.Scenario); err != nil {
			return fmt.Errorf(
				"IO profile catalog scenario for %s: %w",
				entry.Name,
				err,
			)
		}
		if err := entry.ResolutionInputContract.validate(entry.Applicability); err != nil {
			return fmt.Errorf(
				"IO profile catalog resolution input contract for %s: %w",
				entry.Name,
				err,
			)
		}
		if err := entry.Analysis.validate(entry); err != nil {
			return fmt.Errorf(
				"IO profile catalog analysis contract for %s: %w",
				entry.Name,
				err,
			)
		}
		if entry.Scenario == "chainsync" {
			reference, ok := ioProfileChainSyncReferences[entry.Name]
			if !ok || !reference.equal(entry.ChainSyncReference) {
				return fmt.Errorf(
					"IO profile catalog ChainSync reference for %s differs from the pinned shape",
					entry.Name,
				)
			}
			if err := reference.validate(); err != nil {
				return fmt.Errorf(
					"IO profile catalog ChainSync reference for %s: %w",
					entry.Name,
					err,
				)
			}
		} else if entry.ChainSyncReference != nil {
			return fmt.Errorf(
				"IO profile catalog non-ChainSync profile %s has ChainSync reference state",
				entry.Name,
			)
		}
	}
	for name := range i.Profiles {
		if _, ok := ioProfileCatalogByName[name]; !ok {
			return fmt.Errorf(
				"IO profile inventory contains unknown profile %s",
				name,
			)
		}
	}
	return nil
}

// PinnedIOProfileInventory returns the controlled-network benchmark's exact
// applicability decision for every profile in the pinned registry.
func PinnedIOProfileInventory() IOProfileInventory {
	profiles := make(map[string]IOProfileApplicability, len(ioProfileCatalog))
	for _, entry := range ioProfileCatalog {
		profiles[entry.Name] = entry.Applicability
	}
	return IOProfileInventory{
		SourceRevision: IOProfileSourceRevision,
		Profiles:       profiles,
	}
}

// IOProfileAnalysisInventory binds the workbench analysis mode and report
// disposition to every pinned profile. It is separate from execution
// applicability because an in-scope profile can select performance-only or
// explicitly disabled analysis.
type IOProfileAnalysisInventory struct {
	SourceRevision string                               `json:"source_revision"`
	Profiles       map[string]IOProfileAnalysisContract `json:"profiles"`
}

// Validate requires the exact pinned analysis contract for every registered
// profile and rejects partial or extended inventories.
func (i IOProfileAnalysisInventory) Validate() error {
	if i.SourceRevision != IOProfileSourceRevision {
		return errors.New("unknown or unpinned IO profile analysis inventory")
	}
	for _, entry := range ioProfileCatalog {
		contract, ok := i.Profiles[entry.Name]
		if !ok {
			return fmt.Errorf(
				"IO profile analysis inventory lacks %s",
				entry.Name,
			)
		}
		if err := contract.validate(entry); err != nil {
			return fmt.Errorf(
				"IO profile analysis contract for %s: %w",
				entry.Name,
				err,
			)
		}
		if !contract.equal(entry.Analysis) {
			return fmt.Errorf(
				"IO profile analysis contract for %s differs from the pinned catalog decision",
				entry.Name,
			)
		}
	}
	for name := range i.Profiles {
		if _, ok := ioProfileCatalogByName[name]; !ok {
			return fmt.Errorf(
				"IO profile analysis inventory contains unknown profile %s",
				name,
			)
		}
	}
	return nil
}

// PinnedIOProfileAnalysisInventory returns the exact standard-report
// applicability contract for every profile in the pinned registry.
func PinnedIOProfileAnalysisInventory() IOProfileAnalysisInventory {
	profiles := make(
		map[string]IOProfileAnalysisContract,
		len(ioProfileCatalog),
	)
	for _, entry := range ioProfileCatalog {
		profiles[entry.Name] = cloneIOProfileAnalysisContract(entry.Analysis)
	}
	return IOProfileAnalysisInventory{
		SourceRevision: IOProfileSourceRevision,
		Profiles:       profiles,
	}
}

func (c IOProfileAnalysisContract) validate(
	entry IOProfileCatalogEntry,
) error {
	if strings.TrimSpace(c.Reason) == "" {
		return errors.New("missing reason")
	}
	switch c.Disposition {
	case IOProfileAnalysisRequired:
		if entry.Applicability.Disposition != IOProfileApplicabilityInScope {
			return errors.New("out-of-scope profile requires IO analysis")
		}
		switch c.Mode {
		case IOProfileAnalysisModeStandard:
			if entry.Scenario != "fixed-loaded" && entry.Name != "idle" {
				return errors.New(
					"standard analysis mode does not match the pinned profile",
				)
			}
		case IOProfileAnalysisModePerformance:
			if entry.Scenario != "chainsync" {
				return errors.New(
					"performance analysis mode requires a ChainSync profile",
				)
			}
		default:
			return errors.New("required analysis has an unknown mode")
		}
		if err := validateIOProfileAnalysisReports(
			c.Mode,
			c.ReportKinds,
		); err != nil {
			return err
		}
		if err := validateIOProfileAnalysisInputs(c.RequiredInputs); err != nil {
			return err
		}
	case IOProfileAnalysisNotApplicable:
		if len(c.ReportKinds) != 0 || len(c.RequiredInputs) != 0 {
			return errors.New(
				"non-applicable analysis retains reports or required inputs",
			)
		}
		if entry.Applicability.Disposition == IOProfileApplicabilityInScope {
			if entry.Name != "devops" || c.Mode != IOProfileAnalysisModeOff {
				return errors.New(
					"in-scope profile lacks its pinned analysis mode",
				)
			}
		} else if c.Mode != "" {
			return errors.New(
				"out-of-scope profile retains an analysis mode",
			)
		}
	default:
		return errors.New("unknown disposition")
	}
	return nil
}

func validateIOProfileAnalysisReports(mode string, kinds []string) error {
	want := map[string]bool{}
	switch mode {
	case IOProfileAnalysisModeStandard:
		want[IOProfileAnalysisClusterPerformance] = true
		want[IOProfileAnalysisBlockPropagation] = true
	case IOProfileAnalysisModePerformance:
		want[IOProfileAnalysisClusterPerformance] = true
	default:
		return errors.New("unknown analysis mode")
	}
	if len(kinds) != len(want) {
		return fmt.Errorf(
			"%s analysis requires its complete report set",
			mode,
		)
	}
	seen := make(map[string]bool, len(kinds))
	for _, kind := range kinds {
		switch kind {
		case IOProfileAnalysisClusterPerformance,
			IOProfileAnalysisBlockPropagation:
		default:
			return fmt.Errorf("unknown report kind %s", kind)
		}
		if seen[kind] {
			return fmt.Errorf("duplicate report kind %s", kind)
		}
		seen[kind] = true
	}
	for kind := range want {
		if !seen[kind] {
			return fmt.Errorf("%s analysis lacks report kind %s", mode, kind)
		}
	}
	return nil
}

func validateIOProfileAnalysisInputs(inputs []string) error {
	if len(inputs) != len(ioProfileRequiredInputs) {
		return errors.New(
			"required analysis lacks complete resolved profile inputs",
		)
	}
	wanted := make(map[string]bool, len(ioProfileRequiredInputs))
	for _, name := range ioProfileRequiredInputs {
		wanted[name] = true
	}
	seen := make(map[string]bool, len(inputs))
	for _, name := range inputs {
		if !wanted[name] {
			return fmt.Errorf("unknown required profile input %s", name)
		}
		if seen[name] {
			return fmt.Errorf("duplicate required profile input %s", name)
		}
		seen[name] = true
	}
	for name := range wanted {
		if !seen[name] {
			return fmt.Errorf("required analysis lacks profile input %s", name)
		}
	}
	return nil
}

func (c IOProfileAnalysisContract) equal(
	other IOProfileAnalysisContract,
) bool {
	return c.Disposition == other.Disposition &&
		c.Mode == other.Mode &&
		c.Reason == other.Reason &&
		slices.Equal(c.ReportKinds, other.ReportKinds) &&
		slices.Equal(c.RequiredInputs, other.RequiredInputs)
}

func (a IOProfileApplicability) validate() error {
	switch a.Disposition {
	case IOProfileApplicabilityInScope, IOProfileApplicabilityNotApplicable:
	default:
		return errors.New("unknown disposition")
	}
	if strings.TrimSpace(a.Reason) == "" {
		return errors.New("missing reason")
	}
	return nil
}

func (s IOProfileResolutionInputContract) validate(
	applicability IOProfileApplicability,
) error {
	if s.RequiresDeployment &&
		s.State != IOProfileResolutionInputsRepresented {
		return errors.New(
			"deployment requirement lacks represented resolution inputs",
		)
	}
	switch s.State {
	case IOProfileResolutionInputsRepresented,
		IOProfileResolutionMissingContract:
		if applicability.Disposition != IOProfileApplicabilityInScope {
			return errors.New(
				"resolution input contract requires an in-scope profile",
			)
		}
	case IOProfileResolutionNotApplicable:
		if applicability.Disposition != IOProfileApplicabilityNotApplicable {
			return errors.New(
				"in-scope profile lacks a resolution input-contract state",
			)
		}
	default:
		return errors.New("unknown resolution input-contract state")
	}
	if strings.TrimSpace(s.Reason) == "" {
		return errors.New("missing resolution input-contract reason")
	}
	return nil
}

func catalogEntries(groups ...[]IOProfileCatalogEntry) []IOProfileCatalogEntry {
	var ret []IOProfileCatalogEntry
	for _, group := range groups {
		ret = append(ret, group...)
	}
	return ret
}

func profileNames(
	family string,
	populationIdentity string,
	source string,
	applicability IOProfileApplicability,
	resolution IOProfileResolutionInputContract, names ...string,
) []IOProfileCatalogEntry {
	return profileNamesForScenario(
		"fixed-loaded",
		family,
		populationIdentity,
		source,
		applicability,
		resolution,
		names...,
	)
}

func profileNamesForScenario(
	scenario string,
	family string,
	populationIdentity string,
	source string,
	applicability IOProfileApplicability,
	resolution IOProfileResolutionInputContract, names ...string,
) []IOProfileCatalogEntry {
	ret := make([]IOProfileCatalogEntry, 0, len(names))
	for _, name := range names {
		ret = append(ret, IOProfileCatalogEntry{
			Name:                    name,
			Family:                  family,
			Scenario:                scenario,
			PopulationIdentity:      populationIdentity,
			Source:                  source,
			Applicability:           applicability,
			ResolutionInputContract: resolution,
			Analysis:                profileAnalysisContract(name, applicability),
		})
	}
	return ret
}

func profileAnalysisContract(
	name string,
	applicability IOProfileApplicability,
) IOProfileAnalysisContract {
	if applicability.Disposition != IOProfileApplicabilityInScope {
		return IOProfileAnalysisContract{
			Disposition: IOProfileAnalysisNotApplicable,
			Reason:      "profile is outside Dingo scope: " + applicability.Reason,
		}
	}
	if name == "devops" {
		return cloneIOProfileAnalysisContract(offProfileAnalysis)
	}
	if _, ok := ioProfileChainSyncReferences[name]; ok {
		return cloneIOProfileAnalysisContract(chainSyncProfileAnalysis)
	}
	return cloneIOProfileAnalysisContract(standardProfileAnalysis)
}

func cloneIOProfileAnalysisContract(
	contract IOProfileAnalysisContract,
) IOProfileAnalysisContract {
	contract.ReportKinds = slices.Clone(contract.ReportKinds)
	contract.RequiredInputs = slices.Clone(contract.RequiredInputs)
	return contract
}

func chainSyncProfileNames(
	scenario string,
	family string,
	populationIdentity string,
	source string,
	applicability IOProfileApplicability,
	resolution IOProfileResolutionInputContract,
	names ...string,
) []IOProfileCatalogEntry {
	ret := profileNamesForScenario(
		scenario,
		family,
		populationIdentity,
		source,
		applicability,
		resolution,
		names...,
	)
	for index := range ret {
		reference, ok := ioProfileChainSyncReferences[ret[index].Name]
		if !ok {
			panic(
				"missing pinned ChainSync reference shape for " + ret[index].Name,
			)
		}
		ret[index].ChainSyncReference = &reference
		if !strings.HasSuffix(ret[index].Name, "-notracer") {
			ret[index].ResolutionInputContract = chainsyncTracerProfileResolution
		}
	}
	return ret
}
