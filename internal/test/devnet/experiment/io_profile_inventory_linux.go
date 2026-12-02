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
)

// IOProfileCatalogEntry is one statically registered profile at
// IOProfileSourceRevision. Source names the defining module under
// bench/cardano-profile/src/Cardano/Benchmarking/Profile.
type IOProfileCatalogEntry struct {
	Name               string `json:"name"`
	Family             string `json:"family"`
	PopulationIdentity string `json:"population_identity"`
	Source             string `json:"source"`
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

var ioProfileCatalog = catalogEntries(
	// profilesEmpty
	profileNames("empty", IOProfilePopulationDefined, emptyProfileSource,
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
	profileNames("miniature", IOProfilePopulationDefined, miniatureProfileSource,
		"ci-bench",
		"ci-bench-lsmt",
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
	// profilesForgeStress using datasetCurrent.
	profileNames("forge-stress", IOProfilePopulationLaterCurrent, forgeStressProfileSource,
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
	profileNames("forge-stress", IOProfilePopulationSuppliedBaseline, forgeStressProfileSource,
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
		"forge-stress-pre-rtsA4m",
		"forge-stress-pre-rtsA64m",
		"forge-stress-pre-rtsN3",
		"forge-stress-pre-rtsA4mN3",
		"forge-stress-pre-rtsA64mN3",
		"forge-stress-pre-rtsxn",
		"forge-stress-pre-notracer",
		"forge-stress-pre-plutus",
		"forge-stress-pre-large",
		"forge-stress-pre-large-rtsN3",
		"forge-stress-pre-large-rtsN4",
	),
	// profilesPlutuscall
	profileNames("plutuscall", IOProfilePopulationDefined, plutuscallProfileSource,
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
	profileNames("k3", IOProfilePopulationLaterCurrent, k3ProfileSource,
		"k3-3ep-5kTx-10000kU-1300kD-64kbs-fixed-loaded",
		"k3-3ep-9kTx-10000kU-1300kD-64kbs-5tps-fixed-loaded",
		"k3-3ep-18kTx-10000kU-1300kD-64kbs-10tps-fixed-loaded",
	),
	// profilesModel using datasetCurrent.
	profileNames("model", IOProfilePopulationLaterCurrent, modelProfileSource,
		"model-secp-ecdsa-stepx2",
		"model-secp-ecdsa",
		"model-value",
	),
	profileNames("model", IOProfilePopulationDefined, modelProfileSource,
		"model-value-test",
	),
	// profilesChainsync, profilesIdle, and profilesTracerOnly.
	profileNames("scenario", IOProfilePopulationDefined, chainsyncProfileSource,
		"chainsync-early-byron",
		"chainsync-early-byron-notracer",
		"chainsync-early-alonzo",
		"chainsync-early-alonzo-notracer",
	),
	profileNames("scenario", IOProfilePopulationDefined, idleProfileSource,
		"devops",
		"idle",
	),
	profileNames("scenario", IOProfilePopulationDefined, tracerOnlyProfileSource,
		"tracer-only",
	),
	// profilesDense and profilesDish.
	profileNames("legacy", IOProfilePopulationDefined, denseProfileSource,
		"ci-test-dense10",
	),
	profileNames("legacy", IOProfilePopulationDefined, dishProfileSource,
		"dish",
		"dish-10M",
		"dish-plutus",
		"dish-10M-plutus",
	),
	// profilesScalingLocal and profilesScalingCloud. The last profile uses the
	// supplied baseline; the other profiles have distinct explicit populations.
	profileNames("scaling", IOProfilePopulationDefined, scalingProfileSource,
		"faststartup-24M",
		"utxoscale-solo-12M16G-nomadperfssd",
		"utxoscale-solo-12M64G-nomadperfssd",
		"utxoscale-solo-24M64G-nomadperfssd",
		"fast-nomadperfssd",
		"latency-nomadperfssd",
	),
	profileNames("scaling", IOProfilePopulationSuppliedBaseline, scalingProfileSource,
		"value-nomadperfssd",
	),
	// profilesCloud release and voting profiles use datasetOct2021.
	profileNames("cloud", IOProfilePopulationSuppliedBaseline, cloudProfileSource,
		"value-nomadperf",
		"value-drep1k-nomadperf",
		"value-drep10k-nomadperf",
		"value-drep100k-nomadperf",
		"value-volt-nomadperf",
		"value-volt-lsmt-nomadperf",
		"value-volt-cgmem-nomadperf",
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
		"plutus-volt-lsmt-nomadperf",
		"plutusv3-blst-nomadperf",
		"plutusv3-blst-stepx15-nomadperf",
		"plutusv3-blst-stepx2-nomadperf",
		"plutusv3-ripemd-nomadperf",
		"plutusv3-ripemd-stepx15-nomadperf",
		"plutusv3-ripemd-stepx2-nomadperf",
		"plutusv3-expmod-nomadperf",
		"value-voting-utxo-volt-nomadperf",
		"value-voting-volt-nomadperf",
		"value-voting-double-volt-nomadperf",
		"plutus-voting-utxo-volt-nomadperf",
		"plutus-voting-volt-nomadperf",
		"plutus-voting-double-volt-nomadperf",
	),
	profileNames("cloud", IOProfilePopulationDefined, cloudProfileSource,
		"latency-nomadperf",
		"fast-nomadperf",
		"ci-test-nomadperf",
		"default-nomadperf",
		"ci-bench-nomadperf",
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
	return slices.Clone(ioProfileCatalog)
}

// IOProfileApplicability records an explicit scope decision. Reason is always
// required so forwarding-only and implementation-specific semantics survive
// even when the profile is declared in scope.
type IOProfileApplicability struct {
	Disposition string `json:"disposition"`
	Reason      string `json:"reason"`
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
			return fmt.Errorf("IO profile inventory lacks applicability for %s", entry.Name)
		}
		if err := decision.validate(); err != nil {
			return fmt.Errorf("IO profile inventory applicability for %s: %w", entry.Name, err)
		}
	}
	for name := range i.Profiles {
		if _, ok := ioProfileCatalogByName[name]; !ok {
			return fmt.Errorf("IO profile inventory contains unknown profile %s", name)
		}
	}
	return nil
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
	names ...string,
) []IOProfileCatalogEntry {
	ret := make([]IOProfileCatalogEntry, 0, len(names))
	for _, name := range names {
		ret = append(ret, IOProfileCatalogEntry{
			Name:               name,
			Family:             family,
			PopulationIdentity: populationIdentity,
			Source:             source,
		})
	}
	return ret
}
