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

package eras_test

import (
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStabilityWindowForEra_RejectsActiveSlotsCoeffAbove1 verifies that
// StabilityWindowForEra treats ActiveSlotsCoeff > 1 as malformed.
//
// ActiveSlotsCoeff is the "active slot coefficient" f in the Praos
// stability-window formula ceil(3*k/f). The protocol requires f in (0, 1].
// An f > 1 silently shrinks the safe zone below the protocol floor — a bad
// genesis file should be rejected, not accepted with a subtle security
// regression.
func TestStabilityWindowForEra_RejectsActiveSlotsCoeffAbove1(t *testing.T) {
	shelley := `{
		"activeSlotsCoeff": 0.05,
		"securityParam": 432,
		"slotLength": 1,
		"epochLength": 432000,
		"systemStart": "2022-10-25T00:00:00Z"
	}`
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(
		t,
		completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(strings.NewReader(shelley)),
	)
	cfg.ShelleyGenesis().ActiveSlotsCoeff = cbor.Rat{Rat: big.NewRat(2, 1)}
	_, err := eras.StabilityWindowForEra(cfg, eras.ShelleyEraDesc.Id)
	assert.Error(
		t,
		err,
		"StabilityWindowForEra must reject ActiveSlotsCoeff > 1 (would silently shrink safe zone)",
	)
}

// Full mainnet-ish config with both genesis files present.
func newTestCfg(t *testing.T) *cardano.CardanoNodeConfig {
	t.Helper()
	byron := `{
		"avvmDistr": {},
		"blockVersionData": {"heavyDelThd":"300000000000","maxBlockSize":"2000000","maxHeaderSize":"2000000","maxProposalSize":"700","maxTxSize":"4096","mpcThd":"20000000000000","scriptVersion":0,"slotDuration":"20000","softforkRule":{"initThd":"900000000000000","minThd":"600000000000000","thdDecrement":"50000000000000"},"txFeePolicy":{"multiplier":"43946000000","summand":"155381000000000"},"unlockStakeEpoch":"18446744073709551615","updateImplicit":"10000","updateProposalThd":"100000000000000","updateVoteThd":"1000000000000"},
		"protocolConsts":{"k":432,"protocolMagic":164},"startTime":1788739200,
		"bootStakeholders":{},"heavyDelegation":{},"nonAvvmBalances":{}
	}`
	shelley := `{
		"activeSlotsCoeff": 0.05,
		"securityParam": 432,
		"slotLength": 1,
		"epochLength": 432000,
		"systemStart": "2022-10-25T00:00:00Z"
	}`
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(t, cfg.LoadByronGenesisFromReader(strings.NewReader(byron)))
	require.NoError(
		t,
		completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(strings.NewReader(shelley)),
	)
	return cfg
}

// Config with only Shelley genesis loaded (no Byron).
func newShelleyOnlyCfg(t *testing.T) *cardano.CardanoNodeConfig {
	t.Helper()
	shelley := `{
		"activeSlotsCoeff": 0.05,
		"securityParam": 432,
		"slotLength": 1,
		"epochLength": 432000,
		"systemStart": "2022-10-25T00:00:00Z"
	}`
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(
		t,
		completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(strings.NewReader(shelley)),
	)
	return cfg
}

// ---------------------------------------------------------------- StabilityWindow

// Byron: window = 2k = 864 for k=432.
func TestStabilityWindowForEra_Byron(t *testing.T) {
	cfg := newTestCfg(t)
	w, err := eras.StabilityWindowForEra(cfg, eras.ByronEraDesc.Id)
	require.NoError(t, err)
	assert.Equal(t, uint64(864), w)
}

// Shelley: window = ceil(3k/f) = ceil(3*432/0.05) = 25_920. Post-Shelley eras
// use the same computation.
func TestStabilityWindowForEra_Shelley(t *testing.T) {
	cfg := newTestCfg(t)
	for _, era := range []eras.EraDesc{eras.ShelleyEraDesc, eras.ConwayEraDesc} {
		w, err := eras.StabilityWindowForEra(cfg, era.Id)
		require.NoError(t, err, era.Name)
		assert.Equal(t, uint64(25_920), w, era.Name)
	}
}

// Byron era but no Byron genesis in config — error.
func TestStabilityWindowForEra_Byron_MissingGenesis(t *testing.T) {
	cfg := newShelleyOnlyCfg(t)
	_, err := eras.StabilityWindowForEra(cfg, eras.ByronEraDesc.Id)
	assert.Error(t, err)
}

// Nil config — error.
func TestStabilityWindowForEra_NilConfig(t *testing.T) {
	_, err := eras.StabilityWindowForEra(nil, eras.ShelleyEraDesc.Id)
	assert.Error(t, err)
}

// ---------------------------------------------------------------- BuildEraParams

func TestBuildEraParams_Byron(t *testing.T) {
	cfg := newTestCfg(t)
	p, err := eras.BuildEraParams(cfg, eras.ByronEraDesc)
	require.NoError(t, err)
	assert.Equal(t, uint64(4320), p.EpochSize) // k=432 → 10k = 4320 slots
	assert.Equal(t, 20*time.Second, p.SlotLength)
	assert.Equal(t, uint64(864), p.SafeZoneSlots)
}

func TestBuildEraParams_Shelley(t *testing.T) {
	cfg := newTestCfg(t)
	p, err := eras.BuildEraParams(cfg, eras.ShelleyEraDesc)
	require.NoError(t, err)
	assert.Equal(t, uint64(432_000), p.EpochSize)
	assert.Equal(t, time.Second, p.SlotLength)
	assert.Equal(t, uint64(25_920), p.SafeZoneSlots)
}

// Missing genesis for the era — error.
func TestBuildEraParams_MissingGenesis(t *testing.T) {
	cfg := newShelleyOnlyCfg(t)
	_, err := eras.BuildEraParams(cfg, eras.ByronEraDesc)
	assert.Error(t, err)
}

// ---------------------------------------------------- BuildShapeWithDijkstra

func TestBuildShape_OK(t *testing.T) {
	cfg := newTestCfg(t)
	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)

	// SystemStart comes from Shelley genesis.
	expectedStart := time.Date(2022, 10, 25, 0, 0, 0, 0, time.UTC)
	assert.Equal(t, expectedStart, shape.SystemStart)

	// All 7 Cardano eras present in declaration order.
	require.Len(t, shape.Eras, 7)
	assert.Equal(t, "Byron", shape.Eras[0].EraName)
	assert.Equal(t, "Shelley", shape.Eras[1].EraName)
	assert.Equal(t, "Conway", shape.Eras[6].EraName)

	// Version ranges read directly from each EraDesc.
	type vr struct{ min, max uint }
	want := map[string]vr{
		"Byron":   {0, 1},
		"Shelley": {2, 2},
		"Allegra": {3, 3},
		"Mary":    {4, 4},
		"Alonzo":  {5, 6},
		"Babbage": {7, 8},
		"Conway":  {9, 11},
	}
	for _, e := range shape.Eras {
		w, ok := want[e.EraName]
		require.True(t, ok, "unexpected era %q", e.EraName)
		assert.Equal(
			t,
			w.min,
			e.MinMajorVersion,
			"%s MinMajorVersion",
			e.EraName,
		)
		assert.Equal(
			t,
			w.max,
			e.MaxMajorVersion,
			"%s MaxMajorVersion",
			e.EraName,
		)
	}

	assert.NoError(t, shape.Validate(), "BuildShapeWithDijkstra must produce a valid Shape")
}

func TestBuildShapeWithDijkstra_OK(t *testing.T) {
	cfg := newTestCfg(t)
	shape, err := eras.BuildShapeWithDijkstra(cfg, true)
	require.NoError(t, err)

	require.Len(t, shape.Eras, 8)
	assert.Equal(t, "Conway", shape.Eras[6].EraName)
	assert.Equal(t, "Dijkstra", shape.Eras[7].EraName)
	assert.Equal(t, uint(12), shape.Eras[7].MinMajorVersion)
	assert.Equal(t, uint(13), shape.Eras[7].MaxMajorVersion)

	entry, found := shape.EraForVersion(12)
	require.True(t, found)
	assert.Equal(t, eras.DijkstraEraDesc.Id, entry.EraID)
	assert.NoError(t, shape.Validate(), "Dijkstra shape must validate")
}

// The shape and default era table agree on every covered major version
// and reject unknown versions.
func TestBuildShape_EraForVersionAgreesWithEraTable(t *testing.T) {
	cfg := newTestCfg(t)
	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)

	for v := uint(0); v <= 11; v++ {
		gotShape, found := shape.EraForVersion(v)
		require.True(t, found, "version %d should resolve via Shape", v)
		gotEra, found := eras.EraForVersionIn(eras.Eras, v)
		require.True(t, found, "version %d should resolve via era table", v)
		assert.Equal(t, gotEra.Id, gotShape.EraID, "version %d EraID", v)
	}

	_, found := shape.EraForVersion(99)
	assert.False(t, found, "Shape should reject unknown version")
	_, found = eras.EraForVersionIn(eras.Eras, 99)
	assert.False(t, found, "era table should reject unknown version")
}

func TestBuildShape_MissingShelleyGenesis(t *testing.T) {
	cfg := &cardano.CardanoNodeConfig{}
	_, err := eras.BuildShapeWithDijkstra(cfg, false)
	assert.Error(t, err)
}

// ---------------------------------------------------------------- NextEraTrigger

// Default (no TestXHardForkAtEpoch configured): each era's NextEraTrigger is
// TriggerAtVersion keyed on the next era's MinMajorVersion; the final era
// is NotDuringThisExecution.
func TestBuildShape_NextEraTrigger_DefaultsToAtVersion(t *testing.T) {
	cfg := newTestCfg(t)
	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)

	for i, e := range shape.Eras {
		if i == len(shape.Eras)-1 {
			assert.Equal(t,
				hardfork.TriggerNotDuringThisExecution,
				e.NextEraTrigger.Kind,
				"final era %q should carry NotDuringThisExecution", e.EraName,
			)
			continue
		}
		next := shape.Eras[i+1]
		assert.Equal(t, hardfork.TriggerAtVersion, e.NextEraTrigger.Kind,
			"era %q → %q should default to AtVersion", e.EraName, next.EraName)
		assert.Equal(t, next.MinMajorVersion, e.NextEraTrigger.Version,
			"era %q → %q: Version should equal next era's MinMajorVersion",
			e.EraName, next.EraName)
	}
}

// With ExperimentalHardForksEnabled=true and TestShelleyHardForkAtEpoch set,
// Byron's NextEraTrigger becomes AtEpoch; all other eras remain AtVersion.
func TestBuildShape_NextEraTrigger_AtEpochOverride(t *testing.T) {
	cfg := newTestCfg(t)
	enabled := true
	override := uint64(5)
	cfg.ExperimentalHardForksEnabled = &enabled
	cfg.TestShelleyHardForkAtEpoch = &override

	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)

	// Byron → Shelley should be AtEpoch(5).
	byron := shape.Eras[0]
	require.Equal(t, "Byron", byron.EraName)
	assert.Equal(t, hardfork.TriggerAtEpoch, byron.NextEraTrigger.Kind)
	assert.Equal(t, uint64(5), byron.NextEraTrigger.Epoch)

	// Shelley → Allegra should still be AtVersion.
	shelley := shape.Eras[1]
	require.Equal(t, "Shelley", shelley.EraName)
	assert.Equal(t, hardfork.TriggerAtVersion, shelley.NextEraTrigger.Kind)
}

// cardano-node honours TestShelley..ConwayHardForkAtEpoch without
// ExperimentalHardForksEnabled, so the override must reach the shape when the
// flag is unset. Otherwise the era falls back to AtVersion and dingo stays in
// Alonzo at an epoch where cardano-node enters Babbage.
func TestBuildShape_NextEraTrigger_OverrideWithoutExperimentalFlag(
	t *testing.T,
) {
	cfg := newTestCfg(t)
	override := uint64(2)
	cfg.TestBabbageHardForkAtEpoch = &override
	// ExperimentalHardForksEnabled left nil.

	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)

	alonzo, ok := shape.EraForID(eras.AlonzoEraDesc.Id)
	require.True(t, ok)
	assert.Equal(t, hardfork.TriggerAtEpoch, alonzo.NextEraTrigger.Kind,
		"without ExperimentalHardForksEnabled, the override must still apply")
	assert.Equal(t, override, alonzo.NextEraTrigger.Epoch)
}

// TestDijkstraHardForkAtEpoch is the one override cardano-node gates on
// ExperimentalHardForksEnabled.
func TestBuildShape_DijkstraOverrideRequiresExperimentalFlag(t *testing.T) {
	override := uint64(7)
	for _, tc := range []struct {
		name string
		flag *bool
		want hardfork.TriggerKind
	}{
		{"flag unset", nil, hardfork.TriggerAtVersion},
		{"flag false", new(false), hardfork.TriggerAtVersion},
		{"flag true", new(true), hardfork.TriggerAtEpoch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newTestCfg(t)
			cfg.ExperimentalHardForksEnabled = tc.flag
			cfg.TestDijkstraHardForkAtEpoch = &override

			shape, err := eras.BuildShapeWithDijkstra(cfg, true)
			require.NoError(t, err)

			conway, ok := shape.EraForID(eras.ConwayEraDesc.Id)
			require.True(t, ok)
			assert.Equal(t, tc.want, conway.NextEraTrigger.Kind)
		})
	}
}

// Multiple TestXHardForkAtEpoch overrides: each affects only the era
// whose successor it names.
func TestBuildShape_NextEraTrigger_MultipleOverrides(t *testing.T) {
	cfg := newTestCfg(t)
	enabled := true
	shelleyEpoch := uint64(3)
	conwayEpoch := uint64(20)
	cfg.ExperimentalHardForksEnabled = &enabled
	cfg.TestShelleyHardForkAtEpoch = &shelleyEpoch
	cfg.TestConwayHardForkAtEpoch = &conwayEpoch

	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)

	byEra := map[string]hardfork.ShapeEntry{}
	for _, e := range shape.Eras {
		byEra[e.EraName] = e
	}

	assert.Equal(t, hardfork.TriggerAtEpoch, byEra["Byron"].NextEraTrigger.Kind)
	assert.Equal(t, shelleyEpoch, byEra["Byron"].NextEraTrigger.Epoch)
	assert.Equal(
		t,
		hardfork.TriggerAtEpoch,
		byEra["Babbage"].NextEraTrigger.Kind,
	)
	assert.Equal(t, conwayEpoch, byEra["Babbage"].NextEraTrigger.Epoch)
	assert.Equal(
		t,
		hardfork.TriggerAtVersion,
		byEra["Shelley"].NextEraTrigger.Kind,
	)
}

// The Shape produced by BuildShapeWithDijkstra always validates, including the
// NextEraTrigger invariants.
func TestBuildShape_ValidateIncludesTriggerInvariants(t *testing.T) {
	cfg := newTestCfg(t)
	enabled := true
	e := uint64(1)
	cfg.ExperimentalHardForksEnabled = &enabled
	cfg.TestShelleyHardForkAtEpoch = &e

	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)
	assert.NoError(t, shape.Validate())
}
