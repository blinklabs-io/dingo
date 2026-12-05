//go:build linux && devnet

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

package devnet

import (
	"bytes"
	"context"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestPrelaunchSystemStartBindsGenesisAndManagedNetwork(t *testing.T) {
	t.Parallel()
	declared := time.Date(2026, time.December, 3, 18, 4, 5, 0, time.UTC)
	actual := systemStartResult(declared)
	require.NoError(
		t,
		verifyPrelaunchSystemStart(declared, declared, actual),
	)
	require.ErrorContains(
		t,
		verifyPrelaunchSystemStart(declared, declared.Add(time.Second), actual),
		"generated genesis",
	)
	require.ErrorContains(
		t,
		verifyPrelaunchSystemStart(
			declared,
			declared,
			systemStartResult(declared.Add(time.Second)),
		),
		"managed network",
	)
}

func TestPrelaunchUsesAttestedGenesisWithoutLiveInitialQuery(t *testing.T) {
	t.Parallel()
	plan, genesis := prelaunchGenesisPlan(t, false, "dingo", "reference")
	var output bytes.Buffer
	configured, verifiedAt, err := verifyGeneratedGenesisBaseline(
		plan,
		experiment.NewJournal(&output),
	)
	require.NoError(t, err)
	require.Equal(t, genesis.SystemStart, configured)
	require.True(t, verifiedAt.Before(genesis.SystemStart))
	require.False(t, requiresLiveInitialState(plan))
	plan.GeneratorPrelaunch = nil
	require.True(t, requiresLiveInitialState(plan))

	plan.GeneratorPrelaunch = &GeneratorPrelaunch{
		SystemStart: genesis.SystemStart.Add(time.Second),
	}
	_, _, err = verifyGeneratedGenesisBaseline(
		plan,
		experiment.NewJournal(&bytes.Buffer{}),
	)
	require.ErrorContains(t, err, "differs from generated genesis")
}

func TestPrelaunchRejectsDifferentSelectedGenesisWithSameSystemStart(
	t *testing.T,
) {
	t.Parallel()
	for _, implementation := range []string{"dingo", "reference"} {
		t.Run(implementation, func(t *testing.T) {
			t.Parallel()
			plan, _ := prelaunchGenesisPlan(
				t,
				true,
				implementation,
			)
			_, _, err := verifyGeneratedGenesisBaseline(
				plan,
				experiment.NewJournal(&bytes.Buffer{}),
			)
			require.ErrorContains(
				t,
				err,
				"selected a different Shelley genesis",
			)
		})
	}
}

func TestPrelaunchRejectsAmbiguousManagedConfigurationSelection(t *testing.T) {
	t.Parallel()
	plan, _ := prelaunchGenesisPlan(t, false, "dingo")
	node := plan.Nodes[0]
	node.Process.Arguments = append(
		node.Process.Arguments,
		"--config",
		node.Process.Arguments[1],
	)
	_, err := resolveManagedGenesisConfiguration(
		node,
		*plan.GeneratedGenesisBaseline,
	)
	require.ErrorContains(t, err, "selection is ambiguous")
}

func TestPrelaunchFollowsDingoConfigEnvironmentFallback(t *testing.T) {
	t.Parallel()
	plan, _ := prelaunchGenesisPlan(t, false, "dingo")
	alternatePath, alternateDigest, cardanoPath, cardanoDigest := writeAlternateGenesisSelection(
		t,
		plan.GeneratedGenesisBaseline.Path,
		"environment",
	)
	node := plan.Nodes[0]
	node.Process.InputFiles[alternatePath] = alternateDigest
	node.Process.InputFiles[cardanoPath] = cardanoDigest
	node.Process.Environment = append(
		node.Process.Environment,
		"CONFIG="+cardanoPath,
	)
	_, err := resolveManagedGenesisConfiguration(
		node,
		*plan.GeneratedGenesisBaseline,
	)
	require.ErrorContains(t, err, "selected a different Shelley genesis")
}

func TestPrelaunchRejectsWrappedNamedChainGenesisSelection(t *testing.T) {
	t.Parallel()
	plan, _ := prelaunchGenesisPlan(t, false, "dingo")
	alternatePath, alternateDigest, cardanoPath, cardanoDigest := writeAlternateGenesisSelection(
		t,
		plan.GeneratedGenesisBaseline.Path,
		"wrapped-chain",
	)
	node := plan.Nodes[0]
	node.Process.InputFiles[alternatePath] = alternateDigest
	node.Process.InputFiles[cardanoPath] = cardanoDigest
	nativePath := node.Process.Arguments[1]
	baselineCardanoPath := filepath.Join(
		filepath.Dir(plan.GeneratedGenesisBaseline.Path),
		"dingo-cardano.json",
	)
	nativeRaw, err := yaml.Marshal(map[string]any{
		"config": map[string]any{
			"cardanoConfig": baselineCardanoPath,
			"chains": map[string]any{
				"alternate": map[string]any{
					"cardanoConfig": cardanoPath,
				},
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(nativePath, nativeRaw, 0o600))
	nativeDigest, err := experiment.FileSHA256(nativePath)
	require.NoError(t, err)
	node.Process.InputFiles[nativePath] = nativeDigest
	_, err = resolveManagedGenesisConfiguration(
		node,
		*plan.GeneratedGenesisBaseline,
	)
	require.ErrorContains(t, err, "cannot attest named Dingo chains")
}

func TestPrelaunchRejectsFlatWrappedAndMalformedDingoChains(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"flat empty":        "cardanoConfig: /baseline.json\nchains: {}\n",
		"wrapped alternate": "config:\n  cardanoConfig: /baseline.json\n  chains:\n    alternate:\n      cardanoConfig: /alternate.json\n",
		"wrapped malformed": "config:\n  cardanoConfig: /baseline.json\n  chains: []\n",
		"flat and wrapped":  "cardanoConfig: /baseline.json\nconfig:\n  cardanoConfig: /other.json\n",
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := selectedDingoCardanoConfiguration(
				ExperimentNode{},
				[]byte(raw),
			)
			require.Error(t, err)
		})
	}
}

func TestPrelaunchBoundaryRequiresSamplerCoverageAndReadiness(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	journal := experiment.NewJournal(&output)
	boundary := time.Now().Add(20 * time.Millisecond)
	before := time.Now()
	readiness := prelaunchReadiness{
		GenesisBaseline: before,
		SystemStart:     before,
		SamplerCount:    2,
		Samplers:        before,
		SetupSource:     before,
		SetupObserved:   before,
	}
	plan := NetworkExperiment{
		MeasurementNS: int64(time.Second),
		GeneratorPrelaunch: &GeneratorPrelaunch{
			SystemStart: boundary,
		},
	}
	measurement := beginPrelaunchMeasurement(plan)
	start := measurement.Start
	armed := false
	err := measurement.record(
		context.Background(),
		journal,
		plan,
		readiness,
		func() error {
			armed = true
			require.False(t, time.Now().Before(boundary))
			return nil
		},
	)
	require.NoError(t, err)
	require.True(t, armed)
	require.True(t, start.Equal(boundary))
	require.False(t, time.Now().Before(boundary))

	late := readiness
	late.Samplers = boundary
	err = measurement.record(
		context.Background(),
		experiment.NewJournal(&bytes.Buffer{}),
		plan,
		late,
		func() error {
			require.Fail(t, "termination armed with invalid readiness")
			return nil
		},
	)
	require.ErrorContains(t, err, "before system start")

	err = measurement.record(
		context.Background(),
		experiment.NewJournal(&bytes.Buffer{}),
		plan,
		readiness,
		nil,
	)
	require.ErrorContains(t, err, "lacks selected-chain termination arming")

	first := make(chan time.Time, 1)
	second := make(chan time.Time, 1)
	first <- before.Add(-time.Second)
	second <- before
	latest, err := awaitSamplerStarts(
		context.Background(),
		[]<-chan time.Time{first, second},
		boundary,
	)
	require.NoError(t, err)
	require.Equal(t, before, latest)
}

func TestPrelaunchMeasurementPreservesOneMonotonicInstant(t *testing.T) {
	t.Parallel()
	target := uint64(60)
	shutdown := int64(time.Minute)
	plan := NetworkExperiment{
		MeasurementNS: int64(time.Minute),
		GeneratorPrelaunch: &GeneratorPrelaunch{
			SystemStart: time.Now().UTC().Add(time.Hour),
		},
		Termination: &experiment.ChainTermination{SlotSynced: &target},
		IOProfile: &experiment.IOProfileResolution{
			Lifecycle: experiment.IOProfileLifecycle{
				ShutdownTimeNS: &shutdown,
			},
		},
	}
	measurement := beginPrelaunchMeasurement(plan)
	require.True(t, measurement.Start.Equal(plan.GeneratorPrelaunch.SystemStart))
	require.NotEqual(t, measurement.Start, measurement.Start.Round(0))
	start := measurement.Start
	plan.GeneratorPrelaunch.SystemStart = plan.GeneratorPrelaunch.SystemStart.Add(
		30 * time.Minute,
	)
	require.True(
		t,
		measurement.end(plan) == start.Add(time.Minute),
	)
	require.True(
		t,
		measurement.terminationDeadline(plan) ==
			start.Add(100*time.Second),
	)
}

func writeAlternateGenesisSelection(
	t *testing.T,
	baselinePath string,
	prefix string,
) (string, string, string, string) {
	t.Helper()
	baselineRaw, err := os.ReadFile(baselinePath)
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(baselineRaw, &document))
	document["networkMagic"] = float64(43)
	alternateRaw, err := json.Marshal(document)
	require.NoError(t, err)
	directory := filepath.Dir(baselinePath)
	alternatePath := filepath.Join(
		directory,
		prefix+"-shelley-genesis.json",
	)
	require.NoError(t, os.WriteFile(alternatePath, alternateRaw, 0o600))
	alternateDigest, err := experiment.FileSHA256(alternatePath)
	require.NoError(t, err)
	baseline, err := shelley.NewShelleyGenesisFromFile(baselinePath)
	require.NoError(t, err)
	alternate, err := shelley.NewShelleyGenesisFromFile(alternatePath)
	require.NoError(t, err)
	require.Equal(t, baseline.SystemStart, alternate.SystemStart)
	baselineUTxOs, err := baseline.GenesisUtxos()
	require.NoError(t, err)
	alternateUTxOs, err := alternate.GenesisUtxos()
	require.NoError(t, err)
	require.Len(t, alternateUTxOs, len(baselineUTxOs))
	cardanoPath := filepath.Join(directory, prefix+"-cardano.json")
	cardanoRaw, err := json.Marshal(map[string]any{
		"ShelleyGenesisFile": filepath.Base(alternatePath),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cardanoPath, cardanoRaw, 0o600))
	cardanoDigest, err := experiment.FileSHA256(cardanoPath)
	require.NoError(t, err)
	return alternatePath, alternateDigest, cardanoPath, cardanoDigest
}

func prelaunchGenesisPlan(
	t *testing.T,
	differentSelectedGenesis bool,
	implementations ...string,
) (NetworkExperiment, shelley.ShelleyGenesis) {
	t.Helper()
	source := filepath.Join(
		"..", "..", "..", "config", "cardano", "devnet", "shelley-genesis.json",
	)
	raw, err := os.ReadFile(source)
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(raw, &document))
	document["systemStart"] = time.Now().UTC().Add(time.Hour).Truncate(
		time.Second,
	).Format(time.RFC3339)
	raw, err = json.Marshal(document)
	require.NoError(t, err)
	directory := t.TempDir()
	baselinePath := filepath.Join(directory, "shelley-genesis.json")
	require.NoError(t, os.WriteFile(baselinePath, raw, 0o600))
	selectedPath := baselinePath
	if differentSelectedGenesis {
		selectedPath = filepath.Join(directory, "alternate-shelley-genesis.json")
		document["networkMagic"] = float64(43)
		selectedRaw, marshalErr := json.Marshal(document)
		require.NoError(t, marshalErr)
		require.NoError(t, os.WriteFile(selectedPath, selectedRaw, 0o600))
	}
	genesis, err := shelley.NewShelleyGenesisFromFile(baselinePath)
	require.NoError(t, err)
	utxos, err := genesis.GenesisUtxos()
	require.NoError(t, err)
	baselineDigest, err := experiment.FileSHA256(baselinePath)
	require.NoError(t, err)
	selectedDigest, err := experiment.FileSHA256(selectedPath)
	require.NoError(t, err)
	if differentSelectedGenesis {
		selectedGenesis, selectedErr := shelley.NewShelleyGenesisFromFile(
			selectedPath,
		)
		require.NoError(t, selectedErr)
		require.Equal(t, genesis.SystemStart, selectedGenesis.SystemStart)
		selectedUTxOs, selectedErr := selectedGenesis.GenesisUtxos()
		require.NoError(t, selectedErr)
		require.Len(t, selectedUTxOs, len(utxos))
		require.NotEqual(t, baselineDigest, selectedDigest)
	}
	plan := NetworkExperiment{
		MinimumInitialUTxOEntries: uint64(len(utxos)),
		GeneratorPrelaunch: &GeneratorPrelaunch{
			SystemStart: genesis.SystemStart,
		},
		GeneratedGenesisBaseline: &GeneratedGenesisBaseline{
			Path: baselinePath, SHA256: baselineDigest,
			UTxOEntries: uint64(len(utxos)),
		},
	}
	for _, implementation := range implementations {
		cardanoPath := filepath.Join(directory, implementation+"-cardano.json")
		cardanoRaw, marshalErr := json.Marshal(map[string]any{
			"ShelleyGenesisFile": filepath.Base(selectedPath),
		})
		require.NoError(t, marshalErr)
		require.NoError(t, os.WriteFile(cardanoPath, cardanoRaw, 0o600))
		cardanoDigest, digestErr := experiment.FileSHA256(cardanoPath)
		require.NoError(t, digestErr)
		inputs := map[string]string{
			baselinePath: baselineDigest,
			selectedPath: selectedDigest,
			cardanoPath:  cardanoDigest,
		}
		arguments := []string{"run", "--config", cardanoPath}
		isDingo := implementation == "dingo"
		if isDingo {
			nodePath := filepath.Join(directory, "dingo.yaml")
			nodeRaw, yamlErr := yaml.Marshal(map[string]any{
				"cardanoConfig": cardanoPath,
			})
			require.NoError(t, yamlErr)
			require.NoError(t, os.WriteFile(nodePath, nodeRaw, 0o600))
			nodeDigest, digestErr := experiment.FileSHA256(nodePath)
			require.NoError(t, digestErr)
			inputs[nodePath] = nodeDigest
			arguments = []string{"--config", nodePath}
		}
		plan.Nodes = append(plan.Nodes, ExperimentNode{
			Mode: "managed",
			Process: experiment.ProcessSpec{
				Name: implementation, Directory: directory,
				Arguments: arguments, InputFiles: inputs, Generation: 1,
			},
			Endpoint: NodeEndpoint{
				Name: implementation, IsDingo: isDingo,
				IsReference: !isDingo,
			},
		})
	}
	return plan, genesis
}

func systemStartResult(at time.Time) *localstatequery.SystemStartResult {
	utc := at.UTC()
	hour, minute, second := utc.Clock()
	return &localstatequery.SystemStartResult{
		Year: *big.NewInt(int64(utc.Year())),
		Day:  int64(utc.YearDay()),
		Picoseconds: *big.NewInt(
			(int64(hour)*3600+int64(minute)*60+int64(second))*
				1_000_000_000_000 + int64(utc.Nanosecond())*1000,
		),
	}
}
