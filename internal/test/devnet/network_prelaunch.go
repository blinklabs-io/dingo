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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"gopkg.in/yaml.v3"
)

// GeneratedGenesisBaseline attests the immutable input used instead of a live
// post-systemStart initial-state query when generator setup begins earlier.
type GeneratedGenesisBaseline struct {
	Path        string `json:"path"`
	SHA256      string `json:"sha256"`
	UTxOEntries uint64 `json:"utxo_entries"`
}

func (b GeneratedGenesisBaseline) validate(p NetworkExperiment) error {
	if !filepath.IsAbs(b.Path) || len(b.SHA256) != 64 || b.UTxOEntries == 0 ||
		b.UTxOEntries != p.MinimumInitialUTxOEntries {
		return errors.New("generator prelaunch lacks an exact generated-genesis baseline")
	}
	for _, node := range p.Nodes {
		if node.Mode != "managed" || node.Process.InputFiles[b.Path] != b.SHA256 {
			return errors.New(
				"generator prelaunch genesis baseline is not an exact managed-node input",
			)
		}
	}
	return nil
}

type managedGenesisConfiguration struct {
	NodeConfiguration    string    `json:"node_configuration"`
	CardanoConfiguration string    `json:"cardano_configuration"`
	ShelleyGenesis       string    `json:"shelley_genesis"`
	ShelleySHA256        string    `json:"shelley_sha256"`
	UTxOEntries          uint64    `json:"utxo_entries"`
	SystemStart          time.Time `json:"system_start"`
}

func attestedProcessInput(
	process experiment.ProcessSpec,
	path string,
) ([]byte, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("managed configuration input is not absolute")
	}
	want := process.InputFiles[path]
	if len(want) != sha256.Size*2 {
		return nil, errors.New("managed configuration is not an attested input")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != want {
		return nil, errors.New("managed configuration input digest differs")
	}
	return raw, nil
}

func selectedLiteralArgument(
	arguments []string,
	name string,
) (string, error) {
	var selected string
	for index := 0; index < len(arguments); index++ {
		argument := arguments[index]
		if strings.HasPrefix(argument, name+"=") {
			return "", fmt.Errorf("%s requires one literal argument", name)
		}
		if argument != name {
			continue
		}
		if selected != "" || index+1 >= len(arguments) ||
			arguments[index+1] == "" {
			return "", fmt.Errorf("%s selection is ambiguous", name)
		}
		selected = arguments[index+1]
		index++
	}
	if selected == "" {
		return "", fmt.Errorf("%s is not selected", name)
	}
	return selected, nil
}

func effectiveYAMLMappingValue(
	node *yaml.Node,
	key string,
	visiting map[*yaml.Node]bool,
) *yaml.Node {
	if node == nil {
		return nil
	}
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node == nil || node.Kind != yaml.MappingNode || visiting[node] {
		return nil
	}
	visiting[node] = true
	defer delete(visiting, node)
	for index := 0; index+1 < len(node.Content); index += 2 {
		if node.Content[index].Value == key &&
			node.Content[index].Value != "<<" {
			return node.Content[index+1]
		}
	}
	for index := 0; index+1 < len(node.Content); index += 2 {
		if node.Content[index].Value != "<<" {
			continue
		}
		merged := node.Content[index+1]
		if merged.Kind == yaml.AliasNode {
			merged = merged.Alias
		}
		if merged == nil {
			continue
		}
		if merged.Kind == yaml.SequenceNode {
			for _, source := range merged.Content {
				if found := effectiveYAMLMappingValue(
					source,
					key,
					visiting,
				); found != nil {
					return found
				}
			}
			continue
		}
		if found := effectiveYAMLMappingValue(
			merged,
			key,
			visiting,
		); found != nil {
			return found
		}
	}
	return nil
}

func rejectDingoNamedChains(raw []byte) error {
	var document yaml.Node
	if err := yaml.Unmarshal(raw, &document); err != nil {
		return err
	}
	if len(document.Content) == 0 {
		return nil
	}
	root := document.Content[0]
	if effectiveYAMLMappingValue(
		root,
		"chains",
		make(map[*yaml.Node]bool),
	) != nil {
		return errors.New(
			"generator prelaunch cannot attest named Dingo chains",
		)
	}
	wrapped := effectiveYAMLMappingValue(
		root,
		"config",
		make(map[*yaml.Node]bool),
	)
	if wrapped != nil && effectiveYAMLMappingValue(
		wrapped,
		"chains",
		make(map[*yaml.Node]bool),
	) != nil {
		return errors.New(
			"generator prelaunch cannot attest named Dingo chains",
		)
	}
	return nil
}

func selectedDingoCardanoConfiguration(
	node ExperimentNode,
	raw []byte,
) (string, error) {
	if err := rejectDingoNamedChains(raw); err != nil {
		return "", err
	}
	var document struct {
		CardanoConfig string `yaml:"cardanoConfig"`
		Config        *struct {
			CardanoConfig string `yaml:"cardanoConfig"`
		} `yaml:"config"`
	}
	if err := yaml.Unmarshal(raw, &document); err != nil {
		return "", err
	}
	selected := document.CardanoConfig
	if document.Config != nil {
		if selected != "" {
			return "", errors.New(
				"dingo Cardano configuration selection is ambiguous",
			)
		}
		selected = document.Config.CardanoConfig
	}
	environmentValues := make(map[string]string, 2)
	for _, entry := range node.Process.Environment {
		name, value, ok := strings.Cut(entry, "=")
		if !ok || name != "CARDANO_CONFIG" && name != "CONFIG" {
			continue
		}
		if _, duplicate := environmentValues[name]; duplicate {
			return "", errors.New(
				"dingo Cardano configuration environment is ambiguous",
			)
		}
		environmentValues[name] = value
	}
	environmentSelection, environmentSelected := environmentValues["CARDANO_CONFIG"]
	if !environmentSelected {
		environmentSelection, environmentSelected = environmentValues["CONFIG"]
	}
	if environmentSelected {
		if environmentSelection == "" {
			return "", errors.New(
				"dingo Cardano configuration environment is empty",
			)
		}
		selected = environmentSelection
	}
	var flagSelection string
	flagSelected := false
	for index := 0; index < len(node.Process.Arguments); index++ {
		argument := node.Process.Arguments[index]
		if strings.HasPrefix(argument, "--cardano-config=") {
			if flagSelected {
				return "", errors.New(
					"dingo Cardano configuration flag is ambiguous",
				)
			}
			flagSelected = true
			flagSelection = strings.TrimPrefix(argument, "--cardano-config=")
			if flagSelection == "" {
				return "", errors.New(
					"dingo Cardano configuration flag is empty",
				)
			}
			continue
		}
		if argument != "--cardano-config" {
			continue
		}
		if flagSelected || index+1 >= len(node.Process.Arguments) ||
			node.Process.Arguments[index+1] == "" {
			return "", errors.New(
				"dingo Cardano configuration flag is ambiguous",
			)
		}
		flagSelected = true
		flagSelection = node.Process.Arguments[index+1]
		index++
	}
	if flagSelected {
		selected = flagSelection
	}
	if selected == "" {
		return "", errors.New("dingo node has no selected Cardano configuration")
	}
	if !filepath.IsAbs(selected) {
		selected = filepath.Join(node.Process.Directory, selected)
	}
	return filepath.Clean(selected), nil
}

func resolveManagedGenesisConfiguration(
	node ExperimentNode,
	baseline GeneratedGenesisBaseline,
) (managedGenesisConfiguration, error) {
	if node.Mode != "managed" ||
		node.Endpoint.IsDingo == node.Endpoint.IsReference {
		return managedGenesisConfiguration{}, errors.New(
			"generator prelaunch lacks one managed node implementation",
		)
	}
	nodeConfiguration, err := selectedLiteralArgument(
		node.Process.Arguments,
		"--config",
	)
	if err != nil {
		return managedGenesisConfiguration{}, err
	}
	if !filepath.IsAbs(nodeConfiguration) {
		return managedGenesisConfiguration{}, errors.New(
			"managed node configuration selection is not absolute",
		)
	}
	nodeRaw, err := attestedProcessInput(node.Process, nodeConfiguration)
	if err != nil {
		return managedGenesisConfiguration{}, err
	}
	cardanoConfiguration := nodeConfiguration
	if node.Endpoint.IsDingo {
		cardanoConfiguration, err = selectedDingoCardanoConfiguration(
			node,
			nodeRaw,
		)
		if err != nil {
			return managedGenesisConfiguration{}, err
		}
	}
	cardanoRaw, err := attestedProcessInput(
		node.Process,
		cardanoConfiguration,
	)
	if err != nil {
		return managedGenesisConfiguration{}, err
	}
	configuration, err := cardano.NewCardanoNodeConfigFromReader(
		bytes.NewReader(cardanoRaw),
	)
	if err != nil {
		return managedGenesisConfiguration{}, err
	}
	if configuration.ShelleyGenesisFile == "" {
		return managedGenesisConfiguration{}, errors.New(
			"managed Cardano configuration has no Shelley genesis",
		)
	}
	genesisPath := configuration.ShelleyGenesisFile
	if !filepath.IsAbs(genesisPath) {
		genesisPath = filepath.Join(
			filepath.Dir(cardanoConfiguration),
			genesisPath,
		)
	}
	genesisPath = filepath.Clean(genesisPath)
	if genesisPath != filepath.Clean(baseline.Path) {
		return managedGenesisConfiguration{}, errors.New(
			"managed node selected a different Shelley genesis",
		)
	}
	genesisRaw, err := attestedProcessInput(node.Process, genesisPath)
	if err != nil {
		return managedGenesisConfiguration{}, err
	}
	genesis, err := shelley.NewShelleyGenesisFromReader(
		bytes.NewReader(genesisRaw),
	)
	if err != nil {
		return managedGenesisConfiguration{}, err
	}
	utxos, err := genesis.GenesisUtxos()
	if err != nil {
		return managedGenesisConfiguration{}, err
	}
	if uint64(len(utxos)) != baseline.UTxOEntries {
		return managedGenesisConfiguration{}, errors.New(
			"managed node selected a different Shelley genesis population",
		)
	}
	return managedGenesisConfiguration{
		NodeConfiguration:    nodeConfiguration,
		CardanoConfiguration: cardanoConfiguration,
		ShelleyGenesis:       genesisPath,
		ShelleySHA256:        baseline.SHA256,
		UTxOEntries:          uint64(len(utxos)),
		SystemStart:          genesis.SystemStart,
	}, nil
}

func verifyGeneratedGenesisBaseline(
	p NetworkExperiment,
	j *experiment.Journal,
) (time.Time, time.Time, error) {
	b := p.GeneratedGenesisBaseline
	if b == nil {
		return time.Time{}, time.Time{}, errors.New(
			"generator prelaunch lacks a generated-genesis baseline",
		)
	}
	if err := b.validate(p); err != nil {
		return time.Time{}, time.Time{}, err
	}
	for _, node := range p.Nodes {
		selected, err := resolveManagedGenesisConfiguration(node, *b)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf(
				"%s: %w",
				node.Process.Name,
				err,
			)
		}
		if err = j.Append(
			node.Process.Name,
			node.Process.Generation,
			"component.genesis_configuration",
			time.Now(),
			selected,
		); err != nil {
			return time.Time{}, time.Time{}, err
		}
	}
	genesisRaw, err := os.ReadFile(b.Path)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	digestValue := sha256.Sum256(genesisRaw)
	digest := hex.EncodeToString(digestValue[:])
	if digest != b.SHA256 {
		return time.Time{}, time.Time{}, errors.New(
			"generator prelaunch genesis baseline digest differs from its declaration",
		)
	}
	genesis, err := shelley.NewShelleyGenesisFromReader(
		bytes.NewReader(genesisRaw),
	)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	utxos, err := genesis.GenesisUtxos()
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if uint64(len(utxos)) != b.UTxOEntries {
		return time.Time{}, time.Time{}, errors.New(
			"generated-genesis baseline UTxO population differs from its declaration",
		)
	}
	if p.GeneratorPrelaunch == nil ||
		!genesis.SystemStart.Equal(p.GeneratorPrelaunch.SystemStart) {
		return time.Time{}, time.Time{}, errors.New(
			"generator prelaunch system start differs from generated genesis",
		)
	}
	verifiedAt := time.Now()
	if err = j.Append(
		"controller",
		0,
		"ledger.generated_genesis_baseline",
		verifiedAt,
		map[string]any{
			"path": b.Path, "sha256": digest,
			"utxo_entries": len(utxos), "system_start": genesis.SystemStart,
		},
	); err != nil {
		return time.Time{}, time.Time{}, err
	}
	return genesis.SystemStart, verifiedAt, nil
}

func verifyPrelaunchSystemStart(
	declared, configured time.Time,
	actual *localstatequery.SystemStartResult,
) error {
	if !declared.Equal(configured) {
		return errors.New(
			"generator prelaunch system start differs from generated genesis",
		)
	}
	return verifyDeclaredSystemStart(declared, actual)
}

func verifyManagedPrelaunchSystemStarts(
	ctx context.Context,
	p NetworkExperiment,
	configured time.Time,
	nodes []*experiment.Process,
	j *experiment.Journal,
) (time.Time, error) {
	if p.GeneratorPrelaunch == nil || len(nodes) != len(p.Nodes) {
		return time.Time{}, errors.New(
			"generator prelaunch lacks its managed process population",
		)
	}
	var latest time.Time
	for i, node := range nodes {
		conn, err := nodeparity.Dial(ctx, p.Nodes[i].NtC, p.NetworkMagic)
		if err != nil {
			return time.Time{}, err
		}
		client := conn.LocalStateQuery().Client
		queryErr := client.AcquireVolatileTip()
		var actual *localstatequery.SystemStartResult
		if queryErr == nil {
			actual, queryErr = client.GetSystemStart()
			queryErr = errors.Join(queryErr, client.Release())
		}
		queryErr = errors.Join(
			queryErr,
			conn.Close(context.WithoutCancel(ctx)),
		)
		if queryErr != nil {
			return time.Time{}, queryErr
		}
		if err = verifyPrelaunchSystemStart(
			p.GeneratorPrelaunch.SystemStart,
			configured,
			actual,
		); err != nil {
			return time.Time{}, fmt.Errorf("%s: %w", node.Spec.Name, err)
		}
		observedAt := time.Now()
		if observedAt.After(latest) {
			latest = observedAt
		}
		if err = j.Append(
			node.Spec.Name,
			node.Spec.Generation,
			"component.system_start",
			observedAt,
			actual,
		); err != nil {
			return time.Time{}, err
		}
	}
	return latest, nil
}

func awaitSamplerStarts(
	ctx context.Context,
	starts []<-chan time.Time,
	systemStart time.Time,
) (time.Time, error) {
	var latest time.Time
	for _, started := range starts {
		select {
		case at := <-started:
			if at.IsZero() || !at.Before(systemStart) {
				return time.Time{}, errors.New(
					"runtime sampler did not start before system start",
				)
			}
			if at.After(latest) {
				latest = at
			}
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		}
	}
	return latest, nil
}

type prelaunchReadiness struct {
	GenesisBaseline time.Time
	SystemStart     time.Time
	SamplerCount    int
	Samplers        time.Time
	SetupSource     time.Time
	SetupObserved   time.Time
}

func (r prelaunchReadiness) validate(boundary time.Time) error {
	times := []time.Time{
		r.GenesisBaseline,
		r.SystemStart,
		r.SetupSource,
		r.SetupObserved,
	}
	if r.SamplerCount > 0 {
		times = append(times, r.Samplers)
	}
	for _, at := range times {
		if at.IsZero() || !at.Before(boundary) {
			return errors.New(
				"generator prelaunch readiness did not complete before system start",
			)
		}
	}
	return nil
}

type prelaunchMeasurement struct {
	Start time.Time
}

func beginPrelaunchMeasurement(p NetworkExperiment) prelaunchMeasurement {
	return prelaunchMeasurement{
		Start: reanchorExperimentTime(p.GeneratorPrelaunch.SystemStart),
	}
}

func (m prelaunchMeasurement) end(p NetworkExperiment) time.Time {
	return m.Start.Add(time.Duration(p.MeasurementNS))
}

func (m prelaunchMeasurement) terminationDeadline(
	p NetworkExperiment,
) time.Time {
	return selectedTerminationDeadline(m.Start, p)
}

func (m prelaunchMeasurement) record(
	ctx context.Context,
	j *experiment.Journal,
	p NetworkExperiment,
	readiness prelaunchReadiness,
	armTermination func() error,
) error {
	if armTermination == nil {
		return errors.New(
			"generator prelaunch measurement lacks selected-chain termination arming",
		)
	}
	if err := readiness.validate(m.Start); err != nil {
		return err
	}
	if err := waitExperimentTime(ctx, m.Start); err != nil {
		return err
	}
	if err := j.MeasureBoundary(
		"start",
		m.Start,
		time.Duration(p.MeasurementNS),
	); err != nil {
		return err
	}
	return armTermination()
}

func requiresLiveInitialState(p NetworkExperiment) bool {
	return p.MinimumInitialUTxOEntries > 0 && p.GeneratorPrelaunch == nil
}
