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

package cardano

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeMainnetEnvelopeConfig places a mainnet config shipped by cardano-node
// (testdata-envelope/<fixture>) next to the mainnet genesis files and
// checkpoints under the names the shipped config uses.
func writeMainnetEnvelopeConfig(t *testing.T, fixture string) string {
	t.Helper()
	dir := t.TempDir()
	copyFile := func(src, dst string) {
		data, err := os.ReadFile(src)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, dst), data, 0o644))
	}
	for _, name := range []string{"byron", "shelley", "alonzo", "conway"} {
		copyFile(
			filepath.Join("mainnet", name+"-genesis.json"),
			"mainnet-"+name+"-genesis.json",
		)
	}
	copyFile(
		filepath.Join("mainnet", "checkpoints.json"),
		"mainnet-checkpoints.json",
	)
	copyFile(
		filepath.Join("testdata-envelope", "mainnet-dijkstra-genesis.json"),
		"mainnet-dijkstra-genesis.json",
	)
	copyFile(filepath.Join("testdata-envelope", fixture), "config.json")
	return filepath.Join(dir, "config.json")
}

// The mainnet configs shipped by cardano-node 11.3.0 (Version 4) and 12.0.0
// (Version 5) yield the settings the embedded flat mainnet config does.
func TestCardanoNodeConfigShippedMainnetVersions(t *testing.T) {
	t.Parallel()

	flat, err := NewCardanoNodeConfigFromFile(
		filepath.Join("mainnet", "config.json"),
	)
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		fixture  string
		dijkstra bool
	}{
		"version 4 (11.3.0)": {fixture: "mainnet-v4-config.json"},
		"version 5 (12.0.0)": {fixture: "mainnet-v5-config.json", dijkstra: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := NewCardanoNodeConfigFromFile(
				writeMainnetEnvelopeConfig(t, tc.fixture),
			)
			require.NoError(t, err)

			assert.Equal(t, "mainnet-byron-genesis.json", cfg.ByronGenesisFile)
			assert.Equal(
				t,
				"5f20df933584822601f9e3f8c024eb5eb252fe8cefb24d1317dc3d432e940ebb",
				cfg.ByronGenesisHash,
			)
			assert.Equal(
				t,
				"mainnet-shelley-genesis.json",
				cfg.ShelleyGenesisFile,
			)
			assert.Equal(
				t,
				"1a3be38bcbb7911969283716ad7aa550250226b76a61fc51cc9a9a35d9276d81",
				cfg.ShelleyGenesisHash,
			)
			assert.Equal(
				t,
				"mainnet-alonzo-genesis.json",
				cfg.AlonzoGenesisFile,
			)
			assert.Equal(
				t,
				"7e94a15f55d1e82d10f09203fa1d40f8eede58fd8066542cf6566008068ed874",
				cfg.AlonzoGenesisHash,
			)
			assert.Equal(
				t,
				"mainnet-conway-genesis.json",
				cfg.ConwayGenesisFile,
			)
			assert.Equal(
				t,
				"15a199f895e461ec0ffc6dd4e4028af28a492ab4e806d39cb674c88f7643ef62",
				cfg.ConwayGenesisHash,
			)
			assert.Equal(t, "mainnet-checkpoints.json", cfg.CheckpointsFile)
			assert.Equal(
				t,
				"3e6dee5bae7acc6d870187e72674b37c929be8c66e62a552cf6a876b1af31ade",
				cfg.CheckpointsFileHash,
			)
			assert.Equal(t, "RequiresNoMagic", cfg.RequiresNetworkMagic)
			assert.Equal(t, "GenesisMode", cfg.ConsensusMode)
			assert.Equal(t, TxSubmissionLogicV1, cfg.TxSubmissionLogicVersion)
			assert.Equal(t, flat.ConsensusMode, cfg.ConsensusMode)
			assert.Equal(t, flat.Checkpoints(), cfg.Checkpoints())
			assert.NotEmpty(t, cfg.Checkpoints())
			assert.Equal(
				t,
				flat.TargetNumberOfRootPeers,
				cfg.TargetNumberOfRootPeers,
			)
			assert.Equal(
				t,
				flat.TargetNumberOfActivePeers,
				cfg.TargetNumberOfActivePeers,
			)
			assert.Equal(t, flat.PeerSharing, cfg.PeerSharing)
			assert.Equal(
				t,
				flat.ShelleyGenesis().NetworkMagic,
				cfg.ShelleyGenesis().NetworkMagic,
			)
			assert.Equal(t,
				flat.ConwayGenesis().PoolVotingThresholds,
				cfg.ConwayGenesis().PoolVotingThresholds)
			assert.Nil(t, cfg.ExperimentalHardForksEnabled)

			if tc.dijkstra {
				assert.Equal(
					t,
					"mainnet-dijkstra-genesis.json",
					cfg.DijkstraGenesisFile,
				)
				assert.Equal(
					t,
					"079b78337d60d2a6b384fda58d1a5bf30582996ffb1f40b75a9d346b6ce654b2",
					cfg.DijkstraGenesisHash,
				)
				assert.NotNil(t, cfg.DijkstraGenesis())
			} else {
				assert.Empty(t, cfg.DijkstraGenesisFile)
				assert.Nil(t, cfg.DijkstraGenesis())
			}
		})
	}
}

// Version 3 changes no key, so a version 2 layout loads under it.
func TestCardanoNodeConfigEnvelopeV3(t *testing.T) {
	t.Parallel()

	cfg, err := NewCardanoNodeConfigFromReader(strings.NewReader(`{"Version": 3,
  "Configuration": {
    "Consensus": {"ConsensusMode": "PraosMode"},
    "Network": {"PeerSharing": true, "DeadlineTargetNumberOfRootPeers": 9,
      "TxSubmissionLogicVersion": "TxSubmissionLogicV2"}}}`))
	require.NoError(t, err)
	assert.Equal(t, "PraosMode", cfg.ConsensusMode)
	assert.Equal(t, 9, cfg.TargetNumberOfRootPeers)
	assert.Equal(t, TxSubmissionLogicV2, cfg.TxSubmissionLogicVersion)
	assert.Empty(t, cfg.DijkstraGenesisFile)
}

func TestCardanoNodeConfigEnvelopeV4TxSubmissionLogic(t *testing.T) {
	t.Parallel()

	load := func(t *testing.T, network string) (*CardanoNodeConfig, error) {
		t.Helper()
		return NewCardanoNodeConfigFromReader(strings.NewReader(
			`{"Version": 4, "Configuration": {"Network": {` + network + `}}}`))
	}
	for name, tc := range map[string]struct {
		network string
		want    TxSubmissionLogicVersion
	}{
		"default":            {``, TxSubmissionLogicV1},
		"V1":                 {`"TxSubmissionLogic": "V1"`, TxSubmissionLogicV1},
		"V2 defaults":        {`"TxSubmissionLogic": {"V2": {}}`, TxSubmissionLogicV2},
		"V2 settings":        {`"TxSubmissionLogic": {"V2": {"MaxTxIdsToRequest": 20, "MaxUnacknowledgedTxIds": 30}}`, TxSubmissionLogicV2},
		"V1 ignores window":  {`"TxSubmissionLogic": "V1", "TxSubmissionMaxTxIdsToRequest": 5`, TxSubmissionLogicV1},
		"old key still read": {`"TxSubmissionLogicVersion": "TxSubmissionLogicV2"`, TxSubmissionLogicV2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := load(t, tc.network)
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.TxSubmissionLogicVersion)
		})
	}
	for name, network := range map[string]string{
		"unknown string": `"TxSubmissionLogic": "V3"`,
		"unknown object": `"TxSubmissionLogic": {"V3": {}}`,
		"number":         `"TxSubmissionLogic": 2`,
		"both keys":      `"TxSubmissionLogic": "V1", "TxSubmissionLogicVersion": "TxSubmissionLogicV2"`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := load(t, network)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "cardano node config")
		})
	}
	// The reference parses every version with the current key names, so an
	// earlier version naming TxSubmissionLogic runs the logic it names.
	for _, v := range []string{"2", "3"} {
		cfg, err := NewCardanoNodeConfigFromReader(strings.NewReader(
			`{"Version": ` + v + `, "Configuration": {"Network": {"TxSubmissionLogic": {"V2": {}}}}}`,
		))
		require.NoError(t, err, v)
		assert.Equal(t, TxSubmissionLogicV2, cfg.TxSubmissionLogicVersion, v)
	}
}

// A version 4 document names the Dijkstra genesis under Testing; versions 2 to
// 4 may name none.
func TestCardanoNodeConfigEnvelopeV4Dijkstra(t *testing.T) {
	t.Parallel()

	cfg, err := NewCardanoNodeConfigFromReader(strings.NewReader(`{"Version": 4,
  "Configuration": {"Testing": {"DijkstraGenesisFile": "d.json",
    "DijkstraGenesisHash": "abc"}}}`))
	require.NoError(t, err)
	assert.Equal(t, "d.json", cfg.DijkstraGenesisFile)
	assert.Equal(t, "abc", cfg.DijkstraGenesisHash)

	cfg, err = NewCardanoNodeConfigFromReader(
		strings.NewReader(`{"Version": 4, "Configuration": {}}`))
	require.NoError(t, err)
	assert.Empty(t, cfg.DijkstraGenesisFile)
}

func TestCardanoNodeConfigEnvelopeV5Dijkstra(t *testing.T) {
	t.Parallel()

	cfg, err := NewCardanoNodeConfigFromReader(strings.NewReader(`{"Version": 5,
  "Configuration": {"Protocol": {"DijkstraGenesisFile": "d.json",
    "DijkstraGenesisHash": "abc"}}}`))
	require.NoError(t, err)
	assert.Equal(t, "d.json", cfg.DijkstraGenesisFile)
	assert.Equal(t, "abc", cfg.DijkstraGenesisHash)

	// The reference moves a pair named only under Testing to Protocol before
	// it reads any version.
	cfg, err = NewCardanoNodeConfigFromReader(strings.NewReader(`{"Version": 5,
  "Configuration": {"Testing": {"DijkstraGenesisFile": "d.json",
    "DijkstraGenesisHash": "abc"}}}`))
	require.NoError(t, err)
	assert.Equal(t, "d.json", cfg.DijkstraGenesisFile)
	assert.Equal(t, "abc", cfg.DijkstraGenesisHash)

	// The reference rejects a version 5 document without the mandatory keys.
	// A Protocol section naming either key keeps only what it names, so a
	// Testing key does not complete it.
	for name, body := range map[string]string{
		"none":              `{"Version": 5, "Configuration": {}}`,
		"empty protocol":    `{"Version": 5, "Configuration": {"Protocol": {}}}`,
		"file only":         `{"Version": 5, "Configuration": {"Protocol": {"DijkstraGenesisFile": "d.json"}}}`,
		"hash only":         `{"Version": 5, "Configuration": {"Protocol": {"DijkstraGenesisHash": "abc"}}}`,
		"Testing file only": `{"Version": 5, "Configuration": {"Testing": {"DijkstraGenesisFile": "d.json"}}}`,
		"split":             `{"Version": 5, "Configuration": {"Protocol": {"DijkstraGenesisFile": "d.json"}, "Testing": {"DijkstraGenesisHash": "abc"}}}`,
	} {
		_, err := NewCardanoNodeConfigFromReader(strings.NewReader(body))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), "Protocol.Dijkstra", name)
	}

	// The reference requires a path string and a hash string, so a null, an
	// empty string or a non-string value must not pass as present. Left
	// unchecked, an empty path skips the Dijkstra genesis and an empty hash
	// beside a real path is never verified.
	for name, pair := range map[string]string{
		"null file":   `"DijkstraGenesisFile": null, "DijkstraGenesisHash": "abc"`,
		"empty file":  `"DijkstraGenesisFile": "", "DijkstraGenesisHash": "abc"`,
		"number file": `"DijkstraGenesisFile": 5, "DijkstraGenesisHash": "abc"`,
		"bool file":   `"DijkstraGenesisFile": true, "DijkstraGenesisHash": "abc"`,
		"null hash":   `"DijkstraGenesisFile": "d.json", "DijkstraGenesisHash": null`,
		"empty hash":  `"DijkstraGenesisFile": "d.json", "DijkstraGenesisHash": ""`,
		"number hash": `"DijkstraGenesisFile": "d.json", "DijkstraGenesisHash": 5`,
		"bool hash":   `"DijkstraGenesisFile": "d.json", "DijkstraGenesisHash": false`,
		"both null":   `"DijkstraGenesisFile": null, "DijkstraGenesisHash": null`,
		"both empty":  `"DijkstraGenesisFile": "", "DijkstraGenesisHash": ""`,
	} {
		for _, section := range []string{"Protocol", "Testing"} {
			body := `{"Version": 5, "Configuration": {"` + section + `": {` + pair + `}}}`
			t.Run(name+" under "+section, func(t *testing.T) {
				t.Parallel()
				_, err := NewCardanoNodeConfigFromReader(strings.NewReader(body))
				require.Error(t, err)
				assert.Contains(t, err.Error(), "non-empty string")
			})
		}
	}

	// A collection fails the section decode before the presence check.
	for name, pair := range map[string]string{
		"object file": `"DijkstraGenesisFile": {}, "DijkstraGenesisHash": "abc"`,
		"list file":   `"DijkstraGenesisFile": ["d.json"], "DijkstraGenesisHash": "abc"`,
		"object hash": `"DijkstraGenesisFile": "d.json", "DijkstraGenesisHash": {}`,
		"list hash":   `"DijkstraGenesisFile": "d.json", "DijkstraGenesisHash": ["abc"]`,
	} {
		_, err := NewCardanoNodeConfigFromReader(strings.NewReader(
			`{"Version": 5, "Configuration": {"Protocol": {` + pair + `}}}`))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), "cannot unmarshal", name)
	}

	// Naming it in both sections is a duplicate setting.
	_, err = NewCardanoNodeConfigFromReader(strings.NewReader(`{"Version": 5,
  "Configuration": {
    "Protocol": {"DijkstraGenesisFile": "d.json", "DijkstraGenesisHash": "abc"},
    "Testing": {"DijkstraGenesisFile": "e.json"}}}`))
	require.ErrorContains(t, err, "duplicate")
}

func TestCardanoNodeConfigEnvelopeVersionAboveSupportedRejected(t *testing.T) {
	t.Parallel()

	for _, v := range []string{"6", "7", "100"} {
		_, err := NewCardanoNodeConfigFromReader(strings.NewReader(
			`{"Version": ` + v + `, "Configuration": {}}`))
		require.Error(t, err, v)
		assert.Contains(t, err.Error(), "unsupported config Version "+v)
		assert.Contains(t, err.Error(), "(supported: 2 to 5)")
	}
	_, err := NewCardanoNodeConfigFromReader(
		strings.NewReader(`{"Version": 1, "Configuration": {}}`))
	require.ErrorContains(
		t,
		err,
		"unsupported config Version 1 (supported: 2 to 5)",
	)
}
