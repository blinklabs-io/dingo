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

package blockfrost

import (
	"encoding/json"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProtocolParamsCostModelsNamedByParameter maps Preview's Alonzo genesis
// parameters, which /epochs/4/parameters reports, and requires cost_models
// to carry each PlutusV1 value under its parameter name. The ledger holds the
// model as a bare list, so the expected names come from the genesis file
// itself, where the same model is written as a named map. The file predates
// two builtin renames that Blockfrost reports under their current names.
func TestProtocolParamsCostModelsNamedByParameter(t *testing.T) {
	t.Parallel()
	configPath := cardano.EmbeddedConfigPath("preview")
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		configPath,
	)
	require.NoError(t, err)
	pparams := &alonzo.AlonzoProtocolParameters{}
	require.NoError(t, pparams.UpdateFromGenesis(nodeConfig.AlonzoGenesis()))

	info, err := protocolParamsInfoFromNative(pparams, 4)
	require.NoError(t, err)
	decoded := decodeParamsJSON(t, protocolParamsResponse(info))

	genesisJSON, err := fs.ReadFile(
		cardano.EmbeddedConfigFS,
		path.Join(path.Dir(configPath), "alonzo-genesis.json"),
	)
	require.NoError(t, err)
	var genesis struct {
		CostModels map[string]map[string]any `json:"costModels"`
	}
	require.NoError(t, json.Unmarshal(genesisJSON, &genesis))
	expected := make(map[string]any, len(genesis.CostModels["PlutusV1"]))
	for name, value := range genesis.CostModels["PlutusV1"] {
		name = strings.Replace(name, "blake2b-", "blake2b_256-", 1)
		name = strings.Replace(name, "verifySignature-", "verifyEd25519Signature-", 1)
		expected[name] = value
	}
	require.Len(t, expected, 166)

	costModels, ok := decoded["cost_models"].(map[string]any)
	require.True(t, ok, "cost_models must be an object, got %v", decoded["cost_models"])
	require.Equal(t, []string{"PlutusV1"}, slices.Collect(maps.Keys(costModels)))
	assert.Equal(t, expected, costModels["PlutusV1"])
	plutusV1, ok := costModels["PlutusV1"].(map[string]any)
	require.True(t, ok)
	assert.InDelta(t, 197209, plutusV1["addInteger-cpu-arguments-intercept"], 0)
	assert.InDelta(t, 4, plutusV1["blake2b_256-memory-arguments"], 0)
	assert.InDelta(t, 3345831, plutusV1["verifyEd25519Signature-cpu-arguments-intercept"], 0)
}

