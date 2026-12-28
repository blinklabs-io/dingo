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
	"bytes"
	"encoding/json"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/plutigo/lang"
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

// TestCostModelsNamedKeepModelOrder requires each named cost model to list its
// parameters in the order of the ledger's list, as Blockfrost does. Clients
// such as PyCardano rebuild the PlutusV2 and PlutusV3 lists from the key order
// of cost_models to compute the script data hash, and alphabetical order
// differs from model order for both.
func TestCostModelsNamedKeepModelOrder(t *testing.T) {
	t.Parallel()
	models := map[uint][]int64{}
	for version, names := range map[uint][]string{
		0: lang.CostModelParamNamesV1,
		1: lang.CostModelParamNamesV2,
		2: lang.CostModelParamNamesV3,
	} {
		values := make([]int64, len(names)+1)
		for i := range values {
			values[i] = int64(i)
		}
		models[version] = values
	}
	encoded, err := json.Marshal(costModelsNamed(models))
	require.NoError(t, err)

	dec := json.NewDecoder(bytes.NewReader(encoded))
	expectDelim := func(want json.Delim) {
		tok, err := dec.Token()
		require.NoError(t, err)
		require.Equal(t, want, tok)
	}
	expectDelim('{')
	var languages []string
	for dec.More() {
		tok, err := dec.Token()
		require.NoError(t, err)
		language, ok := tok.(string)
		require.True(t, ok)
		languages = append(languages, language)
		expectDelim('{')
		var keys []string
		var values []int64
		for dec.More() {
			tok, err := dec.Token()
			require.NoError(t, err)
			key, ok := tok.(string)
			require.True(t, ok)
			var value int64
			require.NoError(t, dec.Decode(&value))
			keys = append(keys, key)
			values = append(values, value)
		}
		expectDelim('}')
		names := map[string][]string{
			"PlutusV1": lang.CostModelParamNamesV1,
			"PlutusV2": lang.CostModelParamNamesV2,
			"PlutusV3": lang.CostModelParamNamesV3,
		}[language]
		require.NotEmpty(t, names, "%s has no canonical parameter names", language)
		want := append(slices.Clone(names), strconv.Itoa(len(names)))
		assert.Equal(t, want, keys, "%s parameter order", language)
		for i, value := range values {
			assert.Equal(t, int64(i), value, "%s value %d", language, i)
		}
	}
	expectDelim('}')
	assert.Equal(t, []string{"PlutusV1", "PlutusV2", "PlutusV3"}, languages)
}
