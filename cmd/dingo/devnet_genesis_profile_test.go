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

package main

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/stretchr/testify/require"
)

func TestLiveGenesisCoefficientPreservesOriginalAndOnlyChangesDeclaredField(t *testing.T) {
	t.Parallel()
	original, err := cardano.EmbeddedConfigFS.ReadFile("devnet/shelley-genesis.json")
	require.NoError(t, err)
	unchanged, err := liveShelleyGenesisSpecification(nil)
	require.NoError(t, err)
	require.Equal(t, original, unchanged)
	coefficient := 0.8
	changed, err := liveShelleyGenesisSpecification(&coefficient)
	require.NoError(t, err)
	var before, after map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(original, &before))
	require.NoError(t, json.Unmarshal(changed, &after))
	require.Len(t, after, len(before))
	require.JSONEq(t, `0.8`, string(after["activeSlotsCoeff"]))
	for key, raw := range before {
		if key == "activeSlotsCoeff" {
			continue
		}
		var expected, actual bytes.Buffer
		require.NoError(t, json.Compact(&expected, raw))
		require.NoError(t, json.Compact(&actual, after[key]))
		require.Equal(t, expected.Bytes(), actual.Bytes(), key)
	}
	again, err := cardano.EmbeddedConfigFS.ReadFile("devnet/shelley-genesis.json")
	require.NoError(t, err)
	require.Equal(t, original, again)
}

func TestLiveGenesisCoefficientRejectsInvalidElectionProbability(t *testing.T) {
	t.Parallel()
	for _, value := range []float64{0, -0.2, 1.01, math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err := liveShelleyGenesisSpecification(&value)
		require.Error(t, err)
	}
	coefficient := 1.0
	_, err := liveShelleyGenesisSpecification(&coefficient)
	require.NoError(t, err)
}

func TestLiveGenesisCoefficientUsesTheNodeEpochSafetyValidation(t *testing.T) {
	t.Parallel()
	for _, coefficient := range []float64{0.2, 0.8} {
		raw, err := liveShelleyGenesisSpecification(&coefficient)
		require.NoError(t, err)
		directory := t.TempDir()
		genesis := filepath.Join(directory, "shelley.json")
		require.NoError(t, os.WriteFile(genesis, raw, 0o600))
		config, err := json.Marshal(
			map[string]string{"Protocol": "Cardano", "ShelleyGenesisFile": genesis},
		)
		require.NoError(t, err)
		path := filepath.Join(directory, "config.json")
		require.NoError(t, os.WriteFile(path, config, 0o600))
		_, err = cardano.NewCardanoNodeConfigFromFile(path)
		if coefficient == 0.2 {
			require.ErrorContains(t, err, "randomness stabilisation window")
		} else {
			require.NoError(t, err)
		}
	}
}
