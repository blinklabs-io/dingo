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

package benchci

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	common "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func suiteProfileFixture(t *testing.T, seed byte) (json.RawMessage, string) {
	t.Helper()
	directory := t.TempDir()
	original := "/original/trial-" + string(rune('a'+seed))
	address := append([]byte{0x60}, bytes.Repeat([]byte{seed}, 28)...)
	id := common.Blake2b256Hash(address).String() + "#0"
	genesis := map[string]any{"systemStart": string(rune('a' + seed)), "slotLength": 1, "initialFunds": map[string]any{hex.EncodeToString(address): 100}, "genDelegs": map[string]any{strings.Repeat(string(rune('a'+seed)), 56): map[string]any{"delegate": strings.Repeat(string(rune('b'+seed)), 56), "vrf": strings.Repeat(string(rune('c'+seed)), 64)}}}
	generator := []any{map[string]any{"SetSocketPath": original + "/run/node.socket"}, map[string]any{"AddFund": []any{"Conway", "funds", id, 100, "faucet"}}, map[string]any{"Submit": map[string]any{"tps": 1, "transactions": 100, "script": "strict-script"}}}
	inputs := map[string]string{}
	for name, value := range map[string]any{"cardano/shelley-genesis.json": genesis, "generator.json": generator, "config.json": map[string]any{"maxBlockBodySize": 65536, "unknownBehavior": true, "socketPath": original + "/run/node.socket"}} {
		raw, err := json.Marshal(value)
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(directory, name)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(directory, name), raw, 0o600))
		hash := sha256.Sum256(raw)
		inputs[original+"/"+name] = hex.EncodeToString(hash[:])
	}
	inputs[original+"/cardano/pools-keys/pool1/cold.skey"] = strings.Repeat("a", 64)
	process := map[string]any{"name": "node", "directory": original, "arguments": []string{"--config", original + "/config.json"}, "environment": []string{"HOME=" + original, "GOGC=100"}, "input_files": inputs, "sha256": strings.Repeat("b", 64)}
	plan := map[string]any{"nodes": []any{map[string]any{"process": process}}, "generator": map[string]any{"process": process, "declared_offers": 100}, "actions": []any{map[string]any{"kind": "restart", "at_ns": 500}}, "require_utc": false, "body_queue_capacity": 4096}
	raw, err := json.Marshal(plan)
	require.NoError(t, err)
	return raw, directory
}

func suiteEditProfileInput(t *testing.T, plan json.RawMessage, root, name string, edit func(any)) json.RawMessage {
	t.Helper()
	path := filepath.Join(root, name)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	v, err := suiteProfileJSON(raw)
	require.NoError(t, err)
	edit(v)
	raw, err = json.Marshal(v)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	hash := sha256.Sum256(raw)
	p, err := suiteProfileJSON(plan)
	require.NoError(t, err)
	m := p.(map[string]any)
	for _, node := range m["nodes"].([]any) {
		process := node.(map[string]any)["process"].(map[string]any)
		directory := process["directory"].(string)
		process["input_files"].(map[string]any)[directory+"/"+name] = hex.EncodeToString(hash[:])
	}
	process := m["generator"].(map[string]any)["process"].(map[string]any)
	process["input_files"].(map[string]any)[process["directory"].(string)+"/"+name] = hex.EncodeToString(hash[:])
	raw, err = json.Marshal(m)
	require.NoError(t, err)
	return raw
}

func TestSuiteBehaviorProfileNormalizesOnlyFreshBootstrapIdentity(t *testing.T) {
	t.Parallel()
	a, aroot := suiteProfileFixture(t, 0)
	b, broot := suiteProfileFixture(t, 1)
	av, err := suiteBehaviorInputs(a, aroot)
	require.NoError(t, err)
	bv, err := suiteBehaviorInputs(b, broot)
	require.NoError(t, err)
	require.Equal(t, av, bv)
	require.Equal(t, "/outside/config.json", suiteProfilePath("/outside/config.json", "/original/trial-a"))
	require.Equal(t, "/original/trial-a-sibling/config.json", suiteProfilePath("/original/trial-a-sibling/config.json", "/original/trial-a"))
}

func TestSuiteBehaviorProfilePreservesActualWorkloadAndUnknownConfiguration(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"tps", "script", "fund_amount", "unknown_config", "slot_length", "action", "environment", "utc", "queue", "io_profile"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			plan, root := suiteProfileFixture(t, 0)
			before, err := suiteBehaviorInputs(plan, root)
			require.NoError(t, err)
			switch change {
			case "tps", "script":
				plan = suiteEditProfileInput(t, plan, root, "generator.json", func(v any) {
					submit := v.([]any)[2].(map[string]any)["Submit"].(map[string]any)
					if change == "tps" {
						submit["tps"] = 2
					} else {
						submit["script"] = "different-script"
					}
				})
			case "fund_amount":
				plan = suiteEditProfileInput(t, plan, root, "generator.json", func(v any) { v.([]any)[1].(map[string]any)["AddFund"].([]any)[3] = 101 })
			case "unknown_config":
				plan = suiteEditProfileInput(t, plan, root, "config.json", func(v any) { v.(map[string]any)["unknownBehavior"] = false })
			case "slot_length":
				plan = suiteEditProfileInput(t, plan, root, "cardano/shelley-genesis.json", func(v any) { v.(map[string]any)["slotLength"] = 2 })
			default:
				v, err := suiteProfileJSON(plan)
				require.NoError(t, err)
				p := v.(map[string]any)
				switch change {
				case "action":
					p["actions"].([]any)[0].(map[string]any)["at_ns"] = 600
				case "environment":
					p["nodes"].([]any)[0].(map[string]any)["process"].(map[string]any)["environment"] = []string{"GOGC=50"}
				case "utc":
					p["require_utc"] = true
				case "queue":
					p["body_queue_capacity"] = 1
				case "io_profile":
					p["io_profile"] = map[string]any{
						"source_revision": "a50e4069858cdd53c5dee0d56e3c443943c0390d",
						"name":            "fast",
						"family":          "profilesEmpty",
					}
				}
				plan, err = json.Marshal(p)
				require.NoError(t, err)
			}
			after, err := suiteBehaviorInputs(plan, root)
			require.NoError(t, err)
			require.NotEqual(t, before, after)
		})
	}
}

func TestSuiteBehaviorProfileRejectsMissingChangedOrEscapingInputs(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"missing", "changed", "escape", "missing_root"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			plan, root := suiteProfileFixture(t, 0)
			switch change {
			case "missing":
				require.NoError(t, os.Remove(filepath.Join(root, "generator.json")))
			case "changed":
				require.NoError(t, os.WriteFile(filepath.Join(root, "generator.json"), []byte(`[]`), 0o600))
			case "missing_root":
				root = ""
			case "escape":
				v, err := suiteProfileJSON(plan)
				require.NoError(t, err)
				v.(map[string]any)["nodes"].([]any)[0].(map[string]any)["process"].(map[string]any)["input_files"].(map[string]any)["/outside/config.json"] = strings.Repeat("a", 64)
				plan, err = json.Marshal(v)
				require.NoError(t, err)
			}
			_, err := suiteBehaviorInputs(plan, root)
			require.Error(t, err)
		})
	}
}

func TestSuiteBehaviorProfileVerifiesPreparationConfiguration(t *testing.T) {
	t.Parallel()
	plan, root := suiteProfileFixture(t, 0)
	path := filepath.Join(root, "preparation", "config.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(`{"behavior":1}`), 0o600))
	plan = suiteEditProfileInput(t, plan, root, "preparation/config.json", func(any) {})
	before, err := suiteBehaviorInputs(plan, root)
	require.NoError(t, err)
	plan = suiteEditProfileInput(t, plan, root, "preparation/config.json", func(v any) { v.(map[string]any)["behavior"] = 2 })
	after, err := suiteBehaviorInputs(plan, root)
	require.NoError(t, err)
	require.NotEqual(t, before, after)
	require.NoError(t, os.Remove(path))
	_, err = suiteBehaviorInputs(plan, root)
	require.ErrorContains(t, err, "preparation/config.json")
	require.True(t, suiteProfilePreparationEvidence("preparation/execution.jsonl"))
	require.False(t, suiteProfilePreparationEvidence("preparation/config.json"))
}

func TestSuiteBehaviorProfileIgnoresOnlyTopLevelTrialIdentity(t *testing.T) {
	t.Parallel()
	plan, root := suiteProfileFixture(t, 0)
	value, err := suiteProfileJSON(plan)
	require.NoError(t, err)
	p := value.(map[string]any)
	p["id"] = "first-trial"
	first, err := json.Marshal(p)
	require.NoError(t, err)
	before, err := suiteBehaviorInputs(first, root)
	require.NoError(t, err)
	p["id"] = "second-trial"
	second, err := json.Marshal(p)
	require.NoError(t, err)
	after, err := suiteBehaviorInputs(second, root)
	require.NoError(t, err)
	require.Equal(t, before, after)
	p["workload"] = "different-workload"
	second, err = json.Marshal(p)
	require.NoError(t, err)
	changed, err := suiteBehaviorInputs(second, root)
	require.NoError(t, err)
	require.NotEqual(t, before, changed)
}
