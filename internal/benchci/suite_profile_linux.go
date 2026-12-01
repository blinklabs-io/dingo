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
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	common "github.com/blinklabs-io/gouroboros/ledger/common"
	"gopkg.in/yaml.v3"
)

func suiteProfileJSON(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value any
	if err := d.Decode(&value); err != nil {
		return nil, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return nil, errors.New("profile JSON has trailing data")
	}
	return value, nil
}

func suiteProfilePath(value, original string) string {
	if value == original {
		return "<trial>"
	}
	if strings.HasPrefix(value, original+"/") {
		return "<trial>" + strings.TrimPrefix(value, original)
	}
	if strings.HasPrefix(value, "-ol"+original+"/") {
		return "-ol<trial>" + strings.TrimPrefix(value, "-ol"+original)
	}
	if key, rest, ok := strings.Cut(value, "="); ok &&
		(rest == original || strings.HasPrefix(rest, original+"/")) {
		return key + "=<trial>" + strings.TrimPrefix(rest, original)
	}
	return value
}

func suiteProfilePaths(value any, original string) any {
	switch v := value.(type) {
	case string:
		return suiteProfilePath(v, original)
	case []any:
		for i := range v {
			v[i] = suiteProfilePaths(v[i], original)
		}
	case map[string]any:
		for k, x := range v {
			v[k] = suiteProfilePaths(x, original)
		}
	}
	return value
}

func suiteProfileIdentityInputs(path string) bool {
	for _, prefix := range []string{"cardano/genesis-keys/", "cardano/delegate-keys/", "cardano/pools-keys/", "cardano/stake-delegators/", "cardano/utxo-keys/", "cardano/byron-gen-command/"} {
		if strings.HasPrefix(path, prefix) {
			base := filepath.Base(path)
			if base == "README.md" || base == "opcert.counter" {
				return true
			}
			switch filepath.Ext(base) {
			case ".skey", ".vkey", ".key", ".cert":
				return true
			}
		}
	}
	return false
}

func suiteProfilePreparationEvidence(path string) bool {
	switch path {
	case "preparation/execution.jsonl",
		"preparation/faucet-address.1.stdout.raw.gz",
		"preparation/faucet-address.1.stderr.raw.gz",
		"preparation/network-genesis.1.stdout.raw.gz",
		"preparation/network-genesis.1.stderr.raw.gz":
		return true
	default:
		return false
	}
}

// suiteBehaviorInputs binds compared profiles to verified input bytes. Only
// fresh bootstrap identities and the declared trial-directory prefix normalize;
// unknown configuration fields and generator commands remain part of the value.
func suiteBehaviorInputs(plan json.RawMessage, inputRoot string) (any, error) {
	value, err := suiteProfileJSON(plan)
	if err != nil {
		return nil, err
	}
	p, ok := value.(map[string]any)
	if !ok || inputRoot == "" {
		return nil, errors.New(
			"comparison lacks plan or relocated input directory",
		)
	}
	root, err := os.OpenRoot(inputRoot)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	processes := []map[string]any{}
	if nodes, ok := p["nodes"].([]any); ok {
		for _, v := range nodes {
			n, ok := v.(map[string]any)
			if !ok {
				return nil, errors.New("invalid comparison node")
			}
			process, ok := n["process"].(map[string]any)
			if !ok {
				return nil, errors.New("comparison node lacks process")
			}
			processes = append(processes, process)
		}
	}
	for _, kind := range []string{"generator", "peer"} {
		if v := p[kind]; v != nil {
			component, ok := v.(map[string]any)
			if !ok {
				return nil, errors.New("invalid comparison component")
			}
			process, ok := component["process"].(map[string]any)
			if !ok {
				return nil, errors.New("comparison component lacks process")
			}
			processes = append(processes, process)
		}
	}
	original := ""
	expected := map[string]string{}
	for _, process := range processes {
		directory, ok := process["directory"].(string)
		if !ok || !filepath.IsAbs(directory) {
			return nil, errors.New(
				"comparison process lacks absolute input directory",
			)
		}
		if original == "" {
			original = filepath.Clean(directory)
		} else if original != filepath.Clean(directory) {
			return nil, errors.New("comparison processes have different input directory roots")
		}
		inputs, ok := process["input_files"].(map[string]any)
		if !ok || len(inputs) == 0 {
			return nil, errors.New("comparison process lacks attested inputs")
		}
		normalized := map[string]any{}
		for path, hash := range inputs {
			digest, ok := hash.(string)
			if !ok || !referenceHash(digest) {
				return nil, errors.New("invalid comparison input digest")
			}
			relative, err := filepath.Rel(original, path)
			if err != nil || !filepath.IsAbs(path) || relative == "." ||
				relative == ".." ||
				strings.HasPrefix(relative, "../") {
				return nil, errors.New(
					"comparison input escapes declared directory",
				)
			}
			if prior, ok := expected[relative]; ok && prior != digest {
				return nil, errors.New(
					"comparison processes disagree on shared input",
				)
			}
			expected[relative] = digest
			normalized[relative] = "verified_behavior_input"
			if suiteProfileIdentityInputs(relative) {
				normalized[relative] = "fresh_bootstrap_identity"
			}
			if suiteProfilePreparationEvidence(relative) {
				normalized[relative] = "preparation_evidence"
			}
		}
		process["input_files"] = normalized
	}
	if original == "" {
		return nil, errors.New("comparison has no managed process inputs")
	}
	if id, ok := p["id"].(string); ok && id != "" {
		p["id"] = "<trial-id>"
	}
	files := map[string]any{}
	verifiedAddresses := map[string][]byte{}
	names := []string{}
	for name := range expected {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if suiteProfileIdentityInputs(name) ||
			suiteProfilePreparationEvidence(name) {
			continue
		}
		raw, err := root.ReadFile(name)
		if err != nil {
			return nil, fmt.Errorf("comparison input %s: %w", name, err)
		}
		digest := sha256.Sum256(raw)
		if hex.EncodeToString(digest[:]) != expected[name] {
			return nil, fmt.Errorf(
				"comparison input %s differs from attested source",
				name,
			)
		}
		if filepath.Base(name) == "faucet.addr" {
			verifiedAddresses[name] = raw
		}
		switch strings.ToLower(filepath.Ext(name)) {
		case ".json":
			v, err := suiteProfileJSON(raw)
			if err != nil {
				return nil, err
			}
			files[name] = v
		case ".yaml", ".yml":
			var v any
			if err := yaml.Unmarshal(raw, &v); err != nil {
				return nil, err
			}
			files[name] = v
		default:
			files[name] = map[string]any{"sha256": expected[name]}
		}
	}
	refs := map[string]string{}
	addresses := map[string]string{}
	for _, name := range names {
		v, ok := files[name].(map[string]any)
		if !ok {
			continue
		}
		switch filepath.Base(name) {
		case "shelley-genesis.json":
			if err := suiteProfileShelley(v, refs, addresses); err != nil {
				return nil, err
			}
		case "byron-genesis.json":
			suiteProfileByron(v)
		}
	}
	for name, v := range files {
		if filepath.Base(name) == "generator.json" {
			suiteProfileGenerator(v, refs)
		}
		if filepath.Base(name) == "faucet.addr" {
			raw := verifiedAddresses[name]
			address, err := common.NewAddress(strings.TrimSpace(string(raw)))
			if err != nil {
				return nil, err
			}
			b, err := address.Bytes()
			if err != nil {
				return nil, err
			}
			label, ok := addresses[hex.EncodeToString(b)]
			if !ok {
				return nil, errors.New(
					"faucet address is outside verified genesis funds",
				)
			}
			files[name] = label
		}
	}
	delete(files, "experiment.json")
	return map[string]any{
		"plan":   suiteProfilePaths(p, original),
		"inputs": suiteProfilePaths(files, original),
	}, nil
}

func suiteProfileMap(
	value any,
) map[string]any {
	m, _ := value.(map[string]any)
	return m
}

func suiteProfileKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func suiteProfileShelley(
	g map[string]any,
	refs, addresses map[string]string,
) error {
	if _, ok := g["systemStart"]; ok {
		g["systemStart"] = "<system-start>"
	}
	delegations := suiteProfileMap(g["genDelegs"])
	normalized := map[string]any{}
	for i, k := range suiteProfileKeys(delegations) {
		v := suiteProfileMap(delegations[k])
		if v == nil {
			return errors.New("invalid genesis delegation")
		}
		for _, field := range []string{"delegate", "vrf"} {
			if _, ok := v[field]; ok {
				v[field] = fmt.Sprintf("<genesis-%s-%d>", field, i)
			}
		}
		normalized[fmt.Sprintf("<genesis-key-%d>", i)] = v
	}
	if delegations != nil {
		g["genDelegs"] = normalized
	}
	extra := suiteProfileMap(g["extraConfig"])
	poolsContainer := suiteProfileMap(extra["stakePools"])
	pools := suiteProfileMap(poolsContainer["data"])
	poolIDs := map[string]string{}
	normalized = map[string]any{}
	for i, k := range suiteProfileKeys(pools) {
		poolIDs[k] = fmt.Sprintf("<pool-%d>", i)
	}
	for _, k := range suiteProfileKeys(pools) {
		v := suiteProfileMap(pools[k])
		if v == nil {
			return errors.New("invalid bootstrap stake pool")
		}
		if id, ok := v["poolId"]; ok {
			if id != k {
				return errors.New(
					"bootstrap pool identity differs from its map key",
				)
			}
			v["poolId"] = poolIDs[k]
		}
		if _, ok := v["vrf"]; ok {
			v["vrf"] = poolIDs[k] + "/vrf"
		}
		reward := suiteProfileMap(v["accountAddress"])
		credential := suiteProfileMap(reward["credential"])
		if _, ok := credential["keyHash"]; ok {
			credential["keyHash"] = poolIDs[k] + "/reward"
		}
		normalized[poolIDs[k]] = v
	}
	if pools != nil {
		poolsContainer["data"] = normalized
	}
	credentialsContainer := suiteProfileMap(extra["stakeCredentials"])
	credentials := suiteProfileMap(credentialsContainer["data"])
	normalized = map[string]any{}
	stakeIDs := map[string]string{}
	for i, k := range suiteProfileKeys(credentials) {
		stakeIDs[k] = fmt.Sprintf("<stake-credential-%d>", i)
		value := credentials[k]
		if id, ok := value.(string); ok {
			if label, ok := poolIDs[id]; ok {
				value = label
			}
		}
		normalized[stakeIDs[k]] = value
	}
	if credentials != nil {
		credentialsContainer["data"] = normalized
	}
	funds := []map[string]any{
		suiteProfileMap(g["initialFunds"]),
		suiteProfileMap(suiteProfileMap(extra["initialFunds"])["data"]),
	}
	for _, population := range funds {
		normalized = map[string]any{}
		for _, k := range suiteProfileKeys(population) {
			b, err := hex.DecodeString(k)
			if err != nil || len(b) == 0 {
				return errors.New("invalid bootstrap initial-fund address")
			}
			if _, err := common.NewAddressFromBytes(b); err != nil {
				return err
			}
			label, ok := addresses[k]
			if !ok {
				label = fmt.Sprintf(
					"<initial-fund-%d/type-%d/network-%d/bytes-%d>",
					len(addresses),
					b[0]>>4,
					b[0]&15,
					len(b),
				)
				if len(b) == 57 && b[0]>>4 <= 3 {
					stake := hex.EncodeToString(b[29:])
					if role, ok := stakeIDs[stake]; ok {
						label += "/" + role
					} else {
						label += "/stake-" + stake
					}
				}
				addresses[k] = label
			}
			normalized[label] = population[k]
			refs[common.Blake2b256Hash(b).String()+"#0"] = label + "#0"
		}
		if population != nil {
			for k := range population {
				delete(population, k)
			}
			maps.Copy(population, normalized)
		}
	}
	return nil
}

func suiteProfileByron(g map[string]any) {
	if _, ok := g["startTime"]; ok {
		g["startTime"] = "<system-start>"
	}
	for _, field := range []string{"bootStakeholders", "heavyDelegation", "nonAvvmBalances"} {
		values := suiteProfileMap(g[field])
		if values == nil {
			continue
		}
		normalized := map[string]any{}
		for i, k := range suiteProfileKeys(values) {
			v := values[k]
			if field == "heavyDelegation" {
				row := suiteProfileMap(v)
				for _, key := range []string{"issuerPk", "delegatePk", "cert"} {
					if _, ok := row[key]; ok {
						row[key] = fmt.Sprintf("<byron-%s-%d>", key, i)
					}
				}
			}
			normalized[fmt.Sprintf("<%s-%d>", field, i)] = v
		}
		g[field] = normalized
	}
}

func suiteProfileGenerator(value any, refs map[string]string) {
	commands, _ := value.([]any)
	for _, command := range commands {
		m := suiteProfileMap(command)
		fund, _ := m["AddFund"].([]any)
		if len(fund) > 2 {
			if id, ok := fund[2].(string); ok {
				if label, ok := refs[id]; ok {
					fund[2] = label
				}
			}
		}
	}
}
