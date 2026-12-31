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

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func readJSON(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return doc, nil
}

func writeJSON(path string, doc any) error {
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}

// writeGenesis writes the genesis files and node configuration. The devnet
// templates supply the Alonzo, Conway and Dijkstra genesis unchanged and the
// base of the Byron and Shelley genesis.
func writeGenesis(
	cfg config,
	start time.Time,
	funds map[string]uint64,
	pools map[string]any,
	stake map[string]string,
) error {
	dir := filepath.Join(cfg.out, "config")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range []string{
		"alonzo-genesis.json", "conway-genesis.json", "dijkstra-genesis.json",
	} {
		src := filepath.Join(cfg.templates, name)
		if cfg.leios && name == "dijkstra-genesis.json" {
			src = cfg.leiosDijkstraGenesis
		}
		doc, err := readJSON(src)
		if err != nil {
			return err
		}
		if cfg.leios && name == "dijkstra-genesis.json" {
			if cfg.ebTxsSize > 0 {
				doc["maxEndorserBlockTxsSize"] = cfg.ebTxsSize
			}
			if cfg.ebReferencesSize > 0 {
				doc["maxEndorserBlockReferencesSize"] = cfg.ebReferencesSize
			}
		}
		if err := writeJSON(filepath.Join(dir, name), doc); err != nil {
			return err
		}
	}

	byron, err := readJSON(filepath.Join(cfg.templates, "byron-genesis.json"))
	if err != nil {
		return err
	}
	byron["startTime"] = start.Unix()
	consts, _ := byron["protocolConsts"].(map[string]any)
	if consts == nil {
		return errors.New("byron template has no protocolConsts")
	}
	consts["protocolMagic"] = cfg.networkMagic
	consts["k"] = cfg.securityParam
	if err := writeJSON(filepath.Join(dir, "byron-genesis.json"), byron); err != nil {
		return err
	}

	shelley, err := readJSON(filepath.Join(cfg.templates, "shelley-genesis.json"))
	if err != nil {
		return err
	}
	shelley["systemStart"] = start.UTC().Format("2006-01-02T15:04:05Z")
	shelley["networkMagic"] = cfg.networkMagic
	shelley["epochLength"] = cfg.epochLength
	shelley["slotLength"] = 1
	shelley["activeSlotsCoeff"] = cfg.activeSlotsCoeff
	shelley["securityParam"] = cfg.securityParam
	shelley["slotsPerKESPeriod"] = cfg.slotsPerKESPeriod
	shelley["maxKESEvolutions"] = 62
	shelley["maxLovelaceSupply"] = int64(2_000_000_000_000)
	shelley["initialFunds"] = funds
	shelley["staking"] = map[string]any{"pools": pools, "stake": stake}
	params, _ := shelley["protocolParams"].(map[string]any)
	if params == nil {
		return errors.New("shelley template has no protocolParams")
	}
	// Dijkstra is active from epoch 0, so both networks run the same
	// protocol version and the PQ gate alone separates them.
	params["protocolVersion"] = map[string]any{"major": 12, "minor": 0}
	if cfg.pq {
		// A post-quantum header carries a LaV proof of about 14 KB and a
		// KES signature of up to 2.8 KB, so the classical limits cannot hold one, and
		// a transaction carries a 1.3 KB signature per witness. The classical
		// network keeps the template limits.
		params["maxBlockHeaderSize"] = 32768
		params["maxTxSize"] = 65536
		params["maxBlockBodySize"] = 262144
		gate := map[string]any{
			"enabled":       true,
			"vrfParamsSeed": vrfParamsSeedHex,
		}
		if cfg.leiosVotes != "" {
			gate["leiosVotes"] = cfg.leiosVotes
		}
		if cfg.kesScheme != "" {
			gate["kes"] = cfg.kesScheme
		}
		if cfg.opcertReuse {
			gate["opcertReuse"] = true
		}
		if cfg.plutusBuiltins {
			gate["plutusBuiltins"] = true
		}
		shelley["pqCrypto"] = gate
	} else {
		delete(shelley, "pqCrypto")
	}
	if cfg.maxBlockBodySize > 0 {
		params["maxBlockBodySize"] = cfg.maxBlockBodySize
	}
	if err := writeJSON(filepath.Join(dir, "shelley-genesis.json"), shelley); err != nil {
		return err
	}

	node, err := readJSON(filepath.Join(cfg.templates, "config.json"))
	if err != nil {
		return err
	}
	node["TestDijkstraHardForkAtEpoch"] = 0
	if cfg.leios {
		node["LeiosMinOfferLead"] = leiosMinOfferLead(
			cfg.securityParam,
			cfg.activeSlotsCoeff,
		)
		node["LeiosAdaptiveEndorsements"] = map[string]any{"Enabled": true}
	}
	delete(node, "options")
	return writeJSON(filepath.Join(dir, "config.json"), node)
}

// leiosMinOfferLead returns the LeiosMinOfferLead for a network with security
// parameter k and active slot coefficient f: a tenth of the k/f slots the
// immutable tip trails the tip by on average. A node offers an endorser block
// only when its slot is at least the lead above the immutable tip, and
// refuses it for good otherwise, so a lead near k/f withholds every endorser
// block announced after k blocks that came close together. The reference
// default of 3600 slots holds back every offer on a small-k network, and a
// fixed 30 still withholds about one in five at k=3 and f=0.05.
func leiosMinOfferLead(securityParam int, activeSlotsCoeff float64) uint64 {
	return uint64(float64(securityParam) / (10 * activeSlotsCoeff))
}

type accessPoint struct {
	Address string `json:"address"`
	Port    int    `json:"port"`
}

type localRoot struct {
	AccessPoints []accessPoint `json:"accessPoints"`
	Advertise    bool          `json:"advertise"`
	Trustable    bool          `json:"trustable"`
	Valency      int           `json:"valency"`
}

type topology struct {
	LocalRoots         []localRoot `json:"localRoots"`
	PublicRoots        []any       `json:"publicRoots"`
	UseLedgerAfterSlot int         `json:"useLedgerAfterSlot"`
}

// writeNodeFiles writes one topology per node: each producer peers with the
// other producers and the relay peers with every producer.
func writeNodeFiles(cfg config) error {
	dir := filepath.Join(cfg.out, "topology")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	pool := func(i int) accessPoint {
		addr, ok := cfg.hosts[fmt.Sprintf("pool%d", i)]
		if !ok {
			addr = "127.0.0.1"
		}
		return accessPoint{addr, cfg.basePort + i}
	}
	for i := 1; i <= cfg.pools; i++ {
		var peers []accessPoint
		for j := 1; j <= cfg.pools; j++ {
			if j != i {
				peers = append(peers, pool(j))
			}
		}
		if err := writeTopology(filepath.Join(dir, fmt.Sprintf("pool%d.json", i)), peers); err != nil {
			return err
		}
	}
	var peers []accessPoint
	for j := 1; j <= cfg.pools; j++ {
		peers = append(peers, pool(j))
	}
	return writeTopology(filepath.Join(dir, "relay.json"), peers)
}

func writeTopology(path string, peers []accessPoint) error {
	return writeJSON(path, topology{
		LocalRoots: []localRoot{{
			AccessPoints: peers, Advertise: true, Trustable: true,
			Valency: len(peers),
		}},
		PublicRoots:        []any{},
		UseLedgerAfterSlot: -1,
	})
}
