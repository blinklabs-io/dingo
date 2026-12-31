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

// Command pqnet generates the files of an experimental post-quantum
// Dingo-only devnet: genesis with the pqCrypto gate, node configuration,
// topologies and deterministic pool and faucet keys.
//
// Keys derive from a fixed mnemonic through Bursa's experimental
// post-quantum roles, so the network is reproducible and carries no value.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
)

func main() {
	var cfg config
	flag.StringVar(&cfg.out, "out", "", "output directory (required)")
	flag.StringVar(
		&cfg.templates, "templates", "config/cardano/devnet",
		"directory holding the devnet genesis files used as templates",
	)
	flag.IntVar(&cfg.pools, "pools", 3, "number of block-producing pools")
	flag.IntVar(&cfg.networkMagic, "network-magic", 42, "network magic (42 is what CARDANO_NETWORK=devnet expects)")
	flag.IntVar(
		&cfg.startDelaySeconds, "start-delay", 30,
		"seconds from now until the system start",
	)
	flag.IntVar(&cfg.epochLength, "epoch-length", 200, "slots per epoch")
	flag.IntVar(
		&cfg.slotsPerKESPeriod, "slots-per-kes-period", 100,
		"slots per KES period",
	)
	flag.Uint64Var(
		&cfg.rotateKESPeriod, "rotate-kes-period", 0,
		"also write each pool a second KES key and an issue-1 operational certificate starting at this KES period (0: none)",
	)
	flag.StringVar(
		&cfg.kesScheme, "kes", "",
		`KES scheme under -pq: empty keeps Sum6KES-FN-DSA-512 (2780-byte signature); "hashed-compact-sum6-fn-dsa-512" (1755 bytes), "sum6-ml-dsa-44" (5364 bytes) and "hashed-compact-sum6-ml-dsa-44" (3924 bytes) select the others`,
	)
	flag.IntVar(&cfg.basePort, "base-port", 4100, "first node-to-node port")
	flag.IntVar(&cfg.securityParam, "security-param", 10, "genesis security parameter k")
	flag.Float64Var(
		&cfg.activeSlotsCoeff, "active-slots-coeff", 0.3,
		"genesis active slot coefficient f",
	)
	flag.BoolVar(
		&cfg.pq, "pq", true,
		"post-quantum VRF, KES and operational certificates; false generates the classical ones",
	)
	flag.BoolVar(
		&cfg.leios, "leios", false,
		"register Leios BLS keys and write Leios vote keys",
	)
	flag.StringVar(
		&cfg.leiosVotes, "leios-votes", "",
		`Leios vote scheme under -pq -leios: empty keeps BLS votes, "fn-dsa-512" signs votes with FN-DSA-512 and certifies with the list of votes`,
	)
	flag.BoolVar(
		&cfg.opcertReuse, "opcert-reuse", false,
		"operational certificate reuse under -pq: headers carry the cold key and signature only when they introduce a certificate",
	)
	flag.BoolVar(
		&cfg.plutusBuiltins, "plutus-builtins", false,
		"open the CIP-0206 prototype Plutus builtins to PlutusV3 and PlutusV4 scripts under -pq",
	)
	flag.StringVar(
		&cfg.leiosCredentials, "leios-credentials",
		"internal/test/devnet/testdata/leios-credentials.json",
		"test-only Leios BLS keys, one per pool",
	)
	flag.StringVar(
		&cfg.leiosDijkstraGenesis, "leios-dijkstra-genesis",
		"config/cardano/musashi/dijkstra-genesis.json",
		"Dijkstra genesis carrying the Leios parameters",
	)
	flag.Uint64Var(
		&cfg.ebTxsSize, "eb-txs-size", 0,
		"maxEndorserBlockTxsSize in bytes (0: keep the Leios Dijkstra genesis value)",
	)
	flag.Uint64Var(
		&cfg.maxBlockBodySize, "max-block-body-size", 0,
		"maxBlockBodySize in bytes (0: 262144 for a post-quantum network, the template's for a classical one)",
	)
	flag.Uint64Var(
		&cfg.ebReferencesSize, "eb-references-size", 0,
		"maxEndorserBlockReferencesSize in bytes (0: keep the Leios Dijkstra genesis value)",
	)
	flag.StringVar(
		&cfg.tachys, "tachys", "",
		`consensus: empty for Praos, "vrf" for Tachys with VRF certificates in headers, "vrf-free" for Tachys with none; both need -active-slots-coeff 1`,
	)
	var hosts string
	flag.StringVar(
		&hosts, "hosts", "",
		"comma-separated NAME=ADDR pairs: the address peers dial for that node (default loopback)",
	)
	flag.Parse()
	if hosts != "" {
		cfg.hosts = map[string]string{}
		for pair := range strings.SplitSeq(hosts, ",") {
			name, addr, ok := strings.Cut(pair, "=")
			if !ok || name == "" || addr == "" {
				fmt.Fprintf(os.Stderr, "pqnet: -hosts entry %q is not NAME=ADDR\n", pair)
				os.Exit(2)
			}
			cfg.hosts[name] = addr
		}
	}
	if cfg.out == "" {
		fmt.Fprintln(os.Stderr, "pqnet: -out is required")
		os.Exit(2)
	}
	if err := generate(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "pqnet:", err)
		os.Exit(1)
	}
}
