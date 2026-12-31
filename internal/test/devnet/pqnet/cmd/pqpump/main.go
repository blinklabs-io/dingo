//go:build linux

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// Command pqpump submits a constant rate of payment transactions to the
// nodes of a pqnet run over node-to-client LocalTxSubmission. It reads the
// network directory run.sh generated, signs with the faucet key in the
// network's own scheme (Ed25519, or post-quantum when genesis enables
// pqCrypto) and writes pump.csv, a once-per-second tally, and pump-txs.csv,
// one row per submission, into the run directory.
//
// With -plutus-check it pumps nothing: it locks funds at a PlutusV3 validator
// that calls the CIP-0206 verifyMlDsaSignature builtin and checks which
// spends the network accepts.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/blinklabs-io/bursa"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

func main() {
	var cfg pumpConfig
	flag.StringVar(&cfg.dir, "dir", "", "run directory holding net/ and sock/ (required)")
	flag.Float64Var(&cfg.rate, "rate", 5, "transactions per second across all nodes")
	flag.IntVar(&cfg.lanes, "lanes", 32, "independent UTxO chains the faucet is split into")
	flag.IntVar(
		&cfg.workers, "workers", 1,
		"concurrent submitters per node, each on its own connection; one submits at most as fast as the node answers",
	)
	flag.IntVar(&cfg.payload, "payload", 0, "bytes of metadata added to every transaction")
	flag.StringVar(
		&cfg.nodes, "nodes", "pool1,pool2,pool3,relay",
		"comma-separated nodes: NAME dials sock/NAME.socket in the run directory, NAME=HOST:PORT dials that node-to-client TCP address",
	)
	flag.DurationVar(
		&cfg.wait, "wait", 150*time.Second,
		"how long to wait for the nodes to produce their first block",
	)
	flag.DurationVar(
		&cfg.splitWait, "split-wait", 40*time.Second,
		"how long to wait for the initial split to reach every node's ledger",
	)
	flag.DurationVar(&cfg.duration, "duration", 0, "stop after this long (0 runs until signalled)")
	var plutusCheck, expectDisabled bool
	flag.BoolVar(
		&plutusCheck, "plutus-check", false,
		"instead of pumping, lock and spend a verifyMlDsaSignature validator and exit non-zero on an unexpected outcome",
	)
	flag.BoolVar(
		&expectDisabled, "expect-disabled", false,
		"with -plutus-check: the network has the builtins closed, so the validly signed spend must be rejected",
	)
	flag.Parse()
	if cfg.dir == "" || cfg.rate <= 0 || cfg.lanes < 1 || cfg.workers < 1 || cfg.payload < 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(
		context.Background(), syscall.SIGINT, syscall.SIGTERM,
	)
	defer stop()
	mode := run
	if plutusCheck {
		mode = func(ctx context.Context, cfg pumpConfig) error {
			return runPlutusCheck(ctx, cfg, expectDisabled)
		}
	}
	if err := mode(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "pqpump:", err)
		os.Exit(1)
	}
}

type pumpConfig struct {
	dir       string
	rate      float64
	lanes     int
	workers   int
	payload   int
	nodes     string
	wait      time.Duration
	splitWait time.Duration
	duration  time.Duration
}

// network is what the pump needs from the generated files.
type network struct {
	pq      bool
	magic   uint32
	fee     feeParams
	signer  signer
	addr    lcommon.Address
	addrRaw []byte
	funds   utxo
	// fromLedger is true when genesis does not fund the faucet address, as
	// on a live network funded from a faucet: the pump then starts from the
	// outputs the ledger holds at the address.
	fromLedger bool
}

func loadNetwork(dir string) (*network, error) {
	var genesis struct {
		NetworkMagic  uint32            `json:"networkMagic"`
		InitialFunds  map[string]uint64 `json:"initialFunds"`
		ProtocolParam struct {
			MinFeeA uint64 `json:"minFeeA"`
			MinFeeB uint64 `json:"minFeeB"`
		} `json:"protocolParams"`
		PQCrypto *struct {
			Enabled bool `json:"enabled"`
		} `json:"pqCrypto"`
	}
	data, err := os.ReadFile(filepath.Join(dir, "net", "config", "shelley-genesis.json"))
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &genesis); err != nil {
		return nil, err
	}
	n := &network{
		pq:    genesis.PQCrypto != nil && genesis.PQCrypto.Enabled,
		magic: genesis.NetworkMagic,
		fee: feeParams{
			a: genesis.ProtocolParam.MinFeeA, b: genesis.ProtocolParam.MinFeeB,
		},
	}
	faucet := filepath.Join(dir, "net", "faucet")
	addrText, err := os.ReadFile(filepath.Join(faucet, "payment.addr"))
	if err != nil {
		return nil, err
	}
	n.addr, err = lcommon.NewAddress(strings.TrimSpace(string(addrText)))
	if err != nil {
		return nil, err
	}
	n.addrRaw, err = n.addr.Bytes()
	if err != nil {
		return nil, err
	}
	if value, ok := genesis.InitialFunds[hex.EncodeToString(n.addrRaw)]; ok {
		// Genesis funds become outputs of a transaction whose id is the
		// hash of the address bytes.
		n.funds = utxo{
			txID: lcommon.Blake2b256Hash(n.addrRaw), value: value,
		}
	} else {
		n.fromLedger = true
	}
	skey := filepath.Join(faucet, "payment.skey")
	if n.pq {
		raw, err := os.ReadFile(skey)
		if err != nil {
			return nil, err
		}
		var kf bursa.KeyFile
		if err := json.Unmarshal(raw, &kf); err != nil {
			return nil, err
		}
		key, err := bursa.ParsePQSigningKeyFile(kf)
		if err != nil {
			return nil, err
		}
		n.signer = pqSigner{key}
	} else {
		key, err := bursa.LoadKeyFromFile(skey)
		if err != nil {
			return nil, err
		}
		n.signer = edSigner{key}
	}
	return n, nil
}
