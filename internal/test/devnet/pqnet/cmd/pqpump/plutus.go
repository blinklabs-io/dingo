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

// The -plutus-check mode: lock funds at a PlutusV3 validator that calls
// verifyMlDsaSignature, then spend them on a running devnet.

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/mldsa"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/syn"
)

const (
	// lockedLovelace is what the check locks at the validator. The spend
	// pays its fee out of it.
	lockedLovelace = 5_000_000
	// collateralLovelace is the output set aside as the spend's collateral.
	collateralLovelace = 10_000_000
	// plutusV3CostModelKey is the protocol parameters' key for PlutusV3.
	plutusV3CostModelKey = 2
)

// checkMessage is the message the validator requires a signature over.
var checkMessage = []byte("dingo pqnet CIP-0206 check")

// checkKeySeed derives the validator's ML-DSA-44 key, so every run builds the
// same script. It protects nothing of value.
var checkKeySeed = []byte("dingo-pqnet-cip0206-check-key-01")

// plutusCheck holds the validator and the redeemers the check spends it with.
type plutusCheck struct {
	script lcommon.PlutusV3Script
	// valid is the CIP-0206 signature object over checkMessage; wrong has
	// one signature bit flipped and malformed an unknown version byte.
	valid, wrong, malformed []byte
}

// cip0206Object prefixes body with the CIP-0206 version 1 header of an
// ML-DSA-44 object: kind 1 is a public key, 2 a signature.
func cip0206Object(kind byte, body []byte) []byte {
	return append([]byte{0x01, 0x00, 0x01, kind}, body...)
}

func newPlutusCheck() (*plutusCheck, error) {
	key, err := mldsa.NewPrivateKey(mldsa.MLDSA44(), checkKeySeed)
	if err != nil {
		return nil, err
	}
	sig, err := key.SignDeterministic(checkMessage, &mldsa.Options{})
	if err != nil {
		return nil, err
	}
	script, err := checkScript(cip0206Object(1, key.PublicKey().Bytes()))
	if err != nil {
		return nil, err
	}
	c := &plutusCheck{script: script, valid: cip0206Object(2, sig)}
	c.wrong = bytes.Clone(c.valid)
	c.wrong[100] ^= 0x01
	c.malformed = bytes.Clone(c.valid)
	c.malformed[0] = 0x02
	return c, nil
}

// checkScript returns a PlutusV3 validator that succeeds only if its
// redeemer, a bytestring, is a signature of checkMessage under publicKey.
func checkScript(publicKey []byte) (lcommon.PlutusV3Script, error) {
	// A V3 script context is Constr 0 [txInfo, redeemer, scriptInfo].
	redeemer := "[(builtin unBData) [(force (builtin headList)) " +
		"[(force (builtin tailList)) [(force (force (builtin sndPair))) " +
		"[(builtin unConstrData) ctx]]]]]"
	source := "(program 1.1.0 (lam ctx (force [[[(force (builtin ifThenElse)) " +
		"[[[(builtin verifyMlDsaSignature) " +
		"(con bytestring #" + hex.EncodeToString(publicKey) + ")] " +
		"(con bytestring #" + hex.EncodeToString(checkMessage) + ")] " +
		redeemer + "]] (delay (con unit ()))] (delay (error))])))"
	named, err := syn.Parse(source)
	if err != nil {
		return nil, fmt.Errorf("parse validator: %w", err)
	}
	program, err := syn.NameToDeBruijn(named)
	if err != nil {
		return nil, err
	}
	flat, err := syn.Encode(program)
	if err != nil {
		return nil, err
	}
	wrapped, err := cbor.Encode(flat)
	if err != nil {
		return nil, err
	}
	return lcommon.PlutusV3Script(wrapped), nil
}

// address is the testnet enterprise address of the validator.
func (c *plutusCheck) address() (lcommon.Address, error) {
	hash := c.script.Hash()
	return lcommon.NewAddressFromBytes(append([]byte{0x70}, hash.Bytes()...))
}

func decodeDijkstra(txCbor []byte) (*dijkstra.DijkstraTransaction, error) {
	tx, err := ledger.NewTransactionFromCbor(ledger.TxTypeDijkstra, txCbor)
	if err != nil {
		return nil, err
	}
	dtx, ok := tx.(*dijkstra.DijkstraTransaction)
	if !ok {
		return nil, fmt.Errorf("unexpected transaction type %T", tx)
	}
	return dtx, nil
}

// sign encodes body and witnesses and adds the faucet's vkey witness.
func signTx(s signer, body, witnesses map[uint]any) (*dijkstra.DijkstraTransaction, []byte, error) {
	unsigned, err := cbor.Encode([]any{body, witnesses, true, nil})
	if err != nil {
		return nil, nil, err
	}
	signed, err := s.sign(unsigned)
	if err != nil {
		return nil, nil, err
	}
	tx, err := decodeDijkstra(signed)
	return tx, signed, err
}

func inputSet(ins ...utxo) (cbor.RawTag, error) {
	list := make([]any, 0, len(ins))
	for _, in := range ins {
		list = append(list, []any{in.txID[:], in.index})
	}
	content, err := cbor.Encode(list)
	return cbor.RawTag{Number: cbor.CborTagSet, Content: content}, err
}

// buildLock spends fund into the validator output, a collateral output and
// change.
func (c *plutusCheck) buildLock(
	s signer, fund utxo, faucet []byte, fee uint64,
) (*dijkstra.DijkstraTransaction, []byte, error) {
	if fund.value < lockedLovelace+collateralLovelace+fee {
		return nil, nil, fmt.Errorf("output of %d lovelace cannot fund the check", fund.value)
	}
	script, err := c.address()
	if err != nil {
		return nil, nil, err
	}
	scriptAddr, err := script.Bytes()
	if err != nil {
		return nil, nil, err
	}
	datum, err := data.Encode(data.NewInteger(big.NewInt(0)))
	if err != nil {
		return nil, nil, err
	}
	inputs, err := inputSet(fund)
	if err != nil {
		return nil, nil, err
	}
	return signTx(s, map[uint]any{
		0: inputs,
		1: []map[uint]any{
			// Inline datum: [1, #6.24(bytes)]. A V3 spend does not need one.
			{0: scriptAddr, 1: uint64(lockedLovelace), 2: []any{1, cbor.Tag{Number: 24, Content: datum}}},
			{0: faucet, 1: uint64(collateralLovelace)},
			{0: faucet, 1: fund.value - lockedLovelace - collateralLovelace - fee},
		},
		2: fee,
	}, map[uint]any{})
}

// buildSpendCheck spends the validator output of lockID with redeemer,
// declaring units.
func (c *plutusCheck) buildSpendCheck(
	s signer,
	pp *dijkstra.DijkstraProtocolParameters,
	lockID [32]byte,
	faucet []byte,
	redeemer []byte,
	units lcommon.ExUnits,
	fee uint64,
) (*dijkstra.DijkstraTransaction, []byte, error) {
	costModel := pp.CostModels[plutusV3CostModelKey]
	if len(costModel) == 0 {
		return nil, nil, errors.New("the node reports no PlutusV3 cost model")
	}
	redeemerData, err := data.Encode(data.NewByteString(redeemer))
	if err != nil {
		return nil, nil, err
	}
	// Redeemers map: [tag spend (0), index 0] => [data, [mem, steps]].
	redeemers, err := cbor.Encode(map[[2]uint]any{
		{0, 0}: []any{cbor.RawMessage(redeemerData), []int64{units.Memory, units.Steps}},
	})
	if err != nil {
		return nil, nil, err
	}
	langViews, err := lcommon.EncodeLangViews(
		map[uint]struct{}{plutusV3CostModelKey: {}}, pp.CostModels,
	)
	if err != nil {
		return nil, nil, err
	}
	dataHash := lcommon.Blake2b256Hash(append(bytes.Clone(redeemers), langViews...))
	inputs, err := inputSet(utxo{txID: lockID, index: 0})
	if err != nil {
		return nil, nil, err
	}
	collateral, err := inputSet(utxo{txID: lockID, index: 1})
	if err != nil {
		return nil, nil, err
	}
	totalCollateral := (fee*uint64(pp.CollateralPercentage) + 99) / 100
	if fee >= lockedLovelace || totalCollateral >= collateralLovelace {
		return nil, nil, fmt.Errorf("fee of %d lovelace exceeds what the check set aside", fee)
	}
	return signTx(s, map[uint]any{
		0:  inputs,
		1:  []map[uint]any{{0: faucet, 1: lockedLovelace - fee}},
		2:  fee,
		11: dataHash.Bytes(),
		13: collateral,
		16: map[uint]any{0: faucet, 1: collateralLovelace - totalCollateral},
		17: totalCollateral,
	}, map[uint]any{
		5: cbor.RawMessage(redeemers),
		7: []any{[]byte(c.script)},
	})
}

// withFee rebuilds a transaction until its fee covers the node's minimum.
func withFee(
	pp *dijkstra.DijkstraProtocolParameters,
	build func(fee uint64) (*dijkstra.DijkstraTransaction, []byte, error),
) (*dijkstra.DijkstraTransaction, []byte, uint64, error) {
	var fee uint64 = 500_000
	for range 8 {
		tx, raw, err := build(fee)
		if err != nil {
			return nil, nil, 0, err
		}
		need, err := dijkstra.MinFeeTx(tx, pp)
		if err != nil {
			return nil, nil, 0, err
		}
		// The margin covers the fee field's own encoding width.
		if fee >= need && fee-need <= 1000 {
			return tx, raw, fee, nil
		}
		fee = need + 500
	}
	return nil, nil, 0, errors.New("the fee did not converge")
}

// evaluate runs the spend's validator with gouroboros, as a node on a network
// with the builtins open would, and returns the units it used.
func evaluate(
	tx *dijkstra.DijkstraTransaction,
	lock *dijkstra.DijkstraTransaction,
	lockID [32]byte,
	pp *dijkstra.DijkstraProtocolParameters,
) (lcommon.ExUnits, error) {
	outputs := lock.Outputs()
	state := mockledger.NewLedgerStateBuilder().WithUtxoById(
		func(in lcommon.TransactionInput) (lcommon.Utxo, error) {
			idx := int(in.Index())
			if in.Id() != lcommon.Blake2b256(lockID) || idx >= len(outputs) {
				return lcommon.Utxo{}, fmt.Errorf("unknown input %s", in.String())
			}
			return lcommon.Utxo{Id: in, Output: outputs[idx]}, nil
		},
	).Build()
	results, err := dijkstra.EvaluatePlutusScripts(
		tx,
		lcommon.WithPQConfig(state, &pqcrypto.Config{Enabled: true, PlutusBuiltins: true}),
		pp,
		pp.MaxTxExUnits,
	)
	if err != nil {
		return lcommon.ExUnits{}, err
	}
	if len(results) != 1 {
		return lcommon.ExUnits{}, fmt.Errorf("evaluated %d redeemers, want 1", len(results))
	}
	return results[0].ExUnits, nil
}

// waitAll polls every node until ready holds on each of them.
func waitAll(
	ctx context.Context,
	conns []*nodeConn,
	wait time.Duration,
	ready func(*nodeConn) (bool, error),
) error {
	deadline := time.Now().Add(wait)
	for _, c := range conns {
		for {
			ok, err := ready(c)
			if err == nil && ok {
				break
			}
			if time.Now().After(deadline) {
				return errors.Join(
					fmt.Errorf("not reached on %s within %s", c.address, wait),
					err,
				)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

// commonTip waits for every node to report the same tip and returns it.
func commonTip(ctx context.Context, conns []*nodeConn, wait time.Duration) (string, error) {
	deadline := time.Now().Add(wait)
	for {
		tips := make([]string, 0, len(conns))
		agree := true
		for _, c := range conns {
			tip, err := c.tip(ctx)
			if err != nil {
				tip = err.Error()
				agree = false
			}
			tips = append(tips, tip)
			agree = agree && tip == tips[0]
		}
		if agree {
			return tips[0], nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("tips still differ after %s: %s", wait, strings.Join(tips, " | "))
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// rejectionReason finds in a node's log why it refused the transaction txID.
// Dingo answers a node-to-client submission of this kind with a generic
// failure, so the log run.sh keeps is where the script's outcome is.
func rejectionReason(logPath string, txID [32]byte) (string, error) {
	file, err := os.Open(logPath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	marker := fmt.Sprintf("TX %x failed validation: ", txID)
	lines := bufio.NewScanner(file)
	// Stdout also carries trace spans, some of them long.
	lines.Buffer(nil, 16<<20)
	for lines.Scan() {
		var line struct {
			Msg string `json:"msg"`
		}
		if json.Unmarshal(lines.Bytes(), &line) != nil {
			continue
		}
		if _, reason, ok := strings.Cut(line.Msg, marker); ok {
			return reason, nil
		}
	}
	if err := lines.Err(); err != nil {
		return "", err
	}
	return "", fmt.Errorf("%s records no refusal of %x", logPath, txID)
}

// expectRejection submits tx and requires the node to refuse it, and its log
// to give a reason that matches.
func expectRejection(
	ctx context.Context,
	conn *nodeConn,
	logPath, name string,
	tx *dijkstra.DijkstraTransaction,
	txCbor []byte,
	matches func(reason string) bool,
) error {
	rejected, err := conn.submit(ctx, txCbor)
	switch {
	case err == nil:
		return fmt.Errorf("%s spend was accepted", name)
	case !rejected:
		return fmt.Errorf("%s spend was not answered: %w", name, err)
	}
	reason, err := rejectionReason(logPath, [32]byte(tx.Hash()))
	if err != nil {
		return fmt.Errorf("%s spend: %w", name, err)
	}
	fmt.Printf("check: %s spend %s rejected: %s\n", name, tx.Hash(), reason)
	if !matches(reason) {
		return fmt.Errorf("%s spend rejected for another reason", name)
	}
	return nil
}

// runPlutusCheck runs the check against the nodes of cfg. With
// expectDisabled, the network has the builtins closed, so the lock must
// succeed and the validly signed spend must be rejected.
func runPlutusCheck(ctx context.Context, cfg pumpConfig, expectDisabled bool) error {
	n, err := loadNetwork(cfg.dir)
	if err != nil {
		return err
	}
	if !n.pq {
		return errors.New("-plutus-check needs a post-quantum network")
	}
	var conns []*nodeConn
	var names []string
	for spec := range strings.SplitSeq(cfg.nodes, ",") {
		name, conn := nodeEndpoint(cfg.dir, spec, n.magic)
		names = append(names, name)
		conns = append(conns, conn)
	}
	// Refused spends are explained in the first node's log, so it must be a
	// node of this run directory.
	logPath := filepath.Join(cfg.dir, "logs", names[0]+".out")
	defer func() {
		for _, c := range conns {
			c.close(ctx)
		}
	}()
	check, err := newPlutusCheck()
	if err != nil {
		return err
	}
	scriptAddr, err := check.address()
	if err != nil {
		return err
	}
	first := &pump{cfg: cfg, conns: conns}
	if err := first.waitForChain(ctx); err != nil {
		return err
	}
	raw, err := conns[0].protocolParams(ctx)
	if err != nil {
		return err
	}
	pp, ok := raw.(*dijkstra.DijkstraProtocolParameters)
	if !ok {
		return fmt.Errorf("unexpected protocol parameters %T", raw)
	}

	funds, err := conns[0].utxosAt(ctx, n.addr)
	if err != nil {
		return err
	}
	var fund utxo
	for _, u := range funds {
		if u.value > fund.value {
			fund = u
		}
	}
	lock, lockCbor, lockFee, err := withFee(pp, func(fee uint64) (*dijkstra.DijkstraTransaction, []byte, error) {
		return check.buildLock(n.signer, fund, n.addrRaw, fee)
	})
	if err != nil {
		return fmt.Errorf("build lock: %w", err)
	}
	lockID := [32]byte(lock.Hash())
	if _, err := conns[0].submit(ctx, lockCbor); err != nil {
		return fmt.Errorf("lock rejected: %w", err)
	}
	if err := waitAll(ctx, conns, cfg.splitWait, func(c *nodeConn) (bool, error) {
		return c.hasOutput(ctx, scriptAddr, lockID)
	}); err != nil {
		return fmt.Errorf("lock %x: %w", lockID, err)
	}
	fmt.Printf("check: locked %d lovelace at %s in %x (fee %d)\n",
		lockedLovelace, scriptAddr, lockID, lockFee)

	// Measure the valid spend's units locally, then declare exactly those
	// for all three spends.
	probe, _, err := check.buildSpendCheck(
		n.signer, pp, lockID, n.addrRaw, check.valid, pp.MaxTxExUnits, 1_000_000,
	)
	if err != nil {
		return err
	}
	units, err := evaluate(probe, lock, lockID, pp)
	if err != nil {
		return fmt.Errorf("local evaluation: %w", err)
	}
	spend := func(redeemer []byte) (*dijkstra.DijkstraTransaction, []byte, uint64, error) {
		return withFee(pp, func(fee uint64) (*dijkstra.DijkstraTransaction, []byte, error) {
			return check.buildSpendCheck(n.signer, pp, lockID, n.addrRaw, redeemer, units, fee)
		})
	}
	validTx, validCbor, fee, err := spend(check.valid)
	if err != nil {
		return err
	}
	if expectDisabled {
		closed := func(reason string) bool {
			return strings.Contains(reason, "verifyMlDsaSignature is not available")
		}
		if err := expectRejection(ctx, conns[0], logPath, "validly signed", validTx, validCbor, closed); err != nil {
			return err
		}
	} else {
		// The refused spends go first, while the output they spend still
		// exists, so that nothing but the redeemer can be at fault.
		// A wrong signature makes the builtin return false, so the script
		// raises error itself; a malformed one fails inside the builtin.
		returnedFalse := func(reason string) bool {
			return strings.Contains(reason, "plutus script failed") &&
				strings.Contains(reason, "error explicitly called")
		}
		builtinFailed := func(reason string) bool {
			return strings.Contains(reason, "plutus script failed") &&
				!strings.Contains(reason, "error explicitly called")
		}
		for _, bad := range []struct {
			name     string
			redeemer []byte
			matches  func(string) bool
		}{
			{"wrong-signature", check.wrong, returnedFalse},
			{"malformed-signature", check.malformed, builtinFailed},
		} {
			tx, txCbor, _, err := spend(bad.redeemer)
			if err != nil {
				return err
			}
			if err := expectRejection(ctx, conns[0], logPath, bad.name, tx, txCbor, bad.matches); err != nil {
				return err
			}
		}
		spendID := [32]byte(validTx.Hash())
		if _, err := conns[0].submit(ctx, validCbor); err != nil {
			return fmt.Errorf("validly signed spend rejected: %w", err)
		}
		if err := waitAll(ctx, conns, cfg.splitWait, func(c *nodeConn) (bool, error) {
			present, err := c.hasOutput(ctx, n.addr, spendID)
			if err != nil || !present {
				return false, err
			}
			locked, err := c.hasOutput(ctx, scriptAddr, lockID)
			return !locked, err
		}); err != nil {
			return fmt.Errorf("spend %x: %w", spendID, err)
		}
		fmt.Printf("check: spent in %x, ex units mem %d steps %d, fee %d, %d bytes\n",
			spendID, units.Memory, units.Steps, fee, len(validCbor))
	}
	tip, err := commonTip(ctx, conns, cfg.splitWait)
	if err != nil {
		return err
	}
	fmt.Printf("check: all %d nodes at tip %s\n", len(conns), tip)
	fmt.Println("check: passed")
	return nil
}
