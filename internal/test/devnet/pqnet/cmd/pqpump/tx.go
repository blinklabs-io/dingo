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
	"errors"
	"fmt"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// metadataLabel carries the optional filler payload.
const metadataLabel = 674

// metadataChunk is the largest byte string a metadatum may hold.
const metadataChunk = 64

// utxo is an output the pump can spend.
type utxo struct {
	txID  [32]byte
	index uint32
	value uint64
}

// feeParams are the linear fee coefficients: fee = a * size + b.
type feeParams struct {
	a, b uint64
}

// signer adds a witness for the faucet key to an unsigned transaction.
type signer interface {
	sign(txCbor []byte) ([]byte, error)
}

// pqSigner witnesses with a post-quantum payment key.
type pqSigner struct{ key *bursa.PQKey }

func (s pqSigner) sign(txCbor []byte) ([]byte, error) {
	return bursa.SignTransactionPQForEra(
		txCbor, ledger.TxTypeDijkstra, []*bursa.PQKey{s.key},
	)
}

// edSigner witnesses with an Ed25519 payment key.
type edSigner struct{ key *bursa.LoadedKey }

func (s edSigner) sign(txCbor []byte) ([]byte, error) {
	return bursa.SignTransactionForEra(
		txCbor, ledger.TxTypeDijkstra, []*bursa.LoadedKey{s.key},
	)
}

// builtTx is a signed transaction and what the pump records about it.
type builtTx struct {
	cbor    []byte
	id      [32]byte
	fee     uint64
	outputs []utxo
	// witnessBytes is the encoded size of the vkey witness set.
	witnessBytes int
}

// buildSpend spends in into outputs equal outputs paid to addr, less the
// minimum fee, and signs it. payload adds that many bytes of metadata.
func buildSpend(
	s signer,
	p feeParams,
	in utxo,
	addr []byte,
	outputs int,
	payload int,
	extra ...utxo,
) (*builtTx, error) {
	if outputs < 1 {
		return nil, errors.New("a transaction needs an output")
	}
	var aux []byte
	var auxHash lcommon.Blake2b256
	if payload > 0 {
		var chunks [][]byte
		for left := payload; left > 0; left -= metadataChunk {
			chunks = append(chunks, make([]byte, min(left, metadataChunk)))
		}
		var err error
		aux, err = cbor.Encode(map[uint64]any{metadataLabel: chunks})
		if err != nil {
			return nil, err
		}
		auxHash = lcommon.Blake2b256Hash(aux)
	}
	// The fee is part of the size it is computed from, so iterate from a
	// guess until the fee sits just above the minimum for the size it produced.
	fee := p.b + p.a*2048
	for range 8 {
		tx, err := assemble(s, append([]utxo{in}, extra...), addr, outputs, fee, aux, auxHash)
		if err != nil {
			return nil, err
		}
		need, err := minFee(tx.cbor, p)
		if err != nil {
			return nil, err
		}
		// A fee within a few bytes' worth above the minimum is final: the
		// fee's own encoding width can still change the size by a byte or
		// two.
		if fee >= need && fee-need <= 8*p.a {
			return tx, nil
		}
		fee = need
	}
	return nil, errors.New("the fee did not converge")
}

func minFee(txCbor []byte, p feeParams) (uint64, error) {
	tx, err := ledger.NewTransactionFromCbor(ledger.TxTypeDijkstra, txCbor)
	if err != nil {
		return 0, err
	}
	size, err := lcommon.TxSizeForFee(tx)
	if err != nil {
		return 0, err
	}
	return lcommon.CalculateMinFee(size, uint(p.a), uint(p.b))
}

func assemble(
	s signer,
	ins []utxo,
	addr []byte,
	outputs int,
	fee uint64,
	aux []byte,
	auxHash lcommon.Blake2b256,
) (*builtTx, error) {
	var value uint64
	inputList := make([]any, 0, len(ins))
	for _, in := range ins {
		value += in.value
		inputList = append(inputList, []any{in.txID[:], in.index})
	}
	if value <= fee || value-fee < uint64(outputs) { //nolint:gosec // outputs is positive
		return nil, fmt.Errorf(
			"inputs of %d lovelace cannot pay a fee of %d", value, fee,
		)
	}
	count := uint64(outputs) //nolint:gosec // outputs is positive
	total := value - fee
	each := total / count
	values := make([]uint64, outputs)
	for i := range values {
		values[i] = each
	}
	values[outputs-1] += total - each*count
	outs := make([]map[uint]any, outputs)
	for i, v := range values {
		outs[i] = map[uint]any{0: addr, 1: v}
	}
	inputs, err := cbor.Encode(inputList)
	if err != nil {
		return nil, err
	}
	body := map[uint]any{
		0: cbor.RawTag{Number: cbor.CborTagSet, Content: inputs},
		1: outs,
		2: fee,
	}
	if aux != nil {
		body[7] = auxHash[:]
	}
	bodyCbor, err := cbor.Encode(body)
	if err != nil {
		return nil, err
	}
	var auxField any
	if aux != nil {
		auxField = cbor.RawMessage(aux)
	}
	unsigned, err := cbor.Encode([]any{
		cbor.RawMessage(bodyCbor), map[uint]any{}, true, auxField,
	})
	if err != nil {
		return nil, err
	}
	signed, err := s.sign(unsigned)
	if err != nil {
		return nil, err
	}
	tx, err := ledger.NewTransactionFromCbor(ledger.TxTypeDijkstra, signed)
	if err != nil {
		return nil, err
	}
	witnessBytes := 0
	if w := tx.Witnesses(); w != nil {
		for _, vw := range w.Vkey() {
			witnessBytes += len(vw.Vkey) + len(vw.Signature)
		}
	}
	built := &builtTx{
		cbor:         signed,
		id:           tx.Hash(),
		fee:          fee,
		witnessBytes: witnessBytes,
	}
	for i, v := range values {
		built.outputs = append(
			built.outputs,
			utxo{txID: built.id, index: uint32(i), value: v}, //nolint:gosec
		)
	}
	return built, nil
}

// belowMinimum reports whether any output of tx holds less than the ledger's
// minimum for it under pp. With no protocol parameters it reports false and
// leaves the ledger to refuse the transaction.
func belowMinimum(tx *builtTx, pp lcommon.ProtocolParameters) (bool, error) {
	if pp == nil {
		return false, nil
	}
	dec, err := ledger.NewTransactionFromCbor(ledger.TxTypeDijkstra, tx.cbor)
	if err != nil {
		return false, err
	}
	for _, out := range dec.Outputs() {
		need, err := dijkstra.MinCoinTxOut(out, pp)
		if err != nil {
			return false, err
		}
		amount := out.Amount()
		if amount == nil || !amount.IsUint64() || amount.Uint64() < need {
			return true, nil
		}
	}
	return false, nil
}
