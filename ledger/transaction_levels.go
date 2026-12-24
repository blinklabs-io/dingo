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

package ledger

import (
	"fmt"
	"math"
	"math/big"

	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	utxorpc "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

type transactionBodyLevel struct {
	common.Transaction
	body             common.TransactionBody
	witnesses        common.TransactionWitnessSet
	metadata         common.TransactionMetadatum
	hasBodyWitnesses bool
	hasBodyMetadata  bool
}

// EnclosingTransaction returns the whole transaction this level belongs to.
func (t transactionBodyLevel) EnclosingTransaction() common.Transaction {
	return t.Transaction
}

func (t transactionBodyLevel) Cbor() []byte { return t.body.Cbor() }
func (t transactionBodyLevel) Hash() common.Blake2b256 {
	return t.body.Id()
}
func (t transactionBodyLevel) Id() common.Blake2b256 { return t.body.Id() }
func (t transactionBodyLevel) Utxorpc() (*utxorpc.Tx, error) {
	return t.body.Utxorpc()
}

func (t transactionBodyLevel) Metadata() common.TransactionMetadatum {
	if t.hasBodyMetadata {
		return t.metadata
	}
	return t.Transaction.Metadata()
}

func (t transactionBodyLevel) Witnesses() common.TransactionWitnessSet {
	if t.hasBodyWitnesses {
		return t.witnesses
	}
	return t.Transaction.Witnesses()
}

// GuardingCredentials forwards the level body's Dijkstra guards. The
// embedded interface does not expose them, and a guarding redeemer indexes
// into its own level's guards.
func (t transactionBodyLevel) GuardingCredentials() []common.Credential {
	if guarded, ok := t.body.(interface {
		GuardingCredentials() []common.Credential
	}); ok {
		return guarded.GuardingCredentials()
	}
	return nil
}

func (t transactionBodyLevel) Fee() *big.Int { return t.body.Fee() }
func (t transactionBodyLevel) Inputs() []common.TransactionInput {
	return t.body.Inputs()
}

func (t transactionBodyLevel) Outputs() []common.TransactionOutput {
	return t.body.Outputs()
}
func (t transactionBodyLevel) TTL() uint64 { return t.body.TTL() }
func (t transactionBodyLevel) ProtocolParameterUpdates() (
	uint64,
	map[common.Blake2b224]common.ProtocolParameterUpdate,
) {
	return t.body.ProtocolParameterUpdates()
}

func (t transactionBodyLevel) ValidityIntervalStart() uint64 {
	return t.body.ValidityIntervalStart()
}

func (t transactionBodyLevel) ReferenceInputs() []common.TransactionInput {
	return t.body.ReferenceInputs()
}

func (t transactionBodyLevel) Collateral() []common.TransactionInput {
	return t.body.Collateral()
}

func (t transactionBodyLevel) CollateralReturn() common.TransactionOutput {
	return t.body.CollateralReturn()
}

func (t transactionBodyLevel) TotalCollateral() *big.Int {
	return t.body.TotalCollateral()
}

func (t transactionBodyLevel) Certificates() []common.Certificate {
	return t.body.Certificates()
}

func (t transactionBodyLevel) Withdrawals() map[*common.Address]*big.Int {
	return t.body.Withdrawals()
}

func (t transactionBodyLevel) AuxDataHash() *common.Blake2b256 {
	return t.body.AuxDataHash()
}

func (t transactionBodyLevel) RequiredSigners() []common.Blake2b224 {
	return t.body.RequiredSigners()
}

func (t transactionBodyLevel) AssetMint() *common.MultiAsset[common.MultiAssetTypeMint] {
	return t.body.AssetMint()
}

func (t transactionBodyLevel) ScriptDataHash() *common.Blake2b256 {
	return t.body.ScriptDataHash()
}

func (t transactionBodyLevel) VotingProcedures() common.VotingProcedures {
	return t.body.VotingProcedures()
}

func (t transactionBodyLevel) ProposalProcedures() []common.ProposalProcedure {
	return t.body.ProposalProcedures()
}

func (t transactionBodyLevel) CurrentTreasuryValue() *big.Int {
	return t.body.CurrentTreasuryValue()
}
func (t transactionBodyLevel) Donation() *big.Int { return t.body.Donation() }
func (t transactionBodyLevel) Consumed() []common.TransactionInput {
	if !t.IsValid() {
		return t.Transaction.Consumed()
	}
	return t.body.Inputs()
}

func (t transactionBodyLevel) Produced() []common.Utxo {
	if !t.IsValid() {
		return t.Transaction.Produced()
	}
	outputs := t.body.Outputs()
	produced := make([]common.Utxo, 0, len(outputs))
	for idx, output := range outputs {
		produced = append(produced, common.Utxo{
			Id: shelley.ShelleyTransactionInput{
				TxId:        t.body.Id(),
				OutputIndex: uint32(idx),
			},
			Output: output,
		})
	}
	return produced
}

func (t transactionBodyLevel) DijkstraDirectDeposits() dijkstra.DijkstraDirectDeposits {
	switch body := t.body.(type) {
	case *dijkstra.DijkstraTransactionBody:
		return body.TxDirectDeposits
	case *dijkstra.DijkstraSubTransactionBody:
		return body.TxDirectDeposits
	case *dijkstra.DijkstraTransaction:
		return body.Body.TxDirectDeposits
	default:
		return nil
	}
}

// TransactionLevels returns the Dijkstra sub-transaction bodies in encoded
// order followed by the enclosing transaction body. Each level exposes its
// own body hash, witnesses, metadata, and ledger effects while retaining the
// validity of the enclosing transaction.
func TransactionLevels(tx common.Transaction) []common.Transaction {
	if tx == nil {
		return nil
	}
	bodies := common.SubTransactionBodiesFromTransaction(tx)
	if len(bodies) == 0 {
		return []common.Transaction{tx}
	}
	witnessSets := common.SubTransactionWitnessSetsFromTransaction(tx)
	var subMetadata []common.TransactionMetadatum
	if dijkstraTx, ok := tx.(*dijkstra.DijkstraTransaction); ok {
		subTransactions := dijkstraTx.Body.TxSubTransactions.Items()
		subMetadata = make([]common.TransactionMetadatum, len(subTransactions))
		for idx := range subTransactions {
			subMetadata[idx] = subTransactions[idx].TxMetadata
		}
	}
	levels := make([]common.Transaction, 0, len(bodies)+1)
	for idx, body := range bodies {
		level := transactionBodyLevel{
			Transaction:     tx,
			body:            body,
			hasBodyMetadata: true,
		}
		if idx < len(witnessSets) {
			level.witnesses = witnessSets[idx]
			level.hasBodyWitnesses = true
		}
		if idx < len(subMetadata) {
			level.metadata = subMetadata[idx]
		}
		levels = append(levels, level)
	}
	return append(levels, transactionBodyLevel{Transaction: tx, body: tx})
}

// TransactionLevelsForApply excludes Dijkstra sub-transactions when the
// enclosing transaction is invalid; only its collateral effects are applied.
func TransactionLevelsForApply(tx common.Transaction) []common.Transaction {
	levels := TransactionLevels(tx)
	if tx != nil && !tx.IsValid() && len(levels) > 1 {
		return levels[len(levels)-1:]
	}
	return levels
}

// expandedTransactionLevelsForApply returns the levels the ledger applies and
// their first persisted block index. expandedIndexOffset is the number of
// child levels earlier transactions or deltas in the same block consumed.
func expandedTransactionLevelsForApply(
	tx common.Transaction,
	txIndex int,
	expandedIndexOffset uint64,
) ([]common.Transaction, uint64, uint64, error) {
	if !fitsUint32(txIndex) {
		return nil, 0, expandedIndexOffset, fmt.Errorf(
			"transaction index out of range: %d",
			txIndex,
		)
	}
	levels := TransactionLevelsForApply(tx)
	childCount := uint64(len(levels)) - 1
	// #nosec G115 -- txIndex is checked against uint32 above.
	base := uint64(txIndex) + expandedIndexOffset
	parent := base + childCount
	if parent > math.MaxUint32 {
		return nil, 0, expandedIndexOffset, fmt.Errorf(
			"expanded transaction index out of range: %d",
			parent,
		)
	}
	return levels, base, expandedIndexOffset + childCount, nil
}

func validateTransactionOutputIndexes(txs []common.Transaction) error {
	// Shelley transaction inputs encode their output index in 16 bits.
	const maxOutputIndex = uint64(1<<16 - 1)
	const maxOutputCount = maxOutputIndex + 1

	for txIndex, tx := range txs {
		for levelIndex, level := range TransactionLevelsForApply(tx) {
			outputCount := uint64(len(level.Outputs()))
			if outputCount > maxOutputCount {
				return fmt.Errorf(
					"transaction %d level %d output index %d exceeds maximum %d",
					txIndex,
					levelIndex,
					outputCount-1,
					maxOutputIndex,
				)
			}
			if !level.IsValid() && level.CollateralReturn() != nil &&
				outputCount > maxOutputIndex {
				return fmt.Errorf(
					"transaction %d level %d collateral return index %d exceeds maximum %d",
					txIndex,
					levelIndex,
					outputCount,
					maxOutputIndex,
				)
			}
		}
	}
	return nil
}

var _ common.Transaction = transactionBodyLevel{}
