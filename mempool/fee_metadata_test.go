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

package mempool

import (
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

func TestFeeDensityMetadataReservesOutputCapacity(t *testing.T) {
	t.Parallel()
	inputs := make([]shelley.ShelleyTransactionInput, 4)
	for i := range inputs {
		inputs[i] = selectionTestInput(t, byte(i))
	}
	tx := newSelectionTx(t, selectionTxSpec{
		fee: 200_000, outputs: 10, inputs: inputs,
	})
	decoded, err := gledger.NewTransactionFromCbor(tx.Type, tx.Cbor)
	if err != nil {
		t.Fatal(err)
	}
	metadata := newFeeDensityMetadata(decoded)
	if len(metadata.produced) != 10 || cap(metadata.produced) != 10 {
		t.Fatalf("produced keys: len %d, cap %d, want 10 and 10", len(metadata.produced), cap(metadata.produced))
	}
	if len(metadata.depends) != len(inputs) {
		t.Fatalf("dependencies: got %d, want %d", len(metadata.depends), len(inputs))
	}
	for i, input := range inputs {
		if metadata.depends[i] != utxoref.ForInput(input) {
			t.Fatalf("dependency %d changed", i)
		}
	}
}

func TestFeeDensityMetadataReservesDependencyCapacity(t *testing.T) {
	t.Parallel()
	inputs := make([]shelley.ShelleyTransactionInput, 4)
	for i := range inputs {
		inputs[i] = selectionTestInput(t, byte(i))
	}
	references := []shelley.ShelleyTransactionInput{
		selectionTestInput(t, 8),
	}
	collateral := []shelley.ShelleyTransactionInput{
		selectionTestInput(t, 9),
	}
	tx := newSelectionTx(t, selectionTxSpec{
		fee: 200_000, outputs: 1, inputs: inputs,
		references: references, collateral: collateral,
	})
	decoded, err := gledger.NewTransactionFromCbor(tx.Type, tx.Cbor)
	if err != nil {
		t.Fatal(err)
	}
	metadata := newFeeDensityMetadata(decoded)
	// Grown by append alone, six keys would end at capacity 8.
	if len(metadata.depends) != 6 || cap(metadata.depends) != 6 {
		t.Fatalf(
			"dependencies: len %d, cap %d, want 6 and 6",
			len(metadata.depends), cap(metadata.depends),
		)
	}
}
