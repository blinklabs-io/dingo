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
	"context"
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// panickingValidator panics from every validation entry point, as a ledger
// rule or Plutus evaluation bug would.
type panickingValidator struct{}

func (panickingValidator) ValidateTx(gledger.Transaction) error {
	panic("ledger rule panic")
}

func (panickingValidator) ValidateTxWithOverlay(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) error {
	panic("ledger rule panic")
}

// A panic inside transaction validation must reach the submitter as an error
// and must not crash the node.
func TestMempool_AddTransactionRejectsValidationPanic(t *testing.T) {
	t.Parallel()
	m := newTestMempoolWithValidator(t, panickingValidator{})
	defer m.Stop(context.Background())

	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("AddTransaction panicked instead of returning an error: %v", r)
			}
		}()
		err = m.AddTransaction(
			context.Background(),
			uint(conway.EraIdConway),
			getTestTxBytes(t),
		)
	}()

	if !errors.Is(err, ErrValidationPanic) {
		t.Fatalf("AddTransaction error = %v, want ErrValidationPanic", err)
	}
	if got := len(m.Transactions()); got != 0 {
		t.Fatalf("mempool holds %d transactions after a validation panic", got)
	}
}

// nilPanicValidator panics with a nil value, which recover reports as nil
// when GODEBUG=panicnil=1 is in effect.
type nilPanicValidator struct{ panickingValidator }

func (nilPanicValidator) ValidateTxWithOverlay(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) error {
	panic(nil)
}

// A nil panic value must not read as a successful validation.
func TestMempool_AddTransactionRejectsNilValidationPanic(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	m := newTestMempoolWithValidator(t, nilPanicValidator{})
	defer m.Stop(context.Background())

	err := m.AddTransaction(
		context.Background(),
		uint(conway.EraIdConway),
		getTestTxBytes(t),
	)

	if !errors.Is(err, ErrValidationPanic) {
		t.Fatalf("AddTransaction error = %v, want ErrValidationPanic", err)
	}
	if got := len(m.Transactions()); got != 0 {
		t.Fatalf("mempool holds %d transactions after a nil panic", got)
	}
}

// panickingExUnitsValidator panics from the early execution-unit check.
type panickingExUnitsValidator struct{ panickingValidator }

func (panickingExUnitsValidator) CheckTxExUnits(
	uint,
	gledger.Transaction,
) error {
	panic("ex units check panic")
}

// A panic in the execution-unit check runs before any validation session
// opens, and must still be returned as an error.
func TestMempool_AddTransactionRejectsExUnitsCheckPanic(t *testing.T) {
	t.Parallel()
	m := newTestMempoolWithValidator(t, panickingExUnitsValidator{})
	defer m.Stop(context.Background())

	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("AddTransaction panicked instead of returning an error: %v", r)
			}
		}()
		err = m.AddTransaction(
			context.Background(),
			uint(conway.EraIdConway),
			getTestTxBytes(t),
		)
	}()

	if !errors.Is(err, ErrValidationPanic) {
		t.Fatalf("AddTransaction error = %v, want ErrValidationPanic", err)
	}
}
