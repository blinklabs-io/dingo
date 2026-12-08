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
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

type mempoolRuleValidateFunc = func(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) error

// admissionValidate validates tx in a mempool-admission session.
func admissionValidate(
	t *testing.T,
	ls *LedgerState,
	tx gledger.Transaction,
	consumed map[utxoref.Key]struct{},
	created map[utxoref.Key]lcommon.Utxo,
) error {
	t.Helper()
	var validationErr error
	require.NoError(t, ls.WithResolvingTxValidationSession(
		t.Context(),
		func(validate mempoolRuleValidateFunc, _ func() bool, _ func(func() error) (bool, error), _ func([]models.UtxoId) ([]models.Utxo, error), _ func([]byte) (bool, error)) error {
			validationErr = validate(tx, consumed, created, nil)
			return nil
		},
	))
	return validationErr
}

func requireAllInputsSpent(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	_, ok := errors.AsType[*eras.AllInputsSpentError](err)
	require.True(t, ok, "want the MEMPOOL failure, got %v", err)
	require.True(t, isSemanticTxValidationError(err))
	var badInputs shelley.BadInputsUtxoError
	require.False(t, errors.As(err, &badInputs), "LEDGER rules ran: %v", err)
}

func requireLedgerBadInputs(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	_, ok := errors.AsType[*eras.AllInputsSpentError](err)
	require.False(t, ok, "MEMPOOL failure outside admission: %v", err)
	var badInputs shelley.BadInputsUtxoError
	require.ErrorAs(t, err, &badInputs)
}

// TestMempoolAdmissionAllInputsSpent checks that mempool admission applies
// the MEMPOOL rule against the pool's view of the UTxO: inputs spent by
// pooled transactions count as spent, outputs pooled transactions create
// count as present, and a single present input is enough to reach the
// LEDGER rules. Other validation sessions keep the LEDGER failures.
func TestMempoolAdmissionAllInputsSpent(t *testing.T) {
	t.Parallel()

	allConsumed := func(tx gledger.Transaction) map[utxoref.Key]struct{} {
		consumed := make(map[utxoref.Key]struct{})
		for _, input := range tx.Inputs() {
			consumed[utxoref.ForInput(input)] = struct{}{}
		}
		return consumed
	}

	t.Run("valid", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		require.NoError(t, admissionValidate(t, fx.dingoLS, fx.tx, nil, nil))
	})

	t.Run("every input spent by the pool", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		requireAllInputsSpent(t, admissionValidate(
			t, fx.dingoLS, fx.tx, allConsumed(fx.tx), nil,
		))
	})

	t.Run("every input absent from the ledger", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		removeTxInputs(t, fx)
		requireAllInputsSpent(
			t, admissionValidate(t, fx.dingoLS, fx.tx, nil, nil),
		)
	})

	t.Run("one input left", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		inputs := fx.tx.Inputs()
		require.Greater(t, len(inputs), 1)
		consumed := allConsumed(fx.tx)
		delete(consumed, utxoref.ForInput(inputs[0]))
		requireLedgerBadInputs(t, admissionValidate(
			t, fx.dingoLS, fx.tx, consumed, nil,
		))
	})

	t.Run("inputs created by pooled transactions", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		created := make(map[utxoref.Key]lcommon.Utxo)
		for _, input := range fx.tx.Inputs() {
			utxo, err := fx.dingoLS.UtxoByRef(
				input.Id().Bytes(), input.Index(),
			)
			require.NoError(t, err)
			output, err := utxo.Decode()
			require.NoError(t, err)
			created[utxoref.ForInput(input)] = lcommon.Utxo{
				Id:     input,
				Output: output,
			}
		}
		removeTxInputs(t, fx)
		require.NoError(t, admissionValidate(
			t, fx.dingoLS, fx.tx, nil, created,
		))
	})

	t.Run("revalidation session keeps LEDGER failures", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		var validationErr error
		require.NoError(t, fx.dingoLS.WithTxValidationSession(
			t.Context(),
			func(validate mempoolRuleValidateFunc, _ func() bool, _ func(func() error) (bool, error)) error {
				validationErr = validate(fx.tx, allConsumed(fx.tx), nil, nil)
				return nil
			},
		))
		requireLedgerBadInputs(t, validationErr)
	})

	t.Run("resolving revalidation session keeps LEDGER failures", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		var validationErr error
		require.NoError(t, fx.dingoLS.WithResolvingTxRevalidationSession(
			t.Context(),
			func(validate mempoolRuleValidateFunc, _ func() bool, _ func(func() error) (bool, error), _ func([]models.UtxoId) ([]models.Utxo, error), _ func([]byte) (bool, error)) error {
				validationErr = validate(fx.tx, allConsumed(fx.tx), nil, nil)
				return nil
			},
		))
		requireLedgerBadInputs(t, validationErr)
	})

	t.Run("ValidateTxWithOverlay keeps LEDGER failures", func(t *testing.T) {
		t.Parallel()
		fx := loadUtxoMemoPreprodFixture(t)
		requireLedgerBadInputs(t, fx.dingoLS.ValidateTxWithOverlay(
			fx.tx, allConsumed(fx.tx), nil, nil,
		))
	})
}

// removeTxInputs takes the fixture transaction's inputs out of the live UTxO
// set, as a block that spent them would.
func removeTxInputs(t *testing.T, fx *utxoMemoPreprodFixture) {
	t.Helper()
	inputs := fx.tx.Inputs()
	removed := make([]models.UtxoId, 0, len(inputs))
	for _, input := range inputs {
		removed = append(removed, models.UtxoId{
			Hash: input.Id().Bytes(),
			Idx:  input.Index(),
		})
	}
	require.NoError(t, fx.dingoLS.config.UtxoSet.ApplyUtxoChanges(
		nil,
		[]UtxoEvent{{Removed: removed}},
	))
}
