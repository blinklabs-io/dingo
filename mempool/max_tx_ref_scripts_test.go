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
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

var errRefScriptsTestLedgerRule = errors.New("fee too small")

// refScriptsLimitValidator reports a per-transaction reference-script limit
// and fails every transaction that reaches ledger validation, as a
// transaction over the limit also fails the fee rule.
type refScriptsLimitValidator struct {
	*scriptRefValidator
	limit     uint64
	validated atomic.Int64
}

func (v *refScriptsLimitValidator) MaxRefScriptSizePerTx(
	txType uint,
) (uint64, bool) {
	return v.limit, txType >= conway.EraIdConway
}

func (v *refScriptsLimitValidator) ValidateTxWithOverlay(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) error {
	v.validated.Add(1)
	return errRefScriptsTestLedgerRule
}

func newRefScriptsLimitValidator(limit uint64) *refScriptsLimitValidator {
	return &refScriptsLimitValidator{
		scriptRefValidator: &scriptRefValidator{
			mockValidator: newMockValidator(),
			confirmed:     make(map[utxoref.Key][]byte),
		},
		limit: limit,
	}
}

// The reference mempool measures a transaction's non-distinct reference-script
// bytes before applying the ledger rules and rejects one over the
// per-transaction limit with that failure alone.
func TestAddTransactionRejectsRefScriptsTooBigBeforeLedgerRules(t *testing.T) {
	t.Parallel()
	v := newRefScriptsLimitValidator(500)
	m := newIndexTestPool(t, v, false, nil)

	script := bytes.Repeat([]byte{0xa1}, 300)
	spent := indexTxInput{hash: [32]byte{1}, index: 0}
	referenced := indexTxInput{hash: [32]byte{2}, index: 0}
	v.confirm(t, spent, measuresTestOutput(t, 1, script))
	v.confirm(t, referenced, measuresTestOutput(t, 2, script))
	raw, _ := buildMeasuresConwayTx(t, measuresTxSpec{
		inputs:          []indexTxInput{spent},
		referenceInputs: []indexTxInput{referenced},
		outputs: []babbage.BabbageTransactionOutput{
			measuresTestOutput(t, 3, nil),
		},
	})

	err := m.AddTransaction(
		context.Background(), uint(conway.EraIdConway), raw,
	)
	var sizeErr lcommon.RefScriptSizePerTxTooLargeError
	require.ErrorAs(t, err, &sizeErr)
	require.Equal(t, lcommon.RefScriptSizePerTxTooLargeError{
		TxSize:  600,
		MaxSize: 500,
	}, sizeErr)
	require.NotErrorIs(t, err, errRefScriptsTestLedgerRule,
		"the limit failure is reported alone")
	var eraErr interface{ SubmissionEra() uint }
	require.ErrorAs(t, err, &eraErr)
	require.Equal(t, uint(conway.EraIdConway), eraErr.SubmissionEra())
	require.Zero(t, v.validated.Load(), "ledger rules ran for tx over limit")
	require.Empty(t, m.Transactions())
}

// A transaction at the limit is left to the ledger rules.
func TestAddTransactionLeavesRefScriptsAtLimitToLedgerRules(t *testing.T) {
	t.Parallel()
	v := newRefScriptsLimitValidator(600)
	m := newIndexTestPool(t, v, false, nil)

	script := bytes.Repeat([]byte{0xa1}, 300)
	spent := indexTxInput{hash: [32]byte{1}, index: 0}
	referenced := indexTxInput{hash: [32]byte{2}, index: 0}
	v.confirm(t, spent, measuresTestOutput(t, 1, script))
	v.confirm(t, referenced, measuresTestOutput(t, 2, script))
	raw, _ := buildMeasuresConwayTx(t, measuresTxSpec{
		inputs:          []indexTxInput{spent},
		referenceInputs: []indexTxInput{referenced},
		outputs: []babbage.BabbageTransactionOutput{
			measuresTestOutput(t, 3, nil),
		},
	})

	err := m.AddTransaction(
		context.Background(), uint(conway.EraIdConway), raw,
	)
	require.ErrorIs(t, err, errRefScriptsTestLedgerRule)
	var sizeErr lcommon.RefScriptSizePerTxTooLargeError
	require.NotErrorAs(t, err, &sizeErr)
	require.Equal(t, int64(1), v.validated.Load())
}
