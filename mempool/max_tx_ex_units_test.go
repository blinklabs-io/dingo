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
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// exUnitsLimitValidator returns err from the early execution-unit check and
// counts how many transactions reach it and ledger validation.
type exUnitsLimitValidator struct {
	sizeLimitValidator
	checked atomic.Int64
	err     error
}

func (v *exUnitsLimitValidator) CheckTxExUnits(
	uint,
	gledger.Transaction,
) error {
	v.checked.Add(1)
	return v.err
}

func TestAddTransactionRejectsExUnitsTooBigBeforeMutationGate(t *testing.T) {
	t.Parallel()
	txBytes, _ := decodeTestTx(t)
	limitErr := alonzo.ExUnitsTooBigUtxoError{
		TotalExUnits: lcommon.ExUnits{Memory: 17_000_000, Steps: 1_000_000},
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 16_500_000,
			Steps:  10_000_000_000,
		},
	}
	v := &exUnitsLimitValidator{err: limitErr}
	m := newTestMempoolWithValidator(t, v)
	defer m.Stop(context.Background())

	// Hold the gate: a submission over the limit must be refused without
	// waiting for it, before any other ledger rule runs.
	m.mutationMutex.Lock()
	gateHeld := true
	release := func() {
		if gateHeld {
			gateHeld = false
			m.mutationMutex.Unlock()
		}
	}
	defer release()

	errCh := make(chan error, 1)
	go func() {
		errCh <- m.AddTransaction(
			context.Background(),
			uint(conway.EraIdConway),
			txBytes,
		)
	}()
	err := testutil.RequireReceive(
		t, errCh, 5*time.Second,
		"submission over the ex-units limit waited on the mutation gate",
	)
	release()

	var exErr alonzo.ExUnitsTooBigUtxoError
	require.ErrorAs(t, err, &exErr)
	require.Equal(t, limitErr, exErr)
	var eraErr interface{ SubmissionEra() uint }
	require.ErrorAs(t, err, &eraErr)
	require.Equal(t, uint(conway.EraIdConway), eraErr.SubmissionEra())
	require.Equal(t, int64(1), v.checked.Load())
	require.Zero(t, v.validated.Load(), "ledger rules ran for tx over limit")
	require.Empty(t, m.Transactions())
}

func TestAddTransactionAdmitsTxWithinExUnitsLimit(t *testing.T) {
	t.Parallel()
	txBytes, _ := decodeTestTx(t)
	v := &exUnitsLimitValidator{}
	m := newTestMempoolWithValidator(t, v)
	defer m.Stop(context.Background())

	require.NoError(t, m.AddTransaction(
		context.Background(), uint(conway.EraIdConway), txBytes,
	))
	require.Equal(t, int64(1), v.checked.Load())
	require.Equal(t, int64(1), v.validated.Load())
	require.Len(t, m.Transactions(), 1)
}
