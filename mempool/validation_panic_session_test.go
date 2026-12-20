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
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// lockLeakBound is how long a call may take before the test reports it as
// blocked on a lock that a recovered panic left held. It only bounds a
// failure; no step waits on it.
const lockLeakBound = 10 * time.Second

// errSessionPanic stands in for database.ErrTxnPanic, the error the ledger's
// sessions return when (*database.Txn).Do recovers a panic in their callback.
var errSessionPanic = errors.New("session recovered a panic")

// recoveringSessionValidator is a validator whose session recovers every
// panic raised inside it, as the ledger's sessions do by running their
// callback inside (*database.Txn).Do.
//
// It is driven from one goroutine at a time, so its fields need no lock.
type recoveringSessionValidator struct {
	// panicValidate makes every validation call panic, as a ledger rule or
	// Plutus evaluation bug would.
	panicValidate bool

	// panicCommit makes the session's commit panic after the mempool's commit
	// callback has run, as a storage commit failing inside Do would.
	panicCommit bool

	// staleChecks is the number of stillCurrent calls, from the first, that
	// report the ledger snapshot as moved.
	staleChecks int
}

func (v *recoveringSessionValidator) ValidateTx(gledger.Transaction) error {
	return v.ValidateTxWithOverlay(nil, nil, nil, nil)
}

func (v *recoveringSessionValidator) ValidateTxWithOverlay(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) error {
	if v.panicValidate {
		panic("ledger rule panic")
	}

	return nil
}

func (v *recoveringSessionValidator) WithTxValidationSession(
	_ context.Context,
	fn func(
		validate func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error,
) (err error) {
	// Recover as Do does: the panic becomes the session's error, after every
	// deferred frame inside fn has run.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", errSessionPanic, r)
		}
	}()

	return fn(v.ValidateTxWithOverlay, v.stillCurrent, v.commitIfCurrent)
}

func (v *recoveringSessionValidator) stillCurrent() bool {
	if v.staleChecks > 0 {
		v.staleChecks--
		return false
	}

	return true
}

func (v *recoveringSessionValidator) commitIfCurrent(
	commit func() error,
) (bool, error) {
	if err := commit(); err != nil {
		return true, err
	}

	if v.panicCommit {
		panic("storage commit panic")
	}

	return true, nil
}

// A validation panic inside a session that recovers panics itself must still
// reach the submitter as ErrValidationPanic, not as the session's own error.
func TestMempool_AddTransactionRejectsValidationPanicInRecoveringSession(
	t *testing.T,
) {
	t.Parallel()
	v := &recoveringSessionValidator{panicValidate: true}
	m := newTestMempoolWithValidator(t, v)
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
		t.Fatalf("mempool holds %d transactions after a validation panic", got)
	}
}

// A panic in the rebuild's commit, recovered by the session, must leave no
// mempool lock held: the admission that started the rebuild and a following
// one both return instead of blocking.
func TestMempool_RebuildCommitPanicReleasesLocks(t *testing.T) {
	t.Parallel()

	// The first snapshot check fails, so the admission rebuilds the pool, and
	// that rebuild's commit panics.
	v := &recoveringSessionValidator{panicCommit: true, staleChecks: 1}
	m := newTestMempoolWithValidator(t, v)

	var rebuildErr error
	returnsWithin(t, "admission that rebuilds the pool", func() {
		rebuildErr = m.AddTransaction(
			context.Background(),
			uint(conway.EraIdConway),
			getTestTxBytes(t),
		)
	})

	if !errors.Is(rebuildErr, errSessionPanic) {
		t.Fatalf("AddTransaction error = %v, want errSessionPanic", rebuildErr)
	}

	// If the panic left a lock held, then this admission blocks on it, so that
	// one bad commit would stop every later admission.
	v.panicCommit = false
	returnsWithin(t, "following admission", func() {
		_ = m.AddTransaction(
			context.Background(),
			uint(conway.EraIdConway),
			getTestTxBytes(t),
		)
	})

	returnsWithin(t, "Stop", func() {
		_ = m.Stop(context.Background())
	})
}

// A panic in the admission's commit, recovered by the session, must leave no
// mempool lock held: a following admission returns instead of blocking.
func TestMempool_AdmissionCommitPanicReleasesLocks(t *testing.T) {
	t.Parallel()
	v := &recoveringSessionValidator{panicCommit: true}
	m := newTestMempoolWithValidator(t, v)

	var admitErr error
	returnsWithin(t, "admission whose commit panics", func() {
		admitErr = m.AddTransaction(
			context.Background(),
			uint(conway.EraIdConway),
			getTestTxBytes(t),
		)
	})

	if !errors.Is(admitErr, errSessionPanic) {
		t.Fatalf("AddTransaction error = %v, want errSessionPanic", admitErr)
	}

	// If the panic left a lock held, then this admission blocks on it, so that
	// one bad commit would stop every later admission.
	v.panicCommit = false
	returnsWithin(t, "following admission", func() {
		_ = m.AddTransaction(
			context.Background(),
			uint(conway.EraIdConway),
			getTestTxBytes(t),
		)
	})

	returnsWithin(t, "Stop", func() {
		_ = m.Stop(context.Background())
	})
}

// returnsWithin runs call and fails the test if it has not returned within
// lockLeakBound. A call blocked on a leaked lock never returns, and its
// goroutine is left behind with the failed test.
func returnsWithin(t *testing.T, what string, call func()) {
	t.Helper()
	done := make(chan struct{})

	go func() {
		defer close(done)
		call()
	}()

	select {
	case <-done:
	case <-time.After(lockLeakBound):
		t.Fatalf("%s blocked for %s: a recovered panic left a lock held", what, lockLeakBound)
	}
}

// A pooled transaction whose revalidation panics must be rejected by the
// rebuild, so that the rebuild goes on and the pool is not revalidated into
// the same failure again.
func TestMempool_RebuildRejectsRevalidationPanic(t *testing.T) {
	t.Parallel()
	v := &recoveringSessionValidator{}
	m := newTestMempoolWithValidator(t, v)

	if err := m.AddTransaction(
		context.Background(),
		uint(conway.EraIdConway),
		getTestTxBytes(t),
	); err != nil {
		t.Fatalf("AddTransaction error = %v", err)
	}

	// The same transaction now panics when the rebuild revalidates it.
	v.panicValidate = true

	for i := range 3 {
		if err := m.rebuildOverlay(context.Background()); err != nil {
			t.Fatalf("rebuild %d error = %v, want nil", i, err)
		}
	}

	if got := len(m.Transactions()); got != 0 {
		t.Fatalf("mempool holds %d transactions after revalidation panics", got)
	}
}
