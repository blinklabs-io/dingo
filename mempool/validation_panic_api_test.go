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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// apiSubmitBound is how long the second API submit may take before the test
// reports it as blocked on a lock the first submit's panic left held. It only
// bounds a failure; no step waits on it.
const apiSubmitBound = 5 * time.Second

// overlayPanicValidator accepts every transaction, and while armed hands
// admission a translated transaction whose outputs panic when read under the
// pool lock, as a ledger bug in a transaction's accessors would.
//
// It is driven from one goroutine at a time, and disarmed before the second
// submit's goroutine starts, so its fields need no lock.
type overlayPanicValidator struct {
	// armed makes TranslateSubmittedTx return an overlayPanicTx; disarmed, it
	// returns the submitted transaction unchanged.
	armed bool
}

func (v *overlayPanicValidator) TranslateSubmittedTx(
	tx gledger.Transaction,
) (gledger.Transaction, error) {
	if !v.armed {
		return tx, nil
	}

	return &overlayPanicTx{Transaction: tx}, nil
}

func (*overlayPanicValidator) ValidateTx(gledger.Transaction) error {
	return nil
}

func (*overlayPanicValidator) ValidateTxWithOverlay(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) error {
	return nil
}

// overlayPanicTx is a transaction whose Produced panics from its second call
// on. Admission reads Produced first for the output addresses, outside every
// lock, and second for the retained size, in the overlay read that holds the
// pool write lock.
type overlayPanicTx struct {
	gledger.Transaction

	// producedCalls counts the calls of Produced so far.
	producedCalls int
}

func (tx *overlayPanicTx) Produced() []lcommon.Utxo {
	tx.producedCalls++
	if tx.producedCalls > 1 {
		panic("transaction outputs panic")
	}

	return tx.Transaction.Produced()
}

// submitOutcome is what an API handler observed of one AddTransaction call.
type submitOutcome struct {
	// err is AddTransaction's error, nil when it accepted the transaction or
	// panicked.
	err error

	// recovered is the panic value the handler recovered, nil when
	// AddTransaction returned.
	recovered any
}

// A panic during an API submit, recovered by the HTTP server as net/http
// recovers a handler panic, must leave no mempool lock held: the next submit
// of a valid transaction returns instead of blocking.
func TestMempool_APISubmitPanicDoesNotBlockNextSubmit(t *testing.T) {
	t.Parallel()
	v := &overlayPanicValidator{armed: true}
	m := newTestMempoolWithValidator(t, v)
	ctx := WithAPISubmission(context.Background())
	txBytes := getTestTxBytes(t)

	// The panic may be returned as an error or reach the handler, but the
	// transaction must not be admitted.
	first := serveSubmit(ctx, m, txBytes)
	if first.err == nil && first.recovered == nil {
		t.Fatal("first API submit succeeded, want it rejected by its panic")
	}

	var held int
	returnsWithin(t, "pool read after the first submit", func() {
		held = len(m.Transactions())
	})
	if held != 0 {
		t.Fatalf("pool holds %d transactions after a rejected submit", held)
	}

	// If the first submit's panic left a lock held, then this submit blocks on
	// it, so that one bad submission would stop every later one. Stop is not
	// deferred, because it would block on the same lock.
	v.armed = false
	done := make(chan submitOutcome, 1)

	go func() {
		done <- serveSubmit(ctx, m, txBytes)
	}()

	select {
	case second := <-done:
		if second.recovered != nil || second.err != nil {
			t.Fatalf(
				"second API submit: err = %v, panic = %v, want accepted",
				second.err,
				second.recovered,
			)
		}
	case <-time.After(apiSubmitBound):
		t.Fatalf(
			"second API submit blocked for %s after the first submit's "+
				"panic (err = %v, panic = %v): a lock was left held",
			apiSubmitBound,
			first.err,
			first.recovered,
		)
	}

	if err := m.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// serveSubmit submits txBytes as an API handler does, recovering a panic the
// way net/http recovers one raised by a handler, so that the server carries
// on serving.
func serveSubmit(
	ctx context.Context,
	m *Mempool,
	txBytes []byte,
) (out submitOutcome) {
	defer func() {
		out.recovered = recover()
	}()

	out.err = m.AddTransaction(ctx, uint(conway.EraIdConway), txBytes)

	return out
}
