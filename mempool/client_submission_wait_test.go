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
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// fullPoolForTestTx returns a pool with no room for the test transaction,
// which one removal of its filler makes room for, and that transaction.
func fullPoolForTestTx(t *testing.T) (*Mempool, []byte) {
	t.Helper()
	txBytes := getTestTxBytes(t)
	size := retainedSize(t, txBytes)
	m := newTestMempoolWithCapacity(t, 2*size, 0, 1.0)
	t.Cleanup(func() { _ = m.Stop(context.Background()) })
	addMockTransactionsOfSize(t, m, 1, int(2*size-size/2))
	require.Less(t, m.AdmissionHeadroomBytes(), size)
	return m, txBytes
}

// cardano-node holds a client's submission while the mempool has no room for
// it and validates it once a block frees room; LocalTxSubmission has no
// "mempool full" answer. Client submissions, through node-to-client or an
// API, wait the same way.
func TestClientSubmissionWaitsForRoom(t *testing.T) {
	t.Parallel()
	for name, mark := range map[string]func(context.Context) context.Context{
		"api":            WithAPISubmission,
		"node-to-client": WithClientSubmission,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m, txBytes := fullPoolForTestTx(t)
			result := make(chan error, 1)
			go func() {
				result <- m.AddTransaction(
					mark(context.Background()),
					uint(conway.EraIdConway),
					txBytes,
				)
			}()
			require.Never(
				t,
				func() bool { return len(result) > 0 },
				100*time.Millisecond,
				5*time.Millisecond,
				"a full pool holds the client's submission",
			)

			m.RemoveTransaction("tx-sized-0")
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("submission was not admitted once room was freed")
			}
			require.Len(t, m.Transactions(), 1)
		})
	}
}

// A client that goes away releases its waiting submission.
func TestClientSubmissionWaitEndsWithContext(t *testing.T) {
	t.Parallel()
	m, txBytes := fullPoolForTestTx(t)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- m.AddTransaction(
			WithClientSubmission(ctx),
			uint(conway.EraIdConway),
			txBytes,
		)
	}()
	require.Never(
		t,
		func() bool { return len(result) > 0 },
		50*time.Millisecond,
		5*time.Millisecond,
	)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled submission did not return")
	}
	require.Len(t, m.Transactions(), 1)
}

// Peer relay keeps its own headroom wait ahead of admission, so an unmarked
// submission is still refused at once.
func TestPeerSubmissionRefusedWhenFull(t *testing.T) {
	t.Parallel()
	m, txBytes := fullPoolForTestTx(t)
	var full *MempoolFullError
	require.ErrorAs(
		t,
		m.AddTransaction(context.Background(), uint(conway.EraIdConway), txBytes),
		&full,
	)
}

// A transaction larger than the whole admission capacity can never fit, so
// waiting cannot help it; it is refused at once.
func TestClientSubmissionLargerThanCapacityRefused(t *testing.T) {
	t.Parallel()
	txBytes := getTestTxBytes(t)
	size := retainedSize(t, txBytes)
	m := newTestMempoolWithCapacity(t, size-1, 0, 1.0)
	defer m.Stop(context.Background())
	var full *MempoolFullError
	require.ErrorAs(
		t,
		m.AddTransaction(
			WithClientSubmission(context.Background()),
			uint(conway.EraIdConway),
			txBytes,
		),
		&full,
	)
}

var clientSubmissionMarks = map[string]func(context.Context) context.Context{
	"api":            WithAPISubmission,
	"node-to-client": WithClientSubmission,
}

// newFullTestMempool returns a started pool of capacity bytes validated by v,
// holding one filler, tx-sized-0, that leaves headroom bytes free.
func newFullTestMempool(
	t *testing.T,
	v TxValidator,
	capacity, headroom int64,
) *Mempool {
	t.Helper()
	m, err := newTestFIFOMempool(MempoolConfig{
		Logger:             slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus:           event.NewEventBus(nil, nil),
		PromRegistry:       prometheus.NewRegistry(),
		Validator:          v,
		MempoolCapacity:    capacity,
		RejectionWatermark: 1.0,
	})
	require.NoError(t, err)
	require.NoError(t, m.Start(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, m.Stop(context.Background()))
		m.eventBus.Close()
	})
	addMockTransactionsOfSize(t, m, 1, int(capacity-headroom))
	return m
}

// The removal that frees room can come before the ledger has applied the
// block that confirmed it, so a woken submission can meet a ledger
// mid-transition. However long it held for room, it then waits for the
// ledger to settle as a fresh client submission does, and gets a verdict.
func TestClientSubmissionWaitsForLedgerAfterRoom(t *testing.T) {
	t.Parallel()
	for name, mark := range clientSubmissionMarks {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			txBytes := getTestTxBytes(t)
			size := retainedSize(t, txBytes)
			synctest.Test(t, func(t *testing.T) {
				v := newTransitionValidator()
				m := newFullTestMempool(t, v, 2*size, size/2)
				result := make(chan error, 1)
				go func() {
					result <- m.AddTransaction(
						mark(t.Context()), uint(conway.EraIdConway), txBytes,
					)
				}()
				synctest.Wait()
				require.Empty(t, result, "a full pool holds the submission")
				<-time.After(2 * clientSettleWait)

				v.inTransition.Store(true)
				m.RemoveTransaction("tx-sized-0")
				synctest.Wait()
				require.Empty(t, result, "the submission waits for the ledger")
				v.endTransition()
				require.NoError(t, <-result)
				require.Len(t, m.Transactions(), 1)
			})
		})
	}
}

// hardForkValidator stands in for a ledger crossing from Babbage to Conway.
// Like ledger.TranslateSubmittedTx, it brings a submission into the era it is
// in, and it validates only a transaction of that era.
type hardForkValidator struct {
	conway atomic.Bool
}

func (v *hardForkValidator) TranslateSubmittedTx(
	tx gledger.Transaction,
) (gledger.Transaction, error) {
	if !v.conway.Load() {
		return tx, nil
	}
	return (&submissionTranslatorValidator{}).TranslateSubmittedTx(tx)
}

func (v *hardForkValidator) ValidateTx(tx gledger.Transaction) error {
	era := babbage.EraIdBabbage
	if v.conway.Load() {
		era = conway.EraIdConway
	}
	if tx.Type() != era {
		return errUntranslatedSubmission
	}
	return nil
}

func (v *hardForkValidator) ValidateTxWithOverlay(
	tx gledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	return v.ValidateTx(tx)
}

// A submission held for room across a hard fork is judged in the era the
// ledger has reached, as the same bytes submitted afresh would be.
func TestClientSubmissionHeldAcrossHardForkIsTranslated(t *testing.T) {
	t.Parallel()
	raw, err := cbor.Encode([]any{
		map[uint]any{0: []any{}, 1: []any{}, 2: uint64(0)},
		map[uint]any{}, true, nil,
	})
	require.NoError(t, err)
	previous, err := babbage.NewBabbageTransactionFromCbor(raw)
	require.NoError(t, err)
	for name, mark := range clientSubmissionMarks {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				v := &hardForkValidator{}
				m := newFullTestMempool(t, v, 1000, 1)
				result := make(chan error, 1)
				go func() {
					result <- m.AddTransaction(
						mark(t.Context()), uint(babbage.EraIdBabbage), raw,
					)
				}()
				synctest.Wait()
				require.Empty(t, result, "a full pool holds the submission")

				v.conway.Store(true)
				m.RemoveTransaction("tx-sized-0")
				require.NoError(t, <-result)
				stored, ok := m.GetTransaction(previous.Hash().String())
				require.True(t, ok)
				require.Equal(t, uint(conway.EraIdConway), stored.Type)
			})
		})
	}
}

// Another submission of the same transaction can take the room a removal
// frees before a waiting one looks. The waiting one then has its answer, the
// pool holding the transaction, and does not wait for room it no longer needs.
func TestClientSubmissionWaitEndsWhenTxEntersPool(t *testing.T) {
	t.Parallel()
	txBytes := getTestTxBytes(t)
	size := retainedSize(t, txBytes)
	tx, err := gledger.NewTransactionFromCbor(uint(conway.EraIdConway), txBytes)
	require.NoError(t, err)
	synctest.Test(t, func(t *testing.T) {
		m := newFullTestMempool(t, newMockValidator(), 2*size, size/2)
		result := make(chan error, 1)
		go func() {
			result <- m.AddTransaction(
				WithClientSubmission(t.Context()),
				uint(conway.EraIdConway),
				txBytes,
			)
		}()
		synctest.Wait()
		require.Empty(t, result, "a full pool holds the submission")

		m.Lock()
		m.consumersMutex.Lock()
		held := &MempoolTransaction{
			Hash:     tx.Hash().String(),
			Cbor:     txBytes,
			Type:     uint(conway.EraIdConway),
			LastSeen: time.Now(),
		}
		m.transactions = append(m.transactions, held)
		m.txByHash[held.Hash] = held
		m.currentSizeBytes += int64(len(txBytes))
		m.consumersMutex.Unlock()
		m.notifyHeadroomChangedLocked()
		m.Unlock()

		synctest.Wait()
		require.Len(t, result, 1, "the held transaction ends the wait")
		require.NoError(t, <-result)
	})
}
