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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// transitionValidator models a ledger applying a block: while a transition is
// under way no validation session is current, and ending it wakes the waiters
// of TxValidationSettledChan, as LedgerState does.
type transitionValidator struct {
	*mockValidator
	inTransition atomic.Bool
	sessions     atomic.Int64
	settledMu    sync.Mutex
	settled      chan struct{}
}

func newTransitionValidator() *transitionValidator {
	return &transitionValidator{
		mockValidator: newMockValidator(),
		settled:       make(chan struct{}),
	}
}

func (v *transitionValidator) TxValidationSettledChan() <-chan struct{} {
	v.settledMu.Lock()
	defer v.settledMu.Unlock()
	return v.settled
}

func (v *transitionValidator) endTransition() {
	v.inTransition.Store(false)
	v.settledMu.Lock()
	defer v.settledMu.Unlock()
	close(v.settled)
	v.settled = make(chan struct{})
}

func (v *transitionValidator) WithTxValidationSession(
	_ context.Context,
	fn func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
	) error,
) error {
	v.sessions.Add(1)
	stillCurrent := func() bool { return !v.inTransition.Load() }
	return fn(
		v.ValidateTxWithOverlay,
		stillCurrent,
		func(commit func() error) (bool, error) {
			if !stillCurrent() {
				return false, nil
			}
			return true, commit()
		},
	)
}

// A chain update is announced before the ledger applies its block, so its
// revalidation can overlap the ledger's transition and find no current
// session. The transaction that update makes invalid (an expired validity
// interval, say) must leave the pool once the ledger settles, not after a
// failure cooldown or the next block.
func TestChainUpdateRebuildRetriesWhenLedgerSettles(t *testing.T) {
	t.Parallel()
	v := newTransitionValidator()
	m := newTestMempoolWithValidator(t, v)
	t.Cleanup(func() {
		require.NoError(t, m.Stop(context.Background()))
		m.eventBus.Close()
	})
	testutil.WaitForCondition(t, func() bool {
		return m.eventBus.HasSubscribers(chain.ChainUpdateEventType)
	}, 2*time.Second, "chain worker subscribes")
	removed := make(chan string, 1)
	m.eventBus.SubscribeFunc(RemoveTransactionEventType, func(evt event.Event) {
		if data, ok := evt.Data.(RemoveTransactionEvent); ok {
			removed <- data.Hash
		}
	})

	require.NoError(t, m.AddTransaction(
		t.Context(), uint(conway.EraIdConway), getTestTxBytes(t),
	))
	txs := m.Transactions()
	require.Len(t, txs, 1)
	hash := txs[0].Hash

	v.mu.Lock()
	v.failHashes[hash] = true
	v.mu.Unlock()
	v.inTransition.Store(true)
	before := v.sessions.Load()
	m.eventBus.Publish(chain.ChainUpdateEventType, event.Event{})
	testutil.WaitForCondition(t, func() bool {
		return v.sessions.Load() >= before+2
	}, 2*time.Second, "chain-update rebuild runs during the transition")
	require.Len(t, m.Transactions(), 1,
		"no rebuild commits while the ledger is in transition")

	v.endTransition()
	got := testutil.RequireReceive(t, removed, 2*time.Second,
		"settled ledger retries the deferred rebuild")
	require.Equal(t, hash, got)
	require.Empty(t, m.Transactions())
}

// Only a rebuild the ledger superseded waits for it to settle; any other
// failure keeps the cooldown, however often the ledger publishes.
func TestChainUpdateWorkerSettleRetryOnlyForSupersededRebuild(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	updates := make(chan event.Event, 1)
	attempts := make(chan struct{}, 4)
	settled := make(chan struct{})
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		runChainUpdateWorker(
			ctx,
			nil,
			updates,
			time.Hour,
			func() <-chan struct{} { return settled },
			nil,
			func() error {
				attempts <- struct{}{}
				return errors.New("storage fault")
			},
			func(error) {},
		)
	}()
	t.Cleanup(func() {
		cancel()
		<-workerDone
	})
	updates <- event.Event{}
	testutil.RequireReceive(t, attempts, 2*time.Second, "first rebuild")
	close(settled)
	testutil.RequireNoReceive(t, attempts, 100*time.Millisecond,
		"a failed rebuild is not retried on ledger publication")
}
