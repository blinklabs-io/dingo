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

// slotSessionValidator offers both the forging session and the mempool
// session, and counts which one the mempool opens.
type slotSessionValidator struct {
	*mockValidator
	forgeSessions   atomic.Int64
	mempoolSessions atomic.Int64
}

type slotSessionFunc = func(
	func(
		gledger.Transaction,
		map[utxoref.Key]struct{},
		map[utxoref.Key]lcommon.Utxo,
		*utxoref.StateOverlay,
	) error,
	func() bool,
	func(func() error) (bool, error),
) error

func (v *slotSessionValidator) runSession(fn slotSessionFunc) error {
	return fn(
		v.ValidateTxWithOverlay,
		func() bool { return true },
		func(commit func() error) (bool, error) { return true, commit() },
	)
}

func (v *slotSessionValidator) WithTxValidationSession(
	_ context.Context,
	_ slotSessionFunc,
) error {
	v.forgeSessions.Add(1)
	return errors.New("mempool opened the forging session")
}

func (v *slotSessionValidator) WithMempoolTxValidationSession(
	_ context.Context,
	fn slotSessionFunc,
) error {
	v.mempoolSessions.Add(1)
	return v.runSession(fn)
}

// TestMempoolUsesMempoolValidationSession requires admission and
// chain-update revalidation to validate in the session judged at the slot
// after the applied tip, not in the forging session judged at the slot a
// block forged now would carry, when the validator offers both.
func TestMempoolUsesMempoolValidationSession(t *testing.T) {
	t.Parallel()
	v := &slotSessionValidator{mockValidator: newMockValidator()}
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
	admissionSessions := v.mempoolSessions.Load()
	require.Positive(t, admissionSessions, "admission opens the mempool session")

	v.mu.Lock()
	v.failHashes[txs[0].Hash] = true
	v.mu.Unlock()
	m.eventBus.Publish(chain.ChainUpdateEventType, event.Event{})
	got := testutil.RequireReceive(t, removed, 2*time.Second,
		"revalidation drops the now-invalid transaction")
	require.Equal(t, txs[0].Hash, got)
	require.Greater(t, v.mempoolSessions.Load(), admissionSessions,
		"revalidation opens the mempool session")
	require.Zero(t, v.forgeSessions.Load(), "forging session never opened")
}
