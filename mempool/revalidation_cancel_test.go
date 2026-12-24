// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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

	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/utxoref"
)

// sessionContextValidator validates through a session bound to the context
// it was opened with, as the ledger's is: a lookup in a cancelled session
// fails with the context's error, which says nothing about the transaction.
type sessionContextValidator struct{}

func (sessionContextValidator) ValidateTx(gledger.Transaction) error { return nil }

func (sessionContextValidator) ValidateTxWithOverlay(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]common.Utxo,
	*utxoref.StateOverlay,
) error {
	return nil
}

func (sessionContextValidator) WithTxValidationSession(
	ctx context.Context,
	fn func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]common.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
	) error,
) error {
	return fn(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]common.Utxo,
			*utxoref.StateOverlay,
		) error {
			return ctx.Err()
		},
		func() bool { return true },
		func(commit func() error) (bool, error) { return true, commit() },
	)
}

// A revalidation whose caller gives up must not drop the transactions it
// could not finish judging: they are as valid as before it started.
func TestRevalidationCancelledByItsCallerKeepsThePool(t *testing.T) {
	t.Parallel()
	pool := newTestMempoolWithValidator(t, sessionContextValidator{})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, pool.Stop(ctx))
	})
	require.NoError(t, pool.AddTransaction(
		t.Context(), uint(conway.EraIdConway), getTestTxBytes(t),
	))
	require.Len(t, pool.Transactions(), 1)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := pool.rebuildOverlay(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, pool.Transactions(), 1,
		"a cancelled revalidation dropped a transaction it never judged")

	require.NoError(t, pool.rebuildOverlay(t.Context()))
	require.Len(t, pool.Transactions(), 1)
}

// cancelPanicValidator validates through a session whose lookups panic once
// the context it was opened with has ended, as a ledger read of a cancelled
// session could. The panic says nothing about the transaction.
type cancelPanicValidator struct {
	sessionContextValidator
}

func (cancelPanicValidator) WithTxValidationSession(
	ctx context.Context,
	fn func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]common.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
	) error,
) error {
	return fn(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]common.Utxo,
			*utxoref.StateOverlay,
		) error {
			if ctx.Err() != nil {
				panic("read in a cancelled session")
			}

			return nil
		},
		func() bool { return true },
		func(commit func() error) (bool, error) { return true, commit() },
	)
}

// A validation that panics after its caller gave up judged nothing about
// the transaction either, so the revalidation must keep it as well.
func TestRevalidationPanicAfterCancelKeepsThePool(t *testing.T) {
	t.Parallel()

	pool := newTestMempoolWithValidator(t, cancelPanicValidator{})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, pool.Stop(ctx))
	})
	require.NoError(t, pool.AddTransaction(
		t.Context(), uint(conway.EraIdConway), getTestTxBytes(t),
	))
	require.Len(t, pool.Transactions(), 1)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := pool.rebuildOverlay(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, pool.Transactions(), 1,
		"a revalidation that panicked after cancellation dropped a transaction")

	require.NoError(t, pool.rebuildOverlay(t.Context()))
	require.Len(t, pool.Transactions(), 1)
}
