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

package dingo

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const supersededTestTxHex = "84a700818258200c07395aed88bdddc6de0518d1462dd0ec7e52e1e3a53599f7cdb24dc80237f8010181a20058390073a817bb425cbe179af824529d96ceb93c41c3ab507380095d1be4ebd64c93ef0094f5c179e5380109ebeef022245944e3914f5bcca3a793011a02dc6c00021a001e84800b5820192d0c0c2c2320e843e080b5f91a9ca35155bc50f3ef3bfdbc72c1711b86367e0d818258203af629a5cd75f76d0cc21172e1193b85f199ca78e837c3965d77d7d6bc90206b0010a20058390073a817bb425cbe179af824529d96ceb93c41c3ab507380095d1be4ebd64c93ef0094f5c179e5380109ebeef022245944e3914f5bcca3a793011a006acfc0111a002dc6c0a4008182582025fcacade3fffc096b53bdaf4c7d012bded303c9edbee686d24b372dae60aa1b58409da928a064ff9f795110bdcb8ab05d2a7a023dd15ebc42044f102ce366c0c9077024c7951c2d63584b7d2eea7bf1da4a7453bde4c99dd083889c1e2e2e3db804048119077a0581840000187b820a0a06814746010000222601f4f6"

// supersededSessionValidator opens validation sessions that fail with the
// ledger's superseded-parent error while failing is set, as a ledger whose
// epoch-boundary tick raced a rollover does.
type supersededSessionValidator struct {
	failing  atomic.Bool
	failures atomic.Int32
	// failuresLeft bounds how many sessions fail before the validator
	// recovers, unless unbounded is set.
	failuresLeft atomic.Int32
	unbounded    bool
	// staleCommit makes the next commit report that the ledger moved and
	// then fails every later session, as a ledger that moved under an
	// admission and is still mid-transition when the pool rebuilds.
	staleCommit atomic.Bool
}

func (v *supersededSessionValidator) ValidateTx(gledger.Transaction) error {
	return nil
}

func (v *supersededSessionValidator) ValidateTxWithOverlay(
	gledger.Transaction,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
	*utxoref.StateOverlay,
) error {
	return nil
}

func (v *supersededSessionValidator) WithTxValidationSession(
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
	if v.failing.Load() {
		if v.unbounded || v.failuresLeft.Add(-1) >= 0 {
			v.failures.Add(1)
			return fmt.Errorf(
				"open validation session: %w",
				ledger.ErrLeiosValidationParentSuperseded,
			)
		}
	}
	current := func() bool { return true }
	return fn(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error {
			return nil
		},
		current,
		func(commit func() error) (bool, error) {
			if v.staleCommit.CompareAndSwap(true, false) {
				v.failing.Store(true)
				return false, nil
			}
			return true, commit()
		},
	)
}

type supersededLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *supersededLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *supersededLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newSupersededTestMempool(
	t *testing.T,
	v mempool.TxValidator,
	logs *supersededLogBuffer,
) (*mempool.Mempool, *event.EventBus) {
	t.Helper()
	bus := event.NewEventBus(nil, nil)
	pool, err := mempool.NewFIFO(mempool.MempoolConfig{
		Logger: slog.New(slog.NewTextHandler(
			logs, &slog.HandlerOptions{Level: slog.LevelDebug},
		)),
		EventBus:        bus,
		PromRegistry:    prometheus.NewRegistry(),
		Validator:       v,
		MempoolCapacity: 1024 * 1024,
	})
	require.NoError(t, err)
	require.NoError(t, pool.Start(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, pool.Stop(context.Background()))
		bus.Close()
	})
	return pool.Mempool, bus
}

// A rebuild that fails with the ledger's own superseded-parent error is
// deferred until the ledger settles, not logged as a rebuild failure.
func TestMempoolDefersRebuildOnLedgerSupersededParent(t *testing.T) {
	t.Parallel()
	txBytes, err := hex.DecodeString(supersededTestTxHex)
	require.NoError(t, err)
	logs := &supersededLogBuffer{}
	v := &supersededSessionValidator{unbounded: true}
	pool, bus := newSupersededTestMempool(t, v, logs)
	require.NoError(t, pool.AddTransaction(
		context.Background(), uint(conway.EraIdConway), txBytes,
	))
	testutil.WaitForCondition(
		t,
		func() bool { return bus.HasSubscribers(chain.ChainUpdateEventType) },
		time.Second,
		"chain worker subscribes",
	)
	v.failing.Store(true)
	bus.Publish(chain.ChainUpdateEventType,
		event.NewEvent(chain.ChainUpdateEventType, nil))
	testutil.WaitForCondition(
		t,
		func() bool {
			s := logs.String()
			return strings.Contains(s, "rebuild deferred") ||
				strings.Contains(s, "rebuild failed")
		},
		5*time.Second,
		"rebuild outcome is logged",
	)
	require.Positive(t, v.failures.Load())
	require.NotContains(t, logs.String(), "mempool overlay rebuild failed")
}

// A submission that meets the ledger's superseded-parent error while the
// pool reconciles is retried against the settled ledger, not rejected.
func TestMempoolAdmissionRetriesLedgerSupersededParent(t *testing.T) {
	t.Parallel()
	txBytes, err := hex.DecodeString(supersededTestTxHex)
	require.NoError(t, err)
	v := &supersededSessionValidator{}
	v.failing.Store(true)
	v.failuresLeft.Store(1)
	pool, _ := newSupersededTestMempool(t, v, &supersededLogBuffer{})
	require.NoError(t, pool.AddTransaction(
		context.Background(), uint(conway.EraIdConway), txBytes,
	))
	require.Equal(t, int32(1), v.failures.Load())
	require.Len(t, pool.Transactions(), 1)
}

// A submission whose ledger moved under it, and whose rebuild then meets the
// superseded-parent error, reports the pending state as moved rather than
// rejecting the transaction.
func TestMempoolAdmissionReconcileSupersededReportsPendingStateMoved(
	t *testing.T,
) {
	t.Parallel()
	txBytes, err := hex.DecodeString(supersededTestTxHex)
	require.NoError(t, err)
	v := &supersededSessionValidator{unbounded: true}
	v.staleCommit.Store(true)
	pool, _ := newSupersededTestMempool(t, v, &supersededLogBuffer{})
	err = pool.AddTransaction(
		context.Background(), uint(conway.EraIdConway), txBytes,
	)
	require.ErrorIs(t, err, mempool.ErrPendingStateMoved)
	require.ErrorIs(t, err, ledger.ErrLeiosValidationParentSuperseded)
	require.Positive(t, v.failures.Load())
	require.Empty(t, pool.Transactions())
}
