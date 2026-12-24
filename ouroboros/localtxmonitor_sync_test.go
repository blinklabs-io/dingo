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

package ouroboros

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocaltxmonitor "github.com/blinklabs-io/gouroboros/protocol/localtxmonitor"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// localtxmonitorLaggingValidator stands in for a ledger that applies a block
// after the chain store announced it: it reports an applied tip, rejects the
// transactions the applied blocks invalidated, and signals each application
// as the ledger's validation-settled channel does.
type localtxmonitorLaggingValidator struct {
	mu      sync.Mutex
	tip     ochainsync.Tip
	invalid map[string]bool
	settled chan struct{}
}

func newLocaltxmonitorLaggingValidator(
	tip ochainsync.Tip,
) *localtxmonitorLaggingValidator {
	return &localtxmonitorLaggingValidator{
		tip:     tip,
		invalid: make(map[string]bool),
		settled: make(chan struct{}),
	}
}

// apply moves the applied tip and rejects invalidated from then on.
func (v *localtxmonitorLaggingValidator) apply(
	tip ochainsync.Tip,
	invalidated ...string,
) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.tip = tip
	for _, hash := range invalidated {
		v.invalid[hash] = true
	}
	close(v.settled)
	v.settled = make(chan struct{})
}

func (v *localtxmonitorLaggingValidator) Tip() ochainsync.Tip {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.tip
}

func (v *localtxmonitorLaggingValidator) TxValidationSettledChan() <-chan struct{} {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.settled
}

func (v *localtxmonitorLaggingValidator) ValidateTx(
	tx gledger.Transaction,
) error {
	return v.ValidateTxWithOverlay(tx, nil, nil, nil)
}

func (v *localtxmonitorLaggingValidator) ValidateTxWithOverlay(
	tx gledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.invalid[tx.Hash().String()] {
		return errors.New("test: invalidated by an applied block")
	}
	return nil
}

// localtxmonitorTestBlock is a Conway block at slot carrying transactions.
func localtxmonitorTestBlock(
	t *testing.T,
	slot uint64,
	hash []byte,
	transactions ...[]byte,
) models.Block {
	t.Helper()
	bodies := make([]cbor.RawMessage, 0, len(transactions))
	witnesses := make([]cbor.RawMessage, 0, len(transactions))
	for _, txBytes := range transactions {
		var parts []cbor.RawMessage
		_, err := cbor.Decode(txBytes, &parts)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(parts), 2)
		bodies = append(bodies, parts[0])
		witnesses = append(witnesses, parts[1])
	}
	body, err := cbor.Encode(bodies)
	require.NoError(t, err)
	witnessBytes, err := cbor.Encode(witnesses)
	require.NoError(t, err)
	raw := testutil.BuildBlockBytesFromComponents(
		t,
		gledger.BlockTypeConway,
		slot,
		1,
		body,
		witnessBytes,
		[]byte{0xa0},
		[]byte{0x80},
	)
	return models.Block{
		Type: gledger.BlockTypeConway,
		Cbor: raw,
		Slot: slot,
		Hash: hash,
	}
}

// TestLocaltxmonitorBlockConfirmationIsOneSnapshotChange covers a block that
// confirms one pooled transaction and invalidates the other, announced by the
// chain store before the ledger applies it. The reference node syncs its
// mempool with the new ledger state in one step, so a monitor holding the
// snapshot from before the block sees exactly one change: the new slot with
// neither transaction. A snapshot at the old slot without the confirmed
// transaction, or at the new slot still holding the invalidated one, pairs a
// slot with transactions that do not belong to it.
func TestLocaltxmonitorBlockConfirmationIsOneSnapshotChange(t *testing.T) {
	t.Parallel()
	for _, implementation := range []mempool.Implementation{
		mempool.ImplementationFIFO,
		mempool.ImplementationDAG,
	} {
		t.Run(string(implementation), func(t *testing.T) {
			t.Parallel()
			testLocaltxmonitorBlockConfirmation(t, implementation)
		})
	}
}

func testLocaltxmonitorBlockConfirmation(
	t *testing.T,
	implementation mempool.Implementation,
) {
	bus := event.NewEventBus(
		nil,
		slog.New(slog.NewJSONHandler(io.Discard, nil)),
	)
	t.Cleanup(bus.Close)
	before := ochainsync.Tip{
		Point:       ocommon.NewPoint(99, bytes.Repeat([]byte{0x99}, 32)),
		BlockNumber: 9,
	}
	after := ochainsync.Tip{
		Point:       ocommon.NewPoint(100, bytes.Repeat([]byte{0x10}, 32)),
		BlockNumber: 10,
	}
	v := newLocaltxmonitorLaggingValidator(before)

	o, _ := newTxSubmissionTestOuroboros(t)
	o.eventBus = bus
	installTestLedger(o, newTestLedgerState(t))
	setTestLedgerTip(t, o, before)
	cfg := mempool.MempoolConfig{
		Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus:        bus,
		PromRegistry:    prometheus.NewRegistry(),
		Validator:       v,
		MempoolCapacity: 1024 * 1024,
	}
	var (
		pool interface {
			mempool.Service
			Start(context.Context) error
			Stop(context.Context) error
		}
		err error
	)
	switch implementation {
	case mempool.ImplementationDAG:
		pool, err = mempool.NewDAG(cfg)
	default:
		pool, err = mempool.NewFIFO(cfg)
	}
	require.NoError(t, err)
	require.NoError(t, pool.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, pool.Stop(context.Background())) })
	setTestMempool(t, o, pool)

	fixtures := txsubmissionTestFixtures(t)
	confirmed, invalidated := fixtures[0], fixtures[1]
	addTxSubmissionTestFixtures(t, pool, confirmed, invalidated)

	slot, _, held, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(100), slot)
	require.Len(t, held, 2)

	done := make(chan error, 1)
	go func() {
		done <- o.localtxmonitorServerAwaitMempool(
			t.Context(), olocaltxmonitor.CallbackContext{}, slot, held,
		)
	}()
	testutil.WaitForCondition(
		t,
		func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
		testutil.AsyncWait,
		"the wait neither returned nor started",
	)

	// The chain store announces the block; the ledger has not applied it.
	bus.Publish(chain.ChainUpdateEventType, event.NewEvent(
		chain.ChainUpdateEventType,
		chain.ChainBlockEvent{
			Point: after.Point,
			Block: localtxmonitorTestBlock(
				t, after.Point.Slot, after.Point.Hash, confirmed.body,
			),
		},
	))
	testutil.WaitForCondition(
		t,
		func() bool { return !pool.HasTransaction(confirmed.hash) },
		testutil.AsyncWait,
		"the pool did not evict the confirmed transaction",
	)
	slot, _, txs, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(100), slot)
	require.Equal(
		t, 2, len(txs),
		"a snapshot at the slot before the block must hold the transactions "+
			"the block confirms",
	)

	// The ledger applies the block, which invalidates the other transaction.
	setTestLedgerTip(t, o, after)
	v.apply(after, invalidated.hash)
	bus.Publish(ledger.TipEventType, event.NewEvent(
		ledger.TipEventType,
		ledger.TipEvent{Tip: after},
	))
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after the block",
	))
	slot, _, txs, err = o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(101), slot)
	require.Zero(
		t, len(txs),
		"a snapshot at the slot after the block must hold neither the "+
			"confirmed nor the invalidated transaction",
	)
}
