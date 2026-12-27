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

package forging

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
)

// TestForgeWaitForLedgerTransitionStopsOnCancel covers the third way out of
// the settle wait. A node shutting down while a transition never ends must
// return the context's error promptly, without building a fallback block,
// rather than sitting until the slot's retry deadline.
func TestForgeWaitForLedgerTransitionStopsOnCancel(t *testing.T) {
	t.Parallel()
	block := newForgerTestBlock(10, 2)
	// No settle goroutine: the transition never ends.
	builder := newSettlingTestBuilder(block)
	broadcaster := &forgerTestBroadcaster{}
	clock := &retryTestSlotClock{
		currentSlot:       10,
		chainTipSlot:      9,
		slotsPerKESPeriod: 100,
		slotEnd:           time.Now().Add(time.Hour),
	}
	forger := newRetryForger(t, clock, builder, broadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- forger.checkAndForgeProduction(ctx) }()
	testutil.RequireReceive(
		t,
		builder.failed,
		testutil.AsyncWait,
		"first selection pass did not fail",
	)
	cancel()
	err := testutil.RequireReceive(
		t,
		done,
		testutil.AsyncWait,
		"forger did not return after cancellation",
	)
	require.ErrorIs(t, err, context.Canceled)
	builder.mu.Lock()
	defer builder.mu.Unlock()
	require.Equal(t, 0, builder.emptyCalls, "no fallback build after cancellation")
	require.Equal(t, 1, builder.calls)
	require.Equal(t, 0, broadcaster.calls)
}

// rewakeTestBuilder models a ledger that signals settled more than once for
// one block apply: its publication wakes waiters while the durable
// transition is still held, and the transition's end wakes them again. Each
// pass before the last wake is stale. Every settled channel it hands out is
// already closed, because each stands for a wake that has happened.
type rewakeTestBuilder struct {
	block ledger.Block
	cbor  []byte

	mu         sync.Mutex
	stale      int
	calls      int
	emptyCalls int
}

func (b *rewakeTestBuilder) TxValidationSettledChan() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (b *rewakeTestBuilder) BuildBlock(context.Context,
	uint64,
	uint64,
) (ledger.Block, []byte, error) {
	panic("rewakeTestBuilder builds through the generation path")
}

func (b *rewakeTestBuilder) buildBlockWithCredentialGeneration(
	_ context.Context,
	_ uint64,
	_ uint64,
	_ LeiosBlockData,
	_ *credentialGeneration,
	constraints blockSelectionConstraints,
	_ *BlockContext,
) (ledger.Block, []byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	if constraints.emptyBody {
		b.emptyCalls++
		return b.block, b.cbor, nil
	}
	if b.stale > 0 {
		b.stale--
		return nil, nil, errTxValidationSnapshotChanged
	}
	return b.block, b.cbor, nil
}

// TestForgeWaitedStalePassesDoNotSpendRetryCap answers the double wake: two
// block applies in one slot wake the forger four times, more stale passes
// than the default cap of three retries allows. Passes the forger waited out
// are bounded by the slot's retry deadline, not by the cap, so the slot
// still gets a full block.
func TestForgeWaitedStalePassesDoNotSpendRetryCap(t *testing.T) {
	t.Parallel()
	block := newForgerTestBlock(10, 2)
	builder := &rewakeTestBuilder{
		block: block,
		cbor:  block.cbor,
		stale: defaultForgeSelectionMaxRetries + 1,
	}
	broadcaster := &forgerTestBroadcaster{}
	clock := &retryTestSlotClock{
		currentSlot:       10,
		chainTipSlot:      9,
		slotsPerKESPeriod: 100,
		slotEnd:           time.Now().Add(time.Hour),
	}
	forger := newRetryForger(t, clock, builder, broadcaster)

	require.NoError(t, forger.checkAndForgeProduction(context.Background()))
	builder.mu.Lock()
	defer builder.mu.Unlock()
	require.Equal(t, 0, builder.emptyCalls)
	require.Equal(t, defaultForgeSelectionMaxRetries+2, builder.calls)
	require.Equal(t, 1, broadcaster.calls)
}
