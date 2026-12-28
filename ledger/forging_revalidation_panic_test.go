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

package ledger

import (
	"context"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pooledTxs is a mempool whose content the test sets.
type pooledTxs struct {
	mu  sync.Mutex // protects txs
	txs []forging.MempoolTransaction
}

func (p *pooledTxs) Transactions() []forging.MempoolTransaction {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]forging.MempoolTransaction(nil), p.txs...)
}

func (p *pooledTxs) set(txs ...forging.MempoolTransaction) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.txs = txs
}

type forgeEpochNonce struct{}

func (forgeEpochNonce) CurrentEpoch() uint64                      { return 5 }
func (forgeEpochNonce) EpochForSlot(uint64) (uint64, error)       { return 5, nil }
func (forgeEpochNonce) EpochNonce(context.Context, uint64) []byte { return make([]byte, 32) }

// revalidationPanicRig is a real LedgerState and primary chain, the default
// block builder, and a pool of two transactions of which validating the second
// panics. Only the era's validation rule is replaced; the session around it is
// LedgerState's own.
type revalidationPanicRig struct {
	ls      *LedgerState
	chain   *chain.Chain
	pool    *pooledTxs
	creds   *forging.PoolCredentials
	builder *forging.DefaultBlockBuilder
	good    forging.MempoolTransaction
	bad     forging.MempoolTransaction

	mu       sync.Mutex // protects badCalls
	badCalls int
}

func (r *revalidationPanicRig) panics() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.badCalls
}

func newForgePoolTx(t *testing.T, seed byte) forging.MempoolTransaction {
	t.Helper()
	body := map[uint]any{
		0: cbor.Tag{
			Number:  258,
			Content: []any{[]any{repeatByte(32, seed), uint64(0)}},
		},
		1: []any{[]any{
			append([]byte{0x61}, make([]byte, 28)...),
			uint64(1_000_000),
		}},
		2: uint64(200_000),
	}
	raw, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)

	return forging.MempoolTransaction{
		Hash: tx.Hash().String(),
		Cbor: raw,
		Type: conway.TxTypeConway,
	}
}

func copyForgeDevnetCreds(t *testing.T) (vrf, kes, opcert string) {
	t.Helper()
	dir := t.TempDir()
	copyKey := func(name string) string {
		data, err := os.ReadFile(
			filepath.Join("..", "internal", "devnetkeys", "keys", name),
		)
		require.NoError(t, err)
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		testutil.RestrictFileToCurrentUser(t, path)

		return path
	}

	return copyKey("vrf.skey"), copyKey("kes.skey"), copyKey("opcert.cert")
}

func newRevalidationPanicRig(t *testing.T) *revalidationPanicRig {
	t.Helper()
	fixture := newTreasuryRolloverFixture(t, 1_000)
	r := &revalidationPanicRig{
		ls:   fixture.ls,
		pool: &pooledTxs{},
		good: newForgePoolTx(t, 0x01),
		bad:  newForgePoolTx(t, 0x02),
	}

	pparams := fixture.currentPParams
	pparams.MaxTxSize = 16384
	pparams.MaxBlockBodySize = 90112
	pparams.MaxBlockExUnits = lcommon.ExUnits{
		Memory: 62_000_000,
		Steps:  20_000_000_000,
	}

	era := eras.ConwayEraDesc
	era.ValidateTxFunc = func(
		tx lcommon.Transaction,
		_ uint64,
		_ lcommon.LedgerState,
		_ lcommon.ProtocolParameters,
	) error {
		if tx.Hash().String() == r.bad.Hash {
			r.mu.Lock()
			r.badCalls++
			r.mu.Unlock()
			panic("validation rule panicked")
		}

		return nil
	}
	r.ls.currentEra = era
	r.ls.activeEras = []eras.EraDesc{era}
	r.ls.epochCache = append(r.ls.epochCache, fixture.currentEpoch)
	r.ls.metrics.init(prometheus.NewRegistry())
	r.ls.publishSnapshotsLocked()

	cm, err := chain.NewManager(t.Context(), fixture.db, nil)
	require.NoError(t, err)
	r.chain = cm.PrimaryChain()

	vrf, kes, opcert := copyForgeDevnetCreds(t)
	r.creds = forging.NewPoolCredentials()
	require.NoError(t, r.creds.LoadFromFiles(vrf, kes, opcert))
	require.NoError(t, r.creds.ValidateKESPeriod(&shelley.ShelleyGenesis{
		SystemStart:       time.Unix(0, 0),
		SlotsPerKESPeriod: 129_600,
		MaxKESEvolutions:  62,
		SlotLength:        lcommon.GenesisRat{Rat: big.NewRat(1, 1)},
	}, 0))

	r.pool.set(r.good, r.bad)
	r.builder, err = forging.NewDefaultBlockBuilder(forging.BlockBuilderConfig{
		Mempool:         r.pool,
		PParamsProvider: r.ls,
		ChainTip:        r.chain,
		EpochNonce:      forgeEpochNonce{},
		Credentials:     r.creds,
		TxValidator:     r.ls,
	})
	require.NoError(t, err)

	return r
}

// TestBuildBlockAfterPooledTransactionValidationPanics builds two slots from
// the same pool through the real validation session.
func TestBuildBlockAfterPooledTransactionValidationPanics(t *testing.T) {
	t.Parallel()
	r := newRevalidationPanicRig(t)

	for i, slot := range []uint64{501, 502} {
		var (
			txs int
			err error
		)
		require.NotPanics(t, func() {
			block, _, buildErr := r.builder.BuildBlock(t.Context(), slot, 0)
			err = buildErr
			if block != nil {
				txs = len(block.Transactions())
			}
			t.Logf(
				"slot %d: BuildBlock returned block_nil=%t txs=%d err=%v",
				slot, block == nil, txs, buildErr,
			)
		}, "slot %d", slot)
		assert.Equal(t, i+1, r.panics(), "slot %d reached the bad transaction", slot)
		assert.NoError(t, err, "slot %d lost", slot)
		assert.Equal(t, 1, txs, "slot %d: block with the good transaction", slot)
	}

	// Control: with the bad transaction out of the pool the next slot builds
	// the same way.
	r.pool.set(r.good)
	block, _, err := r.builder.BuildBlock(t.Context(), 503, 0)
	require.NoError(t, err, "slot 503, bad transaction removed")
	require.Len(t, block.Transactions(), 1)
	t.Logf("slot 503 (bad tx removed): txs=%d err=%v", len(block.Transactions()), err)
}

// loopClock holds the forge loop on the slot the test sets, waking it every
// few milliseconds.
type loopClock struct {
	r    *revalidationPanicRig
	slot atomic.Uint64
}

func (c *loopClock) NextSlotTime() (time.Time, error) {
	return time.Now().Add(20 * time.Millisecond), nil
}

func (c *loopClock) CurrentSlot() (uint64, error) { return c.slot.Load(), nil }

func (c *loopClock) SlotsPerKESPeriod() uint64          { return 129_600 }
func (c *loopClock) ChainTip() ocommon.Point            { return c.r.ls.Tip().Point }
func (c *loopClock) PrimaryChainTip() ocommon.Point     { return c.r.chain.Tip().Point }
func (c *loopClock) UpstreamTipSlot() uint64            { return 0 }
func (c *loopClock) UpstreamSyncStatus() (uint64, bool) { return 0, false }
func (c *loopClock) ForgeTipSnapshot() (ochainsync.Tip, int) {
	return c.r.ls.ForgeTipSnapshot()
}

func (c *loopClock) PrimaryChainTipRelationAndHeader(
	point ocommon.Point,
) (ochainsync.Tip, ochainsync.Tip, uint64, bool, error) {
	return c.r.chain.TipRelationAndHeader(point)
}

func (c *loopClock) UpstreamSyncTip() (ochainsync.Tip, bool) {
	return ochainsync.Tip{}, false
}

// leadsTestSlots leads slots 501 and 502 only.
type leadsTestSlots struct{}

func (leadsTestSlots) ShouldProduceBlock(slot uint64) bool {
	return slot == 501 || slot == 502
}

func (leadsTestSlots) NextLeaderSlot(from uint64) (uint64, bool) {
	return from, true
}

// loopOutcome is what the forge loop did with one slot: failure is empty when
// a block was broadcast.
type loopOutcome struct {
	slot    uint64
	failure string
}

type broadcastRecord struct{ outcomes chan loopOutcome }

func (b broadcastRecord) AddBlock(
	_ context.Context,
	block gledger.Block,
	_ []byte,
) error {
	select {
	case b.outcomes <- loopOutcome{slot: block.SlotNumber()}:
	default:
	}

	return nil
}

// forgeFailures passes the forge loop's failure records to the test.
type forgeFailures struct {
	slog.Handler
	clock    *loopClock
	outcomes chan loopOutcome
}

func (h forgeFailures) Enabled(context.Context, slog.Level) bool { return true }

func (h forgeFailures) Handle(_ context.Context, rec slog.Record) error {
	if rec.Message != "forge check failed" {
		return nil
	}

	rec.Attrs(func(a slog.Attr) bool {
		if a.Key != "error" {
			return true
		}

		select {
		case h.outcomes <- loopOutcome{
			slot:    h.clock.slot.Load(),
			failure: a.Value.String(),
		}:
		default:
		}

		return false
	})

	return nil
}

func (h forgeFailures) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h forgeFailures) WithGroup(string) slog.Handler      { return h }

// TestForgeLoopAfterPooledTransactionValidationPanics runs the forge loop over
// two leader slots with the bad transaction pooled throughout.
func TestForgeLoopAfterPooledTransactionValidationPanics(t *testing.T) {
	t.Parallel()
	r := newRevalidationPanicRig(t)
	clock := &loopClock{r: r}
	outcomes := make(chan loopOutcome, 64)

	forger, err := forging.NewBlockForger(forging.ForgerConfig{
		Mode: forging.ModeProduction,
		Logger: slog.New(forgeFailures{
			Handler:  slog.DiscardHandler,
			clock:    clock,
			outcomes: outcomes,
		}),
		Credentials:      r.creds,
		LeaderChecker:    leadsTestSlots{},
		BlockBuilder:     r.builder,
		BlockBroadcaster: broadcastRecord{outcomes: outcomes},
		SlotClock:        clock,
	})
	require.NoError(t, err)
	require.NoError(t, forger.Start(t.Context()))
	defer forger.Stop()

	for _, slot := range []uint64{501, 502} {
		clock.slot.Store(slot)
		deadline := time.After(testutil.AsyncWait)
		var got loopOutcome
		for got.slot != slot {
			select {
			case got = <-outcomes:
			case <-deadline:
				require.Failf(t, "no outcome", "slot %d", slot)
			}
		}
		t.Logf("slot %d: forge loop failure=%q", slot, got.failure)
		assert.Empty(t, got.failure, "slot %d lost", slot)
	}
	assert.GreaterOrEqual(t, r.panics(), 2, "both slots reached the bad transaction")
	assert.True(t, forger.IsRunning(), "the forge loop is still running")
	t.Logf("forger running=%t after both slots, panics=%d", forger.IsRunning(), r.panics())
}
