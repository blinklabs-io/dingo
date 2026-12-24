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
	"context"
	"io"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/event"
	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	ouroborosPkg "github.com/blinklabs-io/dingo/ouroboros"
	"github.com/blinklabs-io/dingo/peergov"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ouroborosfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type leiosValidationAttempt struct {
	header  lcommon.Blake2b256
	basis   []byte
	txCount int
}

type leiosRetryTestLedger struct {
	slot         uint64
	attempts     chan leiosValidationAttempt
	finishFirst  chan struct{}
	attemptCount atomic.Int32
}

func (l *leiosRetryTestLedger) CurrentSlot() (uint64, error) { return l.slot, nil }

func (*leiosRetryTestLedger) SlotToTime(uint64) (time.Time, error) {
	return time.Now().Add(-time.Second), nil
}

func (*leiosRetryTestLedger) ValidateLeiosAnnouncementHeader(
	gledger.BlockHeader,
) (ledger.LeiosAnnouncementOCINStaleness, error) {
	return ledger.LeiosAnnouncementFreshOCIN, nil
}

func (l *leiosRetryTestLedger) ValidateLeiosEndorserBlockTransactions(
	ctx context.Context,
	header gledger.BlockHeader,
	basis []byte,
	txs [][]byte,
) error {
	number := l.attemptCount.Add(1)
	attempt := leiosValidationAttempt{
		header: header.Hash(), basis: slices.Clone(basis), txCount: len(txs),
	}
	select {
	case l.attempts <- attempt:
	case <-ctx.Done():
		return ctx.Err()
	}
	if number != 1 {
		return nil
	}
	select {
	case <-l.finishFirst:
		return ledger.ErrLeiosValidationParentUnavailable
	case <-ctx.Done():
		return ctx.Err()
	}
}

// The at-tip notification must retry an endorser block whose first validation
// is still running and will report that its basis is unavailable.
func TestLedgerStateConfigLeiosAnnouncementAtTipRequestsRetry(t *testing.T) {
	t.Parallel()

	n := &Node{config: Config{cfg: &internalconfig.Config{}}}
	cfg := n.ledgerStateConfig()
	require.NotNil(t, cfg.LeiosAnnouncementAtTip)
	require.NotPanics(t, func() { cfg.LeiosAnnouncementAtTip(nil) })

	const slot = 100
	fixture, err := testfixtures.GenerateCertifiedEndorserBlock(slot)
	require.NoError(t, err)
	announcer, err := ouroborosfixtures.NewDijkstraBlockBuilder().
		WithBlockNumber(1).WithSlot(slot).
		WithEbAnnouncement(fixture.EndorserHash, uint32(len(fixture.Manifest))). //nolint:gosec // fixture manifest
		Build()
	require.NoError(t, err)

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	bus := event.NewEventBus(nil, logger)
	t.Cleanup(bus.Close)
	db, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) })
	require.NoError(t, db.SetLeiosEB(slot, fixture.EndorserHash.Bytes(), fixture.Manifest, fixture.Transactions))
	chainManager, err := chain.NewManager(t.Context(), db, nil)
	require.NoError(t, err)
	ls, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database: db, ChainManager: chainManager, Logger: logger,
		UtxoSet: livesettest.OpenLedgerDB(t, db),
	})
	require.NoError(t, err)
	pool, err := mempool.NewFIFO(mempool.MempoolConfig{
		Logger: logger, PromRegistry: prometheus.NewRegistry(), Validator: ls,
		MempoolCapacity: 1024 * 1024,
	})
	require.NoError(t, err)
	connections := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{Logger: logger})
	validator := &leiosRetryTestLedger{
		slot: slot, attempts: make(chan leiosValidationAttempt, 2), finishFirst: make(chan struct{}),
	}
	o, err := ouroborosPkg.NewOuroboros(ouroborosPkg.OuroborosConfig{
		Logger: logger, EventBus: bus, LedgerState: ls, ChainLedger: newSDKLedgerRole(ls),
		EnableLeios: true, LeiosAnnouncementLedger: validator,
		Mempool:        pool,
		ChainsyncState: chainsync.NewStateWithConfig(bus, ls, chainsync.DefaultConfig()),
		ConnManager:    connections,
		PeerGov: peergov.NewPeerGovernor(peergov.PeerGovernorConfig{
			Logger: logger, EventBus: bus, ConnManager: connections,
		}),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	n.ouroborosRef.Store(o)

	header := announcer.Header()
	o.EnqueueLeiosBlockAnnouncement(header.Cbor())
	first := testutil.RequireReceive(t, validator.attempts, testutil.AsyncWait, "initial endorser validation")
	want := leiosValidationAttempt{
		header: header.Hash(), basis: ledger.LeiosEndorserBlockBasisHash(header),
		txCount: len(fixture.Transactions),
	}
	require.Equal(t, want, first)

	cfg.LeiosAnnouncementAtTip(header)
	close(validator.finishFirst)

	retry := testutil.RequireReceive(t, validator.attempts, 5*time.Second, "at-tip endorser validation retry")
	require.Equal(t, want, retry)
	testutil.WaitForCondition(t, func() bool {
		return o.EndorserBlockValidation(fixture.EndorserHash.Bytes(), slot, want.basis) ==
			ledger.EndorserBlockValidationValid
	}, 5*time.Second, "at-tip retry must publish a valid endorser block verdict")
}
