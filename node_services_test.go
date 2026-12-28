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
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingService counts starts and stops and keeps the environment it was
// given.
type recordingService struct {
	starts, stops int
	env           NodeServiceEnv
	err           error
}

func (s *recordingService) run(
	_ context.Context,
	env NodeServiceEnv,
) (func(), error) {
	if s.err != nil {
		return nil, s.err
	}
	s.starts++
	s.env = env
	return func() { s.stops++ }, nil
}

func TestStartNodeServicesHandsServicesTheNodeEnvironment(t *testing.T) {
	t.Parallel()
	n := newStartupCleanupProducerNode(t)
	service := &recordingService{}
	WithNodeService(service.run)(&n.config)

	started, err := n.startNodeServices(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, started, 1)
	require.Equal(t, 1, service.starts)

	genesis, err := n.blockProducerShelleyGenesis()
	require.NoError(t, err)
	assert.Same(t, genesis, service.env.ShelleyGenesis)
	assert.Same(t, n.config.logger, service.env.Logger)
	assert.Equal(t, n.config.promRegistry, service.env.PromRegistry)
	// The ledger view and slot clock are the node's own: a pool with no
	// registration reports none, and the clock answers as the ledger's does.
	_, found, err := service.env.LedgerView.PoolRegistrationVRFKeyHash(
		[28]byte{1},
	)
	require.NoError(t, err)
	assert.False(t, found)
	slot, supported, err := service.env.WallClockSlot()
	require.NoError(t, err)
	wantSlot, wantSupported, err := n.ledgerState.WallClockSlotFromConfirmedHistory()
	require.NoError(t, err)
	assert.Equal(t, wantSupported, supported)
	assert.InDelta(t, wantSlot, slot, 5)

	// The single stop returned for rollback stops the service once.
	started[0]()
	assert.Equal(t, 1, service.stops)
	started[0]()
	assert.Equal(t, 1, service.stops)
}

func TestStartNodeServicesStopsStartedServicesWhenALaterOneFails(
	t *testing.T,
) {
	t.Parallel()
	n := newStartupCleanupProducerNode(t)
	first := &recordingService{}
	failing := &recordingService{err: errors.New("no aggregator")}
	WithNodeService(first.run)(&n.config)
	WithNodeService(failing.run)(&n.config)

	started, err := n.startNodeServices(t.Context(), nil)
	require.ErrorContains(t, err, "node service startup failed: no aggregator")
	assert.Empty(t, started)
	assert.Equal(t, 1, first.stops)
	assert.False(t, n.hasNodeServices())
}

func TestStartNodeServicesRequiresLedgerState(t *testing.T) {
	t.Parallel()
	n := newStartupCleanupProducerNode(t)
	n.ledgerState = nil
	WithNodeService((&recordingService{}).run)(&n.config)

	_, err := n.startNodeServices(t.Context(), nil)
	require.ErrorContains(t, err, "require ledger state")
}

func TestStartNodeServicesWithoutServicesStartsNothing(t *testing.T) {
	t.Parallel()
	n := &Node{}
	started, err := n.startNodeServices(t.Context(), nil)
	require.NoError(t, err)
	assert.Empty(t, started)
	assert.Empty(t, n.quiesceComponentStops())
}

func TestNodeServicesStopWithTheLiveLifecycleQuiesce(t *testing.T) {
	t.Parallel()
	n := newStartupCleanupProducerNode(t)
	service := &recordingService{}
	WithNodeService(service.run)(&n.config)
	_, err := n.startNodeServices(t.Context(), nil)
	require.NoError(t, err)

	// Services read the ledger, so they are stopped with the other
	// components before storage is closed, and first among them.
	stops := n.quiesceComponentStops()
	require.NotEmpty(t, stops)
	require.Equal(t, "node services", stops[0].name)
	require.NoError(t, stops[0].stop())
	assert.Equal(t, 1, service.stops)
	assert.Empty(t, n.quiesceComponentStops())

	// A restore then starts them again against the rebuilt node.
	_, err = n.startNodeServices(t.Context(), nil)
	require.NoError(t, err)
	assert.Equal(t, 2, service.starts)
}

// A stop that outlives a live restore's deadline leaves the service running,
// so the node must keep it on its drain list: a later shutdown has to wait
// for it before closing storage the service reads.
func TestNodeServiceStillDrainingAfterDeadlineStaysTracked(t *testing.T) {
	t.Parallel()
	n := newStartupCleanupProducerNode(t)
	release := make(chan struct{})
	stopping := make(chan struct{})
	var releaseOnce sync.Once
	releaseStop := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseStop()
	WithNodeService(func(
		context.Context, NodeServiceEnv,
	) (func(), error) {
		return func() {
			close(stopping)
			<-release
		}, nil
	})(&n.config)
	_, err := n.startNodeServices(t.Context(), nil)
	require.NoError(t, err)

	stops := n.quiesceComponentStops()
	require.Equal(t, "node services", stops[0].name)
	err = stopWithDeadline(0, stops[0].name, stops[0].stop)
	require.ErrorIs(t, err, errStorageDrainUnconfirmed)
	testutil.RequireReceive(t, stopping, 10*time.Second, "service stop begins")

	stillTracked := n.quiesceComponentStops()
	require.NotEmpty(t, stillTracked, "the unfinished stop must stay tracked")
	require.Equal(t, "node services", stillTracked[0].name)

	releaseStop()
	testutil.WaitForCondition(
		t,
		func() bool { return len(n.quiesceComponentStops()) == 0 },
		10*time.Second,
		"service stop completes and is forgotten",
	)
}

type electingKey struct {
	at   uint64
	pool lcommon.PoolKeyHash
}

// fakeElectingStake answers per pool: stake is keyed by a slot and pool for
// the epochs in the ledger, next by the epoch and pool for the epoch after
// the latest. A key it does not hold is an error, so a lookup that forwards
// the wrong pool or epoch fails.
type fakeElectingStake struct {
	epochs []models.Epoch
	stake  map[electingKey]uint64
	next   map[electingKey]uint64
}

func (f fakeElectingStake) GetEpochs() ([]models.Epoch, error) {
	return f.epochs, nil
}

func (f fakeElectingStake) ElectingPoolStake(
	slot uint64,
	pool lcommon.PoolKeyHash,
) (uint64, error) {
	stake, ok := f.stake[electingKey{slot, pool}]
	if !ok {
		return 0, fmt.Errorf("no distribution elects slot %d", slot)
	}
	return stake, nil
}

func (f fakeElectingStake) NextEpochElectingPoolStake(
	epoch uint64,
	pool lcommon.PoolKeyHash,
) (uint64, error) {
	stake, ok := f.next[electingKey{epoch, pool}]
	if !ok {
		return 0, fmt.Errorf("no distribution elects epoch %d", epoch)
	}
	return stake, nil
}

// A pool's stake in an epoch is the distribution electing that epoch's first
// slot, not the one electing any other epoch, and each pool has its own.
func TestLedgerPoolStakesReadsTheEpochsElectingDistribution(t *testing.T) {
	t.Parallel()
	poolA, poolB, missing := lcommon.PoolKeyHash{1}, lcommon.PoolKeyHash{2},
		lcommon.PoolKeyHash{3}
	reader := fakeElectingStake{
		epochs: []models.Epoch{
			{EpochId: 10, StartSlot: 1000},
			{EpochId: 11, StartSlot: 2000},
			{EpochId: 12, StartSlot: 3000},
		},
		stake: map[electingKey]uint64{
			{1000, poolA}: 1, {1000, poolB}: 10,
			{2000, poolA}: 2, {2000, poolB}: 20,
			{3000, poolA}: 3, {3000, poolB}: 30,
		},
		next: map[electingKey]uint64{
			{13, poolA}: 4, {13, poolB}: 40,
		},
	}
	stakes := ledgerPoolStakes(reader)
	pools := []lcommon.PoolKeyHash{poolA, poolB}

	got, err := stakes(11, pools)
	require.NoError(t, err)
	assert.Equal(t, []uint64{2, 20}, got)

	_, err = stakes(14, pools)
	require.ErrorContains(t, err, "epoch 14 is not in the ledger")

	// The epoch after the latest is the distribution already electing it.
	got, err = stakes(13, pools)
	require.NoError(t, err)
	assert.Equal(t, []uint64{4, 40}, got)

	// A pool with no stake in it is an error, not a zero.
	_, err = stakes(13, []lcommon.PoolKeyHash{poolA, missing})
	require.ErrorContains(t, err, "no distribution elects epoch 13")
}

// Only a database holding a local ImmutableDB of the whole chain offers its
// directory to services.
func TestLocalImmutableDir(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
		Immutable: database.ImmutableConfig{
			Enabled: true, ChunkSlots: 21600,
		},
	})
	require.NoError(t, err)
	node := &Node{}
	dir, ok := node.localImmutableDir(db)()
	require.True(t, ok)
	assert.Equal(t, db.ImmutableDir(), dir)
	node.config.historyExpiry.Enabled = true
	_, ok = node.localImmutableDir(db)()
	assert.False(t, ok, "history expiry keeps no ImmutableDB")
}
