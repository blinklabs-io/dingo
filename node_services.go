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
	"log/slog"
	"slices"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/forging"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/prometheus/client_golang/prometheus"
)

// NodeServiceEnv is what a NodeService may read from the node it runs in.
type NodeServiceEnv struct {
	Logger         *slog.Logger
	PromRegistry   prometheus.Registerer
	ShelleyGenesis *shelley.ShelleyGenesis
	// LedgerView reads pool registrations and operational certificate
	// counters from the ledger.
	LedgerView forging.LedgerView
	// WallClockSlot returns the slot for the current time. supported is
	// false while the ledger's confirmed era history does not yet span the
	// wall clock, when the slot cannot be placed on the chain.
	WallClockSlot func() (slot uint64, supported bool, err error)
	// ChainName is the chain instance the node runs, which names its
	// configuration when one process runs several chains.
	ChainName string
	// PoolStakes returns each pool's leader-election stake in epoch, in the
	// order given; a pool without stake there has zero.
	PoolStakes func(epoch uint64, pools []lcommon.PoolKeyHash) ([]uint64, error)
	// ImmutableDir returns the local ImmutableDB directory, and false when
	// the node keeps none.
	ImmutableDir func() (string, bool)
	// StakeDistribution returns every pool's leader-election stake in the
	// epoch after the ledger's current one.
	StakeDistribution func(epoch uint64) (map[lcommon.PoolKeyHash]uint64, error)
	// ChainTip returns the epoch and block number of the ledger tip.
	ChainTip func() (epoch, block uint64, err error)
	// Database is the node's database, open for as long as the service runs.
	Database *database.Database
}

// NodeService is a component that runs for the lifetime of the node. It
// starts after the block producer, so a failure stops the node, and its
// stop function runs first at shutdown. It is supplied from outside this
// package because the component's own package depends on it.
//
// The returned stop function must wait for the service to finish and may be
// called again, concurrently, when an earlier call has not returned; it may be
// nil when there is nothing to stop.
type NodeService func(ctx context.Context, env NodeServiceEnv) (stop func(), err error)

// WithNodeService adds a service to run alongside the node.
func WithNodeService(service NodeService) ConfigOptionFunc {
	return func(c *Config) {
		c.services = append(c.services, service)
	}
}

// startNodeServices starts the configured services in order. Their stops are
// kept on the node so a live restore can stop and restart them, and one
// combined stop is appended to started for startup rollback.
func (n *Node) startNodeServices(
	ctx context.Context,
	started []func(),
) ([]func(), error) {
	if len(n.config.services) == 0 {
		return started, nil
	}
	if n.ledgerState == nil {
		return started, errors.New("node services require ledger state")
	}
	genesis, err := n.blockProducerShelleyGenesis()
	if err != nil {
		return started, fmt.Errorf("node services: %w", err)
	}
	env := NodeServiceEnv{
		Logger:         n.config.logger,
		PromRegistry:   n.config.promRegistry,
		ShelleyGenesis: genesis,
		LedgerView:     blockProducerLedgerView{ls: n.ledgerState},
		WallClockSlot:  n.ledgerState.WallClockSlotFromConfirmedHistory,
		ChainName:      n.config.chainInstanceName,
		PoolStakes:     ledgerPoolStakes(n.ledgerState),

		ImmutableDir:      n.localImmutableDir(n.db),
		StakeDistribution: n.ledgerState.NextEpochElectingStakeDistribution,
		ChainTip:          ledgerChainTip(n.ledgerState),
		Database:          n.db,
	}
	for _, service := range n.config.services {
		stop, err := service(ctx, env)
		if err != nil {
			n.stopNodeServices()
			return started, fmt.Errorf("node service startup failed: %w", err)
		}
		if stop != nil {
			n.serviceStopsMu.Lock()
			n.serviceStops = append(n.serviceStops, stop)
			n.serviceStopsMu.Unlock()
		}
	}
	return append(started, n.stopNodeServices), nil
}

// stopNodeServices stops the running services, last started first. A
// service stays on the node's list until its stop has returned, so a stop
// that outlives a caller's deadline is still seen as running; a repeated call
// waits for it again. It is a no-op when none are running.
func (n *Node) stopNodeServices() {
	for {
		n.serviceStopsMu.Lock()
		depth := len(n.serviceStops)
		if depth == 0 {
			n.serviceStopsMu.Unlock()
			return
		}
		stop := n.serviceStops[depth-1]
		n.serviceStopsMu.Unlock()

		stop()

		n.serviceStopsMu.Lock()
		if len(n.serviceStops) == depth {
			n.serviceStops = n.serviceStops[:depth-1]
		}
		n.serviceStopsMu.Unlock()
	}
}

// hasNodeServices reports whether any service is still running.
func (n *Node) hasNodeServices() bool {
	n.serviceStopsMu.Lock()
	defer n.serviceStopsMu.Unlock()
	return len(n.serviceStops) > 0
}

// electingStakeReader is the part of the ledger state ledgerPoolStakes reads.
type electingStakeReader interface {
	GetEpochs() ([]models.Epoch, error)
	ElectingPoolStake(slot uint64, pool lcommon.PoolKeyHash) (uint64, error)
	NextEpochElectingPoolStake(
		epoch uint64,
		pool lcommon.PoolKeyHash,
	) (uint64, error)
}

// ledgerPoolStakes reads pools' leader-election stake in an epoch from the
// stake snapshot that elects that epoch's leaders. The epoch after the ledger's
// latest is answered from the snapshot that already elects it.
func ledgerPoolStakes(
	ls electingStakeReader,
) func(uint64, []lcommon.PoolKeyHash) ([]uint64, error) {
	return func(epoch uint64, pools []lcommon.PoolKeyHash) ([]uint64, error) {
		epochs, err := ls.GetEpochs()
		if err != nil {
			return nil, fmt.Errorf("read epochs: %w", err)
		}
		idx := slices.IndexFunc(epochs, func(e models.Epoch) bool {
			return e.EpochId == epoch
		})
		stakes := make([]uint64, len(pools))
		if idx < 0 {
			// The epoch after the latest is not a row yet, but the snapshot
			// that elects it was captured when the latest began.
			if len(epochs) == 0 || epoch != epochs[len(epochs)-1].EpochId+1 {
				return nil, fmt.Errorf("epoch %d is not in the ledger", epoch)
			}
			for i, pool := range pools {
				stakes[i], err = ls.NextEpochElectingPoolStake(epoch, pool)
				if err != nil {
					return nil, fmt.Errorf(
						"stake of pool %x in epoch %d: %w", pool[:], epoch, err,
					)
				}
			}
			return stakes, nil
		}
		for i, pool := range pools {
			stakes[i], err = ls.ElectingPoolStake(epochs[idx].StartSlot, pool)
			if err != nil {
				return nil, fmt.Errorf(
					"stake of pool %x in epoch %d: %w", pool[:], epoch, err,
				)
			}
		}
		return stakes, nil
	}
}

// localImmutableDir reports db's ImmutableDB directory when it holds the whole
// immutable chain: history expiry keeps no ImmutableDB, and a remote provider
// does not keep the chunk files local.
func (n *Node) localImmutableDir(
	db *database.Database,
) func() (string, bool) {
	enabled := n.immutableEnabled()
	return func() (string, bool) {
		if _, ok := db.ImmutableState(); !ok || !enabled ||
			db.ImmutableChunksPublished() {
			return "", false
		}
		return db.ImmutableDir(), true
	}
}

func ledgerChainTip(ls *ledger.LedgerState) func() (uint64, uint64, error) {
	return func() (uint64, uint64, error) {
		tip := ls.Tip()
		epoch, err := ls.SlotToEpoch(tip.Point.Slot)
		if err != nil {
			return 0, 0, err
		}
		return epoch.EpochId, tip.BlockNumber, nil
	}
}
