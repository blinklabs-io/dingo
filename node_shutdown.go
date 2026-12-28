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
	"time"

	ouroborosPkg "github.com/blinklabs-io/dingo/ouroboros"
	"github.com/blinklabs-io/dingo/peergov"
	"github.com/blinklabs-io/dingo/plugin"
)

var errShutdownLifecycleGate = errors.New("shutdown lifecycle gate")

func (n *Node) Stop() error {
	n.shutdownMu.Lock()
	if n.shutdownDone {
		err := n.shutdownErr
		n.shutdownMu.Unlock()
		return err
	}
	if n.shutdownRunning {
		wait := n.shutdownWait
		n.shutdownMu.Unlock()
		<-wait
		return n.Stop()
	}
	n.shutdownRunning = true
	n.shutdownWait = make(chan struct{})
	wait := n.shutdownWait
	n.shutdownMu.Unlock()

	err := n.shutdown()

	n.shutdownMu.Lock()
	n.shutdownErr = err
	n.shutdownRunning = false
	if !errors.Is(err, errShutdownLifecycleGate) {
		n.shutdownDone = true
	}
	close(wait)
	n.shutdownMu.Unlock()
	return err
}

func lockMutexContext(
	ctx context.Context,
	mutex interface{ TryLock() bool },
) error {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if mutex.TryLock() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (n *Node) closeWithShutdownTimeout(
	ctx context.Context,
	resource string,
	shutdownTimeout time.Duration,
	closeFn func() error,
) error {
	closeCtx, cancel := context.WithTimeout(ctx, shutdownTimeout)
	defer cancel()

	t := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- closeFn()
	}()

	select {
	case closeErr := <-done:
		elapsed := time.Since(t).Round(time.Millisecond)
		if closeErr != nil {
			n.config.logger.Error(
				"shutdown resource close failed",
				"resource", resource,
				"elapsed", elapsed,
				"error", closeErr,
			)
			return closeErr
		}
		n.config.logger.Info(
			"shutdown resource closed",
			"resource", resource,
			"elapsed", elapsed,
		)
		return nil
	case <-closeCtx.Done():
		n.config.logger.Warn(
			"shutdown resource close timed out",
			"resource", resource,
			"timeout", shutdownTimeout,
			"elapsed", time.Since(t).Round(time.Millisecond),
			"error", closeCtx.Err(),
		)
		return closeCtx.Err()
	}
}

func (n *Node) configuredShutdownTimeout() time.Duration {
	if d, err := n.config.ShutdownTimeoutDuration(); err == nil {
		if d > 0 {
			return d
		}
	} else {
		n.config.logger.Warn("invalid shutdown timeout, using default", "value", n.config.ShutdownTimeout(), "error", err)
	}
	return 30 * time.Second
}

// peerGovernorShutdownShare is the part of the remaining shutdown deadline
// that stopping the peer governor may use: the governor waits for its workers
// until its context is done, and the stops after it, the IndexerDB writer
// among them, share the same deadline. A drain that never finishes would
// otherwise leave them none, and a storage stop that cannot confirm leaves the
// database open.
const peerGovernorShutdownShare = 2

// stopPeerGovernor stops pg, waiting for its workers for at most
// 1/peerGovernorShutdownShare of what remains of ctx's deadline. A wait that
// runs out leaves a worker running, and governor workers read ledger state, so
// that failure is marked errStorageDrainUnconfirmed.
func stopPeerGovernor(ctx context.Context, pg *peergov.PeerGovernor) error {
	return stopPeerGovernorWith(ctx, pg.Stop)
}

func stopPeerGovernorWith(
	ctx context.Context,
	stop func(context.Context) error,
) error {
	stopCtx, cancel := peerGovernorStopContext(ctx)
	defer cancel()
	err := stop(stopCtx)
	if err != nil && stopCtx.Err() != nil {
		return errors.Join(errStorageDrainUnconfirmed, err)
	}
	return err
}

// peerGovernorStopContext derives the context the peer governor's Stop waits
// on. Without a deadline there is nothing to apportion.
func peerGovernorStopContext(
	ctx context.Context,
) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(
		ctx,
		max(time.Until(deadline), 0)/peerGovernorShutdownShare,
	)
}

func closeOuroborosForShutdown(ouro *ouroborosPkg.Ouroboros) error {
	err := ouro.Close()
	if errors.Is(err, ouroborosPkg.ErrLeiosPersistDrainUnconfirmed) {
		return errors.Join(errStorageDrainUnconfirmed, err)
	}
	return err
}

// shutdownPhase1ComponentStops is every phase-1 component whose Stop cancels
// its own context and then waits for a goroutine to exit with no deadline of
// its own. Live restore/truncate already bounds this style of wait, but the
// normal process-shutdown path did not: a goroutine that never observes
// n.cancel() could wedge Node.Stop past shutdownTimeout with no error for the
// caller to act on.
//
// The context-owned waits run first and unconditionally -- each no-ops
// when its worker was never started. The selected-to-none worker must
// finish before n.chainSelector is stopped below, since it reads the
// selector's state. The recycler and that worker touch node components only
// while holding liveLifecycleMu (via TryRLock), which shutdown already holds by
// phase 1, so bounding their wait cannot let teardown race a component they
// are using. The peer disconnect worker uses n.peerGov and n.connManager under
// networkingCoreMu, which only a Restore or Truncate holds for long, and
// shutdown's liveLifecycleMu excludes those; it finishes before the
// connection manager below is stopped.
//
// The rest is quiesceComponentStops (node_lifecycle.go), reused rather than
// copied: every component live restore/truncate must stop before closing
// storage must equally stop before phase 3 closes it here, and a component
// added to one list cannot then be missed by the other. None of them depends
// on n.chainSelector or n.peerGov still running, and quiesce already stops
// them before n.peerGov. n.chainSelector.Stop and the peer governor's stop
// stay direct calls after this list (chainSelector.Stop only cancels and does
// not wait; the governor's wait is bounded by stopPeerGovernor).
func (n *Node) shutdownPhase1ComponentStops() []namedStop {
	return append([]namedStop{
		{
			name: "chainsync stall recycler",
			stop: func() error { n.waitChainsyncStallRecycler(); return nil },
		},
		{
			name: "chain-selected-to-none worker",
			stop: func() error { n.waitChainSelectedNoneWorker(); return nil },
		},
		{
			name: "peer disconnect worker",
			stop: func() error { n.waitPeerDisconnectWorker(); return nil },
		},
	}, n.quiesceComponentStops()...)
}

func (n *Node) shutdown() error {
	shutdownTimeout := n.configuredShutdownTimeout()
	deadline := time.Now().Add(shutdownTimeout)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	shutdownStart := time.Now()

	// Signal the node before waiting on lifecycle gates. A live restore,
	// truncate, or snapshot may need the node context to be cancelled before
	// it can release its gate; waiting first would strand cancellation and
	// leave the node running when the shutdown deadline expires.
	if n.cancel != nil {
		n.cancel()
	}

	// Run holds this gate until startup has either completed or rolled back.
	// In particular, a signal can reach Stop while Run is still unwinding a
	// failed startup; waiting here keeps the phase-ordered shutdown from
	// concurrently closing a component the startup stack is stopping.
	if err := lockMutexContext(ctx, &n.startupLifecycleMu); err != nil {
		return fmt.Errorf(
			"shutdown startup lifecycle lock: %w: %w",
			errShutdownLifecycleGate,
			err,
		)
	}
	defer n.startupLifecycleMu.Unlock()
	// Restore and Truncate hold these gates while quiescing, closing, and
	// rebuilding storage-dependent components. Shutdown must take the same
	// gates, in the same order, before cancelling those components or closing
	// their storage; otherwise a concurrent live operation can use a resource
	// while shutdown tears it down.
	if err := lockMutexContext(ctx, &n.liveLifecycleMu); err != nil {
		return fmt.Errorf(
			"shutdown live lifecycle lock: %w: %w",
			errShutdownLifecycleGate,
			err,
		)
	}
	defer n.liveLifecycleMu.Unlock()
	if err := lockMutexContext(ctx, &n.snapshotMu); err != nil {
		return fmt.Errorf(
			"shutdown snapshot lock: %w: %w",
			errShutdownLifecycleGate,
			err,
		)
	}
	defer n.snapshotMu.Unlock()

	var err error

	n.config.logger.Info(
		"starting graceful shutdown",
		"timeout", shutdownTimeout,
	)

	// Phase 1: Stop accepting new work
	n.config.logger.Info("shutdown phase 1: stopping new work")

	// Each of these components waits for a goroutine to exit with no deadline
	// of its own, so bound each wait here rather than calling Stop directly --
	// see shutdownPhase1ComponentStops for the set and its ordering, and
	// stopWithDeadline (node_lifecycle.go) for why an unfinished wait
	// escalates to errStorageDrainUnconfirmed rather than being reported as
	// an ordinary stop failure.
	//
	// Unlike quiesceForLiveLifecycleOp, each stop gets only what remains of
	// the one shutdown deadline, not a fresh shutdownTimeout: shutdown's
	// timeout is a single absolute deadline shared by every phase, and once
	// it has passed phase 3 cannot confirm the ledger-state close anyway, so
	// waiting longer here would only delay the return.
	// storageDrainConfirmed turns false when any stop or close that may leave
	// a goroutine using ledger state or the database failed to finish; phase 3
	// then skips closing both.
	storageDrainConfirmed := true
	historyExpiryDrainConfirmed := true
	for _, cs := range n.shutdownPhase1ComponentStops() {
		if cs.name == "block producer credentials" && !storageDrainConfirmed {
			continue
		}
		if cs.name == "storage feature backfill" &&
			!historyExpiryDrainConfirmed {
			continue
		}
		if stopErr := stopWithDeadline(
			max(time.Until(deadline), 0), cs.name, cs.stop,
		); stopErr != nil {
			if cs.name == "history expiry" &&
				errors.Is(stopErr, errStorageDrainUnconfirmed) {
				historyExpiryDrainConfirmed = false
			}
			if errors.Is(stopErr, errStorageDrainUnconfirmed) {
				storageDrainConfirmed = false
			}
			err = errors.Join(err, stopErr)
		}
	}

	if n.chainSelector != nil {
		n.chainSelector.Stop()
	}

	if n.peerGov != nil {
		if stopErr := stopPeerGovernor(ctx, n.peerGov); stopErr != nil {
			if errors.Is(stopErr, errStorageDrainUnconfirmed) {
				storageDrainConfirmed = false
			}
			err = errors.Join(
				err,
				fmt.Errorf("peer governor shutdown: %w", stopErr),
			)
		}
	}

	if n.remoteEvents != nil {
		if stopErr := n.remoteEvents.Stop(ctx); stopErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("remote event subscriber shutdown: %w", stopErr),
			)
		}
	}

	if n.bark != nil {
		if stopErr := n.bark.Stop(ctx); stopErr != nil {
			err = errors.Join(err, fmt.Errorf("bark shutdown: %w", stopErr))
		}
	}

	if n.dmqStack != nil {
		if stopErr := n.dmqStack.Stop(ctx); stopErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("dmq stack shutdown: %w", stopErr),
			)
		}
	}

	if n.midnightServer != nil {
		if stopErr := n.midnightServer.Stop(ctx); stopErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("midnight gRPC server shutdown: %w", stopErr),
			)
		}
	}
	if n.midnightIndexer != nil {
		if stopErr := n.midnightIndexer.Stop(ctx); stopErr != nil {
			storageDrainConfirmed = false
			err = errors.Join(err, errStorageDrainUnconfirmed,
				fmt.Errorf("midnight indexer shutdown: %w", stopErr))
		}
	}

	// API providers are stopped before consumers and stateful dependencies.
	if n.pluginHost != nil {
		for _, capability := range []plugin.Capability{
			plugin.CapabilityAPIMcp,
			plugin.CapabilityAPIOgmios,
			plugin.CapabilityAPIUtxorpc,
			plugin.CapabilityAPIMesh,
			plugin.CapabilityAPIKupo,
			plugin.CapabilityAPIBlockfrost,
		} {
			if stopErr := n.pluginHost.StopCapability(ctx, capability); stopErr != nil {
				err = errors.Join(err, stopErr)
			}
		}
	}

	if n.offchainMetadataFetcher != nil {
		if stopErr := n.offchainMetadataFetcher.Stop(ctx); stopErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("off-chain metadata fetcher shutdown: %w", stopErr),
			)
		}
	}

	// The token registry sync holds a background goroutine and reads n.db
	// through its store, so it has to stop here, before phase 3 tears the
	// store down. Run()'s rollback stack only covers startup failure.
	if n.tokenRegistrySync != nil {
		if stopErr := n.tokenRegistrySync.Stop(ctx); stopErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("token registry sync shutdown: %w", stopErr),
			)
		}
	}

	// Stop the Koios parity observer before phase 3 tears down n.db/
	// n.pluginHost: the observer's background goroutine reads Dingo's
	// committed reward state through its RewardParitySource, which is backed
	// by n.db, so it must fully stop (Observer.Stop blocks until its
	// goroutine has actually exited, not just been signaled) before that
	// store is closed. This is the only place the observer is stopped on the
	// normal/signal-driven shutdown path — startKoiosParityObserver's Run()
	// registration only covers the startup-failure/panic rollback path.
	if n.koiosParityObserver != nil {
		if stopErr := n.koiosParityObserver.Stop(ctx); stopErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("koios parity observer shutdown: %w", stopErr),
			)
		}
	}

	// The IndexerDB writer reads the ledger database and writes the
	// IndexerDB, so it stops here and the IndexerDB closes in phase 3 before
	// the ledger database does.
	if stopErr := stopWithDeadline(
		max(time.Until(deadline), 0), "indexer writer",
		func() error { return n.stopIndexerWriter(ctx) },
	); stopErr != nil {
		if errors.Is(stopErr, errStorageDrainUnconfirmed) {
			storageDrainConfirmed = false
		}
		err = errors.Join(err, stopErr)
	}
	n.config.logger.Info(
		"shutdown phase 1 complete",
		"elapsed", time.Since(shutdownStart).Round(time.Millisecond),
	)

	// Phase 2: Drain and close connections
	n.config.logger.Info("shutdown phase 2: draining connections")
	phase2Start := time.Now()

	if n.pluginHost != nil {
		if stopErr := n.pluginHost.StopCapability(ctx, plugin.CapabilityMempool); stopErr != nil {
			err = errors.Join(err, stopErr)
		}
	}

	// Close the EventBus while draining connections. Since v0.68, event
	// delivery applies backpressure instead of dropping events. A chainsync
	// callback can therefore be blocked waiting for a full ledger subscriber,
	// while a blockfetch continuation can wait for a BatchDone event that only
	// connection shutdown releases. Run both operations together so neither
	// side waits indefinitely for the other.
	var connManagerDone chan error
	if n.connManager != nil {
		connManagerDone = make(chan error, 1)
		go func() {
			connManagerDone <- n.connManager.Stop(ctx)
		}()
	}

	// Waiting for in-flight handlers is intended, but only until the shutdown
	// deadline: a handler blocked on something other than the network is not
	// released by the connection manager stopping. An abandoned close leaves
	// a handler that may still be using ledger state and the database, so it
	// withholds those closes exactly as an unconfirmed phase-1 stop does.
	if n.eventBus != nil {
		n.config.logger.Info("closing event bus while draining connections")
		if closeErr := n.eventBus.CloseContext(ctx); closeErr != nil {
			n.config.logger.Error(
				"event bus did not close before the shutdown deadline",
				"error", closeErr,
			)
			storageDrainConfirmed = false
			err = errors.Join(
				err,
				errStorageDrainUnconfirmed,
				fmt.Errorf("event bus shutdown: %w", closeErr),
			)
		}
	}

	if connManagerDone != nil {
		if stopErr := <-connManagerDone; stopErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("connection manager shutdown: %w", stopErr),
			)
		}
	}

	n.config.logger.Info(
		"shutdown phase 2 complete",
		"elapsed", time.Since(phase2Start).Round(time.Millisecond),
	)

	// This is the only shutdown close of Ouroboros. Acquired LocalStateQuery
	// snapshots are read transactions on the database phase 3 closes, and an
	// NtC client can acquire one until its connection drains, so the close
	// runs after phase 2 rather than in phase 1. It also waits for in-flight
	// Leios endorser-block writes and stops the retention GC, which write to
	// the database. Close waits on Leios validation and EventBus handlers with no deadline of its
	// own, so it is bounded like a phase-1 stop, and skipped when phase 2
	// already abandoned a handler: phase 3 then leaves the database open and
	// the snapshots with it. An unconfirmed persistence drain likewise leaves
	// phase 3 skipping the storage closes.
	if ouro := n.ouroboros(); ouro != nil && storageDrainConfirmed {
		if stopErr := stopWithDeadline(
			max(time.Until(deadline), 0), "ouroboros",
			func() error { return closeOuroborosForShutdown(ouro) },
		); stopErr != nil {
			if errors.Is(stopErr, errStorageDrainUnconfirmed) {
				storageDrainConfirmed = false
			}
			err = errors.Join(err, stopErr)
		}
	}

	// The block promoter stops after every drain the deadline bounds: its
	// Stop outlasts the deadline for a running write, which ends with that
	// batch, and the stops after it would be left no time. n.cancel has
	// already ended its loop.
	if n.blockPromoter != nil {
		inTime := ctx.Err() == nil
		if stopErr := n.blockPromoter.Stop(ctx); stopErr != nil {
			// Stop fails only while a ceiling lookup is still running, and
			// that lookup reads the blob store when it returns.
			storageDrainConfirmed = false
			err = errors.Join(err, errStorageDrainUnconfirmed,
				fmt.Errorf("block promotion shutdown: %w", stopErr))
		} else if inTime && ctx.Err() != nil {
			// The wait for that write is not charged to the deadline, so
			// the closes that follow it still have one.
			var cancelClose context.CancelFunc
			ctx, cancelClose = context.WithTimeout(
				context.Background(), shutdownTimeout,
			)
			defer cancelClose()
		}
	}

	// Phase 3: Flush state and close database
	n.config.logger.Info("shutdown phase 3: flushing state")
	phase3Start := time.Now()
	if n.ledgerState != nil {
		if !storageDrainConfirmed {
			// The block forger, leader election, both Leios managers, and
			// event handlers call into n.ledgerState from their own
			// goroutines, so a stop or handler that outlived the deadline may
			// still be using it. Leave it open, as Restore/Truncate skip
			// closeStorageForLiveLifecycleOp when quiesce reports
			// errStorageDrainUnconfirmed.
			n.config.logger.Error(
				"skipping ledger state close because shutdown drain was not confirmed",
			)
			err = errors.Join(
				err,
				errors.New(
					"ledger state close skipped: shutdown drain unconfirmed",
				),
			)
		} else {
			n.config.logger.Info("closing ledger state")
			if closeErr := n.closeWithShutdownTimeout(
				ctx,
				"ledgerState",
				shutdownTimeout,
				n.ledgerState.Close,
			); closeErr != nil {
				storageDrainConfirmed = false
				err = errors.Join(
					err,
					fmt.Errorf("ledger state close: %w", closeErr),
				)
			}
		}
	}

	if n.utxoSet != nil {
		if !storageDrainConfirmed {
			n.config.logger.Error(
				"leaving the live UTxO set open because shutdown drain was not confirmed",
			)
		} else {
			// Not bounded by the shutdown deadline: abandoning a Badger
			// close mid-sync leaves the set needing recovery.
			if closeErr := n.closeUtxoSet(); closeErr != nil {
				err = errors.Join(
					err,
					fmt.Errorf("live UTxO set close: %w", closeErr),
				)
			}
			if ctx.Err() != nil {
				n.config.logger.Warn(
					"live UTxO set close finished after the shutdown deadline",
					"timeout", shutdownTimeout,
					"total_elapsed", time.Since(shutdownStart).Round(time.Millisecond),
				)
			}
		}
	}

	if n.indexerDB != nil {
		if !storageDrainConfirmed {
			n.config.logger.Error(
				"skipping indexer database close because a storage user drain was not confirmed",
			)
		} else if closeErr := n.closeIndexerDatabase(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}
	if n.datumIndexDB != nil {
		if !storageDrainConfirmed {
			n.config.logger.Error(
				"skipping datum index close because a storage user drain was not confirmed",
			)
		} else if closeErr := n.closeStorageFeatureStores(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}
	if n.db != nil {
		if !storageDrainConfirmed {
			n.config.logger.Error(
				"skipping database close because a storage user drain was not confirmed",
			)
			err = errors.Join(
				err,
				errors.New(
					"database close skipped: storage-user drain unconfirmed",
				),
			)
		} else {
			n.config.logger.Info("closing database")
			// Not bounded by the shutdown deadline: the close takes the
			// ImmutableDB lock a promotion batch holds, and the stores the
			// plugin host closes next must not see that batch still running.
			if closeErr := n.closeDurable(
				"database",
				n.db.Close,
			); closeErr != nil {
				err = errors.Join(
					err,
					fmt.Errorf("database close: %w", closeErr),
				)
			}
		}
	}
	if n.pluginHost != nil {
		if !storageDrainConfirmed {
			n.config.logger.Error(
				"skipping plugin host shutdown because a storage user drain was not confirmed",
			)
		} else {
			// The shutdown deadline does not bound storage providers
			// (plugin.Descriptor.DurableClose): the plugin host closes them
			// to completion, so Node.Stop can outlive the deadline by the
			// store close time.
			n.pluginHost.SetLogger(n.config.logger)
			stopErr := n.pluginHost.Stop(ctx)
			if stopErr != nil {
				err = errors.Join(
					err,
					fmt.Errorf("plugin host shutdown: %w", stopErr),
				)
			}
			if ctx.Err() != nil {
				n.config.logger.Warn(
					"storage close finished after the shutdown deadline",
					"timeout", shutdownTimeout,
					"total_elapsed", time.Since(shutdownStart).Round(time.Millisecond),
				)
			}
		}
	}

	n.config.logger.Info(
		"shutdown phase 3 complete",
		"elapsed", time.Since(phase3Start).Round(time.Millisecond),
	)

	// Phase 4: Cleanup resources
	n.config.logger.Info("shutdown phase 4: cleanup resources")

	// Call registered shutdown functions
	for _, fn := range n.shutdownFuncs {
		if fnErr := fn(ctx); fnErr != nil {
			err = errors.Join(err, fmt.Errorf("shutdown function: %w", fnErr))
		}
	}
	n.shutdownFuncs = nil

	n.config.logger.Info(
		"graceful shutdown complete",
		"total_elapsed", time.Since(shutdownStart).Round(time.Millisecond),
	)
	return err
}
