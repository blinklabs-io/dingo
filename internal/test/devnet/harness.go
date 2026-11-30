//go:build linux && devnet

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

package devnet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"
)

// DefaultNetworkMagic is the network magic for the devnet as configured
// in shelley-genesis.json.
const DefaultNetworkMagic = 42

// ChainStartTimeout bounds the wait for the network to pass its genesis
// system start and forge a first block. configurator.sh schedules
// systemStart 30s after it exits (key generation is too slow for the
// generator's own systemStartDelay), and the compose health checks pass
// as soon as a node opens its socket — well before that. This covers the
// pre-genesis wait plus the first few slot-leader draws.
const ChainStartTimeout = 90 * time.Second

// TestHarness manages connections to DevNet nodes and provides
// helper methods for querying chain state and verifying consensus.
type TestHarness struct {
	t                testing.TB
	endpoints        []NodeEndpoint
	networkMagic     uint32
	observers        *ChainObservers
	tipConnectionsMu sync.Mutex
	tipConnections   map[string]*chainTipConnection
}

type chainTipConnection struct {
	mu   sync.Mutex
	conn *ouroboros.Connection
	raw  net.Conn
}

// NewTestHarness creates a new test harness for the given endpoints.
// The default network magic (42) is used unless overridden with
// WithNetworkMagic.
func NewTestHarness(
	t testing.TB,
	endpoints []NodeEndpoint,
	opts ...HarnessOptionFunc,
) *TestHarness {
	return newTestHarness(t.Context(), t, endpoints, opts...)
}

func newTestHarness(
	ctx context.Context,
	t testing.TB,
	endpoints []NodeEndpoint,
	opts ...HarnessOptionFunc,
) *TestHarness {
	t.Helper()
	h := &TestHarness{
		t:              t,
		endpoints:      endpoints,
		networkMagic:   DefaultNetworkMagic,
		tipConnections: make(map[string]*chainTipConnection),
	}
	for _, opt := range opts {
		opt(h)
	}
	t.Cleanup(func() { h.closeTipConnections(context.WithoutCancel(ctx)) })
	if h.observers == nil {
		h.startFailureCapture(ctx)
	}
	return h
}

// captureTimeout bounds the post-failure evidence collection. It runs
// after the test has already failed, so it must not be able to hold the
// suite open indefinitely.
const captureTimeout = time.Minute

// startFailureCapture makes a canonical scenario preserve what the
// accelerated scenario preserves. Without it a canonical failure leaves
// only the Go test log and whatever the compose logs still hold after the
// run: enough to see that every node sat at one frozen tip, not enough to
// say whether nobody forged, nobody propagated, or block production was
// briefly held. The observed chain events are what separate those.
//
// Capture is wired here rather than in each scenario so a new scenario
// cannot forget it. It stays off unless run-tests.sh gave it somewhere to
// write and the topology names containers to read, which keeps it out of
// the way of tests that construct endpoints they never dial.
func (h *TestHarness) startFailureCapture(ctx context.Context) {
	root, _ := ArtifactDir()
	plan, ok := PlanFailureCapture(root, h.t.Name(), h.endpoints)
	if !ok {
		return
	}
	obsCtx, cancelObs := context.WithCancel(ctx)
	observers := StartObservers(
		obsCtx, h.endpoints, h.networkMagic, h.t.Logf,
	)
	h.observers = observers
	h.t.Cleanup(func() {
		// Stop before reading, so no observer goroutine is still
		// logging once this cleanup returns.
		cancelObs()
		observers.Stop()
		if !h.t.Failed() {
			return
		}
		snapshots := observers.Group().Snapshots()
		capCtx, cancelCap := context.WithTimeout(
			context.WithoutCancel(ctx), captureTimeout,
		)
		defer cancelCap()
		// A nil source still preserves the observed chains, which
		// are recorded in-process and need no Docker.
		var src ArtifactSource
		if ctl, err := newNodeControl(capCtx, h.t.Logf); err != nil {
			h.t.Logf(
				"harness: docker unusable for failure capture: %v", err,
			)
		} else {
			src = ctl
		}
		WriteFailureArtifacts(capCtx, src, plan, snapshots, h.t.Logf)
	})
}

// HarnessOptionFunc configures a TestHarness.
type HarnessOptionFunc func(*TestHarness)

// WithChainObservers borrows an experiment's existing sessions and durable
// evidence capture instead of adding an undeclared second set of clients.
// The experiment retains responsibility for stopping its observers.
func WithChainObservers(observers *ChainObservers) HarnessOptionFunc {
	return func(h *TestHarness) { h.observers = observers }
}

// WithNetworkMagic overrides the default network magic value.
func WithNetworkMagic(magic uint32) HarnessOptionFunc {
	return func(h *TestHarness) {
		h.networkMagic = magic
	}
}

// Producers returns the endpoints that forge blocks.
func (h *TestHarness) Producers() []NodeEndpoint {
	var out []NodeEndpoint
	for _, ep := range h.endpoints {
		if ep.Role == "producer" {
			out = append(out, ep)
		}
	}
	return out
}

// Relay returns the first relay endpoint. It fails the test if none exists,
// since every supported topology includes exactly one relay.
func (h *TestHarness) Relay() NodeEndpoint {
	for _, ep := range h.endpoints {
		if ep.Role == "relay" {
			return ep
		}
	}
	h.t.Fatalf("no relay endpoint configured")
	return NodeEndpoint{}
}

// DingoNode returns a Dingo producer to observe for chain progress.
func (h *TestHarness) DingoNode() NodeEndpoint {
	for _, ep := range h.endpoints {
		if ep.IsDingo && ep.Role == "producer" {
			return ep
		}
	}
	h.t.Fatalf("no dingo producer endpoint configured")
	return NodeEndpoint{}
}

// ReferenceNode returns the cardano-node reference producer endpoint and true
// when running in conformance mode; false otherwise.
func (h *TestHarness) ReferenceNode() (NodeEndpoint, bool) {
	for _, ep := range h.endpoints {
		if ep.IsReference && ep.Role == "producer" {
			return ep, true
		}
	}
	return NodeEndpoint{}, false
}

func (h *TestHarness) dialTipConnection(
	ctx context.Context,
	endpoint NodeEndpoint,
) (*chainTipConnection, error) {
	conn, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(
		ctx,
		"tcp",
		endpoint.Address,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to connect to %s (%s): %w",
			endpoint.Name, endpoint.Address, err,
		)
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(
		ctx,
		func() { defer close(interrupted); _ = conn.Close() },
	)
	if deadline, ok := ctx.Deadline(); ok {
		if err = conn.SetDeadline(deadline); err != nil {
			stop()
			_ = conn.Close()
			return nil, err
		}
	}

	oConn, err := ouroboros.NewConnection(
		ouroboros.WithConnection(conn),
		ouroboros.WithNetworkMagic(h.networkMagic),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithKeepAlive(true),
	)
	if !stop() {
		<-interrupted
	}
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	if err != nil {
		_ = conn.Close()
		if oConn != nil {
			_ = oConn.Close(context.WithoutCancel(ctx))
		}
		return nil, fmt.Errorf(
			"failed to establish ouroboros connection to %s: %w",
			endpoint.Name, err,
		)
	}
	return &chainTipConnection{conn: oConn, raw: conn}, nil
}

func (h *TestHarness) persistentTipConnection(
	ctx context.Context,
	endpoint NodeEndpoint,
) (*chainTipConnection, error) {
	h.tipConnectionsMu.Lock()
	defer h.tipConnectionsMu.Unlock()
	if conn := h.tipConnections[endpoint.Address]; conn != nil {
		return conn, nil
	}
	conn, err := h.dialTipConnection(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	h.tipConnections[endpoint.Address] = conn
	return conn, nil
}

func queryTipWithContext(
	ctx context.Context,
	endpoint NodeEndpoint,
	conn *chainTipConnection,
) (tip ChainTip, resultErr error) {
	interrupted := make(chan struct{})
	stop := context.AfterFunc(
		ctx,
		func() { defer close(interrupted); _ = conn.raw.Close() },
	)
	defer func() {
		if !stop() {
			<-interrupted
		}
		if cause := context.Cause(ctx); cause != nil {
			resultErr = cause
		}
	}()
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if err := context.Cause(ctx); err != nil {
		return ChainTip{}, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.raw.SetDeadline(deadline); err != nil {
			return ChainTip{}, err
		}
	}
	tip, resultErr = chainTipFromConnection(endpoint, conn.conn)
	resultErr = errors.Join(resultErr, conn.raw.SetDeadline(time.Time{}))
	return tip, resultErr
}

func (h *TestHarness) dropTipConnection(
	ctx context.Context,
	endpoint NodeEndpoint,
	conn *chainTipConnection,
) {
	h.tipConnectionsMu.Lock()
	if h.tipConnections[endpoint.Address] == conn {
		delete(h.tipConnections, endpoint.Address)
	}
	h.tipConnectionsMu.Unlock()
	conn.mu.Lock()
	_ = conn.conn.Close(context.WithoutCancel(ctx))
	conn.mu.Unlock()
}

func (h *TestHarness) closeTipConnections(ctx context.Context) {
	h.tipConnectionsMu.Lock()
	connections := make([]*chainTipConnection, 0, len(h.tipConnections))
	for _, conn := range h.tipConnections {
		connections = append(connections, conn)
	}
	clear(h.tipConnections)
	h.tipConnectionsMu.Unlock()
	for _, conn := range connections {
		conn.mu.Lock()
		_ = conn.conn.Close(context.WithoutCancel(ctx))
		conn.mu.Unlock()
	}
}

func chainTipFromConnection(
	endpoint NodeEndpoint,
	oConn *ouroboros.Connection,
) (ChainTip, error) {
	tip, err := oConn.ChainSync().Client.GetCurrentTip()
	if err != nil {
		return ChainTip{}, fmt.Errorf(
			"failed to get chain tip from %s: %w",
			endpoint.Name, err,
		)
	}

	return ChainTip{
		SlotNumber:  tip.Point.Slot,
		BlockNumber: tip.BlockNumber,
		Hash:        tip.Point.Hash,
	}, nil
}

// GetChainTip uses persistent observers when failure capture started. Otherwise,
// Dingo queries reuse one connection per endpoint and reference nodes use a
// fresh connection because their tip view is bound to the ChainSync connection.
func (h *TestHarness) GetChainTip(
	endpoint NodeEndpoint,
) (ChainTip, error) {
	return h.getChainTip(h.t.Context(), endpoint)
}

func (h *TestHarness) getChainTip(
	ctx context.Context,
	endpoint NodeEndpoint,
) (ChainTip, error) {
	if h.observers != nil {
		chain := h.observers.Chain(endpoint.Name)
		if chain == nil {
			return ChainTip{}, fmt.Errorf(
				"no observer configured for %s", endpoint.Name,
			)
		}
		snapshot := chain.Snapshot()
		if !snapshot.Connected {
			return ChainTip{}, fmt.Errorf(
				"observer for %s is not connected", endpoint.Name,
			)
		}
		return snapshot.ServerTip, nil
	}
	if !endpoint.IsDingo {
		conn, err := h.dialTipConnection(ctx, endpoint)
		if err != nil {
			return ChainTip{}, err
		}
		defer conn.conn.Close(context.WithoutCancel(ctx)) //nolint:errcheck
		return queryTipWithContext(ctx, endpoint, conn)
	}

	conn, err := h.persistentTipConnection(ctx, endpoint)
	if err != nil {
		return ChainTip{}, err
	}
	tip, err := queryTipWithContext(ctx, endpoint, conn)
	if err != nil {
		h.dropTipConnection(ctx, endpoint, conn)
	}
	return tip, err
}

// WaitForSlot polls all endpoints until at least one reports a chain
// tip at or beyond the target slot, or the timeout expires.
func (h *TestHarness) WaitForSlot(
	targetSlot uint64,
	timeout time.Duration,
) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		for _, ep := range h.endpoints {
			tip, err := h.GetChainTip(ep)
			if err != nil {
				h.t.Logf(
					"WaitForSlot: error querying %s: %v",
					ep.Name, err,
				)
				continue
			}
			h.t.Logf(
				"WaitForSlot: %s at slot %d, block %d",
				ep.Name, tip.SlotNumber, tip.BlockNumber,
			)
			if tip.SlotNumber >= targetSlot {
				return true
			}
		}
		return false
	}, timeout, 2*time.Second,
		"no node reached slot %d within %s", targetSlot, timeout,
	)
}

// WaitForNodeSlot polls a specific endpoint until it reports a chain
// tip at or beyond the target slot, or the timeout expires.
func (h *TestHarness) WaitForNodeSlot(
	endpoint NodeEndpoint,
	targetSlot uint64,
	timeout time.Duration,
) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		tip, err := h.GetChainTip(endpoint)
		if err != nil {
			h.t.Logf(
				"WaitForNodeSlot: error querying %s: %v",
				endpoint.Name, err,
			)
			return false
		}
		h.t.Logf(
			"WaitForNodeSlot: %s at slot %d, block %d",
			endpoint.Name, tip.SlotNumber, tip.BlockNumber,
		)
		return tip.SlotNumber >= targetSlot
	}, timeout, 2*time.Second,
		"%s did not reach slot %d within %s",
		endpoint.Name, targetSlot, timeout,
	)
}

// WaitForNodeBlockAbove polls a specific endpoint until it reports a chain
// tip above minBlock, or the timeout expires. This waits for selected-chain
// growth without assuming the block number will be greater at an arbitrary
// slot boundary; competing producers may validly trigger rollbacks first.
func (h *TestHarness) WaitForNodeBlockAbove(
	endpoint NodeEndpoint,
	minBlock uint64,
	timeout time.Duration,
) ChainTip {
	h.t.Helper()
	var lastTip ChainTip
	require.Eventually(h.t, func() bool {
		tip, err := h.GetChainTip(endpoint)
		if err != nil {
			h.t.Logf(
				"WaitForNodeBlockAbove: error querying %s: %v",
				endpoint.Name, err,
			)
			return false
		}
		lastTip = tip
		h.t.Logf(
			"WaitForNodeBlockAbove: %s at slot %d, block %d",
			endpoint.Name, tip.SlotNumber, tip.BlockNumber,
		)
		return tip.BlockNumber > minBlock
	}, timeout, 2*time.Second,
		"%s did not advance beyond block %d within %s",
		endpoint.Name, minBlock, timeout,
	)
	return lastTip
}

// VerifyChainConsensus polls all nodes until their chain tips are within
// slotTolerance of each other, or the timeout expires. This accounts for
// propagation delays and temporary divergence during catch-up.
//
// Fork detection compares block hashes only when two nodes report the
// same slot (slotDiff == 0). Tips at adjacent slots within the tolerance
// are not compared by hash, so a large slotTolerance (e.g. 3*K) can
// mask short forks. Callers needing stricter fork detection should use
// a smaller tolerance or perform additional cross-slot checks.
//
// Unreachable endpoints are skipped rather than failing the round,
// provided at least 2 nodes return valid tips for comparison.
func (h *TestHarness) VerifyChainConsensus(
	slotTolerance uint64,
	timeout time.Duration,
) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		tips := make(map[string]ChainTip)
		for _, ep := range h.endpoints {
			tip, err := h.GetChainTip(ep)
			if err != nil {
				h.t.Logf(
					"VerifyChainConsensus: error querying %s: %v",
					ep.Name, err,
				)
				continue
			}
			tips[ep.Name] = tip
		}
		// Need at least 2 responsive nodes for a meaningful comparison.
		if len(tips) < 2 {
			return false
		}

		// Build sorted name list for deterministic iteration
		names := make([]string, 0, len(tips))
		for name := range tips {
			names = append(names, name)
		}
		sort.Strings(names)

		// Log all tips in sorted order
		for _, name := range names {
			tip := tips[name]
			h.t.Logf(
				"VerifyChainConsensus: %s at slot %d, block %d",
				name, tip.SlotNumber, tip.BlockNumber,
			)
		}

		// Compare all tips pairwise. The hash mismatch check only
		// runs when slotDiff == 0, so this verifies proximity
		// (within slotTolerance) and same-slot agreement rather
		// than full fork detection across different slots.
		for i := 0; i < len(names); i++ {
			for j := i + 1; j < len(names); j++ {
				tipA := tips[names[i]]
				tipB := tips[names[j]]
				var slotDiff uint64
				if tipA.SlotNumber > tipB.SlotNumber {
					slotDiff = tipA.SlotNumber - tipB.SlotNumber
				} else {
					slotDiff = tipB.SlotNumber - tipA.SlotNumber
				}
				if slotDiff > slotTolerance {
					return false
				}
				// When tips are at the same slot, verify they
				// agree on the block hash (detect forks).
				if slotDiff == 0 &&
					!bytes.Equal(tipA.Hash, tipB.Hash) {
					h.t.Logf(
						"VerifyChainConsensus: fork detected: "+
							"%s and %s at slot %d have different hashes",
						names[i], names[j], tipA.SlotNumber,
					)
					return false
				}
			}
		}
		return true
	}, timeout, 2*time.Second,
		"nodes did not reach consensus within %s (tolerance: %d slots)",
		timeout, slotTolerance,
	)
}

// WaitForChainStart blocks until some node reports a block, i.e. the
// network has passed its genesis system start and slot leaders have begun
// forging. It returns the tip that satisfied the wait.
//
// Reachability is not chain liveness: a node answers tip queries for
// ~30s before genesis, reporting slot 0 / block 0 the whole time. Every
// timeout below is derived from slot counts, which only measure elapsed
// chain time, so charging one against the pre-genesis wait can expire it
// before the chain has produced anything at all.
//
// Gating here is also what keeps a test independent. Without it, a test
// only passes because an earlier one in the package happened to absorb
// the wait first, so it fails the moment it is run on its own with
// `run-tests.sh -run <name>` — exactly when someone is trying to debug
// it.
func (h *TestHarness) WaitForChainStart(timeout time.Duration) ChainTip {
	h.t.Helper()
	var started ChainTip
	require.Eventually(h.t, func() bool {
		for _, ep := range h.endpoints {
			tip, err := h.GetChainTip(ep)
			if err != nil {
				h.t.Logf(
					"WaitForChainStart: error querying %s: %v", ep.Name, err,
				)
				continue
			}
			if tip.BlockNumber > 0 {
				h.t.Logf(
					"WaitForChainStart: %s forged through slot %d, block %d",
					ep.Name, tip.SlotNumber, tip.BlockNumber,
				)
				started = tip
				return true
			}
		}
		return false
	}, timeout, 2*time.Second,
		"no node produced a block within %s; the network may not have "+
			"reached its genesis system start", timeout,
	)
	return started
}

// WaitForAllNodesReady polls all endpoints until each one is reachable
// and returns a valid chain tip. The timeout is shared across all
// endpoints so the total wait is bounded by timeout, not N*timeout.
func (h *TestHarness) WaitForAllNodesReady(timeout time.Duration) {
	h.t.Helper()
	require.NoError(h.t, h.waitForAllNodesReady(h.t.Context(), timeout))
}

func (h *TestHarness) waitForAllNodesReady(
	ctx context.Context,
	timeout time.Duration,
) error {
	h.t.Helper()
	ready, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for _, ep := range h.endpoints {
		for {
			if err := context.Cause(ready); err != nil {
				return fmt.Errorf("readiness for %s: %w", ep.Name, err)
			}
			if _, err := h.getChainTip(ready, ep); err == nil {
				break
			} else {
				h.t.Logf("WaitForAllNodesReady: %s not ready: %v", ep.Name, err)
			}
			select {
			case <-ready.Done():
				return fmt.Errorf(
					"readiness for %s: %w",
					ep.Name,
					context.Cause(ready),
				)
			case <-ticker.C:
			}
		}
	}
	return nil
}
