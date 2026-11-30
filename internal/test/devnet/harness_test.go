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
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHarnessReferenceNodeSelectsProducer(t *testing.T) {
	endpoints := []NodeEndpoint{
		{
			Name:        "cardano-relay",
			Role:        "relay",
			IsReference: true,
		},
		{
			Name:        "cardano-producer",
			Role:        "producer",
			IsReference: true,
		},
	}
	h := NewTestHarness(t, endpoints)

	referenceNode, ok := h.ReferenceNode()

	require.True(t, ok)
	require.Equal(t, endpoints[1], referenceNode)
}

func TestHarnessGetChainTipReusesPersistentObserver(t *testing.T) {
	endpoint := NodeEndpoint{
		Name:    "dingo-producer",
		Address: "127.0.0.1:0",
	}
	group := NewChainGroup(endpoint.Name)
	chain := group.Chain(endpoint.Name)
	want := ChainTip{
		SlotNumber:  42,
		BlockNumber: 17,
		Hash:        []byte{0xaa, 0xbb},
	}
	chain.ObserveServerTip(want)
	chain.Connected()
	h := &TestHarness{
		t:         t,
		endpoints: []NodeEndpoint{endpoint},
		observers: &ChainObservers{group: group},
	}

	got, err := h.GetChainTip(endpoint)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, 1, chain.Snapshot().Connects)

	want = ChainTip{
		SlotNumber:  45,
		BlockNumber: 19,
		Hash:        []byte{0xcc, 0xdd},
	}
	chain.Disconnected(nil)
	chain.ObserveServerTip(want)
	chain.Connected()
	for range 3 {
		got, err = h.GetChainTip(endpoint)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.Equal(t, 2, chain.Snapshot().Connects)
}

func TestHarnessWaitForSlot(t *testing.T) {
	// Set path relative to this package (internal/test/devnet/)
	t.Setenv("DEVNET_TESTNET_YAML", "./testnet.yaml")
	cfg, err := LoadDevNetConfig()
	require.NoError(t, err, "failed to load devnet config")

	endpoints := LoadEndpoints()
	h := NewTestHarness(t, endpoints,
		WithNetworkMagic(cfg.NetworkMagic),
	)

	h.WaitForAllNodesReady(60 * time.Second)

	// Wait for slot 10. The containers can become reachable before the
	// configured system start, so include the same cold-start allowance used
	// by the scenario suite rather than timing only post-genesis slots.
	const targetSlot = 10
	timeout := cfg.SlotDuration()*120 + cfg.ExpectedBlockTime()*10
	h.WaitForSlot(targetSlot, timeout)
}

func TestHarnessVerifyConsensus(t *testing.T) {
	// Set path relative to this package (internal/test/devnet/)
	t.Setenv("DEVNET_TESTNET_YAML", "./testnet.yaml")
	cfg, err := LoadDevNetConfig()
	require.NoError(t, err, "failed to load devnet config")

	endpoints := LoadEndpoints()
	h := NewTestHarness(t, endpoints,
		WithNetworkMagic(cfg.NetworkMagic),
	)

	h.WaitForAllNodesReady(60 * time.Second)

	// Let the chain advance to slot 20
	const targetSlot = 20
	slotTimeout := time.Duration(targetSlot)*cfg.SlotDuration() +
		cfg.ExpectedBlockTime()*5
	h.WaitForSlot(targetSlot, slotTimeout)

	// Wait for nodes to converge. Use 3*securityParam as the tolerance
	// (same as the scenario tests) since early chain lifecycle has higher
	// divergence as nodes bootstrap and connect. Allow 20 expected block
	// times for convergence.
	tolerance := 3 * cfg.SecurityParam
	h.VerifyChainConsensus(tolerance, cfg.ExpectedBlockTime()*20)
}

func TestHarnessReadinessPreservesCancellationCause(t *testing.T) {
	t.Parallel()
	cause := errors.New("managed daemon exited during startup")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	h := &TestHarness{
		t:         t,
		endpoints: []NodeEndpoint{{Name: "stopped"}},
		observers: &ChainObservers{group: NewChainGroup("stopped")},
	}
	err := h.waitForAllNodesReady(ctx, 50*time.Millisecond)
	require.ErrorIs(t, err, cause)
}

func stalledHandshakePeer(t *testing.T) (string, <-chan net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted := make(chan net.Conn, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		select {
		case conn := <-accepted:
			_ = conn.Close()
		default:
		}
	})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	return listener.Addr().String(), accepted
}

func TestReadinessCancellationInterruptsTheActiveHandshake(t *testing.T) {
	t.Parallel()
	for _, dingo := range []bool{false, true} {
		t.Run(fmt.Sprint(dingo), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			address, accepted := stalledHandshakePeer(t)
			endpoint := NodeEndpoint{
				Name:        "node",
				Address:     address,
				IsDingo:     dingo,
				IsReference: !dingo,
			}
			h := &TestHarness{
				t:              t,
				endpoints:      []NodeEndpoint{endpoint},
				networkMagic:   42,
				tipConnections: map[string]*chainTipConnection{},
			}
			t.Cleanup(
				func() { h.closeTipConnections(context.WithoutCancel(ctx)) },
			)
			ready, cancelReady := context.WithCancelCause(ctx)
			results := make(chan error, 1)
			finished := make(chan struct{})
			go func() { defer close(finished); results <- h.waitForAllNodesReady(ready, 10*time.Second) }()
			var peer net.Conn
			select {
			case peer = <-accepted:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			t.Cleanup(func() { _ = peer.Close(); <-finished })
			cause := errors.New("startup cancelled")
			cancelReady(cause)
			select {
			case err := <-results:
				require.ErrorIs(t, err, cause)
			case <-ctx.Done():
				t.Fatal("readiness did not interrupt its handshake")
			}
		})
	}
}

func TestObserverStopInterruptsAnUnfinishedHandshake(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	address, accepted := stalledHandshakePeer(t)
	observers := StartObservers(
		ctx,
		[]NodeEndpoint{{Name: "node", Address: address}},
		42,
		t.Logf,
	)
	var peer net.Conn
	select {
	case peer = <-accepted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	done := make(chan struct{})
	go func() { observers.Stop(); close(done) }()
	t.Cleanup(func() { _ = peer.Close(); observers.Stop(); <-done })
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("observer shutdown did not cancel its handshake")
	}
}
