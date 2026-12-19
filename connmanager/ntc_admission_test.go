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

package connmanager

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/connection"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestNtCAdmissionSlotReleasedBeforeCloseCallback(t *testing.T) {
	t.Parallel()

	closeErr := errors.New("closed")
	callbackEntered := make(chan struct{})
	releaseCallback := make(chan struct{})
	var releaseCallbackOnce sync.Once
	releaseCallbackFunc := func() {
		releaseCallbackOnce.Do(func() { close(releaseCallback) })
	}
	defer releaseCallbackFunc()
	manager := NewConnectionManager(ConnectionManagerConfig{
		MaxNtCConns: 1,
		ConnClosedFunc: func(_ ouroboros.ConnectionId, _ bool, _ error) {
			close(callbackEntered)
			<-releaseCallback
		},
	})
	conn := newUnstartedConnection(t)
	release := manager.reserveNtCSlot(nil, false)
	require.NotNil(t, release)
	require.True(
		t,
		manager.addConnectionImpl(conn, true, true, "local", "", release),
	)

	conn.ErrorChan() <- closeErr
	select {
	case <-callbackEntered:
	case <-time.After(testutil.AsyncWait):
		t.Fatal("close callback was not invoked")
	}
	manager.ntcAdmissionMutex.Lock()
	count := manager.ntcCount
	manager.ntcAdmissionMutex.Unlock()
	require.Zero(
		t,
		count,
		"NtC admission slot remained held by a blocking callback",
	)
	releaseCallbackFunc()
	waitForConnectionManagerWatchers(t, manager)
}

func startNtCAdmissionManager(
	t *testing.T,
	cfg ConnectionManagerConfig,
	listeners ...net.Listener,
) *ConnectionManager {
	t.Helper()
	cfg.PromRegistry = prometheus.NewRegistry()
	for _, listener := range listeners {
		t.Cleanup(func() { _ = listener.Close() })
		cfg.Listeners = append(cfg.Listeners, ListenerConfig{
			Listener: listener,
			UseNtC:   true,
			ConnectionOpts: []ouroboros.ConnectionOptionFunc{
				ouroboros.WithNetworkMagic(1),
			},
		})
	}
	manager := NewConnectionManager(cfg)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, manager.Stop(ctx))
	})
	require.NoError(t, manager.Start(t.Context()))
	return manager
}

func dialNtCAdmissionClient(t *testing.T, listener net.Listener) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout(
		listener.Addr().Network(), listener.Addr().String(), testutil.AsyncWait,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func connectNtCAdmissionClient(
	t *testing.T,
	listener net.Listener,
) *ouroboros.Connection {
	t.Helper()
	conn := dialNtCAdmissionClient(t, listener)
	require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
	client, err := ouroboros.NewConnection(
		ouroboros.WithConnection(conn),
		ouroboros.WithNetworkMagic(1),
		ouroboros.WithNodeToNode(false),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	require.NoError(t, conn.SetDeadline(time.Time{}))
	return client
}

func requireNtCAdmissionCount(
	t *testing.T,
	manager *ConnectionManager,
	count int,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		manager.ntcAdmissionMutex.Lock()
		defer manager.ntcAdmissionMutex.Unlock()
		return manager.ntcCount == count
	}, testutil.AsyncWait, time.Millisecond, "unexpected NtC admission count")
}

func requireTrustedNtCAdmissionCount(
	t *testing.T,
	manager *ConnectionManager,
	count int,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		manager.ntcAdmissionMutex.Lock()
		defer manager.ntcAdmissionMutex.Unlock()
		return manager.trustedLocalNtCCount == count
	}, testutil.AsyncWait, time.Millisecond, "unexpected trusted NtC admission count")
}

// heldNtCListener holds a trusted NtC activity on every accepted connection
// before the manager sees it, so the idle deadline cannot arm until the test
// releases the activity.
type heldNtCListener struct {
	net.Listener
	manager  atomic.Pointer[ConnectionManager]
	releases chan func()
}

type fixedAddrConn struct {
	net.Conn
	local  net.Addr
	remote net.Addr
}

func (c *fixedAddrConn) LocalAddr() net.Addr  { return c.local }
func (c *fixedAddrConn) RemoteAddr() net.Addr { return c.remote }
func (c *fixedAddrConn) Unwrap() net.Conn     { return c.Conn }

func (l *heldNtCListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	held := &fixedAddrConn{
		Conn:   conn,
		local:  conn.LocalAddr(),
		remote: conn.RemoteAddr(),
	}
	if manager := l.manager.Load(); manager != nil {
		l.releases <- manager.BeginTrustedNtCOneWayActivity(
			connection.NewConnectionId(held.local, held.remote),
			0,
		)
	}
	return held, nil
}

func startHeldTrustedNtCManager(
	t *testing.T,
) (*ConnectionManager, *heldNtCListener) {
	t.Helper()
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listener := &heldNtCListener{
		Listener: inner,
		releases: make(chan func(), 1),
	}
	t.Cleanup(func() { _ = listener.Close() })
	manager := startNtCAdmissionManager(t, ConnectionManagerConfig{
		MaxTrustedLocalNtCConns: 1,
		TrustedNtCIdleTimeout:   50 * time.Millisecond,
		Listeners: []ListenerConfig{{
			Listener:     listener,
			UseNtC:       true,
			TrustedLocal: true,
			ConnectionOpts: []ouroboros.ConnectionOptionFunc{
				ouroboros.WithNetworkMagic(1),
				ouroboros.WithMuxerSegmentReadTimeout(0),
			},
		}},
	})
	listener.manager.Store(manager)
	return manager, listener
}

// connectHeldNtCAdmissionClient connects a client whose server side stays in
// the active state until the returned function is called.
func connectHeldNtCAdmissionClient(
	t *testing.T,
	listener *heldNtCListener,
) (*ouroboros.Connection, func()) {
	t.Helper()
	client := connectNtCAdmissionClient(t, listener)
	select {
	case release := <-listener.releases:
		var once sync.Once
		releaseOnce := func() { once.Do(release) }
		t.Cleanup(releaseOnce)
		return client, releaseOnce
	case <-time.After(testutil.AsyncWait):
		t.Fatal("trusted NtC connection was not accepted")
		return nil, nil
	}
}

// requireTrustedNtCActivityHeld waits for the listener to register the
// trusted NtC connection with its activity raised, then requires that no idle
// deadline is armed on it. Registration arms the deadline unless an activity
// is active, so this fails, rather than racing the idle timer, when the hold
// is not in force.
func requireTrustedNtCActivityHeld(t *testing.T, manager *ConnectionManager) {
	t.Helper()
	var active int
	var deadline time.Time
	require.Eventually(t, func() bool {
		manager.trustedNtCActivityMutex.Lock()
		defer manager.trustedNtCActivityMutex.Unlock()
		if len(manager.trustedNtCActivityOwners) != 1 {
			return false
		}
		for connID := range manager.trustedNtCActivityOwners {
			activity := manager.trustedNtCActivities[connID]
			if activity == nil {
				return false
			}
			activity.mu.Lock()
			defer activity.mu.Unlock()
			if activity.conn == nil {
				return false
			}
			// The watcher of the previous connection releases its admission
			// slot before it unregisters that connection's activity, so the
			// owner seen here can still be the old one with its hold
			// released. Wait for a registration whose hold is raised.
			if activity.active <= 0 {
				return false
			}
			active = activity.active
			activity.conn.mu.Lock()
			deadline = activity.conn.deadline
			activity.conn.mu.Unlock()
		}
		return true
	}, testutil.AsyncWait, 5*time.Millisecond,
		"trusted NtC connection was not registered with a held activity")
	require.Positive(t, active, "registered trusted NtC activity is not held")
	require.True(
		t,
		deadline.IsZero(),
		"idle deadline armed while trusted NtC activity is held",
	)
}

func TestTrustedLocalNtCIdleAfterHandshakeReleasesAdmissionSlot(t *testing.T) {
	t.Parallel()

	manager, listener := startHeldTrustedNtCManager(t)

	_, release := connectHeldNtCAdmissionClient(t, listener)
	requireTrustedNtCAdmissionCount(t, manager, 1)
	requireTrustedNtCActivityHeld(t, manager)
	release()
	requireTrustedNtCAdmissionCount(t, manager, 0)

	_, release = connectHeldNtCAdmissionClient(t, listener)
	requireTrustedNtCAdmissionCount(t, manager, 1)
	requireTrustedNtCActivityHeld(t, manager)
	release()
}

func TestTrustedLocalNtCIdleAfterProtocolActivityReleasesAdmissionSlot(
	t *testing.T,
) {
	t.Parallel()

	manager, listener := startHeldTrustedNtCManager(t)

	client, release := connectHeldNtCAdmissionClient(t, listener)
	require.NoError(t, client.LocalTxSubmission().Client.Stop(t.Context()))
	requireTrustedNtCAdmissionCount(t, manager, 1)
	requireTrustedNtCActivityHeld(t, manager)
	release()
	requireTrustedNtCAdmissionCount(t, manager, 0)

	_, release = connectHeldNtCAdmissionClient(t, listener)
	requireTrustedNtCAdmissionCount(t, manager, 1)
	requireTrustedNtCActivityHeld(t, manager)
	release()
}

func TestTrustedNtCLateActivityDoesNotRecreateClosedEntry(t *testing.T) {
	t.Parallel()

	manager := NewConnectionManager(ConnectionManagerConfig{})
	conn := newUnstartedConnection(t)
	connID := conn.Id()
	endPreRegisterActivity := manager.BeginTrustedNtCOneWayActivity(connID, 7)
	endPreRegisterActivity()
	require.Contains(t, manager.trustedNtCActivities, connID)
	manager.trustedNtCActivityOwners[connID] = conn

	manager.unregisterTrustedNtCActivity(connID, conn)
	endActivity := manager.BeginTrustedNtCActivity(connID, 7)
	endActivity()

	require.NotContains(t, manager.trustedNtCActivities, connID)
	manager.forgetClosedTrustedNtCActivity(connID, conn)
	require.NotContains(t, manager.trustedNtCClosedActivities, connID)
}

func requireNtCAdmissionRejected(t *testing.T, listener net.Listener) {
	t.Helper()
	conn := dialNtCAdmissionClient(t, listener)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	var data [1]byte
	_, err := conn.Read(data[:])
	require.ErrorIs(
		t,
		err,
		io.EOF,
		"over-limit NtC connection must close before handshake",
	)
}

func TestTrustedLocalNtCAdmissionIsIsolatedFromRemotePeers(t *testing.T) {
	t.Parallel()
	manager := NewConnectionManager(ConnectionManagerConfig{
		MaxNtCConns:             1,
		MaxNtCConnectionsPerIP:  1,
		MaxTrustedLocalNtCConns: 2,
	})
	remote := &net.TCPAddr{IP: net.ParseIP("198.51.100.10"), Port: 3002}
	firstLocal := manager.reserveNtCSlot(nil, true)
	secondLocal := manager.reserveNtCSlot(nil, true)
	require.NotNil(t, firstLocal)
	require.NotNil(t, secondLocal)
	require.Nil(t, manager.reserveNtCSlot(nil, true), "local cap must remain bounded")
	remoteSlot := manager.reserveNtCSlot(remote, false)
	require.NotNil(t, remoteSlot, "local clients must not consume the remote quota")
	require.Nil(t, manager.reserveNtCSlot(&net.TCPAddr{IP: net.ParseIP("203.0.113.3"), Port: 3003}, false),
		"the remote quota must still be enforced")
	require.Equal(t, 1, manager.ntcCount)
	require.Equal(t, 2, manager.trustedLocalNtCCount)
	remoteSlot()
	firstLocal()
	secondLocal()
	require.Zero(t, manager.ntcCount)
	require.Zero(t, manager.trustedLocalNtCCount)
}

func TestNtCBufferedBytesAreTrackedByPerConnectionDelta(t *testing.T) {
	t.Parallel()
	manager := NewConnectionManager(ConnectionManagerConfig{})
	tracker := &ntcBufferTracker{trustedLocal: true}

	tracker.record(manager, 128)
	require.Equal(t, float64(128), manager.ntcBufferedBytes(true))

	tracker.record(manager, 80)
	require.Equal(t, float64(80), manager.ntcBufferedBytes(true))

	tracker.close(manager)
	require.Zero(t, manager.ntcBufferedBytes(true))
	tracker.record(manager, 128)
	require.Zero(t, manager.ntcBufferedBytes(true))
}

func TestTrustedLocalFlagIsSetBeforeConnectionRegistration(t *testing.T) {
	t.Parallel()
	manager := NewConnectionManager(ConnectionManagerConfig{})
	conn := newUnstartedConnection(t)
	require.True(t, manager.addConnectionImplWithTrust(
		conn,
		true,
		true,
		"local",
		"",
		nil,
		true,
	))

	manager.connectionsMutex.Lock()
	info := manager.connections[conn.Id()]
	manager.connectionsMutex.Unlock()
	require.NotNil(t, info)
	require.True(t, info.trustedLocal)
	require.NotNil(t, info.ntcBufferTracker)
	require.True(t, info.ntcBufferTracker.trustedLocal)

	conn.ErrorChan() <- nil
	waitForConnectionManagerWatchers(t, manager)
}

func TestNtCAdmissionPendingAndEstablished(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name  string
		total int
		perIP int
	}{
		{name: "total_limit", total: 2, perIP: 3},
		{name: "per_ip_limit", total: 3, perIP: 2},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			firstListener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = firstListener.Close() })
			secondListener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			manager := startNtCAdmissionManager(t, ConnectionManagerConfig{
				MaxNtCConns:            testCase.total,
				MaxNtCConnectionsPerIP: testCase.perIP,
				MaxInboundConns:        1,
				MaxConnectionsPerIP:    1,
			}, firstListener, secondListener)
			first := connectNtCAdmissionClient(t, firstListener)
			requireNtCAdmissionCount(t, manager, 1)
			require.Eventually(t, func() bool {
				manager.connectionsMutex.Lock()
				defer manager.connectionsMutex.Unlock()
				return len(manager.connections) == 1
			}, testutil.AsyncWait, time.Millisecond)
			silent := dialNtCAdmissionClient(t, secondListener)
			requireNtCAdmissionCount(t, manager, 2)
			requireNtCAdmissionRejected(t, firstListener)
			require.Equal(t, float64(1), promtestutil.ToFloat64(
				manager.metrics.ntcRejectedConns.WithLabelValues(testCase.name),
			))
			require.Eventually(t, func() bool {
				manager.listenersMutex.Lock()
				defer manager.listenersMutex.Unlock()
				return len(manager.pendingConns) == 1
			}, testutil.AsyncWait, time.Millisecond, "rejected NtC connection remained pending")

			require.Zero(t, manager.InboundCount())
			require.True(t, manager.tryReserveInboundSlot())
			t.Cleanup(manager.releaseInboundSlot)
			require.True(t, manager.acquireIPSlot("127.0.0.1"))
			t.Cleanup(func() { manager.releaseIPSlot("127.0.0.1") })

			require.NoError(t, first.Close(t.Context()))
			requireNtCAdmissionCount(t, manager, 1)
			connectNtCAdmissionClient(t, secondListener)
			requireNtCAdmissionCount(t, manager, 2)
			require.NoError(t, silent.Close())
			requireNtCAdmissionCount(t, manager, 1)
			silent = dialNtCAdmissionClient(t, firstListener)
			requireNtCAdmissionCount(t, manager, 2)

			stopCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			require.NoError(t, manager.Stop(stopCtx))
			manager.ntcAdmissionMutex.Lock()
			count, sourceCount := manager.ntcCount, len(manager.ntcIPConns)
			manager.ntcAdmissionMutex.Unlock()
			require.Zero(t, count, "shutdown leaked NtC slots")
			require.Zero(t, sourceCount, "shutdown leaked NtC source slots")
			require.NoError(
				t,
				silent.SetReadDeadline(time.Now().Add(time.Second)),
			)
			var data [1]byte
			_, err = silent.Read(data[:])
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestNtCAdmissionUnix(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("Unix-domain sockets are not the Windows NtC transport")
	}
	listener, err := net.Listen(
		"unix",
		unixTestSocketPath(t, unixTestTempDir(t), "ntc.sock"),
	)
	require.NoError(t, err)
	manager := startNtCAdmissionManager(t, ConnectionManagerConfig{
		MaxNtCConns: 2, MaxNtCConnectionsPerIP: 1,
	}, listener)
	first := connectNtCAdmissionClient(t, listener)
	connectNtCAdmissionClient(t, listener)
	requireNtCAdmissionCount(t, manager, 2)
	requireNtCAdmissionRejected(t, listener)
	manager.ntcAdmissionMutex.Lock()
	sources := len(manager.ntcIPConns)
	manager.ntcAdmissionMutex.Unlock()
	require.Zero(t, sources, "Unix sockets must not consume IP slots")
	require.NoError(t, first.Close(t.Context()))
	requireNtCAdmissionCount(t, manager, 1)
	connectNtCAdmissionClient(t, listener)
	requireNtCAdmissionCount(t, manager, 2)
}

func TestNtCAdmissionConcurrentReservations(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name        string
		total       int
		perIP       int
		addressByte int
	}{
		{name: "total_limit", total: 2, perIP: 3, addressByte: 7},
		{name: "per_ip_limit", total: 3, perIP: 2, addressByte: 15},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			manager := NewConnectionManager(ConnectionManagerConfig{
				MaxNtCConns: testCase.total, MaxNtCConnectionsPerIP: testCase.perIP,
			})
			var workers sync.WaitGroup
			var accepted atomic.Int32
			start := make(chan struct{})
			releases := make(chan func(), 64)
			for index := range 64 {
				workers.Go(func() {
					<-start
					address := net.ParseIP("2001:db8::").To16()
					address[testCase.addressByte] = byte(index)
					release := manager.reserveNtCSlot(&net.TCPAddr{
						IP: address, Port: index + 1000,
					}, false)
					if release != nil {
						accepted.Add(1)
						releases <- release
					}
				})
			}
			close(start)
			workers.Wait()
			close(releases)
			require.Equal(
				t,
				int32(2),
				accepted.Load(),
				"concurrent sources exceeded their NtC budget",
			)
			for release := range releases {
				release()
				release()
			}
			requireNtCAdmissionCount(t, manager, 0)
			manager.ntcAdmissionMutex.Lock()
			sources := len(manager.ntcIPConns)
			manager.ntcAdmissionMutex.Unlock()
			require.Zero(t, sources)
		})
	}
}

func TestTrustedLocalNtCIdleTimeoutDisabledKeepsIdleClient(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	manager := startNtCAdmissionManager(t, ConnectionManagerConfig{
		MaxTrustedLocalNtCConns: 1,
		Listeners: []ListenerConfig{{
			Listener:     listener,
			UseNtC:       true,
			TrustedLocal: true,
			ConnectionOpts: []ouroboros.ConnectionOptionFunc{
				ouroboros.WithNetworkMagic(1),
				ouroboros.WithMuxerSegmentReadTimeout(0),
			},
		}},
	})

	connectNtCAdmissionClient(t, listener)
	requireTrustedNtCAdmissionCount(t, manager, 1)
	var activity *trustedNtCActivity
	require.Eventually(t, func() bool {
		manager.trustedNtCActivityMutex.Lock()
		defer manager.trustedNtCActivityMutex.Unlock()
		if len(manager.trustedNtCActivities) != 1 {
			return false
		}
		for _, candidate := range manager.trustedNtCActivities {
			candidate.mu.Lock()
			attached := candidate.conn != nil
			candidate.mu.Unlock()
			if attached {
				activity = candidate
			}
			return attached
		}
		return false
	}, testutil.AsyncWait, 5*time.Millisecond,
		"trusted NtC activity was not registered")

	// An idle close is a read deadline cap on the bearer, re-evaluated on
	// every activity transition. Drive those transitions and require the cap
	// to stay unset, instead of waiting out a window for a close.
	requireNoIdleCap := func(stage string) {
		t.Helper()
		activity.mu.Lock()
		conn := activity.conn
		timeout := activity.timeout
		activity.mu.Unlock()
		conn.mu.Lock()
		capped := !conn.deadline.IsZero()
		conn.mu.Unlock()
		require.Zero(t, timeout, "%s: idle timeout armed", stage)
		require.False(t, capped, "%s: read deadline cap armed", stage)
		manager.ntcAdmissionMutex.Lock()
		trusted := manager.trustedLocalNtCCount
		manager.ntcAdmissionMutex.Unlock()
		require.Equal(t, 1, trusted, "%s: idle client was closed", stage)
	}
	requireNoIdleCap("registered")
	activity.begin(0).end(false)
	requireNoIdleCap("after request completes")
	activity.readProgress()
	requireNoIdleCap("after read progress")
}

// TestNtCAdmissionLimitsBoundRemoteFlood pins the admission boundary an
// unauthenticated remote NtC client faces with operator-set limits: 5
// connections per source IP and 100 in total. A flood from one address must
// not reduce admission for another address, while the total stays shared
// across addresses.
func TestNtCAdmissionLimitsBoundRemoteFlood(t *testing.T) {
	t.Parallel()

	const (
		total = 100
		perIP = 5
	)
	manager := NewConnectionManager(ConnectionManagerConfig{
		MaxNtCConns:            total,
		MaxNtCConnectionsPerIP: perIP,
	})
	reserve := func(ip string, port int) func() {
		return manager.reserveNtCSlot(&net.TCPAddr{
			IP: net.ParseIP(ip), Port: port,
		}, false)
	}

	// A flooder takes its 5 and is refused after that.
	flooder := make([]func(), 0, perIP)
	for i := range perIP {
		release := reserve("192.0.2.1", 40000+i)
		require.NotNil(t, release, "connection %d from one IP must be admitted", i+1)
		flooder = append(flooder, release)
	}
	for i := range 20 {
		require.Nil(
			t,
			reserve("192.0.2.1", 41000+i),
			"connection %d beyond the per-IP limit must be refused",
			perIP+i+1,
		)
	}

	// The flood does not consume another address's budget.
	txpump := make([]func(), 0, perIP)
	for i := range perIP {
		release := reserve("192.0.2.2", 42000+i)
		require.NotNil(t, release, "flood from one IP reduced admission for another")
		txpump = append(txpump, release)
	}

	// Fill the remainder of the total from distinct addresses, then a fresh
	// address is refused on the shared total.
	var others []func()
	for i := 0; manager.ntcCountForTest() < total; i++ {
		release := reserve(
			net.IPv4(198, 51, 100, byte(i/perIP+1)).String(),
			43000+i,
		)
		require.NotNil(t, release, "total budget not yet reached")
		others = append(others, release)
	}
	require.Equal(t, total, manager.ntcCountForTest())
	require.Nil(
		t,
		reserve("203.0.113.9", 44000),
		"the shared total of 100 must refuse a fresh address",
	)

	// Releasing restores admission, and a repeated release is harmless.
	flooder[0]()
	flooder[0]()
	require.Equal(t, total-1, manager.ntcCountForTest())
	again := reserve("203.0.113.9", 44001)
	require.NotNil(t, again, "a released slot must be reusable")

	for _, release := range slices.Concat(flooder, txpump, others, []func(){again}) {
		release()
	}
	require.Zero(t, manager.ntcCountForTest())
	manager.ntcAdmissionMutex.Lock()
	sources := len(manager.ntcIPConns)
	manager.ntcAdmissionMutex.Unlock()
	require.Zero(t, sources, "released connections leaked per-IP slots")
}

func (c *ConnectionManager) ntcCountForTest() int {
	c.ntcAdmissionMutex.Lock()
	defer c.ntcAdmissionMutex.Unlock()
	return c.ntcCount
}
