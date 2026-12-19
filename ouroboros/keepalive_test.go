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
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/peergov"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ouroboros "github.com/blinklabs-io/gouroboros"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	okeepalive "github.com/blinklabs-io/gouroboros/protocol/keepalive"
	ouroboros_mock "github.com/blinklabs-io/ouroboros-mock"
)

func TestKeepaliveClientResponsePublishesPeerActivity(t *testing.T) {
	t.Parallel()

	bus := event.NewEventBus(nil, nil)
	_, evtCh := bus.Subscribe(chainselection.PeerActivityEventType)
	o := newOuroboros(OuroborosConfig{EventBus: bus})
	connId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 6000},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 3001},
	)

	o.keepaliveClientResponse(connId, 42)

	select {
	case evt := <-evtCh:
		activityEvt, ok := evt.Data.(chainselection.PeerActivityEvent)
		require.True(t, ok, "expected PeerActivityEvent")
		assert.Equal(t, connId.String(), activityEvt.ConnectionId.String())
	default:
		t.Fatal("expected peer activity event")
	}
}

// keepaliveTimeoutFor builds an Ouroboros with the given KeepAliveTimeout and
// returns the pong-wait Timeout that its keepaliveConnOpts produce, resolved
// through gouroboros' NewConfig (which starts from the 10s default).
func keepaliveTimeoutFor(cfgTimeout time.Duration) time.Duration {
	o := newOuroboros(OuroborosConfig{KeepAliveTimeout: cfgTimeout})
	return okeepalive.NewConfig(o.keepaliveConnOpts()...).Timeout
}

func TestKeepaliveConnOptsTimeout(t *testing.T) {
	t.Parallel()

	// Unset: gouroboros default (10s) is left in place.
	assert.Equal(
		t,
		time.Duration(okeepalive.DefaultKeepAliveTimeout)*time.Second,
		keepaliveTimeoutFor(0),
	)
	// Set below the spec maximum: applied verbatim.
	belowServerTimeout := okeepalive.ServerTimeout / 2
	assert.Equal(t, belowServerTimeout, keepaliveTimeoutFor(belowServerTimeout))
	// The Musashi value (spec maximum) is applied.
	assert.Equal(
		t,
		okeepalive.ServerTimeout,
		keepaliveTimeoutFor(okeepalive.ServerTimeout),
	)
	// Above the spec maximum: clamped down to it.
	assert.Equal(
		t,
		okeepalive.ServerTimeout,
		keepaliveTimeoutFor(okeepalive.ServerTimeout+30*time.Second),
	)
}

// TestClassifyKeepaliveTimeoutClose pins which close reasons count as a
// keep-alive pong timeout: only the client's Server-state transition timeout,
// bare or wrapped. Another protocol's timeout and the server's ping-wait
// timeout share the message shape and must not match.
func TestClassifyKeepaliveTimeoutClose(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil error", nil, false},
		{
			"keepalive timeout",
			errors.New(
				"keep-alive: timeout waiting on transition from protocol state Server",
			),
			true,
		},
		{
			"keepalive timeout wrapped as gouroboros forwards it",
			fmt.Errorf(
				"protocol error: %w",
				errors.New(
					"keep-alive: timeout waiting on transition from protocol state Server",
				),
			),
			true,
		},
		{
			// The server side waiting on the peer's next ping is not a
			// pong timeout.
			"keepalive server ping-wait timeout",
			errors.New(
				"keep-alive: timeout waiting on transition from protocol state Client",
			),
			false,
		},
		{
			"other protocol timeout",
			errors.New(
				"chain-sync: timeout waiting on transition from protocol state Idle",
			),
			false,
		},
		{
			"keepalive non-timeout error",
			errors.New(
				"keep-alive: unexpected cookie in response, expected 4 but received 5",
			),
			false,
		},
		{"unrelated error", errors.New("connection reset by peer"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, classifyKeepaliveTimeoutClose(tc.err))
		})
	}
}

// TestHandleConnClosedEventRecordsKeepaliveTimeoutOutcome checks that
// HandleConnClosedEvent increments dingo_keepalive_timeout_total only when
// the connection's close reason is a keep-alive timeout, and leaves it
// unchanged for an unrelated close reason -- the counter must distinguish
// outcomes, not just count every connection close.
func TestHandleConnClosedEventRecordsKeepaliveTimeoutOutcome(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	o := newOuroboros(OuroborosConfig{PromRegistry: reg})
	connId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 6000},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 3001},
	)

	o.HandleConnClosedEvent(event.Event{
		Type: connmanager.ConnectionClosedEventType,
		Data: connmanager.ConnectionClosedEvent{
			ConnectionId: connId,
			Error:        errors.New("blockfetch: connection reset by peer"),
		},
	})
	assert.Equal(
		t,
		float64(0),
		testutil.ToFloat64(o.protocolMetrics.keepaliveTimeouts),
		"an unrelated close reason must not count as a keep-alive timeout",
	)

	o.HandleConnClosedEvent(event.Event{
		Type: connmanager.ConnectionClosedEventType,
		Data: connmanager.ConnectionClosedEvent{
			ConnectionId: connId,
			Error: errors.New(
				"keep-alive: timeout waiting on transition from protocol state Server",
			),
		},
	})
	assert.Equal(
		t,
		float64(1),
		testutil.ToFloat64(o.protocolMetrics.keepaliveTimeouts),
		"a keep-alive timeout close must be counted",
	)
}

// TestHandleConnClosedEventCountsRealKeepaliveTimeout drives a real
// gouroboros connection against a peer that completes the NtN handshake and
// then never answers the first keep-alive ping, and feeds the error the
// connection actually reports into HandleConnClosedEvent. gouroboros wraps
// every mini-protocol error it forwards ("protocol error: %w" in
// connection.go), so a classifier written against the bare protocol.go
// message shape never matches in production; this pins the shape
// connmanager really hands to ConnectionClosedEvent.
func TestHandleConnClosedEventCountsRealKeepaliveTimeout(t *testing.T) {
	t.Parallel()

	mockConn := ouroboros_mock.NewConnection(
		ouroboros_mock.ProtocolRoleClient,
		[]ouroboros_mock.ConversationEntry{
			ouroboros_mock.ConversationEntryHandshakeRequestGeneric,
			ouroboros_mock.ConversationEntryHandshakeNtNResponse,
			ouroboros_mock.ConversationEntryKeepAliveRequest,
			// No response: the client's pong wait must time out.
		},
	)
	kaCfg := okeepalive.NewConfig(
		okeepalive.WithCookie(ouroboros_mock.MockKeepAliveCookie),
		okeepalive.WithPeriod(time.Minute),
		okeepalive.WithTimeout(200*time.Millisecond),
	)
	oConn, err := ouroboros.New(
		ouroboros.WithConnection(mockConn),
		ouroboros.WithNetworkMagic(ouroboros_mock.MockNetworkMagic),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithKeepAlive(true),
		ouroboros.WithKeepAliveConfig(kaCfg),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = oConn.Close(context.Background()) })

	var closeErr error
	select {
	case closeErr = <-oConn.ErrorChan():
	case <-time.After(5 * time.Second):
		t.Fatal("keep-alive pong timeout was never reported")
	}
	require.Error(t, closeErr)
	require.True(
		t,
		classifyKeepaliveTimeoutClose(closeErr),
		"real keep-alive pong timeout not classified: %q",
		closeErr.Error(),
	)

	reg := prometheus.NewRegistry()
	o := newOuroboros(OuroborosConfig{PromRegistry: reg})
	o.HandleConnClosedEvent(event.Event{
		Type: connmanager.ConnectionClosedEventType,
		Data: connmanager.ConnectionClosedEvent{
			ConnectionId: oConn.Id(),
			Error:        closeErr,
		},
	})
	assert.Equal(
		t,
		float64(1),
		testutil.ToFloat64(o.protocolMetrics.keepaliveTimeouts),
	)
}

func servedTestConnId(port int) ouroboros.ConnectionId {
	return gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("192.0.2.7"), Port: port},
	)
}

func newServedActivityTestGovernor(
	t *testing.T,
	ids ...ouroboros.ConnectionId,
) *peergov.PeerGovernor {
	t.Helper()
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	manager := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, manager.Stop(ctx))
	})
	governor := peergov.NewPeerGovernor(peergov.PeerGovernorConfig{
		EventBus: bus, ConnManager: manager,
	})
	require.NoError(t, governor.Start(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, governor.Stop(ctx))
	})
	for _, id := range ids {
		conn := newLeiosFetchConversationWithAddrs(t, id.LocalAddr, id.RemoteAddr)
		require.True(t, manager.AddConnection(conn, true, id.RemoteAddr.String()))
		bus.Publish(
			connmanager.InboundConnectionEventType,
			event.NewEvent(connmanager.InboundConnectionEventType, connmanager.InboundConnectionEvent{
				ConnectionId: conn.Id(), LocalAddr: id.LocalAddr, RemoteAddr: id.RemoteAddr,
			}),
		)
	}
	require.Eventually(t, func() bool {
		peers := governor.GetPeers()
		if len(peers) != len(ids) {
			return false
		}
		for _, peer := range peers {
			if peer.Connection == nil {
				return false
			}
		}
		return true
	}, time.Second, time.Millisecond, "peer governor did not register the connections")
	return governor
}

func servedActivityAt(t *testing.T, o *Ouroboros, id ouroboros.ConnectionId) time.Time {
	t.Helper()
	for _, peer := range o.peerGov.GetPeers() {
		if peer.Connection != nil && peer.Connection.Id == id {
			return peer.LastServedActivity
		}
	}
	t.Fatalf("peer governor no longer tracks %s", id.String())
	return time.Time{}
}

func TestRecordServedActivityIsThrottledPerConnection(t *testing.T) {
	t.Parallel()
	a, b := servedTestConnId(40001), servedTestConnId(40002)
	o := &Ouroboros{peerGov: newServedActivityTestGovernor(t, a, b)}
	synctest.Test(t, func(t *testing.T) {
		o.recordServedActivity(a)
		first := servedActivityAt(t, o, a)
		require.Equal(t, time.Now(), first)
		time.Sleep(time.Millisecond)
		for range 1000 {
			o.recordServedActivity(a)
		}
		assert.Equal(t, first, servedActivityAt(t, o, a),
			"a burst on one connection reports once")
		o.recordServedActivity(b)
		assert.Equal(t, time.Now(), servedActivityAt(t, o, b),
			"a different connection reports independently")
		o.forgetServedActivity(a)
		o.recordServedActivity(a)
		assert.Equal(t, time.Now(), servedActivityAt(t, o, a),
			"closing a connection clears its throttle state")
	})
}

func TestKeepaliveServerPingRecordsServedActivity(t *testing.T) {
	t.Parallel()
	id := servedTestConnId(40003)
	o := &Ouroboros{peerGov: newServedActivityTestGovernor(t, id)}
	cfg := okeepalive.NewConfig(o.keepaliveConnOpts()...)
	require.NotNil(t, cfg.OnKeepAliveReceived)
	require.True(t, servedActivityAt(t, o, id).IsZero())
	cfg.OnKeepAliveReceived(id, 1)
	assert.False(t, servedActivityAt(t, o, id).IsZero())
}

func TestRecordServedActivitySkipsNonTCPConnections(t *testing.T) {
	t.Parallel()
	unixConn := gouroboros_connection.NewConnectionId(
		&net.UnixAddr{Name: "/run/dingo.socket", Net: "unix"},
		&net.UnixAddr{Name: "192.0.2.7:40000", Net: "unix"},
	)
	o := &Ouroboros{peerGov: newServedActivityTestGovernor(t, unixConn)}
	for range 100 {
		o.recordServedActivity(unixConn)
	}
	assert.True(t, servedActivityAt(t, o, unixConn).IsZero(),
		"node-to-client unix connections are not reported to the governor")
}

func TestRecordServedActivityReportsAgainAfterInterval(t *testing.T) {
	t.Parallel()
	connId := servedTestConnId(40004)
	o := &Ouroboros{peerGov: newServedActivityTestGovernor(t, connId)}
	synctest.Test(t, func(t *testing.T) {
		o.recordServedActivity(connId)
		first := servedActivityAt(t, o, connId)
		require.Equal(t, time.Now(), first)
		time.Sleep(servedActivityReportInterval - time.Nanosecond)
		o.recordServedActivity(connId)
		require.Equal(t, first, servedActivityAt(t, o, connId),
			"a second call inside the interval is throttled")
		time.Sleep(time.Nanosecond)
		o.recordServedActivity(connId)
		require.Equal(t, time.Now(), servedActivityAt(t, o, connId),
			"the throttle must re-arm once the interval has passed")
	})
}
