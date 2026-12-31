// Copyright 2025 Blink Labs Software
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
	"log/slog"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	oprotocol "github.com/blinklabs-io/gouroboros/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// ConnectionManagerConnClosedFunc is a function that takes a connection ID,
// whether the closed connection was node-to-client (local), and an optional
// error. Unlike ConnectionClosedEventType, it fires for every closed
// connection regardless of isNtC — see the call site below for why the
// broad EventBus event stays NtN-only.
type ConnectionManagerConnClosedFunc func(ouroboros.ConnectionId, bool, error)

// ConnectionManagerConnClosedOwnerFunc receives the closed connection itself,
// preserving ownership when a connection ID is reused by a replacement.
type ConnectionManagerConnClosedOwnerFunc func(*ouroboros.Connection, bool, error)

// ConnectionManagerConnTeardownFunc releases the per-connection state of a
// node-to-node connection that has left the manager, either closed or
// evicted by a replacement with the same ConnectionId. The manager calls it
// synchronously and registers no other connection with that ConnectionId
// until it returns, so state keyed by ConnectionId that it removes can only
// belong to the departing connection. It must not wait for a connection with
// the same ConnectionId to be registered.
type ConnectionManagerConnTeardownFunc func(ConnectionClosedEvent)

const (
	// metricNamePrefix is the common prefix for all connection manager metrics
	metricNamePrefix = "cardano_node_metrics_connectionManager_"

	// DefaultMaxInboundConnections is the default maximum number of
	// simultaneous inbound connections accepted by the connection manager.
	// This prevents resource exhaustion from malicious or accidental
	// connection floods.
	DefaultMaxInboundConnections = 100
)

type connectionInfo struct {
	conn             *ouroboros.Connection
	ntcBufferTracker *ntcBufferTracker
	onClose          func()
	peerAddr         string
	isInbound        bool
	isNtC            bool // true for node-to-client (local) connections
	trustedLocal     bool
	ipKey            string // rate-limit key (IP or /64 prefix for IPv6)
	// done is closed by the connection's watcher once it has consumed the
	// connection's error, so protocol handlers learn of teardown without
	// receiving from the one-shot error channel themselves.
	done     chan struct{}
	closeErr error
	// Protected by connectionsMutex and scoped to this connection owner.
	localCloseReason string
	// registeredSeq tells this connection apart from earlier holders of its
	// ConnectionId: an event sequenced before it was made against one of them.
	registeredSeq uint64
}

type ConnectionManager struct {
	connections map[ouroboros.ConnectionId]*connectionInfo
	// closeBarriers holds, per ConnectionId, a channel closed once the
	// connection that last left under that id has finished its close
	// callbacks. Registration waits on it, so a replacement reusing the id
	// cannot acquire state that those callbacks are still removing. Guarded
	// by connectionsMutex.
	closeBarriers    map[ouroboros.ConnectionId]chan struct{}
	inboundCount     int // active inbound N2N connections; maintained under connectionsMutex
	inboundReserved  int // slots reserved by tryReserveInboundSlot but not yet added
	inboundPeerAddrs map[string]int
	peerConnectivity map[string]peerConnectionSummary
	metrics          *connectionManagerMetrics
	listeners        []net.Listener
	pendingConns     map[net.Conn]struct{}
	config           ConnectionManagerConfig
	// acceptBackoffSleep waits out an accept-retry delay and reports whether
	// the wait completed; false means the context ended it.
	acceptBackoffSleep func(context.Context, time.Duration) bool
	// startMuxer lets a registered connection's muxer dispatch protocol
	// messages. Protocol callbacks look their connection up in the manager,
	// so this must not run before the connection is registered.
	startMuxer func(*ouroboros.Connection)
	// connectionWatcherExited, when set, runs once a connection's close
	// watcher has handled the close, after the close event and callbacks that
	// watcher itself handles, and before the watcher waits for the
	// connection's mini-protocol callbacks to return. Eviction callbacks run
	// on the goroutine that replaces a connection and are not ordered against
	// this hook.
	connectionWatcherExited func(*ouroboros.Connection)
	// resolveDeferredOnce guards the one-time evaluation of
	// ListenersProvider/OutboundConnOptsProvider. Using sync.Once also
	// supplies the happens-before edge that lets the resolved slices be read
	// from the listener and outbound-dial paths without further locking.
	resolveDeferredOnce          sync.Once
	listenerConfigs              []ListenerConfig
	outboundConnOptsCfgs         []ouroboros.ConnectionOptionFunc
	connectionsMutex             sync.Mutex
	listenersMutex               sync.Mutex
	closing                      bool
	goroutineWg                  sync.WaitGroup // tracks spawned goroutines for clean shutdown
	ipConns                      map[string]int // IP key -> active connection count
	ipConnsMutex                 sync.Mutex
	outboundCount                int
	fullDuplexCount              int
	unidirectional               int
	duplexPeers                  int
	prunableConns                int
	trackedConnCount             int
	ntcAdmissionMutex            sync.Mutex
	ntcCount                     int
	trustedLocalNtCCount         int
	ntcIPConns                   map[string]int
	trustedNtCActivityMutex      sync.Mutex
	trustedNtCActivities         map[ouroboros.ConnectionId]*trustedNtCActivity
	trustedNtCActivityOwners     map[ouroboros.ConnectionId]*ouroboros.Connection
	trustedNtCClosedActivities   map[ouroboros.ConnectionId]*ouroboros.Connection
	ntcTrustedLocalBufferedBytes atomic.Int64
	ntcRemoteBufferedBytes       atomic.Int64
}

// DefaultMaxConnectionsPerIP is the default maximum number of concurrent
// connections allowed from a single IP address (or /64 prefix for IPv6).
const DefaultMaxConnectionsPerIP = 5

type ConnectionManagerConfig struct {
	PromRegistry        prometheus.Registerer
	Logger              *slog.Logger
	EventBus            *event.EventBus
	ConnClosedFunc      ConnectionManagerConnClosedFunc
	ConnClosedOwnerFunc ConnectionManagerConnClosedOwnerFunc
	ConnTeardownFunc    ConnectionManagerConnTeardownFunc
	Listeners           []ListenerConfig
	OutboundConnOpts    []ouroboros.ConnectionOptionFunc
	// ListenersProvider and OutboundConnOptsProvider supply the two fields
	// above lazily, on first use rather than at construction. They take
	// precedence over the plain fields and are each invoked exactly once.
	//
	// They exist so a component that needs a ConnectionManager in order to
	// produce its listener configs can still be constructed after it. The
	// node uses this for ouroboros.Ouroboros, whose ConfigureListeners and
	// OutboundConnOpts install protocol handlers bound to a fully-built
	// instance: with these providers the ConnectionManager can be built
	// first and the handlers resolved at Start, which is what lets Ouroboros
	// take every dependency in its constructor.
	ListenersProvider        func() []ListenerConfig
	OutboundConnOptsProvider func() []ouroboros.ConnectionOptionFunc
	// OutboundConnRetryOpts supplies one alternative handshake option set.
	// The first failed socket is closed before retrying; registration still
	// precedes all mini-protocol callbacks.
	OutboundConnRetryOpts func(error) []ouroboros.ConnectionOptionFunc
	OutboundSourcePort    uint
	// OutboundDialer overrides TCP dialing for controlled tests.
	OutboundDialer  func(context.Context, string) (net.Conn, error)
	MaxInboundConns int // 0 means use DefaultMaxInboundConnections
	// MaxConnectionsPerIP limits the number of concurrent inbound
	// connections from the same IP address. IPv6 addresses are grouped
	// by /64 prefix. A value of 0 means use DefaultMaxConnectionsPerIP.
	// Connections from IsLocalRootAddr addresses are exempt.
	MaxConnectionsPerIP int
	// IsLocalRootAddr reports whether a remote address belongs to a
	// configured local root. Inbound node-to-node connections from such an
	// address are exempt from MaxConnectionsPerIP, because several local
	// roots can share one NAT address or IPv6 /64. They still count against
	// MaxInboundConns. Nil exempts nothing.
	IsLocalRootAddr func(net.Addr) bool
	// MaxNtCConns, MaxNtCConnectionsPerIP and MaxTrustedLocalNtCConns are
	// optional node-to-client connection caps. Zero means unlimited.
	MaxNtCConns             int
	MaxNtCConnectionsPerIP  int
	MaxTrustedLocalNtCConns int
	// TrustedNtCIdleTimeout bounds idle time and stalled mux segment
	// transfers on trusted local NtC connections, and reclaims the admission
	// slot of a client that goes quiet. Active protocol callbacks suspend the
	// deadline so supported long-running requests remain unbounded. Zero
	// means no limit, which matches the reference node and CIP-0137: neither
	// defines an idle limit on the local protocols, and a client waiting on a
	// blocking notification request is expected to stay quiet.
	TrustedNtCIdleTimeout time.Duration
}

type connectionManagerMetrics struct {
	incomingConns                prometheus.Gauge
	outgoingConns                prometheus.Gauge
	unidirectionalConns          prometheus.Gauge
	duplexConns                  prometheus.Gauge
	fullDuplexConns              prometheus.Gauge
	prunableConns                prometheus.Gauge
	ntcRejectedConns             *prometheus.CounterVec
	ntcConnections               *prometheus.GaugeVec
	ntcTrustedLocalBufferedBytes prometheus.GaugeFunc
	ntcRemoteBufferedBytes       prometheus.GaugeFunc
}

type peerConnectionSummary struct {
	inboundCount int
	// duplexInbound counts the inbound connections that negotiated full
	// duplex, each of which is a duplex peer on its own.
	duplexInbound int
	hasOutbound   bool
}

func (s peerConnectionSummary) hasInbound() bool {
	return s.inboundCount > 0
}

func (s peerConnectionSummary) withInbound(
	duplex bool,
) peerConnectionSummary {
	s.inboundCount++
	if duplex {
		s.duplexInbound++
	}
	return s
}

func (s peerConnectionSummary) withOutbound() peerConnectionSummary {
	s.hasOutbound = true
	return s
}

func (s peerConnectionSummary) withoutInbound(
	duplex bool,
) peerConnectionSummary {
	if s.inboundCount > 0 {
		s.inboundCount--
	}
	if duplex && s.duplexInbound > 0 {
		s.duplexInbound--
	}
	return s
}

func (s peerConnectionSummary) withoutOutbound() peerConnectionSummary {
	s.hasOutbound = false
	return s
}

func (s peerConnectionSummary) empty() bool {
	return s.inboundCount == 0 && !s.hasOutbound
}

func NewConnectionManager(cfg ConnectionManagerConfig) *ConnectionManager {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	cfg.Logger = cfg.Logger.With("component", "connmanager")
	if cfg.MaxInboundConns <= 0 {
		cfg.MaxInboundConns = DefaultMaxInboundConnections
	}
	if cfg.MaxConnectionsPerIP <= 0 {
		cfg.MaxConnectionsPerIP = DefaultMaxConnectionsPerIP
	}
	c := &ConnectionManager{
		config:             cfg,
		acceptBackoffSleep: sleepContext,
		startMuxer:         startConnectionMuxer,
		connections: make(
			map[ouroboros.ConnectionId]*connectionInfo,
		),
		closeBarriers:    make(map[ouroboros.ConnectionId]chan struct{}),
		inboundPeerAddrs: make(map[string]int),
		peerConnectivity: make(map[string]peerConnectionSummary),
		pendingConns:     make(map[net.Conn]struct{}),
		ipConns:          make(map[string]int),
		ntcIPConns:       make(map[string]int),
		trustedNtCActivities: make(
			map[ouroboros.ConnectionId]*trustedNtCActivity,
		),
		trustedNtCActivityOwners: make(
			map[ouroboros.ConnectionId]*ouroboros.Connection,
		),
		trustedNtCClosedActivities: make(
			map[ouroboros.ConnectionId]*ouroboros.Connection,
		),
	}
	if cfg.PromRegistry != nil {
		c.initMetrics()
	}
	return c
}

// inboundCountLocked returns the current number of inbound N2N connections.
// The caller must hold connectionsMutex.
func (c *ConnectionManager) inboundCountLocked() int {
	return c.inboundCount
}

// InboundCount returns the current number of inbound connections.
func (c *ConnectionManager) InboundCount() int {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	return c.inboundCountLocked()
}

// tryReserveInboundSlot atomically checks whether an inbound connection
// can be accepted and, if so, reserves a slot. This prevents a TOCTOU race
// where multiple concurrent Accept calls could all pass the limit check
// before any of them calls AddConnection.
// Returns true if the slot was reserved, false if the limit has been reached.
// The caller must call releaseInboundSlot when the reservation is no longer
// needed (i.e. if connection setup fails before AddConnection is called).
func (c *ConnectionManager) tryReserveInboundSlot() bool {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	if c.inboundCountLocked()+c.inboundReserved >= c.config.MaxInboundConns {
		return false
	}
	c.inboundReserved++
	return true
}

// releaseInboundSlot releases a previously reserved inbound slot.
// This must be called if the connection setup fails after a successful
// tryReserveInboundSlot call and before AddConnection is called.
func (c *ConnectionManager) releaseInboundSlot() {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	c.inboundReserved--
}

func (c *ConnectionManager) initMetrics() {
	promautoFactory := promauto.With(c.config.PromRegistry)
	c.metrics = &connectionManagerMetrics{}
	c.metrics.ntcRejectedConns = promautoFactory.NewCounterVec(
		prometheus.CounterOpts{
			Name: metricNamePrefix + "ntcRejectedConns_total",
			Help: "number of node-to-client connections rejected by admission limits",
		},
		[]string{"reason"},
	)
	c.metrics.ntcConnections = promautoFactory.NewGaugeVec(prometheus.GaugeOpts{
		Name: metricNamePrefix + "ntcConnections",
		Help: "number of admitted node-to-client connections by listener trust class",
	}, []string{"trusted_local"})
	c.metrics.ntcTrustedLocalBufferedBytes = promautoFactory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: metricNamePrefix + "ntcTrustedLocalBufferedBytes",
			Help: "bytes reserved by incomplete message reassembly on trusted local node-to-client connections",
		},
		func() float64 { return c.ntcBufferedBytes(true) },
	)
	c.metrics.ntcRemoteBufferedBytes = promautoFactory.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: metricNamePrefix + "ntcRemoteBufferedBytes",
			Help: "bytes reserved by incomplete message reassembly on remote node-to-client connections",
		},
		func() float64 { return c.ntcBufferedBytes(false) },
	)
	c.metrics.incomingConns = promautoFactory.NewGauge(prometheus.GaugeOpts{
		Name: metricNamePrefix + "incomingConns",
		Help: "number of incoming connections",
	})
	c.metrics.outgoingConns = promautoFactory.NewGauge(prometheus.GaugeOpts{
		Name: metricNamePrefix + "outgoingConns",
		Help: "number of outgoing connections",
	})
	c.metrics.unidirectionalConns = promautoFactory.NewGauge(
		prometheus.GaugeOpts{
			Name: metricNamePrefix + "unidirectionalConns",
			Help: "number of peers with unidirectional connections",
		},
	)
	c.metrics.duplexConns = promautoFactory.NewGauge(prometheus.GaugeOpts{
		Name: metricNamePrefix + "duplexConns",
		Help: "number of peers with duplex connections",
	})
	c.metrics.fullDuplexConns = promautoFactory.NewGauge(prometheus.GaugeOpts{
		Name: metricNamePrefix + "fullDuplexConns",
		Help: "number of full-duplex connections",
	})
	c.metrics.prunableConns = promautoFactory.NewGauge(prometheus.GaugeOpts{
		Name: metricNamePrefix + "prunableConns",
		Help: "number of prunable connections",
	})
}

func (c *ConnectionManager) updateConnectionMetrics() {
	if c == nil {
		return
	}
	if c.metrics == nil {
		return
	}
	c.connectionsMutex.Lock()
	if c.trackedConnCount != len(c.connections) {
		c.rebuildConnectionMetricsLocked()
	}
	incomingCount := c.inboundCount
	outgoingCount := c.outboundCount
	fullDuplexCount := c.fullDuplexCount
	unidirectionalCount := c.unidirectional
	duplexCount := c.duplexPeers
	prunableCount := c.prunableConns
	c.connectionsMutex.Unlock()

	if c.metrics.incomingConns != nil {
		c.metrics.incomingConns.Set(float64(incomingCount))
	}
	if c.metrics.outgoingConns != nil {
		c.metrics.outgoingConns.Set(float64(outgoingCount))
	}
	if c.metrics.unidirectionalConns != nil {
		c.metrics.unidirectionalConns.Set(float64(unidirectionalCount))
	}
	if c.metrics.duplexConns != nil {
		c.metrics.duplexConns.Set(float64(duplexCount))
	}
	if c.metrics.fullDuplexConns != nil {
		c.metrics.fullDuplexConns.Set(float64(fullDuplexCount))
	}
	if c.metrics.prunableConns != nil {
		c.metrics.prunableConns.Set(float64(prunableCount))
	}
}

func connectionSummaryTotals(summary peerConnectionSummary) (int, int, int) {
	duplexCount := 0
	unidirectionalCount := 0
	prunableCount := 0
	if summary.duplexInbound > 0 ||
		(summary.hasInbound() && summary.hasOutbound) {
		duplexCount = 1
	} else if summary.hasInbound() || summary.hasOutbound {
		unidirectionalCount = 1
	}
	if !summary.hasOutbound {
		prunableCount = summary.inboundCount
	}
	return duplexCount, unidirectionalCount, prunableCount
}

// hasFullDuplex reports whether an NtN connection, inbound or outbound,
// negotiated InitiatorAndResponder mode.
func (c *ConnectionManager) hasFullDuplex(info *connectionInfo) bool {
	if info == nil || info.isNtC || info.conn == nil {
		return false
	}
	return connectionIsDuplex(info.conn)
}

// connectionIsDuplex reports whether a connection negotiated
// InitiatorAndResponder (full-duplex) mode. Returns false when the
// handshake has not completed yet or the connection is nil, so it is
// safe to call at any time after ouroboros.NewConnection returns.
func connectionIsDuplex(conn *ouroboros.Connection) bool {
	if conn == nil {
		return false
	}
	_, versionData := conn.ProtocolVersion()
	if versionData == nil {
		return false
	}
	return versionData.DiffusionMode() ==
		oprotocol.DiffusionModeInitiatorAndResponder
}

func (c *ConnectionManager) tracksInboundPeerAddresses() bool {
	return c != nil && c.config.OutboundSourcePort != 0
}

func (c *ConnectionManager) updatePeerConnectivityLocked(
	peerAddr string,
	isInbound bool,
	duplex bool,
	add bool,
) {
	if peerAddr == "" {
		return
	}
	peerKey := NormalizePeerAddr(peerAddr)
	before := c.peerConnectivity[peerKey]
	after := before
	if add {
		if isInbound {
			after = after.withInbound(duplex)
		} else {
			after = after.withOutbound()
		}
	} else if isInbound {
		after = after.withoutInbound(duplex)
	} else {
		after = after.withoutOutbound()
	}
	beforeDuplex, beforeUnidirectional, beforePrunable := connectionSummaryTotals(
		before,
	)
	afterDuplex, afterUnidirectional, afterPrunable := connectionSummaryTotals(
		after,
	)
	c.duplexPeers += afterDuplex - beforeDuplex
	c.unidirectional += afterUnidirectional - beforeUnidirectional
	c.prunableConns += afterPrunable - beforePrunable
	if after.empty() {
		delete(c.peerConnectivity, peerKey)
		return
	}
	c.peerConnectivity[peerKey] = after
}

func (c *ConnectionManager) updateConnectionMetricsLocked(
	info *connectionInfo,
	add bool,
) {
	if info == nil || info.isNtC {
		c.trackedConnCount = len(c.connections)
		return
	}
	if add {
		if info.isInbound {
			c.inboundCount++
		} else {
			c.outboundCount++
		}
		duplex := c.hasFullDuplex(info)
		if duplex {
			c.fullDuplexCount++
		}
		c.updatePeerConnectivityLocked(
			info.peerAddr,
			info.isInbound,
			duplex,
			true,
		)
	} else {
		if info.isInbound {
			c.inboundCount--
		} else {
			c.outboundCount--
		}
		duplex := c.hasFullDuplex(info)
		if duplex {
			c.fullDuplexCount--
		}
		c.updatePeerConnectivityLocked(info.peerAddr, info.isInbound, duplex, false)
	}
	c.trackedConnCount = len(c.connections)
}

func (c *ConnectionManager) rebuildConnectionMetricsLocked() {
	c.inboundCount = 0
	c.outboundCount = 0
	c.fullDuplexCount = 0
	c.unidirectional = 0
	c.duplexPeers = 0
	c.prunableConns = 0
	clear(c.peerConnectivity)
	for _, info := range c.connections {
		if info == nil || info.isNtC {
			continue
		}
		if info.isInbound {
			c.inboundCount++
		} else {
			c.outboundCount++
		}
		duplex := c.hasFullDuplex(info)
		if duplex {
			c.fullDuplexCount++
		}
		c.updatePeerConnectivityLocked(
			info.peerAddr,
			info.isInbound,
			duplex,
			true,
		)
	}
	c.trackedConnCount = len(c.connections)
}

// resolveDeferredConfig evaluates the lazy listener/outbound providers once.
// Every read of the resolved values goes through the accessors below, so a
// provider is invoked on first use whether that is Start, an outbound dial, or
// ResolvedListeners.
func (c *ConnectionManager) resolveDeferredConfig() {
	c.resolveDeferredOnce.Do(func() {
		c.listenerConfigs = c.config.Listeners
		if c.config.ListenersProvider != nil {
			c.listenerConfigs = c.config.ListenersProvider()
		}
		c.outboundConnOptsCfgs = c.config.OutboundConnOpts
		if c.config.OutboundConnOptsProvider != nil {
			c.outboundConnOptsCfgs = c.config.OutboundConnOptsProvider()
		}
	})
}

// listenerConfigList returns the resolved listener configs.
func (c *ConnectionManager) listenerConfigList() []ListenerConfig {
	c.resolveDeferredConfig()
	return c.listenerConfigs
}

// outboundConnOptList returns the resolved outbound connection options.
func (c *ConnectionManager) outboundConnOptList() []ouroboros.ConnectionOptionFunc {
	c.resolveDeferredConfig()
	return c.outboundConnOptsCfgs
}

func (c *ConnectionManager) Start(ctx context.Context) error {
	if err := c.startListeners(ctx); err != nil {
		return err
	}
	return nil
}

func (c *ConnectionManager) Stop(ctx context.Context) error {
	var err error

	c.config.Logger.Debug("stopping connection manager")

	// Mark closing to suppress accept-loop noise
	c.listenersMutex.Lock()
	c.closing = true
	c.listenersMutex.Unlock()

	// Stop accepting new connections (this causes listener goroutines to exit)
	c.stopListeners()

	// Close all existing connections gracefully
	// This triggers error watchers to receive from ErrorChan and exit
	c.connectionsMutex.Lock()
	conns := make([]*ouroboros.Connection, 0, len(c.connections))
	for _, info := range c.connections {
		conns = append(conns, info.conn)
	}
	c.connectionsMutex.Unlock()

	// Close connections with timeout awareness
	closeDone := make(chan error, 1)
	go func() {
		var closeErr error
		for _, conn := range conns {
			if conn != nil {
				if err := CloseOuroborosConn(ctx, conn); err != nil {
					closeErr = errors.Join(closeErr, err)
				}
			}
		}
		closeDone <- closeErr
	}()

	select {
	case closeErr := <-closeDone:
		if closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		// All connections closed
	case <-ctx.Done():
		c.config.Logger.Warn(
			"shutdown timeout exceeded, some connections may not have closed cleanly",
		)
		err = errors.Join(err, ctx.Err())
		// Return early - don't wait for goroutines if we've already timed out
		c.config.Logger.Debug("connection manager stopped with timeout")
		return err
	}

	// Wait for all goroutines (listeners and error watchers) to exit
	goroutineDone := make(chan struct{})
	go func() {
		c.goroutineWg.Wait()
		close(goroutineDone)
	}()

	select {
	case <-goroutineDone:
		c.config.Logger.Debug("all goroutines stopped cleanly")
	case <-ctx.Done():
		c.config.Logger.Warn(
			"shutdown timeout while waiting for goroutines",
		)
		err = errors.Join(err, ctx.Err())
	}

	c.config.Logger.Debug("connection manager stopped")
	return err
}

func (c *ConnectionManager) stopListeners() {
	c.listenersMutex.Lock()
	listeners := make([]net.Listener, 0, len(c.listeners))
	for _, listener := range c.listeners {
		if listener != nil {
			listeners = append(listeners, listener)
		}
	}
	c.listeners = nil
	pendingConns := make([]net.Conn, 0, len(c.pendingConns))
	for conn := range c.pendingConns {
		pendingConns = append(pendingConns, conn)
	}
	clear(c.pendingConns)
	c.listenersMutex.Unlock()

	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			c.config.Logger.Warn(
				"error closing listener",
				"error", err,
			)
		}
	}
	for _, conn := range pendingConns {
		closeConnAndLog(
			c.config.Logger,
			conn,
			"error closing pending inbound connection",
		)
	}
}

// ResolvedListeners returns c's listener configs with Listener cleared and
// ListenNetwork/ListenAddress set to the concrete address each one is
// actually bound to. Must be called after a successful Start.
//
// This is what makes a caller-supplied net.Listener (e.g. a test harness
// binding an OS-assigned loopback port up front, to hand a peer its exact
// address with no discovery race) safe to carry across a live
// Restore/Truncate's quiesce-then-reinit cycle: Stop closes every
// listener it owns unconditionally, including one it didn't create, so
// the original object can never be reused once closed. But the concrete
// network+address it resolved to is stable and can be redialed to
// produce a fresh listener -- the same thing that already happens
// naturally for an address-configured (Listener == nil) entry, since
// startListener only ever binds fresh when Listener is nil. Without this,
// a caller-supplied listener stayed non-nil in the node's stored config
// forever, so every reinit kept trying to reuse the exact same
// now-permanently-closed object, and the accept loop launched on it
// exited immediately on net.ErrClosed with the reinit still reporting
// success -- silently leaving that listener deaf to new inbound
// connections until the whole process restarted.
func (c *ConnectionManager) ResolvedListeners() []ListenerConfig {
	// Resolve before taking the lock. The provider is caller-supplied and may
	// reach back into components that touch this ConnectionManager, so running
	// it under listenersMutex would risk a re-entrant deadlock.
	listenerCfgs := c.listenerConfigList()
	c.listenersMutex.Lock()
	defer c.listenersMutex.Unlock()
	resolved := make([]ListenerConfig, len(listenerCfgs))
	for i, cfg := range listenerCfgs {
		// Only rewrite an entry that came in with a caller-supplied
		// Listener -- an already address-configured entry (Listener nil)
		// already rebinds correctly on its own via ListenNetwork/
		// ListenAddress and needs no help.
		if cfg.Listener != nil && i < len(c.listeners) &&
			c.listeners[i] != nil {
			addr := c.listeners[i].Addr()
			cfg.Listener = nil
			cfg.ListenAddress = addr.String()
			// Preserve a "unix" ListenNetwork instead of deriving it from
			// addr.Network(): "unix" doubles as the cross-platform
			// sentinel startListener uses to dispatch to
			// createPipeListener on Windows for a caller-supplied
			// named-pipe listener. That listener's underlying
			// winio.PipeAddr.Network() reports "pipe", not "unix" -- so
			// naively overwriting ListenNetwork here would corrupt the
			// sentinel, and the next reinit's
			// `runtime.GOOS == "windows" && l.ListenNetwork == "unix"`
			// check would fail, falling through to a plain net.Listen
			// with network "pipe", which is not a network Go's net
			// package knows how to dial/listen and would fail the
			// rebind. On real unix-domain sockets (any platform),
			// addr.Network() already reports "unix", so preserving it
			// here is a no-op.
			if cfg.ListenNetwork != "unix" {
				cfg.ListenNetwork = addr.Network()
			}
			// The rebind happens moments after this exact address's
			// previous listener was closed; SO_REUSEADDR maximizes the
			// chance that succeeds immediately rather than racing the
			// OS's own socket-teardown bookkeeping.
			cfg.ReuseAddress = true
		}
		resolved[i] = cfg
	}
	return resolved
}

func (c *ConnectionManager) AddConnection(
	conn *ouroboros.Connection,
	isInbound bool,
	peerAddr string,
) bool {
	return c.addConnectionImpl(conn, isInbound, false, peerAddr, "", nil)
}

func (c *ConnectionManager) addReservedInboundConnection(
	conn *ouroboros.Connection,
	peerAddr string,
	ipKey string,
) bool {
	return c.addConnectionImplWithAdmission(
		conn,
		true,
		false,
		peerAddr,
		ipKey,
		nil,
		false,
		true,
	)
}

func (c *ConnectionManager) addConnectionImpl(
	conn *ouroboros.Connection,
	isInbound bool,
	isNtC bool,
	peerAddr string,
	ipKey string,
	onClose func(),
) bool {
	return c.addConnectionImplWithTrust(
		conn,
		isInbound,
		isNtC,
		peerAddr,
		ipKey,
		onClose,
		false,
	)
}

func (c *ConnectionManager) addConnectionImplWithTrust(
	conn *ouroboros.Connection,
	isInbound bool,
	isNtC bool,
	peerAddr string,
	ipKey string,
	onClose func(),
	trustedLocal bool,
) bool {
	return c.addConnectionImplWithAdmission(
		conn,
		isInbound,
		isNtC,
		peerAddr,
		ipKey,
		onClose,
		trustedLocal,
		false,
	)
}

func (c *ConnectionManager) addConnectionImplWithAdmission(
	conn *ouroboros.Connection,
	isInbound bool,
	isNtC bool,
	peerAddr string,
	ipKey string,
	onClose func(),
	trustedLocal bool,
	inboundSlotReserved bool,
) bool {
	// Check if shutting down before adding to WaitGroup to prevent panic
	// during Stop()'s Wait() call. Must hold the same lock used to set closing.
	c.listenersMutex.Lock()
	if c.closing {
		c.listenersMutex.Unlock()
		if inboundSlotReserved {
			c.releaseInboundSlot()
		}
		// Shutting down - release IP slot and close connection
		c.releaseIPSlot(ipKey)
		if conn != nil {
			closeConnAndLog(
				c.config.Logger,
				OuroborosCloser{Conn: conn},
				"error closing connection rejected during shutdown",
				"peer_addr", peerAddr,
			)
		}
		return false
	}
	c.goroutineWg.Add(1)
	c.listenersMutex.Unlock()

	if onClose != nil {
		onClose = sync.OnceFunc(onClose)
	}
	connId := conn.Id()
	c.connectionsMutex.Lock()
	for {
		barrier := c.closeBarriers[connId]
		if barrier == nil {
			break
		}
		c.connectionsMutex.Unlock()
		<-barrier
		c.listenersMutex.Lock()
		closing := c.closing
		c.listenersMutex.Unlock()
		if closing {
			if inboundSlotReserved {
				c.releaseInboundSlot()
			}
			c.releaseIPSlot(ipKey)
			closeConnAndLog(
				c.config.Logger,
				OuroborosCloser{Conn: conn},
				"error closing connection rejected during shutdown",
				"peer_addr", peerAddr,
			)
			c.goroutineWg.Done()
			return false
		}
		c.connectionsMutex.Lock()
	}

	// Detect ConnectionId collision. When both sides use listen-port
	// reuse (OutboundSourcePort), the inbound and outbound connections
	// produce identical ConnectionIds. Without dedup the inbound
	// silently overwrites the outbound, corrupting IsInboundConnection
	// and causing chainsync client callbacks to be dropped.
	if existing, ok := c.connections[connId]; ok && existing.conn != nil {
		switch {
		case !existing.isInbound && isInbound:
			// Existing outbound + new inbound: keep outbound.
			// Outbound connections carry the chainsync client (chain
			// truth source). Matches cardano-node dedup behavior.
			if inboundSlotReserved {
				c.inboundReserved--
			}
			c.connectionsMutex.Unlock()
			c.config.Logger.Warn(
				"closing inbound connection that collides with existing outbound",
				"peer_addr",
				peerAddr,
			)
			closeConnAndLog(
				c.config.Logger,
				OuroborosCloser{Conn: conn},
				"error closing colliding inbound connection",
				"peer_addr", peerAddr,
			)
			c.releaseIPSlot(ipKey)
			c.goroutineWg.Done()
			return false

		case existing.isInbound && !isInbound:
			// Existing inbound + new outbound: outbound wins.
			// Clean up inbound peer address tracking for the evicted
			// connection before replacing it.
			c.config.Logger.Info(
				"replacing inbound connection with outbound on ConnectionId collision",
				"peer_addr",
				peerAddr,
			)
			if existing.isInbound &&
				!existing.isNtC &&
				c.tracksInboundPeerAddresses() {
				if peerKey := NormalizePeerAddr(existing.peerAddr); peerKey != "" {
					c.inboundPeerAddrs[peerKey]--
					if c.inboundPeerAddrs[peerKey] <= 0 {
						delete(c.inboundPeerAddrs, peerKey)
					}
				}
			}
			c.updateConnectionMetricsLocked(existing, false)
			existingConn := existing.conn
			existingPeerAddr := existing.peerAddr
			existingIPKey := existing.ipKey
			existingIsNtC := existing.isNtC
			// Remove the old entry so the evicted connection's
			// error-watcher goroutine cannot double-decrement
			// metrics via RemoveConnection.
			delete(c.connections, connId)
			barrier := c.holdCloseBarrierLocked(connId)
			c.connectionsMutex.Unlock()
			closeConnAndLog(
				c.config.Logger,
				OuroborosCloser{Conn: existingConn},
				"error closing evicted inbound connection",
				"peer_addr", existingPeerAddr,
			)
			if existing.ntcBufferTracker != nil {
				existing.ntcBufferTracker.close(c)
			}
			if existingIPKey != "" {
				c.releaseIPSlot(existingIPKey)
			}
			if existing.onClose != nil {
				existing.onClose()
			}
			// The evicted connection's own error-watcher goroutine cannot
			// deliver this: by the time its ErrorChan fires, RemoveConnection
			// finds either no entry or the replacement's entry for connId
			// and returns false without calling ConnClosedFunc. Without this
			// call, an evicted NtC connection's chainsync server-side client
			// state (and its live chain iterator) would never be released.
			c.notifyEvictedConnectionClosed(connId, existingIsNtC)
			c.notifyEvictedConnectionClosedOwner(existingConn, existingIsNtC)
			c.teardownEvictedConnection(connId, existingConn, existingIsNtC)
			c.connectionsMutex.Lock()
			c.releaseCloseBarrierLocked(connId, barrier)

		default:
			// Same direction — allow overwrite (reconnect/replacement).
			// Clean up old connection to avoid leaking metrics, IP slots,
			// and inbound peer counters.
			c.config.Logger.Info(
				"replacing same-direction connection on ConnectionId collision",
				"peer_addr", peerAddr,
				"direction_inbound", isInbound,
			)
			if existing.isInbound &&
				!existing.isNtC &&
				c.tracksInboundPeerAddresses() {
				if peerKey := NormalizePeerAddr(existing.peerAddr); peerKey != "" {
					c.inboundPeerAddrs[peerKey]--
					if c.inboundPeerAddrs[peerKey] <= 0 {
						delete(c.inboundPeerAddrs, peerKey)
					}
				}
			}
			c.updateConnectionMetricsLocked(existing, false)
			existingConn := existing.conn
			existingPeerAddr := existing.peerAddr
			existingIPKey := existing.ipKey
			existingIsNtC := existing.isNtC
			delete(c.connections, connId)
			barrier := c.holdCloseBarrierLocked(connId)
			c.connectionsMutex.Unlock()
			closeConnAndLog(
				c.config.Logger,
				OuroborosCloser{Conn: existingConn},
				"error closing replaced connection",
				"peer_addr", existingPeerAddr,
			)
			if existing.ntcBufferTracker != nil {
				existing.ntcBufferTracker.close(c)
			}
			if existingIPKey != "" {
				c.releaseIPSlot(existingIPKey)
			}
			if existing.onClose != nil {
				existing.onClose()
			}
			c.notifyEvictedConnectionClosed(connId, existingIsNtC)
			c.notifyEvictedConnectionClosedOwner(existingConn, existingIsNtC)
			c.teardownEvictedConnection(connId, existingConn, existingIsNtC)
			c.connectionsMutex.Lock()
			c.releaseCloseBarrierLocked(connId, barrier)
		}
	}
	// Stop may have snapshotted the connection map while this registration was
	// waiting or evicting with connectionsMutex released. Stop sets closing
	// before it takes connectionsMutex to snapshot, so a false reading here,
	// under connectionsMutex, means the snapshot is still ahead and will
	// include this connection.
	c.listenersMutex.Lock()
	closing := c.closing
	c.listenersMutex.Unlock()
	if closing {
		if inboundSlotReserved {
			c.inboundReserved--
		}
		c.connectionsMutex.Unlock()
		c.releaseIPSlot(ipKey)
		closeConnAndLog(
			c.config.Logger,
			OuroborosCloser{Conn: conn},
			"error closing connection rejected during shutdown",
			"peer_addr", peerAddr,
		)
		c.goroutineWg.Done()
		return false
	}
	if inboundSlotReserved {
		c.inboundReserved--
	}

	info := &connectionInfo{
		conn:         conn,
		onClose:      onClose,
		isInbound:    isInbound,
		isNtC:        isNtC,
		trustedLocal: trustedLocal,
		peerAddr:     peerAddr,
		ipKey:        ipKey,
		done:         make(chan struct{}),
	}
	info.registeredSeq = event.NextSequence()
	if isNtC {
		info.ntcBufferTracker = &ntcBufferTracker{
			conn:         conn,
			trustedLocal: trustedLocal,
		}
	}
	c.connections[connId] = info
	if isInbound && !isNtC && c.tracksInboundPeerAddresses() {
		if peerKey := NormalizePeerAddr(peerAddr); peerKey != "" {
			c.inboundPeerAddrs[peerKey]++
		}
	}
	c.updateConnectionMetricsLocked(info, true)
	c.connectionsMutex.Unlock()
	c.updateConnectionMetrics()
	go func() {
		defer c.goroutineWg.Done()
		// The connection error can arrive before the connection's
		// mini-protocol callbacks have returned. Stop waits on goroutineWg,
		// so hold it until they have, or Stop reports success while a
		// callback still runs. The wait has no bound of its own: Stop's
		// context is the bound, so a callback that outlasts
		// ouroborosCloseTimeout makes Stop fail rather than succeed. This
		// runs after the connection is removed and its close handlers have
		// run, so it delays nothing but Stop.
		defer closeConnAndLog(
			c.config.Logger,
			OuroborosCloser{Conn: conn, Unbounded: true},
			"error waiting for connection callbacks",
			"peer_addr", peerAddr,
		)
		if exited := c.connectionWatcherExited; exited != nil {
			defer exited(conn)
		}
		if isNtC && trustedLocal {
			defer func() {
				c.unregisterTrustedNtCActivity(connId, conn)
				closeConnAndLog(
					c.config.Logger,
					OuroborosCloser{Conn: conn},
					"trusted NtC close failed",
				)
				c.forgetClosedTrustedNtCActivity(connId, conn)
			}()
		}
		if onClose != nil {
			defer onClose()
		}
		// This watcher is the only receiver of conn.ErrorChan(): the channel
		// delivers each error to one receiver, so a protocol handler that also
		// received from it could take the error before this goroutine, which
		// owns teardown. Handlers wait on info.done instead.
		var err error
		if info.ntcBufferTracker != nil {
			ticker := time.NewTicker(ntcBufferedBytesSampleInterval)
			defer ticker.Stop()
		sampleLoop:
			for {
				select {
				case <-ticker.C:
					info.ntcBufferTracker.sample(c)
				case err = <-conn.ErrorChan():
					break sampleLoop
				}
			}
		} else {
			err = <-conn.ErrorChan()
		}
		c.connectionsMutex.Lock()
		info.closeErr = err
		localCloseReason := info.localCloseReason
		close(info.done)
		c.connectionsMutex.Unlock()
		if info.ntcBufferTracker != nil {
			info.ntcBufferTracker.close(c)
		}
		// Remove connection (also releases IP slot)
		// The barrier is taken while conn is still registered and before it
		// is removed, so no replacement can register in between.
		barrier := c.holdCloseBarrierFor(connId, conn)
		if barrier == nil {
			return
		}
		defer c.releaseCloseBarrier(connId, barrier)
		if !c.RemoveConnection(connId, conn) {
			return
		}
		if c.config.ConnTeardownFunc != nil && !isNtC {
			c.config.ConnTeardownFunc(ConnectionClosedEvent{
				ConnectionId:     connId,
				Connection:       conn,
				Error:            err,
				LocalCloseReason: localCloseReason,
			})
		}
		// Generate event, but only for node-to-node connections. Every
		// subscriber to this event does node-to-node peer management --
		// chain selection, peer governance, chainsync client state, the
		// mempool consumer set -- and the payload gives them no way to
		// recognise a node-to-client connection and ignore it.
		//
		// It is not just wasted work. A local client that reconnects in a
		// tight loop publishes at that rate, which fills the delivery
		// buffer and wedges the subscriber for good ("event delivery
		// stalled: subscriber not draining"). The NtN chainsync recovery
		// these events drive then never runs again, and the node silently
		// stops following the chain while continuing to forge.
		if c.config.EventBus != nil && !isNtC {
			c.config.EventBus.Publish(
				ConnectionClosedEventType,
				event.NewEvent(
					ConnectionClosedEventType,
					ConnectionClosedEvent{
						ConnectionId:     connId,
						Connection:       conn,
						Error:            err,
						LocalCloseReason: localCloseReason,
					},
				),
			)
		}
		// Call configured connection closed callback func. Fires for both
		// NtN and NtC closes -- unlike the EventBus event above, this is a
		// direct per-connection call rather than a fan-out to multiple
		// subscribers, so it carries no reconnect-storm risk. It is the
		// only close notification an NtC connection gets.
		if c.config.ConnClosedFunc != nil {
			c.config.ConnClosedFunc(connId, isNtC, err)
		}
		if c.config.ConnClosedOwnerFunc != nil {
			c.config.ConnClosedOwnerFunc(conn, isNtC, err)
		}
	}()
	return true
}

func startConnectionMuxer(conn *ouroboros.Connection) {
	conn.Muxer().Start()
}

// errConnectionReplaced is the error reported to ConnClosedFunc for a
// connection evicted by a ConnectionId collision, rather than a closed
// transport.
var errConnectionReplaced = errors.New(
	"connection replaced by a new connection with the same identity",
)

// notifyEvictedConnectionClosed calls ConnClosedFunc for a connection just
// evicted by a ConnectionId collision (addConnectionImpl's replacement
// branches). The evicted connection's own error-watcher goroutine cannot
// deliver this itself: by the time its ErrorChan fires, RemoveConnection
// finds either no entry or the replacement's entry for connId and returns
// false without calling ConnClosedFunc, so without this call an evicted NtC
// connection's chainsync server-side client state (and its live chain
// iterator) would never be released. Called synchronously, before the
// replacement connection is registered in c.connections, so it cannot race
// the replacement's own state registration.
func (c *ConnectionManager) notifyEvictedConnectionClosed(
	connId ouroboros.ConnectionId,
	isNtC bool,
) {
	if c.config.ConnClosedFunc == nil {
		return
	}
	c.config.ConnClosedFunc(connId, isNtC, errConnectionReplaced)
}

func (c *ConnectionManager) notifyEvictedConnectionClosedOwner(
	conn *ouroboros.Connection,
	isNtC bool,
) {
	if c.config.ConnClosedOwnerFunc != nil {
		c.config.ConnClosedOwnerFunc(conn, isNtC, errConnectionReplaced)
	}
}

// teardownEvictedConnection runs ConnTeardownFunc for a node-to-node
// connection evicted by a replacement. The evicted connection's own watcher
// finds the replacement's entry and does nothing, so this is the only
// teardown its state gets.
func (c *ConnectionManager) teardownEvictedConnection(
	connId ouroboros.ConnectionId,
	conn *ouroboros.Connection,
	isNtC bool,
) {
	if c.config.ConnTeardownFunc == nil || isNtC {
		return
	}
	c.config.ConnTeardownFunc(ConnectionClosedEvent{
		ConnectionId: connId,
		Connection:   conn,
		Error:        errConnectionReplaced,
	})
}

// holdCloseBarrierLocked makes registration under connId wait until the
// returned channel is released. Callers hold connectionsMutex.
func (c *ConnectionManager) holdCloseBarrierLocked(
	connId ouroboros.ConnectionId,
) chan struct{} {
	barrier := make(chan struct{})
	c.closeBarriers[connId] = barrier
	return barrier
}

func (c *ConnectionManager) releaseCloseBarrierLocked(
	connId ouroboros.ConnectionId,
	barrier chan struct{},
) {
	if c.closeBarriers[connId] == barrier {
		delete(c.closeBarriers, connId)
	}
	close(barrier)
}

func (c *ConnectionManager) releaseCloseBarrier(
	connId ouroboros.ConnectionId,
	barrier chan struct{},
) {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	c.releaseCloseBarrierLocked(connId, barrier)
}

// holdCloseBarrierFor holds connId's close barrier if conn is still the
// connection registered under it, and returns nil otherwise. Registration
// waits on the barrier before its collision checks, so conn cannot be evicted
// while it is held.
func (c *ConnectionManager) holdCloseBarrierFor(
	connId ouroboros.ConnectionId,
	conn *ouroboros.Connection,
) chan struct{} {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	if info := c.connections[connId]; info == nil || info.conn != conn {
		return nil
	}
	return c.holdCloseBarrierLocked(connId)
}

func (c *ConnectionManager) RemoveConnection(
	connId ouroboros.ConnectionId,
	conn *ouroboros.Connection,
) bool {
	c.connectionsMutex.Lock()
	info := c.connections[connId]
	// Only remove if the map still holds this exact connection.
	// A replacement connection may have re-registered under the
	// same ID (OutboundSourcePort reuse).
	if info == nil || info.conn != conn {
		c.connectionsMutex.Unlock()
		return false
	}
	delete(c.connections, connId)
	if info != nil &&
		info.isInbound &&
		!info.isNtC &&
		c.tracksInboundPeerAddresses() {
		if peerKey := NormalizePeerAddr(info.peerAddr); peerKey != "" {
			c.inboundPeerAddrs[peerKey]--
			if c.inboundPeerAddrs[peerKey] <= 0 {
				delete(c.inboundPeerAddrs, peerKey)
			}
		}
	}
	c.updateConnectionMetricsLocked(info, false)
	c.connectionsMutex.Unlock()
	// Decrement per-IP counter if the connection had a tracked IP key
	if info != nil && info.ipKey != "" {
		c.releaseIPSlot(info.ipKey)
	}
	if info.ntcBufferTracker != nil {
		info.ntcBufferTracker.close(c)
	}
	if info.onClose != nil {
		info.onClose()
	}
	c.updateConnectionMetrics()
	return true
}

// HasInboundPeerAddress returns true if there is already an inbound connection
// from the same remote peer address as peerAddr.
//
// This intentionally matches on the full remote address, not just the host.
// TCP collisions require the same 4-tuple, so a connection from the same host
// but a different source port must not suppress a valid outbound dial.
//
// When OutboundSourcePort is set (listen-port reuse), an outbound connection
// to the same remote peer address may collide with an existing inbound
// connection if the peer also connected from its listening port. In that case
// the existing inbound connection should be treated as the reusable duplex
// connection, matching ouroboros-network's exact-address connection tracking.
func (c *ConnectionManager) HasInboundPeerAddress(
	peerAddr string,
) bool {
	// Only relevant when listen port reuse is enabled. With ephemeral
	// source ports, an outbound connection uses a different 4-tuple and
	// cannot collide with any inbound connection.
	if !c.tracksInboundPeerAddresses() {
		return false
	}
	targetAddr := NormalizePeerAddr(peerAddr)
	if targetAddr == "" {
		return false
	}
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	return c.inboundPeerAddrs[targetAddr] > 0
}

// NormalizePeerAddr canonicalizes a host:port string into the form used
// as the connmanager's transport-layer peer key: IPs are normalized to
// their canonical form, hostnames are lowercased, and DNS is never
// consulted. Exposed so that subscribers of InboundConnectionEvent can
// key on the same identity the connection manager does, and so the
// inbound-arrival path in peergov does not drift from
// inboundPeerAddrs / HasInboundPeerAddress.
func NormalizePeerAddr(peerAddr string) string {
	host, port, err := net.SplitHostPort(peerAddr)
	if err != nil {
		return strings.ToLower(peerAddr)
	}
	if ip := net.ParseIP(host); ip != nil {
		return net.JoinHostPort(ip.String(), port)
	}
	// net.ParseIP rejects a scoped IPv6 literal (fe80::1%eth0). The zone is
	// an interface name, which is case-sensitive, so it must not be lowered
	// with the hostname.
	if addr, err := netip.ParseAddr(host); err == nil {
		return net.JoinHostPort(addr.String(), port)
	}
	return net.JoinHostPort(strings.ToLower(host), port)
}

func (c *ConnectionManager) GetConnectionById(
	connId ouroboros.ConnectionId,
) *ouroboros.Connection {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	if info, exists := c.connections[connId]; exists {
		return info.conn
	}
	return nil // nil indicates connection not found
}

// connectionRegisteredBefore returns the connection registered under connId if
// it was registered before seq, and nil otherwise.
func (c *ConnectionManager) connectionRegisteredBefore(
	connId ouroboros.ConnectionId,
	seq uint64,
) *ouroboros.Connection {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	if info, exists := c.connections[connId]; exists &&
		info.registeredSeq < seq {
		return info.conn
	}
	return nil
}

// IsStaleClose reports whether e describes a connection that has already been
// replaced by a live connection with the same ConnectionId. Such a close must
// not tear down state belonging to the replacement. An event with no
// Connection, or one for an id with no live connection, is not stale.
func (c *ConnectionManager) IsStaleClose(e ConnectionClosedEvent) bool {
	if c == nil || e.Connection == nil {
		return false
	}
	current := c.GetConnectionById(e.ConnectionId)
	return current != nil && current != e.Connection
}

// GetConnectionWithDone returns the connection and a channel closed once the
// manager has consumed the connection's error, or nil, nil when the connection
// is not registered.
func (c *ConnectionManager) GetConnectionWithDone(
	connId ouroboros.ConnectionId,
) (*ouroboros.Connection, <-chan struct{}) {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	if info, exists := c.connections[connId]; exists {
		return info.conn, info.done
	}
	return nil, nil
}

// CloseConnectionWithReason closes conn only while it is still the tracked
// owner. The reason is recorded before teardown and cannot leak to a new
// connection that reuses the same ID. Callers must classify local intent;
// an actual transport error remains separately available on the close event.
//
// ctx bounds the wait for conn's running callbacks, as for
// CloseOuroborosConn. A caller that is one of conn's callbacks passes that
// callback's Context; one that must not wait passes a done context, which
// begins the shutdown and returns.
func (c *ConnectionManager) CloseConnectionWithReason(
	ctx context.Context,
	conn *ouroboros.Connection,
	reason string,
) error {
	if conn == nil {
		return nil
	}
	c.connectionsMutex.Lock()
	info := c.connections[conn.Id()]
	if info == nil || info.conn != conn {
		c.connectionsMutex.Unlock()
		return nil
	}
	select {
	case <-info.done:
		c.connectionsMutex.Unlock()
		return nil
	default:
	}
	if info.localCloseReason == "" {
		info.localCloseReason = reason
	}
	c.connectionsMutex.Unlock()
	return CloseOuroborosConn(ctx, conn)
}

// GetConnectionWithDoneAndError returns the connection, its teardown signal,
// and an accessor for the error consumed by the manager. Call the accessor
// after done is closed so the error write is synchronized with the read.
func (c *ConnectionManager) GetConnectionWithDoneAndError(
	connId ouroboros.ConnectionId,
) (*ouroboros.Connection, <-chan struct{}, func() error) {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	if info, exists := c.connections[connId]; exists {
		return info.conn, info.done, func() error { return info.closeErr }
	}
	return nil, nil, nil
}

// LeiosFetchConnectionIds returns the IDs of connections that currently have a
// live leios-fetch client. It is used to fan an on-demand endorser-block fetch
// (by point) across the available relay connections during historical backfill.
func (c *ConnectionManager) LeiosFetchConnectionIds() []ouroboros.ConnectionId {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	var ids []ouroboros.ConnectionId
	for id, info := range c.connections {
		if info == nil || info.conn == nil {
			continue
		}
		if lf := info.conn.LeiosFetch(); lf != nil && lf.Client != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// IsInboundConnection returns true if the given connection ID is an inbound
// connection (a remote peer connected to us). Inbound peers are clients
// pulling data from us and should not be treated as chain truth sources.
func (c *ConnectionManager) IsInboundConnection(
	connId ouroboros.ConnectionId,
) bool {
	c.connectionsMutex.Lock()
	defer c.connectionsMutex.Unlock()
	if info, exists := c.connections[connId]; exists {
		return info.isInbound
	}
	return false
}

// HandleConnectionRecycleRequestedEvent closes the connection that was
// registered under the requested ConnectionId when the request was made. A
// replacement registered since then, which has an equal id, stays open. The
// event must come from event.NewEvent, or carry the Sequence of one that did.
func (c *ConnectionManager) HandleConnectionRecycleRequestedEvent(
	evt event.Event,
) {
	e, ok := evt.Data.(ConnectionRecycleRequestedEvent)
	if !ok {
		return
	}
	conn := c.connectionRegisteredBefore(e.ConnectionId, evt.Sequence)
	if conn != nil {
		c.config.Logger.Info(
			"recycling connection on request",
			"connection_id", e.ConnectionId.String(),
			"reason", e.Reason,
		)
		var err error
		if e.LocalCloseReason != "" {
			err = c.CloseConnectionWithReason(
				context.Background(),
				conn,
				e.LocalCloseReason,
			)
		} else {
			err = CloseOuroborosConn(context.Background(), conn)
		}
		if err != nil {
			c.config.Logger.Debug(
				"failed to close recycled connection",
				"connection_id", e.ConnectionId.String(),
				"error", err,
			)
		}
	}
}
