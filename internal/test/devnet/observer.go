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
	"path/filepath"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/protocol/chainsync"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

const (
	// observerDialTimeout bounds a single connection attempt.
	observerDialTimeout = 10 * time.Second
	// observerMinBackoff and observerMaxBackoff bound the reconnect
	// delay. The scenario deliberately stops containers, so a node being
	// unreachable is an expected state to sit in, not a failure — but
	// recovery has to be picked up quickly enough that the recovery
	// budget measures the node rather than the observer.
	observerMinBackoff = 250 * time.Millisecond
	observerMaxBackoff = 2 * time.Second
)

// ChainObservers holds one persistent ChainSync session per node.
//
// This replaces opening a fresh Node-to-Node connection per tip query.
// A short-lived connection can only ever report the tip captured when it
// intersected, which is why the polling harness had to reconnect on every
// check; a session that stays up and follows the chain instead receives
// RollForward and RollBackward as the node produces them. Scenario
// assertions then wait on observed protocol events with a bounded
// context rather than sampling on an interval.
type ChainObservers struct {
	group     *ChainGroup
	endpoints map[string]NodeEndpoint
	magic     uint32
	logf      func(format string, args ...any)

	cancel         context.CancelFunc
	wg             sync.WaitGroup
	journal        *experiment.Journal
	errMu          sync.Mutex
	err            error
	sink           func(ChainObservation) error
	nodeToClient   bool
	attestUnixPeer bool
	done           <-chan struct{}
	joined         chan struct{}
	readyMu        sync.Mutex
	selectedReady  chan struct{}
	selectedAtTip  map[string]bool
}

// ChainObservation identifies a received header or a full intersection/rollback
// point. At is callback occurrence, not the later body-fetch completion time.
type ChainObservation struct {
	Node    string
	Session uint64
	Kind    string
	At      time.Time
	Header  *ObservedHeader
	Point   *ChainPoint
	Tip     ChainTip
	Peer    *ChainPeerIdentity
}

// ChainPeerIdentity binds one actual Unix session's kernel credentials to the
// full process generation present when that session was established.
type ChainPeerIdentity struct {
	Credentials experiment.UnixPeerCredentials
	Process     experiment.ProcessIdentity
}

// ObserverOption configures evidence collection for controlled experiments.
type ObserverOption func(*ChainObservers)

// WithObservationJournal retains every header, rollback and connection boundary
// independently of the bounded scenario state. NtN follows headers; the
// selected-chain NtC mode also retains each decoded block's original CBOR.
// Neither collector is an eligible cluster member.
func WithObservationJournal(j *experiment.Journal) ObserverOption {
	return func(o *ChainObservers) { o.journal = j }
}

// WithChainEvidenceSink feeds a declared external collector. The sink must
// enqueue without blocking and report overflow; a loss invalidates capture.
func WithChainEvidenceSink(sink func(ChainObservation) error) ObserverOption {
	return func(o *ChainObservers) { o.sink = sink }
}

func (o *ChainObservers) collect(e ChainObservation) error {
	if o.sink == nil {
		return nil
	}
	if err := o.sink(e); err != nil {
		o.errMu.Lock()
		o.err = errors.Join(o.err, err)
		o.errMu.Unlock()
		o.cancel()
		return err
	}
	return nil
}

// WithSelectedChainProtocol uses node-to-client ChainSync, whose reference
// follower reports the selected ledger-valid chain rather than tentative
// diffusion headers. Evidence has its own source suffix and collector role.
func WithSelectedChainProtocol() ObserverOption {
	return func(o *ChainObservers) { o.nodeToClient = true }
}

// WithUnixPeerIdentity attests the actual Unix session peer and attaches its
// full process generation to each observation. Other observer modes keep their
// existing connection behavior.
func WithUnixPeerIdentity() ObserverOption {
	return func(o *ChainObservers) { o.attestUnixPeer = true }
}

// StartObservers opens a ChainSync session to every endpoint and follows
// each node's chain until Stop is called or ctx is cancelled. Sessions
// reconnect on their own, so a node that is stopped and started again
// resumes without the caller doing anything.
func StartObservers(
	ctx context.Context,
	endpoints []NodeEndpoint,
	magic uint32,
	logf func(format string, args ...any),
	opts ...ObserverOption,
) *ChainObservers {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	names := make([]string, 0, len(endpoints))
	byName := make(map[string]NodeEndpoint, len(endpoints))
	for _, ep := range endpoints {
		names = append(names, ep.Name)
		byName[ep.Name] = ep
	}
	runCtx, cancel := context.WithCancel(ctx)
	o := &ChainObservers{
		group:         NewChainGroup(names...),
		endpoints:     byName,
		magic:         magic,
		logf:          logf,
		cancel:        cancel,
		done:          runCtx.Done(),
		joined:        make(chan struct{}),
		selectedReady: make(chan struct{}),
		selectedAtTip: make(map[string]bool),
	}
	for _, opt := range opts {
		opt(o)
	}
	for _, ep := range endpoints {
		o.wg.Add(1)
		go func(ep NodeEndpoint) {
			defer o.wg.Done()
			o.follow(runCtx, ep)
		}(ep)
	}
	go func() {
		o.wg.Wait()
		close(o.joined)
	}()
	return o
}

// AwaitSelectedReady waits until every NtC follower has received AwaitReply
// after its initial selected-chain backlog. Replayed historical blocks cannot
// masquerade as new adoptions at the beginning of the measurement window.
func (o *ChainObservers) AwaitSelectedReady(ctx context.Context) error {
	if !o.nodeToClient {
		return errors.New("selected-chain readiness requires NtC mode")
	}
	if len(o.endpoints) == 0 {
		return nil
	}
	select {
	case <-o.selectedReady:
		return nil
	case <-o.done:
		if err := o.Err(); err != nil {
			return err
		}
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Err reports a durable recording failure. Reconnecting cannot repair a lost
// record, so this error cancels all sessions and invalidates the experiment.
func (o *ChainObservers) Err() error { o.errMu.Lock(); defer o.errMu.Unlock(); return o.err }

func (o *ChainObservers) record(
	node string,
	session uint64,
	kind string,
	at time.Time,
	data any,
) error {
	if o.journal == nil {
		return nil
	}
	suffix := ".chainsync"
	if o.nodeToClient {
		suffix = ".selected_chain"
	}
	err := o.journal.Append(node+suffix, session, kind, at, data)
	if err != nil {
		o.errMu.Lock()
		o.err = errors.Join(o.err, err)
		o.errMu.Unlock()
		o.cancel()
	}
	return err
}

// Group returns the observed chains, for waiting on conditions.
func (o *ChainObservers) Group() *ChainGroup { return o.group }

// Chain returns one node's observed chain.
func (o *ChainObservers) Chain(node string) *ObservedChain {
	return o.group.Chain(node)
}

// Endpoint returns the endpoint definition for a node.
func (o *ChainObservers) Endpoint(node string) (NodeEndpoint, bool) {
	ep, ok := o.endpoints[node]
	return ep, ok
}

// Stop tears every session down and waits for the goroutines to exit.
func (o *ChainObservers) Stop() {
	o.cancel()
	<-o.joined
}

// Joined closes only after every session and its protocol callbacks return.
func (o *ChainObservers) Joined() <-chan struct{} { return o.joined }

// follow keeps one node's session alive for the life of the scenario.
func (o *ChainObservers) follow(ctx context.Context, ep NodeEndpoint) {
	chain := o.group.Chain(ep.Name)
	if chain == nil {
		return
	}
	backoff := observerMinBackoff
	var session uint64
	for ctx.Err() == nil {
		session++
		if err := o.record(ep.Name, session, "chain.connect_attempt", time.Now(), ep); err != nil {
			return
		}
		established, err := o.session(ctx, ep, chain, session)
		if recordErr := o.record(ep.Name, session, "chain.disconnect", time.Now(), map[string]any{"error": fmt.Sprint(err), "established": established}); recordErr != nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
		chain.Disconnected(err)
		o.logf(
			"observer %s: session ended (%v); reconnecting in %s",
			ep.Name, err, backoff,
		)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		// Back off only against a node that will not talk to us at all.
		// A session that got as far as following the chain and then
		// dropped — which is exactly what a restarted node looks like —
		// starts over at the shortest delay, so the recovery budget
		// measures the node rather than the observer's patience.
		if established {
			backoff = observerMinBackoff
		} else {
			backoff = min(2*backoff, observerMaxBackoff)
		}
	}
}

// session runs one connection from dial to teardown. It reports whether
// the session got as far as following the chain, and the reason it ended;
// a cancelled context returns a nil error.
func (o *ChainObservers) session(
	ctx context.Context,
	ep NodeEndpoint,
	chain *ObservedChain,
	session uint64,
) (established bool, err error) {
	dialer := &net.Dialer{Timeout: observerDialTimeout}
	network := "tcp"
	if o.nodeToClient && filepath.IsAbs(ep.Address) {
		network = "unix"
	}
	rawConn, err := dialer.DialContext(ctx, network, ep.Address)
	if err != nil {
		return false, fmt.Errorf("dial %s: %w", ep.Address, err)
	}
	stop := context.AfterFunc(ctx, func() { _ = rawConn.Close() })
	defer stop()
	var peer *ChainPeerIdentity
	if o.attestUnixPeer && network == "unix" {
		unixConn, ok := rawConn.(*net.UnixConn)
		if !ok {
			return false, errors.New("selected-chain endpoint is not a Unix stream")
		}
		credentials, credentialErr := experiment.ReadUnixPeerCredentials(unixConn)
		if credentialErr != nil {
			return false, fmt.Errorf("read selected-chain peer credentials: %w", credentialErr)
		}
		identity, identityErr := experiment.InspectProcess(credentials.PID)
		if identityErr != nil {
			return false, fmt.Errorf("inspect selected-chain peer process: %w", identityErr)
		}
		if identity.PID != credentials.PID {
			return false, errors.New("selected-chain peer process identity changed")
		}
		peer = &ChainPeerIdentity{Credentials: credentials, Process: identity}
	}

	rollForward := func(
		_ chainsync.CallbackContext,
		_ uint,
		headerAny any,
		tip chainsync.Tip,
	) error {
		at := time.Now()
		header, ok := headerAny.(lcommon.BlockHeader)
		if !ok {
			return fmt.Errorf(
				"observer %s: unexpected header type %T", ep.Name, headerAny,
			)
		}
		if block, ok := headerAny.(lcommon.Block); ok {
			header = block.Header()
		}
		hash := header.Hash()
		observed := ObservedHeader{
			Slot:        header.SlotNumber(),
			BlockNumber: header.BlockNumber(),
			Era:         header.Era().Name,
			Hash:        hash.Bytes(),
			PrevHash:    header.PrevHash().Bytes(),
			BodySize:    header.BlockBodySize(),
		}
		if dijkstraHeader, ok := header.(*gdijkstra.DijkstraBlockHeader); ok {
			announcementHash, announcementSize, announces := dijkstraHeader.LeiosAnnouncement()
			if announces {
				observed.LeiosAnnouncementHash = announcementHash.Bytes()
				observed.LeiosAnnouncementSize = announcementSize
			}
			certified, present := dijkstraHeader.LeiosCertified()
			observed.LeiosCertified = present && certified
		}
		data := map[string]any{"header": observed, "tip": tipFrom(tip)}
		if o.nodeToClient {
			block, ok := headerAny.(lcommon.Block)
			if !ok || len(block.Cbor()) == 0 {
				return fmt.Errorf(
					"selected-chain observer %s: missing full block CBOR",
					ep.Name,
				)
			}
			data["block_type"], data["block_cbor"] = block.Type(), block.Cbor()
			data["endpoint"], data["peer"] = ep.Address, peer
		}
		if err := o.record(ep.Name, session, "chain.roll_forward", at, data); err != nil {
			return err
		}
		if err := o.collect(ChainObservation{Node: ep.Name, Session: session, Kind: "roll_forward", At: at, Header: &observed, Tip: tipFrom(tip), Peer: peer}); err != nil {
			return err
		}
		chain.RollForward(
			observed,
			tipFrom(tip),
		)
		return nil
	}
	rollBackward := func(
		_ chainsync.CallbackContext,
		point pcommon.Point,
		tip chainsync.Tip,
	) error {
		at := time.Now()
		observedPoint := ChainPoint{Slot: point.Slot, Hash: point.Hash}
		if err := o.record(ep.Name, session, "chain.roll_backward", at, map[string]any{"point": observedPoint, "tip": tipFrom(tip)}); err != nil {
			return err
		}
		if err := o.collect(ChainObservation{Node: ep.Name, Session: session, Kind: "roll_backward", At: at, Point: &observedPoint, Tip: tipFrom(tip), Peer: peer}); err != nil {
			return err
		}
		chain.RollBackward(
			ChainPoint{Slot: point.Slot, Hash: point.Hash},
			tipFrom(tip),
		)
		return nil
	}
	intersectFound := func(
		_ chainsync.CallbackContext,
		point pcommon.Point,
		tip chainsync.Tip,
	) error {
		at := time.Now()
		observedPoint := ChainPoint{Slot: point.Slot, Hash: point.Hash}
		if err := o.record(ep.Name, session, "chain.intersect", at, map[string]any{"point": observedPoint, "tip": tipFrom(tip)}); err != nil {
			return err
		}
		if err := o.collect(ChainObservation{Node: ep.Name, Session: session, Kind: "intersect", At: at, Point: &observedPoint, Tip: tipFrom(tip), Peer: peer}); err != nil {
			return err
		}
		chain.ReconcileIntersection(
			ChainPoint{Slot: point.Slot, Hash: point.Hash},
			tipFrom(tip),
		)
		return nil
	}

	conn, err := ouroboros.NewConnection(
		ouroboros.WithConnection(rawConn),
		ouroboros.WithNetworkMagic(o.magic),
		ouroboros.WithNodeToNode(!o.nodeToClient),
		// A session outlives many blocks, so it needs keep-alive to stay
		// up through the quiet stretches the scenario creates when it
		// stops a producer.
		ouroboros.WithKeepAlive(!o.nodeToClient),
		ouroboros.WithChainSyncConfig(chainsync.NewConfig(
			chainsync.WithAwaitReplyFunc(
				func(_ chainsync.CallbackContext) error {
					if !o.nodeToClient {
						return nil
					}
					if err := o.record(ep.Name, session, "chain.await_reply", time.Now(), chain.Snapshot().Tip); err != nil {
						return err
					}
					o.readyMu.Lock()
					defer o.readyMu.Unlock()
					if !o.selectedAtTip[ep.Name] {
						o.selectedAtTip[ep.Name] = true
						if len(o.selectedAtTip) == len(o.endpoints) {
							close(o.selectedReady)
						}
					}
					return nil
				},
			),
			chainsync.WithRollForwardFunc(rollForward),
			chainsync.WithRollBackwardFunc(rollBackward),
			chainsync.WithIntersectFoundFunc(intersectFound),
		)),
	)
	if err != nil {
		_ = rawConn.Close()
		return false, fmt.Errorf(
			"ouroboros handshake with %s: %w", ep.Name, err,
		)
	}
	defer conn.Close(context.WithoutCancel(ctx)) //nolint:errcheck

	cs := conn.ChainSync()
	if cs == nil || cs.Client == nil {
		return false, fmt.Errorf(
			"observer %s: no chain-sync client", ep.Name,
		)
	}
	if err := cs.Client.Sync(o.intersectPoints(chain)); err != nil {
		return false, fmt.Errorf("observer %s: sync: %w", ep.Name, err)
	}
	chain.Connected()
	if err := o.record(ep.Name, session, "chain.connected", time.Now(), ep); err != nil {
		return false, err
	}
	o.logf("observer %s: following chain from %s", ep.Name, ep.Address)

	select {
	case <-ctx.Done():
		return true, nil
	case err, ok := <-conn.ErrorChan():
		if !ok {
			return true, errors.New("connection closed")
		}
		return true, err
	}
}

// intersectPoints builds the ladder of points offered to FindIntersect.
// Recent points first so a reconnect resumes where the previous session
// stopped, thinning out with depth, and always ending at origin so the
// intersect succeeds even when the node has rolled back past everything
// we retained or has been rebuilt from scratch.
func (o *ChainObservers) intersectPoints(
	chain *ObservedChain,
) []pcommon.Point {
	headers := chain.Snapshot().Headers
	points := make([]pcommon.Point, 0, 12)
	for step := 1; step <= len(headers); step *= 2 {
		h := headers[len(headers)-step]
		points = append(points, pcommon.NewPoint(h.Slot, h.Hash))
	}
	return append(points, pcommon.NewPointOrigin())
}

// tipFrom converts the peer's reported tip into the harness type.
func tipFrom(t chainsync.Tip) ChainTip {
	return ChainTip{
		SlotNumber:  t.Point.Slot,
		BlockNumber: t.BlockNumber,
		Hash:        t.Point.Hash,
	}
}
