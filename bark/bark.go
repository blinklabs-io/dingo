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

package bark

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpchealth"
	"connectrpc.com/grpcreflect"
	archiveconnect "github.com/blinklabs-io/bark/proto/v1alpha1/archive/archivev1alpha1connect"
	databaseconnect "github.com/blinklabs-io/bark/proto/v1alpha1/database/databasev1alpha1connect"
	eventconnect "github.com/blinklabs-io/bark/proto/v1alpha1/event/eventv1alpha1connect"
	lifecycleconnect "github.com/blinklabs-io/bark/proto/v1alpha1/lifecycle/lifecyclev1alpha1connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/apitracing"
	"github.com/blinklabs-io/dingo/internal/dblifecycle"
	"github.com/blinklabs-io/dingo/internal/httpcors"
	"github.com/blinklabs-io/dingo/internal/rpchealth"
	"github.com/blinklabs-io/dingo/internal/tlsutil"
)

const (
	// DefaultMaxFetchBlockRefs sizes the lookup-rate buckets so that a batch
	// of this many references fits whatever the configured rate.
	DefaultMaxFetchBlockRefs = 100
)

type Bark struct {
	// mu protects server and listenerAddr, plus config.DB writes (ResumeDB
	// takes it too). It must never be held across a blocking call whose
	// completion depends on Acquire succeeding (e.g. server.Shutdown
	// draining an in-flight request that itself calls Acquire) — see
	// Acquire's doc comment for why its config.DB read deliberately does
	// NOT take mu, to avoid exactly that deadlock.
	mu           lifecycleMutex
	server       *http.Server
	config       BarkConfig
	listenerAddr net.Addr
	// dbGate guards config.DB across a live Restore/Truncate's close-and-
	// replace window: PauseDB write-locks it before the old database is
	// closed, ResumeDB publishes the replacement and unlocks it. Acquire
	// read-locks it (via TryRLock, never blocking) for the duration of one
	// request. See Acquire's doc comment for the full race this prevents.
	dbGate sync.RWMutex
	// paused records that PauseDB holds dbGate and no ResumeDB has released it.
	paused atomic.Bool
	// archiveSlots holds one token per in-flight ArchiveService.FetchBlock.
	archiveSlots chan struct{}
	// archiveBudget rations the storage lookups FetchBlock performs.
	archiveBudget *archiveBudget
	// operatorFingerprints and lifecycleOperatorFingerprints pin the client
	// certificates the database and lifecycle services accept, and the
	// matching *CommonNames sets list the common names they accept from a
	// CN-only subject; the eventPublish sets do the same for EventService's
	// Publish and PublishBatch. A service whose two sets are empty stays
	// anonymous.
	operatorFingerprints             map[string]struct{}
	operatorCommonNames              map[string]struct{}
	lifecycleOperatorFingerprints    map[string]struct{}
	lifecycleOperatorCommonNames     map[string]struct{}
	eventPublishOperatorFingerprints map[string]struct{}
	eventPublishOperatorCommonNames  map[string]struct{}
}

// lifecycleMutex keeps preflight and publication atomic while allowing Stop
// to abandon its wait when the caller's shutdown budget expires.
type lifecycleMutex struct {
	once  sync.Once
	token chan struct{}
}

func (m *lifecycleMutex) init() {
	m.once.Do(
		func() { m.token = make(chan struct{}, 1); m.token <- struct{}{} },
	)
}

func (m *lifecycleMutex) Lock() {
	m.init()
	<-m.token
}

func (m *lifecycleMutex) TryLock() bool {
	m.init()
	select {
	case <-m.token:
		return true
	default:
		return false
	}
}

func (m *lifecycleMutex) Unlock() {
	m.init()
	select {
	case m.token <- struct{}{}:
	default:
		panic("unlock of unlocked lifecycleMutex")
	}
}

func (m *lifecycleMutex) lockContext(ctx context.Context) error {
	m.init()
	select {
	case <-m.token:
		return nil
	default:
	}
	select {
	case <-m.token:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type BarkConfig struct {
	Logger    *slog.Logger
	DB        *database.Database
	Lifecycle *dblifecycle.Service
	// Node, if set, mounts the LifecycleService (remote Stop, Restart and
	// GetStatus).
	Node NodeControl
	// SnapshotDir is the base directory the DatabaseService's CreateSnapshot/
	// Restore RPCs write to and read from — required when Lifecycle is set.
	// Each snapshot's generated ID is its directory name directly under
	// SnapshotDir. DatabaseService maintains a persistent local catalog for
	// bounded ListSnapshots pages and rebuilds it from these directories when
	// the handler starts.
	SnapshotDir string
	// SnapshotCloudDestination, if set, is the same cloud destination URI
	// as databaseLifecycle.snapshotCloudDestination — passed through here
	// so ListAvailableSnapshots can additionally list what's stored there
	// (via database/lifecycle.ListCloudSnapshots), merged with the local
	// catalog. Empty disables cloud listing; CreateSnapshot's own upload
	// path doesn't need this field since it goes through Lifecycle, which
	// already has its own copy of the same config value. The URI may contain
	// provider credentials or parameters and must not be returned directly;
	// SnapshotInfo.location uses a redacted display form.
	SnapshotCloudDestination string
	// DestinationRegistry supplies the cloud destination schemes (s3, gcs)
	// this Bark instance's DatabaseService handler can resolve
	// SnapshotCloudDestination/cloud snapshot URIs against — composition
	// code owns constructing it; nil is valid when no cloud destination
	// is ever configured.
	DestinationRegistry *lifecycle.DestinationRegistry
	// TlsCertFilePath, TlsKeyFilePath and TlsClientCAFilePath are read at
	// Start, which fails if they do not load, and read again on a later
	// handshake whenever one of them changes on disk: a renewed server
	// certificate, or a CA bundle that adds an incoming CA beside the
	// outgoing one, takes effect without a restart. A change that fails to
	// load is logged and the previous files stay in service.
	TlsCertFilePath string
	TlsKeyFilePath  string
	// TlsClientCAFilePath is a PEM bundle of the CAs that may sign client
	// certificates. OperatorCertificateFingerprints (database service),
	// LifecycleOperatorCertificateFingerprints (lifecycle service) and
	// EventPublishOperatorCertificateFingerprints (EventService Publish and
	// PublishBatch) are each a list of hex SHA-256 of a certificate's DER
	// bytes. The matching *ClientCommonNames lists name the common names
	// admitted from a certificate whose subject is that common name alone,
	// which survive the certificate's renewal. A service whose two lists are
	// empty serves anonymous callers. A service with either list set admits
	// only a certificate the CA verified and a list names, and then needs
	// the CA and a TLS key pair. Other services, and EventService's
	// subscriptions and schema calls, never require a certificate.
	TlsClientCAFilePath                         string
	OperatorCertificateFingerprints             []string
	OperatorClientCommonNames                   []string
	LifecycleOperatorCertificateFingerprints    []string
	LifecycleOperatorClientCommonNames          []string
	EventPublishOperatorCertificateFingerprints []string
	EventPublishOperatorClientCommonNames       []string
	Host                                        string
	// Port is the TCP port to listen on. 0 selects a free port, which Addr
	// reports once Start has bound it.
	Port uint
	// CORSAllowedOrigins configures Access-Control-Allow-Origin.
	// Empty disables CORS.
	CORSAllowedOrigins []string
	// ArchiveMaxConcurrentFetches optionally bounds how many
	// ArchiveService.FetchBlock requests run at once; a request over the
	// limit is refused immediately rather than queued. Zero, the default,
	// is unlimited; a negative value is invalid.
	ArchiveMaxConcurrentFetches int
	// ArchiveLookupsPerSecond is the sustained rate of block lookups, each
	// of which can cost cloud storage requests, that ArchiveService serves
	// across all callers combined. A reference by hash or slot costs one
	// lookup; one by height alone also pays for the index search it runs
	// (see archiveHeightSearchLookups). A FetchBlock whose references do not
	// fit the remaining budget is refused whole, so the bucket is never
	// smaller than DefaultMaxFetchBlockRefs hash or slot references. Zero,
	// the default, is unlimited; a negative value is invalid.
	ArchiveLookupsPerSecond int
	// ArchiveCallerLookupsPerSecond is the same rate for one caller, keyed
	// by IPv4 address or IPv6 /64, so a single client cannot spend the whole
	// global budget. Callers behind one proxy share an address and therefore
	// an allowance. Zero, the default, is unlimited; a negative value is
	// invalid.
	ArchiveCallerLookupsPerSecond int
	// MaxRequestBytes bounds each Connect request message, compressed and
	// decompressed. Zero is unlimited; a negative value is invalid. The node
	// supplies internal/config.DefaultBarkMaxRequestBytes by default.
	MaxRequestBytes int
	// EventBus, when set, mounts the EventService over the node's internal
	// events. Leaving it nil keeps the service off.
	EventBus *event.EventBus
	// EventPublishEnabled additionally accepts Publish and PublishBatch.
	// Publishing writes into the node's event stream, so it is its own
	// opt-in; without it both calls are refused with PERMISSION_DENIED.
	EventPublishEnabled bool
	// EventNodeID identifies this node as Event.origin_node_id on events it
	// creates, and lets Publish refuse an event that originated here.
	EventNodeID string
	// EventBufferSize is how many delivered events are kept for resuming
	// and lagging subscribers. Zero selects DefaultEventBufferSize.
	EventBufferSize int
	// EventMaxSubscribers bounds concurrent event streams. Zero or unset
	// means unlimited.
	EventMaxSubscribers int
	// EventMaxSubscribersPerClient bounds concurrent event streams from one
	// caller address (IPv6 /64). Zero or unset
	// means unlimited.
	EventMaxSubscribersPerClient int
	// EventEpochForSlot and EventEraNameForEpoch let event payloads carry
	// ledger context. Either may be nil, which leaves that field zero.
	EventEpochForSlot    func(slot uint64) (uint64, error)
	EventEraNameForEpoch func(epoch uint64) (string, error)
}

// ErrDBUnavailable is returned by Acquire when there is currently no
// usable database to hand out — either none has been set yet, or a live
// Restore/Truncate has paused access via PauseDB while it swaps the old
// one out for a freshly rebuilt one. Handlers should map this to
// connect.CodeUnavailable rather than surfacing it as an internal error.
var ErrDBUnavailable = errors.New("bark: database temporarily unavailable")

// Acquire pins the current database for the duration of one request:
// callers must use the returned db for every call they make during the
// request, then call release exactly once (typically via defer) when
// done with it. Pinning matters because a live Restore/Truncate closes
// the old database and opens a new one in place — without pinning, a
// request that fetched the pointer at the top and kept calling methods
// on it over its lifetime (as GetDatabaseInfo and FetchBlock both do)
// could end up racing that close, anywhere from a confusing internal
// error (sqlite queries against a closed *sql.DB) to an outright panic
// (Badger panics opening a transaction against a closed DB). Acquire's
// underlying dbGate stays read-locked for exactly as long as release is
// unheld, so PauseDB's write-lock acquisition — and therefore the actual
// database close it's guarding — waits for every in-flight Acquire to
// finish first.
//
// Returns ErrDBUnavailable (with a nil db and release) if no database is
// currently set, or if PauseDB currently has the gate held: Acquire never
// blocks waiting for a pause to end, since that could be a long-running
// Restore/Truncate — callers report unavailable immediately instead.
//
// The config.DB read below deliberately does not take b.mu: Stop holds
// b.mu for the entire duration of its blocking server.Shutdown call, which
// waits for in-flight requests — including ones calling Acquire — to
// finish. If Acquire also needed b.mu here, a request whose handler is
// exactly what Shutdown is waiting to drain could deadlock against Stop
// forever. It's safe to skip: dbGate alone is sufficient synchronization
// for this access, since ResumeDB always finishes writing config.DB (under
// its own b.mu critical section) before it unlocks dbGate, and Go's mutex
// happens-before guarantee means that unlock is visible to whichever
// Acquire's TryRLock above next succeeds — no separate b.mu read needed.
func (b *Bark) Acquire() (db *database.Database, release func(), err error) {
	if !b.dbGate.TryRLock() {
		return nil, nil, ErrDBUnavailable
	}
	db = b.config.DB
	if db == nil {
		b.dbGate.RUnlock()
		return nil, nil, ErrDBUnavailable
	}
	return db, b.dbGate.RUnlock, nil
}

// PauseDB blocks new Acquire calls (which fail immediately with
// ErrDBUnavailable rather than blocking behind it) and waits for every
// currently in-flight Acquire to release, so the database it currently
// points at can be safely closed once this returns. Must always be
// followed by a later ResumeDB call — typically bracketing a live
// Restore/Truncate's quiesce-close-reinitialize sequence — or Bark's
// database access is left paused permanently.
func (b *Bark) PauseDB() {
	b.dbGate.Lock()
	b.paused.Store(true)
}

// ResumeDB publishes db as what Acquire hands out going forward, then
// releases the pause PauseDB put in place. Call this only once the
// replacement database is fully initialized and ready to serve — e.g.
// from a live Restore/Truncate's reinitializeAPIServers step — so no
// Acquire caller ever observes a database that's still mid-setup. A nil db
// leaves Acquire returning ErrDBUnavailable. Without a preceding PauseDB it
// pauses for the duration of the publish.
func (b *Bark) ResumeDB(db *database.Database) {
	if !b.paused.CompareAndSwap(true, false) {
		b.dbGate.Lock()
	}
	b.mu.Lock()
	b.config.DB = db
	b.mu.Unlock()
	b.dbGate.Unlock()
}

// Addr returns the address the server is actually listening on (e.g.
// "127.0.0.1:54321"), populated once Start has bound the listener — most
// useful when Port was 0, letting a test or an operator discover the
// OS-assigned port without a separate, racy net.Listen-then-close probe.
// Returns "" before Start has been called, and again once the server has
// stopped (Stop, or the listener automatically shutting down when Start's
// ctx is cancelled) — never a stale address for a listener that is no
// longer actually open.
func (b *Bark) Addr() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.listenerAddr == nil {
		return ""
	}
	return b.listenerAddr.String()
}

func NewBark(cfg BarkConfig) (*Bark, error) {
	if cfg.DB == nil {
		return nil, errors.New("bark: db is required")
	}
	if cfg.Lifecycle != nil && cfg.SnapshotDir == "" {
		return nil, errors.New(
			"bark: snapshot dir is required when lifecycle is set",
		)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if cfg.ArchiveMaxConcurrentFetches < 0 {
		return nil, errors.New(
			"bark: ArchiveMaxConcurrentFetches must not be negative",
		)
	}
	if cfg.ArchiveLookupsPerSecond < 0 {
		return nil, errors.New(
			"bark: ArchiveLookupsPerSecond must not be negative",
		)
	}
	if cfg.ArchiveCallerLookupsPerSecond < 0 {
		return nil, errors.New(
			"bark: ArchiveCallerLookupsPerSecond must not be negative",
		)
	}
	if cfg.MaxRequestBytes < 0 {
		return nil, errors.New(
			"bark: MaxRequestBytes must not be negative",
		)
	}
	if cfg.Host == "" {
		cfg.Host = "0.0.0.0"
	}
	dbFPs, dbCNs, err := normalizeOperatorPrincipals(
		"operator",
		cfg.OperatorCertificateFingerprints,
		cfg.OperatorClientCommonNames,
	)
	if err != nil {
		return nil, err
	}
	lifecycleFPs, lifecycleCNs, err := normalizeOperatorPrincipals(
		"lifecycle operator",
		cfg.LifecycleOperatorCertificateFingerprints,
		cfg.LifecycleOperatorClientCommonNames,
	)
	if err != nil {
		return nil, err
	}
	publishFPs, publishCNs, err := normalizeOperatorPrincipals(
		"event publish operator",
		cfg.EventPublishOperatorCertificateFingerprints,
		cfg.EventPublishOperatorClientCommonNames,
	)
	if err != nil {
		return nil, err
	}
	var archiveSlots chan struct{}
	if cfg.ArchiveMaxConcurrentFetches > 0 {
		archiveSlots = make(chan struct{}, cfg.ArchiveMaxConcurrentFetches)
	}
	return &Bark{
		config:                           cfg,
		archiveSlots:                     archiveSlots,
		operatorFingerprints:             dbFPs,
		operatorCommonNames:              dbCNs,
		lifecycleOperatorFingerprints:    lifecycleFPs,
		lifecycleOperatorCommonNames:     lifecycleCNs,
		eventPublishOperatorFingerprints: publishFPs,
		eventPublishOperatorCommonNames:  publishCNs,
		archiveBudget: newArchiveBudget(
			cfg.ArchiveLookupsPerSecond,
			cfg.ArchiveCallerLookupsPerSecond,
		),
	}, nil
}

func barkListenAddr(host string, port uint) string {
	return net.JoinHostPort(host, strconv.FormatUint(uint64(port), 10))
}

func (b *Bark) Start(ctx context.Context) error {
	// mu is held through the TLS/listen preflight and until the server is
	// published, so Stop and a concurrent Start observe either no server or
	// a fully started one.
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.server != nil {
		return errors.New("server already started")
	}
	if err := b.checkPinnedClientCertTLS(); err != nil {
		return err
	}

	mux := http.NewServeMux()
	handlerOptions := []connect.Option{
		connect.WithCompressMinBytes(1024),
	}
	if b.config.MaxRequestBytes > 0 {
		handlerOptions = append(
			handlerOptions,
			connect.WithReadMaxBytes(b.config.MaxRequestBytes),
		)
	}
	commonHandlerOptions := connect.WithOptions(handlerOptions...)

	serviceNames := []string{archiveconnect.ArchiveServiceName}

	archivePath, archiveHandler := archiveconnect.NewArchiveServiceHandler(
		&archiveServiceHandler{bark: b},
		commonHandlerOptions,
	)
	mux.Handle(archivePath, archiveHandler)

	if b.config.Lifecycle != nil {
		databasePath, databaseHandler := databaseconnect.NewDatabaseServiceHandler(
			newDatabaseServiceHandler(ctx, b),
			connect.WithOptions(
				commonHandlerOptions,
			),
			connect.WithHandlerOptions(
				b.pinnedClientCertOptions(
					b.operatorFingerprints, b.operatorCommonNames, nil,
				)...,
			),
		)
		mux.Handle(databasePath, databaseHandler)
		serviceNames = append(serviceNames, databaseconnect.DatabaseServiceName)
	}

	if b.config.Node != nil {
		lifecyclePath, lifecycleHandler := lifecycleconnect.NewLifecycleServiceHandler(
			&lifecycleServiceHandler{node: b.config.Node},
			connect.WithOptions(
				commonHandlerOptions,
			),
			connect.WithHandlerOptions(
				b.pinnedClientCertOptions(
					b.lifecycleOperatorFingerprints,
					b.lifecycleOperatorCommonNames,
					nil,
				)...,
			),
		)
		mux.Handle(lifecyclePath, lifecycleHandler)
		serviceNames = append(
			serviceNames,
			lifecycleconnect.LifecycleServiceName,
		)
	}

	var eventHub *eventHub
	if b.config.EventBus != nil {
		eventHub = newEventHub(b.config)
		var eventPublishOptions []connect.HandlerOption
		if b.pinsEventPublish() {
			eventPublishOptions = b.pinnedClientCertOptions(
				b.eventPublishOperatorFingerprints,
				b.eventPublishOperatorCommonNames,
				eventPublishProcedures,
			)
		}
		eventPath, eventHandler := newEventServiceHTTPHandler(
			&eventServiceHandler{
				hub:            eventHub,
				publishEnabled: b.config.EventPublishEnabled,
			},
			commonHandlerOptions,
			connect.WithHandlerOptions(eventPublishOptions...),
		)
		mux.Handle(eventPath, eventHandler)
		serviceNames = append(serviceNames, eventconnect.EventServiceName)
	}

	mux.Handle(
		grpchealth.NewHandler(
			rpchealth.UnaryChecker(
				grpchealth.NewStaticChecker(serviceNames...),
			),
			commonHandlerOptions,
		),
	)
	mux.Handle(
		grpcreflect.NewHandlerV1(
			grpcreflect.NewStaticReflector(serviceNames...),
			commonHandlerOptions,
		),
	)

	handler := peerCertContextMiddleware(apitracing.Handler(mux, httpcors.Handler(
		mux,
		httpcors.Config{
			AllowedOrigins: b.config.CORSAllowedOrigins,
		},
	), "bark"))
	listenAddr := barkListenAddr(b.config.Host, b.config.Port)
	var server *http.Server
	if b.config.TlsCertFilePath != "" && b.config.TlsKeyFilePath != "" {
		b.config.Logger.Info(
			"starting bark gRPC TLS listener on " + listenAddr,
		)

		server = &http.Server{
			Addr:        listenAddr,
			Handler:     handler,
			BaseContext: apitracing.BaseContext(ctx),
			ConnContext: eventConnContext,
		}
	} else {
		b.config.Logger.Info(
			"starting bark gRPC listener on " + listenAddr,
		)
		server = &http.Server{
			Addr:        listenAddr,
			Handler:     handler,
			BaseContext: apitracing.BaseContext(ctx),
			Protocols:   unencryptedHTTP2Protocols(),
			ConnContext: eventConnContext,
		}
	}
	if err := b.startServer(server); err != nil {
		return err
	}
	if eventHub != nil {
		// Shutdown waits for open streams, so the event streams must be told
		// to end before it starts.
		server.RegisterOnShutdown(eventHub.close)
		eventHub.start()
	}
	b.server = server

	go func() { //nolint:gosec // G118: goroutine intentionally outlives ctx to perform graceful shutdown
		<-ctx.Done()
		b.mu.Lock()
		if b.server == server {
			b.config.Logger.Debug(
				"context cancelled, shutting down bark gRPC server",
			)

			//nolint:contextcheck //shutdownCtx is intentionally created from background to allow shutdown to complete even if ctx is cancelled
			shutdownCtx, cancel := context.WithTimeout(
				context.Background(),
				30*time.Second,
			)
			defer cancel()
			if err := server.Shutdown(shutdownCtx); err != nil { //nolint:contextcheck //shutdownCtx is intentionally created from background to allow shutdown to complete even if ctx is cancelled
				b.config.Logger.Error(
					"failed to shutdown bark gRPC server on context cancellation",
					"error",
					err,
				)
			}
			b.server = nil
			b.listenerAddr = nil
		}
		b.mu.Unlock()
	}()

	return nil
}

func unencryptedHTTP2Protocols() *http.Protocols {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	return protocols
}

// startServer starts the HTTP server with deterministic error
// detection. It validates TLS configuration, binds the listening
// socket and pre-loads any TLS keypair synchronously so port and
// certificate errors surface before returning, then serves in a
// background goroutine. The caller must hold b.mu.
func (b *Bark) startServer(server *http.Server) error {
	if (b.config.TlsCertFilePath != "") != (b.config.TlsKeyFilePath != "") {
		return errors.New(
			"failed to start bark gRPC server: both tls cert and key must be specified",
		)
	}
	useTLS := b.config.TlsCertFilePath != "" && b.config.TlsKeyFilePath != ""
	if b.config.TlsClientCAFilePath != "" && !useTLS {
		// Without TLS no client can present a certificate. Fingerprints
		// were refused above, so nothing depends on the CA here.
		b.config.Logger.Warn(
			"bark client CA is ignored without a TLS cert and key",
			"component", "bark",
		)
	}
	serverType := "non-TLS"
	if useTLS {
		serverType = "TLS"
		keyPair, err := tlsutil.NewKeyPairReloader(
			b.config.TlsCertFilePath,
			b.config.TlsKeyFilePath,
			b.config.Logger,
		)
		if err != nil {
			return fmt.Errorf(
				"failed to load TLS keypair for bark gRPC %s server: %w",
				serverType, err,
			)
		}
		material := tlsutil.ReloadableServerTLS{KeyPair: keyPair}
		if b.config.TlsClientCAFilePath != "" {
			clientCAs, caErr := tlsutil.NewCertPoolReloader(
				"bark client CA bundle",
				b.config.TlsClientCAFilePath,
				loadClientCAPool,
				b.config.Logger,
			)
			if caErr != nil {
				return fmt.Errorf(
					"failed to load client CA for bark gRPC %s server: %w",
					serverType, caErr,
				)
			}
			// A certificate is asked for but not required, so ArchiveService
			// keeps serving anonymous clients on this listener.
			material.ClientCAs = clientCAs
			material.ClientAuth = tls.VerifyClientCertIfGiven
		}
		// The keypair loaded above stays in the config, so the serving
		// goroutine's ServeTLS call below (passed "", "" for
		// certFile/keyFile) never loads the files itself. If it did and that
		// load failed (e.g. the files changed or became unreadable between
		// here and the goroutine running), ServeTLS would return before ever
		// calling srv.Serve — meaning before Serve's own `defer l.Close()` is
		// installed, leaking ln and leaving b.listenerAddr/b.server
		// reporting a listener that is open but nobody is Accept-ing on.
		// Later changes to the files are picked up per handshake instead
		// (see tlsutil.InstallServerTLS).
		tlsutil.InstallServerTLS(server, material)
	}
	ln, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return fmt.Errorf("failed to start bark gRPC %s server: %w",
			serverType, err)
	}
	b.listenerAddr = ln.Addr()
	go func() {
		var serveErr error
		if useTLS {
			serveErr = server.ServeTLS(ln, "", "")
		} else {
			serveErr = server.Serve(ln)
		}
		b.handleServeExit(server, ln, serveErr)
	}()
	return nil
}

// handleServeExit runs once the serving goroutine's Serve/ServeTLS call
// returns. A nil error, or http.ErrServerClosed, means an intentional
// shutdown path (Stop, or Start's ctx-cancellation goroutine) already
// closed the listener and cleared server/listenerAddr itself, so there's
// nothing to do. Any other error means Serve/ServeTLS exited on its own —
// belt-and-suspenders alongside startServer reusing the preflight-loaded
// TLS keypair (to avoid the redundant reload that used to cause exactly
// this): close ln and clear server/listenerAddr (only if they still
// match this call's server, so a concurrent Stop/cancellation isn't
// clobbered) so Addr() stops reporting a dead address for a listener
// that's either already leaked or about to be if left unclosed here.
func (b *Bark) handleServeExit(
	server *http.Server,
	ln net.Listener,
	serveErr error,
) {
	if serveErr == nil || errors.Is(serveErr, http.ErrServerClosed) {
		return
	}
	b.config.Logger.Error(
		"bark gRPC server error",
		"error", serveErr,
	)
	_ = ln.Close()
	b.mu.Lock()
	if b.server == server {
		b.server = nil
		b.listenerAddr = nil
	}
	b.mu.Unlock()
}

func (b *Bark) Stop(ctx context.Context) error {
	if err := b.mu.lockContext(ctx); err != nil {
		return err
	}
	defer b.mu.Unlock()

	if b.server != nil {
		b.config.Logger.Debug("shutting down bark gRPC server")
		// http.Server.Shutdown closes every open listener essentially
		// immediately, before it starts waiting (bounded by ctx) for
		// already-active connections to drain -- so the listener is gone
		// whether Shutdown returns because that drain finished or because
		// ctx's deadline was hit first. b.server/b.listenerAddr must be
		// cleared in both cases, not only on success, or a timed-out Stop
		// would leave Addr() reporting a listener that (per its own
		// doc comment's no-stale-address contract) is no longer actually
		// open.
		err := b.server.Shutdown(ctx)
		b.server = nil
		b.listenerAddr = nil
		if err != nil {
			return fmt.Errorf("failed to shutdown bark gRPC server: %w", err)
		}
	}
	return nil
}
