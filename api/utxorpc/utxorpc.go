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

package utxorpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpchealth"
	"connectrpc.com/grpcreflect"
	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/internal/apitracing"
	"github.com/blinklabs-io/dingo/internal/httpcors"
	"github.com/blinklabs-io/dingo/internal/rpchealth"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit/submitconnect"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch/watchconnect"
	betaquery "github.com/utxorpc/go-codegen/utxorpc/v1beta/query"
	betaqueryconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/query/queryconnect"
	betasubmitconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/submit/submitconnect"
	betasyncconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/sync/syncconnect"
	betawatchconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/watch/watchconnect"
)

// Defaults for DumpHistory pagination and shutdown. Every other bound on
// UtxorpcConfig is unlimited unless the operator sets a positive value.
const (
	DefaultMaxHistoryItems = 10000
	// DefaultHistoryPageItems is the DumpHistory page size when the request
	// omits max_items.
	DefaultHistoryPageItems = 100
	// DefaultMaxHistoryBytes bounds the serialized block data collected for
	// one DumpHistory page; a longer page continues from next_token.
	DefaultMaxHistoryBytes = 8 << 20
	defaultListenHost      = "127.0.0.1"
	// DefaultShutdownTimeout bounds Stop's graceful http.Server.Shutdown
	// before it escalates to a hard Close, matching midnight/server's
	// identical ShutdownTimeout/defaultShutdownTimeout pattern.
	DefaultShutdownTimeout = 30 * time.Second
)

type Utxorpc struct {
	// listener owns the start/stop protocol, including releasing the
	// listening socket as part of what Stop waits for -- see
	// internal/apilistener.
	listener *apilistener.Listener
	config   UtxorpcConfig
	// bulkSlots is a counting semaphore sized by MaxConcurrentBulkRequests.
	bulkSlots    chan struct{}
	streams      *streamLimiter
	replays      *replayLimiter
	evalRequests *streamLimiter
	// watchHistory is the process-wide budget for WatchTx undo histories.
	watchHistory *watchTxHistoryBudget
}

type UtxorpcConfig struct {
	// Listen acquires the listening socket. Nil uses net.Listen.
	// Successful calls transfer ownership to the server.
	Listen      func(string, string) (net.Listener, error)
	Logger      *slog.Logger
	EventBus    UtxorpcEventBus
	LedgerState UtxorpcLedgerState
	// QueryDatabase serves the QueryService's UTxO, datum and transaction
	// reads from the IndexerDB.
	QueryDatabase QueryDatabase
	Mempool       UtxorpcMempool
	TLS           apiconfig.EffectiveTLS
	Host          string
	Port          uint

	// Every limit below is off (unlimited) when zero and enforced only when
	// the operator sets a positive value, except where noted.
	MaxBlockRefs int
	MaxUtxoKeys  int
	// MaxHistoryItems caps DumpHistory and SearchUtxos page size; omitted
	// max_items uses this cap.
	MaxHistoryItems int
	// HistoryPageItems is the DumpHistory page size used when max_items is
	// omitted (0 = use default, capped at MaxHistoryItems).
	HistoryPageItems int
	// MaxHistoryBytes caps the serialized block bytes in one DumpHistory
	// response; a longer page is cut short and continues from next_token
	// (0 = use DefaultMaxHistoryBytes).
	MaxHistoryBytes int
	MaxDataKeys     int
	// MaxTxRefs caps the transaction references in one WaitForTx
	// request (0 = unlimited).
	MaxTxRefs int
	// MaxStreams caps concurrent FollowTip, WatchTx, WatchMempool and WaitForTx streams
	// across all clients; MaxStreamsPerClient caps them per client, an IPv4
	// address or IPv6 /64 (0 = unlimited).
	MaxStreams          int
	MaxStreamsPerClient int
	// MaxPredicateNodes caps the total nodes of a watch predicate
	// (0 = unlimited).
	MaxPredicateNodes int
	// MaxReplayBlocks caps how far behind the tip a WatchTx intersect may
	// start, in blocks (0 = unlimited).
	MaxReplayBlocks int
	// MaxWatchHistoryBytes caps the bytes one WatchTx stream retains for
	// rollback; older blocks are evicted and rebuilt from persisted blocks if
	// a rollback needs them (0 = unlimited).
	MaxWatchHistoryBytes int64
	// MaxWatchHistoryBytesTotal caps the bytes all WatchTx streams retain
	// for rollback together (0 = unlimited).
	MaxWatchHistoryBytesTotal int64
	// MaxConcurrentReplays caps FollowTip streams that are serving blocks
	// behind the tip at once, across all clients; a further replay is refused
	// with ResourceExhausted (0 = unlimited).
	MaxConcurrentReplays int
	// MaxReplaysPerClient caps the FollowTip streams one client may have
	// serving blocks behind the tip at once, so one client cannot hold every
	// MaxConcurrentReplays slot (0 = unlimited).
	MaxReplaysPerClient int
	// ReplayBlocksPerSecond paces the historical blocks FollowTip serves to
	// one client across all its streams; replay slows down, it does not stop
	// (0 = unlimited).
	ReplayBlocksPerSecond int
	// MaxReplayBlocksPerClient caps the historical blocks FollowTip serves to
	// one client per ReplayBudgetWindow; a replay that spends it ends with
	// ResourceExhausted (0 = unlimited).
	MaxReplayBlocksPerClient int64
	// ReplayBudgetWindow is the period MaxReplayBlocksPerClient covers
	// (0 = unlimited).
	ReplayBudgetWindow time.Duration
	// MaxPoolFilter caps ReadState's pool_keyhashes filter length.
	MaxPoolFilter int
	// MaxRequestBody caps each Connect message, compressed and decompressed
	// (0 = unlimited; the provider default is DefaultMaxRequestBody).
	MaxRequestBody int
	// MaxMempoolWatchQueue cuts off a WatchMempool client that lets this many
	// responses queue unread (0 = unbounded).
	MaxMempoolWatchQueue int
	// MaxMempoolItems caps ReadMempool's result size (0 = unlimited).
	MaxMempoolItems int
	// MaxResponseBytes caps the payload bytes one bulk read response may
	// retain (0 = unlimited).
	MaxResponseBytes int64
	// MaxConcurrentBulkRequests caps concurrently running bulk read handlers
	// (0 = unlimited).
	MaxConcurrentBulkRequests int
	// MaxConcurrentEvalRequests caps EvalTx handlers before transaction
	// decoding; MaxEvalRequestsPerClient applies the same bound per client.
	MaxConcurrentEvalRequests int
	MaxEvalRequestsPerClient  int
	// BulkResponseWriteTimeout bounds delivery of a bulk unary response
	// (0 = unlimited).
	BulkResponseWriteTimeout time.Duration
	// ServerTimeout bounds long-running UTxO RPC handlers server-side
	// (0 = unlimited).
	ServerTimeout time.Duration
	// ShutdownTimeout bounds Stop's graceful http.Server.Shutdown before it
	// escalates to a hard Close (0 = use default). Watch* RPCs are
	// unbounded streams, so a connected client can otherwise keep
	// Shutdown blocked indefinitely.
	ShutdownTimeout time.Duration
	// CORSAllowedOrigins configures Access-Control-Allow-Origin.
	// Empty disables CORS.
	CORSAllowedOrigins []string
}

func NewUtxorpc(cfg UtxorpcConfig) *Utxorpc {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	cfg.Logger = cfg.Logger.With("component", "utxorpc")
	if cfg.Host == "" {
		cfg.Host = defaultListenHost
	}
	if cfg.Port == 0 {
		cfg.Port = 9090
	}
	if cfg.MaxHistoryItems <= 0 {
		cfg.MaxHistoryItems = DefaultMaxHistoryItems
	}
	if cfg.HistoryPageItems <= 0 {
		cfg.HistoryPageItems = DefaultHistoryPageItems
	}
	cfg.HistoryPageItems = min(cfg.HistoryPageItems, cfg.MaxHistoryItems)
	if cfg.MaxHistoryBytes <= 0 {
		cfg.MaxHistoryBytes = DefaultMaxHistoryBytes
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	var bulkSlots chan struct{}
	if cfg.MaxConcurrentBulkRequests > 0 {
		bulkSlots = make(chan struct{}, cfg.MaxConcurrentBulkRequests)
	}
	return &Utxorpc{
		config:    cfg,
		bulkSlots: bulkSlots,
		streams:   newStreamLimiter(cfg.MaxStreams, cfg.MaxStreamsPerClient),
		evalRequests: newRequestLimiter(
			cfg.MaxConcurrentEvalRequests,
			cfg.MaxEvalRequestsPerClient,
			"EvalTx request",
		),
		watchHistory: newWatchTxHistoryBudget(
			cfg.MaxWatchHistoryBytesTotal,
		),
		replays: newReplayLimiter(
			cfg.MaxConcurrentReplays,
			cfg.MaxReplaysPerClient,
			cfg.ReplayBlocksPerSecond,
			cfg.MaxReplayBlocksPerClient,
			cfg.ReplayBudgetWindow,
		),
		listener: apilistener.NewWithListenerFactory(
			"utxorpc gRPC", cfg.Logger, cfg.Listen,
		),
	}
}

// isNilInterface reports whether v is nil at either the interface level
// (untyped nil) or the underlying pointer level (typed nil such as
// (*T)(nil) stored in an interface). Calling methods on either kind of
// nil interface value causes a runtime panic, so both must be rejected.
func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() { //nolint:exhaustive
	case reflect.Chan, reflect.Func, reflect.Interface,
		reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}

func (u *Utxorpc) Start(ctx context.Context) error {
	startDone, err := u.listener.BeginStart()
	if err != nil {
		return err
	}
	defer u.listener.EndStart(startDone)

	if isNilInterface(u.config.EventBus) {
		return errors.New("utxorpc: EventBus is required")
	}
	// Typed-nil guard for optional deps - untyped nil is allowed at startup
	// (handlers check per-request), but a typed nil (*T)(nil) stored in the
	// interface field would bypass handler nil-checks and cause a panic.
	if u.config.LedgerState != nil && isNilInterface(u.config.LedgerState) {
		return errors.New("utxorpc: LedgerState must not be a typed nil")
	}
	if u.config.Mempool != nil && isNilInterface(u.config.Mempool) {
		return errors.New("utxorpc: Mempool must not be a typed nil")
	}
	server, bindDone, err := u.listener.Publish(func() *http.Server {
		server := u.buildServer()
		server.BaseContext = apitracing.BaseContext(ctx)
		return server
	})
	if err != nil {
		return err
	}

	// Watched before the bind so a context cancelled mid-bind still tears the
	// server down: the detach is what makes an in-flight bind close its own
	// socket.
	//
	// The detach also means the monitor no longer holds a lock across the
	// shutdown it runs, so a concurrent Stop is answered by the teardown wait
	// rather than blocking on the mutex for as long as a stuck stream keeps
	// Shutdown busy.
	u.listener.Watch(ctx, server, u.gracefulShutdown)

	if _, err := u.listener.Bind(
		server, bindDone, u.config.TLS,
	); err != nil {
		u.listener.Unpublish(server)
		return err
	}

	return nil
}

// buildServer assembles the listener's http.Server. The two shapes differ only
// in how HTTP/2 is reached: over TLS the standard negotiation applies, while
// the plaintext listener has to opt into unencrypted HTTP/2 explicitly, which
// gRPC clients require.
func (u *Utxorpc) buildServer() *http.Server {
	mux := u.newServeMux()
	handler := apitracing.Handler(mux, httpcors.Handler(
		mux,
		httpcors.Config{
			AllowedOrigins: u.config.CORSAllowedOrigins,
		},
	), "utxorpc")
	var server *http.Server
	if u.config.TLS.Enabled {
		u.config.Logger.Info(
			fmt.Sprintf(
				"starting utxorpc gRPC TLS listener on %s:%d",
				u.config.Host,
				u.config.Port,
			),
		)
		server = &http.Server{
			Addr: net.JoinHostPort(
				u.config.Host,
				strconv.FormatUint(uint64(u.config.Port), 10),
			),
			Handler: handler,
		}
	} else {
		u.config.Logger.Info(
			fmt.Sprintf(
				"starting utxorpc gRPC listener on %s:%d",
				u.config.Host,
				u.config.Port,
			),
		)
		server = &http.Server{
			Addr: net.JoinHostPort(
				u.config.Host,
				strconv.FormatUint(uint64(u.config.Port), 10),
			),
			Handler:   handler,
			Protocols: unencryptedHTTP2Protocols(),
		}
	}
	return server
}

// newServeMux builds the complete routing table this listener serves: both API
// versions of every service, health checking, and gRPC reflection. It is the
// single wiring site, so tests can exercise the real routes rather than a
// reconstruction of them.
func (u *Utxorpc) newServeMux() *http.ServeMux {
	mux := http.NewServeMux()
	handlerOpts := []connect.Option{
		connect.WithCompressMinBytes(1024),
		connect.WithInterceptors(connect.UnaryInterceptorFunc(
			bulkResponseWriteDeadlineInterceptor,
		)),
	}
	if u.config.MaxRequestBody > 0 {
		handlerOpts = append(
			handlerOpts,
			connect.WithReadMaxBytes(u.config.MaxRequestBody),
		)
	}
	compress1KB := connect.WithHandlerOptions(
		connect.WithOptions(handlerOpts...),
		withDeflateCompression(),
	)
	queryPath, queryHandler := queryconnect.NewQueryServiceHandler(
		&queryServiceServer{utxorpc: u},
		compress1KB,
	)
	submitPath, submitHandler := submitconnect.NewSubmitServiceHandler(
		&submitServiceServer{utxorpc: u},
		compress1KB,
	)
	syncPath, syncHandler := syncconnect.NewSyncServiceHandler(
		&syncServiceServer{utxorpc: u},
		compress1KB,
	)
	watchPath, watchHandler := watchconnect.NewWatchServiceHandler(
		&watchServiceServer{utxorpc: u},
		compress1KB,
	)
	// v1beta shares the method implementations: its handlers are built from
	// the same service structs, selecting v1beta-only fields, and encode
	// responses through betaCodec (see beta_encoding.go). The request path is
	// rewritten to the v1alpha service path so all protocols and streaming
	// behavior are served by one implementation.
	betaCompress1KB := connect.WithHandlerOptions(
		connect.WithOptions(append(
			slices.Clone(handlerOpts),
			betaCodecOptions()...,
		)...),
		withDeflateCompression(),
	)
	_, betaQueryAlphaHandler := queryconnect.NewQueryServiceHandler(
		&queryServiceServer{utxorpc: u, version: wireV1Beta},
		betaCompress1KB,
	)
	betaQueryPath := "/" + betaqueryconnect.QueryServiceName + "/"
	betaQueryHandler := betaVersionedQueryHandler(
		u,
		queryPath,
		betaQueryAlphaHandler,
		betaQueryPath,
		compress1KB,
	)
	_, betaSubmitAlphaHandler := submitconnect.NewSubmitServiceHandler(
		&submitServiceServer{utxorpc: u, version: wireV1Beta},
		betaCompress1KB,
	)
	betaSubmitPath := "/" + betasubmitconnect.SubmitServiceName + "/"
	betaSubmitHandler := rewriteVersionHandler(
		betaSubmitAlphaHandler,
		betaSubmitPath,
		submitPath,
	)
	_, betaSyncAlphaHandler := syncconnect.NewSyncServiceHandler(
		&syncServiceServer{utxorpc: u, version: wireV1Beta},
		betaCompress1KB,
	)
	betaSyncPath := "/" + betasyncconnect.SyncServiceName + "/"
	betaSyncHandler := rewriteVersionHandler(
		betaSyncAlphaHandler,
		betaSyncPath,
		syncPath,
	)
	_, betaWatchAlphaHandler := watchconnect.NewWatchServiceHandler(
		&watchServiceServer{utxorpc: u, version: wireV1Beta},
		betaCompress1KB,
	)
	betaWatchPath := "/" + betawatchconnect.WatchServiceName + "/"
	betaWatchHandler := rewriteVersionHandler(
		betaWatchAlphaHandler,
		betaWatchPath,
		watchPath,
	)
	mux.Handle(queryPath, holdBulkSlotsUntilWritten(
		queryHandler, u.config.BulkResponseWriteTimeout,
	))
	mux.Handle(submitPath, holdBulkSlotsUntilWritten(
		submitHandler, u.config.BulkResponseWriteTimeout,
	))
	mux.Handle(syncPath, holdBulkSlotsUntilWritten(
		syncHandler, u.config.BulkResponseWriteTimeout,
	))
	mux.Handle(watchPath, watchHandler)
	mux.Handle(betaQueryPath, holdBulkSlotsUntilWritten(
		betaQueryHandler, u.config.BulkResponseWriteTimeout,
	))
	mux.Handle(betaSubmitPath, holdBulkSlotsUntilWritten(
		betaSubmitHandler, u.config.BulkResponseWriteTimeout,
	))
	mux.Handle(betaSyncPath, holdBulkSlotsUntilWritten(
		betaSyncHandler, u.config.BulkResponseWriteTimeout,
	))
	mux.Handle(betaWatchPath, betaWatchHandler)
	// One list drives health checking and both reflection versions so the
	// served set cannot drift between them. The v1alpha reflection service is
	// the older wire protocol, not an older API surface: clients that speak
	// grpc.reflection.v1alpha.ServerReflection must still discover the v1beta
	// services this listener serves.
	serviceNames := servedServiceNames()
	mux.Handle(
		grpchealth.NewHandler(
			rpchealth.UnaryChecker(
				grpchealth.NewStaticChecker(serviceNames...),
			),
			compress1KB,
		),
	)
	reflector := grpcreflect.NewStaticReflector(serviceNames...)
	mux.Handle(grpcreflect.NewHandlerV1(reflector, compress1KB))
	mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector, compress1KB))
	return mux
}

// servedServiceNames returns every gRPC service name this listener serves, in
// both API versions. It is the single source of truth for the health checker
// and for both reflection handlers.
func servedServiceNames() []string {
	return []string{
		queryconnect.QueryServiceName,
		betaqueryconnect.QueryServiceName,
		submitconnect.SubmitServiceName,
		betasubmitconnect.SubmitServiceName,
		syncconnect.SyncServiceName,
		betasyncconnect.SyncServiceName,
		watchconnect.WatchServiceName,
		betawatchconnect.WatchServiceName,
	}
}

// rewriteVersionHandler adapts a v1beta service path to the corresponding
// v1alpha handler. Request messages are wire-compatible between the versions,
// so Connect, gRPC, gRPC-Web, and streaming requests are handled by the
// existing implementation; the handler must be built with betaCodecOptions so
// responses are encoded as v1beta messages.
func rewriteVersionHandler(
	httpHandler http.Handler,
	fromPrefix, toPrefix string,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clone := r.Clone(r.Context())
		urlCopy := *r.URL
		urlCopy.Path = strings.Replace(
			urlCopy.Path,
			fromPrefix,
			toPrefix,
			1,
		)
		urlCopy.RawPath = ""
		clone.URL = &urlCopy
		httpHandler.ServeHTTP(w, clone)
	})
}

// betaVersionedQueryHandler handles the v1beta-only ReadState method while
// routing the methods implemented by Dingo through the alpha handler.
func betaVersionedQueryHandler(
	u *Utxorpc,
	alphaPath string,
	alphaHandler http.Handler,
	betaPath string,
	options connect.HandlerOption,
) http.Handler {
	queryFile := betaquery.File_utxorpc_v1beta_query_query_proto
	if queryFile == nil {
		panic("utxorpc: missing v1beta query descriptor")
	}
	queryService := queryFile.Services().ByName("QueryService")
	if queryService == nil {
		panic("utxorpc: missing v1beta QueryService descriptor")
	}
	readStateMethod := queryService.Methods().ByName("ReadState")
	if readStateMethod == nil {
		panic("utxorpc: missing v1beta QueryService.ReadState descriptor")
	}
	betaQueryServer := &betaQueryServiceServer{utxorpc: u}
	readStateHandler := connect.NewUnaryHandler(
		betaqueryconnect.QueryServiceReadStateProcedure,
		betaQueryServer.ReadState,
		connect.WithSchema(readStateMethod),
		connect.WithHandlerOptions(options),
	)
	// Build the rewrite handler once and reuse it across requests, matching
	// the beta submit/sync/watch handlers. rewriteVersionHandler is a pure
	// function of its arguments, so hoisting it out of the request closure is
	// behavior-preserving and avoids a per-request allocation.
	rewrittenQueryHandler := rewriteVersionHandler(
		alphaHandler,
		betaPath,
		alphaPath,
	)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == betaqueryconnect.QueryServiceReadStateProcedure {
			readStateHandler.ServeHTTP(w, r)
			return
		}
		rewrittenQueryHandler.ServeHTTP(w, r)
	})
}

func unencryptedHTTP2Protocols() *http.Protocols {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	return protocols
}

// Stop shuts down the server and does not return until the listening socket
// has been released, so a capability restart on the same port can rebind --
// see internal/apilistener.
func (u *Utxorpc) Stop(ctx context.Context) error {
	return u.listener.Stop(ctx, u.gracefulShutdown)
}

// gracefulShutdown drains server, escalating to a hard Close if it does not
// complete within u.config.ShutdownTimeout (or the caller ctx's own deadline,
// if sooner), and also escalates immediately if ctx is cancelled (even when ctx
// carries no deadline at all), so a caller that wants to give up early is never
// stuck waiting out the full ShutdownTimeout. WatchTx/WatchMempool are
// unbounded streaming RPCs, so a connected client can otherwise keep
// http.Server.Shutdown blocked indefinitely, hanging any live database
// restore/truncate quiesce that waits on Stop -- matching midnight/server's
// identical Stop/gracefulStop pattern for a grpc.Server.
//
// It is the ShutdownFunc apilistener runs before closing the socket, so every
// exit path here -- graceful, timed out, or cancelled -- is still followed by
// that close. server.Close() on the escalation paths only reaches the listeners
// Serve registered, which is exactly the set that may be missing ours.
func (u *Utxorpc) gracefulShutdown(
	ctx context.Context,
	server *http.Server,
) error {
	timeout := u.config.ShutdownTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining > 0 {
			timeout = min(timeout, remaining)
		} else {
			timeout = 0
		}
	}

	// Shutdown itself is given a ctx that never expires (not the timer below):
	// it races that ctx internally, and racing it a second time here too would
	// be nondeterministic about which timeout error wins -- sometimes returning
	// Shutdown's own ctx-expired error instead of actually escalating to the
	// hard Close this exists for. A plain timer avoids that, matching
	// midnight/server's gracefulStop, which for the same reason never passes a
	// ctx into grpc.Server.GracefulStop either.
	shutdownErr := make(chan error, 1)
	//nolint:gosec,contextcheck // G118: intentionally outlives ctx, see comment above
	go func() {
		shutdownErr <- server.Shutdown(context.Background())
	}()

	select {
	case err := <-shutdownErr:
		return err
	case <-time.After(timeout):
		u.config.Logger.Warn(
			"utxorpc gRPC graceful shutdown timed out; forcing close",
			"timeout", timeout,
		)
		return forceCloseUtxorpc(server, shutdownErr)
	case <-ctx.Done():
		// The caller gave up before ShutdownTimeout (or its own deadline)
		// elapsed -- e.g. a live database restore/truncate quiesce that
		// wants to abandon a slow shutdown quickly. Escalate immediately
		// instead of continuing to wait out the timer above.
		u.config.Logger.Warn(
			"utxorpc gRPC graceful shutdown cancelled by caller context; forcing close",
			"error",
			ctx.Err(),
		)
		return forceCloseUtxorpc(server, shutdownErr)
	}
}

// forceCloseUtxorpc hard-closes server after a graceful Shutdown failed to
// finish in time -- whether because ShutdownTimeout (or the caller's own
// deadline) elapsed or because the caller's ctx was cancelled early -- then
// drains shutdownErr so the Shutdown goroutine started above never leaks.
func forceCloseUtxorpc(server *http.Server, shutdownErr <-chan error) error {
	closeErr := server.Close()
	shutdownResult := <-shutdownErr
	if closeErr != nil {
		return fmt.Errorf(
			"force-close after graceful shutdown failed: %w", closeErr,
		)
	}
	if shutdownResult != nil {
		return fmt.Errorf(
			"graceful shutdown after force-close failed: %w", shutdownResult,
		)
	}
	return nil
}
