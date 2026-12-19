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

// Package server runs the MidnightState gRPC service. It is a native
// google.golang.org/grpc server (not ConnectRPC) so that clients written
// against the Acropolis tonic service are byte-for-byte compatible. The
// UTxO-event query RPCs (GetAssetCreates, GetAssetSpends, GetRegistrations,
// GetDeregistrations, GetUtxoEvents) are backed by Config.Metadata
// (see midnight_state.go). The governance/parameters/block/epoch/stability
// RPCs are backed by Config.Database and Config.SlotTimer (see service.go).
// Any remaining RPC falls back to UnimplementedMidnightStateServer.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/rpchealth"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/midnight"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

const (
	defaultHost            = "127.0.0.1"
	defaultPort            = 50051
	defaultShutdownTimeout = 30 * time.Second
)

// SlotTimer converts between slot numbers and wall-clock time. Satisfied by
// *ledger.LedgerState; kept as a narrow local interface so this package does
// not need to import the full ledger package.
type SlotTimer interface {
	SlotToTime(slot uint64) (time.Time, error)
	TimeToSlot(t time.Time) (uint64, error)
}

// MidnightDatabase is the subset of *database.Database needed by the
// governance/parameters/block/epoch/stability RPCs. Keeping this package
// dependent on a narrow interface (rather than *database.Database directly)
// matches the composition boundary documented in ARCHITECTURE.md: domain
// packages depend on constructor-injected narrow interfaces, and only the
// composition layer (here, adapter.go's NewDatabase) wires the concrete type.
// Read methods receive the RPC context so cancellation and the server deadline
// reach the metadata transaction.
type MidnightDatabase interface {
	GetLatestMidnightGovernanceDatum(
		ctx context.Context,
		datumType string,
		blockNumber uint64,
	) (*models.MidnightGovernanceDatum, error)
	GetMidnightAriadneParamsAtOrBeforeEpoch(
		ctx context.Context,
		epoch uint64,
	) (*models.MidnightAriadneParams, error)
	// ReadEpochCandidates runs fn against one read snapshot of the candidate
	// snapshot, registration, and stake snapshot rows, so a response composed
	// from them cannot mix data from before and after a rollback and replay.
	// fn must not call back into the database: the snapshot holds a pool
	// connection until fn returns.
	ReadEpochCandidates(
		ctx context.Context,
		fn func(EpochCandidatesReader) error,
	) error
	GetEpoch(ctx context.Context, epochId uint64) (*models.Epoch, error)
	GetEpochBySlot(ctx context.Context, slot uint64) (*models.Epoch, error)
	BlockByHash(ctx context.Context, hash []byte) (models.Block, error)
	// RetainedBlockByHash is BlockByHash for callers that read only the
	// slot, hash, and number: a block whose body history expiry removed is
	// returned from its retained metadata with an empty Cbor.
	RetainedBlockByHash(ctx context.Context, hash []byte) (models.Block, error)
	// BlockByNumber returns the block at the given 0-based consensus block
	// number, translating to the blob store's internal 1-based index.
	BlockByNumber(ctx context.Context, number uint64) (models.Block, error)
	BlocksRecent(ctx context.Context, count int) ([]models.Block, error)
	BlockBeforeSlot(ctx context.Context, slot uint64) (models.Block, error)
	// IsCanonicalBlock reports whether the block with the given hash is the
	// primary-chain block at its own index. A block a rollback replaced or
	// deleted is not canonical.
	IsCanonicalBlock(ctx context.Context, hash []byte) (bool, error)
}

// EpochCandidatesReader reads the rows behind GetEpochCandidates from the
// single snapshot opened by MidnightDatabase.ReadEpochCandidates.
type EpochCandidatesReader interface {
	GetMidnightEpochCandidatesByEpoch(
		epoch uint64,
	) (*models.MidnightEpochCandidates, error)
	// GetMidnightCommitteeCandidateRegistrationsByTxHashes returns the
	// on-chain provenance (block/slot/tx-index/tx-inputs) for candidate
	// UTxOs whose creating tx hash is in txHashes, to join against the
	// (tx_hash, output_index, datum) membership decoded from a
	// MidnightEpochCandidates snapshot.
	GetMidnightCommitteeCandidateRegistrationsByTxHashes(
		txHashes [][]byte,
	) ([]models.MidnightCommitteeCandidateRegistration, error)
	GetPoolStakeSnapshotsByEpoch(
		epoch uint64,
		snapshotType string,
	) ([]*models.PoolStakeSnapshot, error)
	// IndexedBlockNumber returns the block number of the IndexerDB tip in
	// this snapshot. ok is false before any block is indexed.
	IndexedBlockNumber() (number uint64, ok bool, err error)
}

// Config holds the configuration for the Midnight gRPC server.
type Config struct {
	Logger *slog.Logger
	// Metadata is the store backing the MidnightState query RPCs
	// (GetAssetCreates, GetAssetSpends, GetRegistrations,
	// GetDeregistrations, GetUtxoEvents). Nil leaves those RPCs
	// unimplemented. Any metadata.MetadataStore implementation satisfies
	// this narrower interface structurally.
	Metadata eventStore
	// BlockNumberByHash resolves a Cardano block hash to its block number,
	// reporting found=false for a block that is not canonical, such as one
	// a rollback replaced. It receives the RPC's context and must stop when
	// it is done, so a canceled or timed-out request stops promptly.
	// GetUtxoEvents calls it after releasing its read transaction, so it may
	// read the same metadata store.
	// It backs GetUtxoEvents' end_block_hash boundary so that boundary is
	// honored even when the target block has no Midnight events of its
	// own (found=false for an unknown hash, not an error), and rejects a
	// start_position whose block_hash no longer resolves to its block
	// number. It also resolves the IndexerDB tip the event reads were taken
	// at, and each hash a second time after that, so a request whose rows
	// predate a replacement of the chain fails. Nil causes GetUtxoEvents to fail requests that set
	// end_block_hash or a start_position block_hash.
	BlockNumberByHash func(ctx context.Context, hash []byte) (blockNumber uint64, found bool, err error)
	// Host and Port are the gRPC listen address. Defaults to 127.0.0.1:50051.
	Host string
	Port uint
	// TLSCertFilePath and TLSKeyFilePath enable TLS when both are set. When
	// both are empty the server listens without TLS. Setting only one is an
	// error.
	TLSCertFilePath string
	TLSKeyFilePath  string
	// ReflectionEnabled exposes gRPC service discovery. It defaults off.
	ReflectionEnabled bool
	// ShutdownTimeout bounds GracefulStop before escalating to a hard Stop.
	// Defaults to 30s.
	ShutdownTimeout time.Duration
	// Database backs the governance/parameters/block/epoch/stability RPCs.
	// Wrap a *database.Database with NewDatabase. Required for those RPCs to
	// work; RPCs that only need Database are unaffected by a nil SlotTimer.
	Database MidnightDatabase
	// SlotTimer resolves block timestamps and, for the as-of-timestamp
	// variants of the stability RPCs, converts a wall-clock time back to a
	// slot. Required by GetBlockByHash, GetLatestBlock, GetStableBlock, and
	// GetLatestStableBlock.
	SlotTimer SlotTimer
	// PromRegistry registers the server's request-count and latency
	// instruments. Nil is safe -- they just never expose themselves to a
	// registry.
	PromRegistry prometheus.Registerer
}

// Server runs the MidnightState gRPC service over its own listener.
type Server struct {
	mu         sync.Mutex // protects grpcServer and health
	config     Config
	grpcServer *grpc.Server
	health     *health.Server
	metrics    *serverMetrics
}

// New validates cfg and returns a Server. It does not bind or serve; call
// Start for that.
func New(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	cfg.Logger = cfg.Logger.With("component", "midnight-grpc")
	if cfg.Host == "" {
		cfg.Host = defaultHost
	}
	if cfg.Port == 0 {
		cfg.Port = defaultPort
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = defaultShutdownTimeout
	}
	if (cfg.TLSCertFilePath != "") != (cfg.TLSKeyFilePath != "") {
		return nil, errors.New(
			"midnight grpc: both tls cert and key must be specified",
		)
	}
	return &Server{
		config:  cfg,
		metrics: newServerMetrics(cfg.PromRegistry),
	}, nil
}

// Start binds the listener and serves the gRPC server in a background
// goroutine. Binding and any TLS keypair load happen synchronously so that
// address-in-use and certificate errors surface before Start returns. A
// goroutine watches ctx and performs a bounded graceful shutdown when it is
// cancelled.
func (s *Server) Start(ctx context.Context) error {
	useTLS := s.config.TLSCertFilePath != "" && s.config.TLSKeyFilePath != ""

	var grpcServer *grpc.Server
	opts := []grpc.ServerOption{
		grpc.StatsHandler(otelgrpc.NewServerHandler(
			otelgrpc.WithSpanAttributes(tracing.ChainInstanceAttributes(ctx)...),
		)),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			fullMethod, _ := grpc.MethodFromServerStream(stream)
			methodPath := strings.TrimPrefix(fullMethod, "/")
			separator := strings.LastIndex(methodPath, "/")
			service, method := methodPath[:separator], methodPath[separator+1:]
			if _, ok := grpcServer.GetServiceInfo()[service]; ok {
				return status.Errorf(codes.Unimplemented,
					"unknown method %v for service %v", method, service)
			}
			return status.Errorf(codes.Unimplemented,
				"unknown service %v", service)
		}),
		grpc.ChainUnaryInterceptor(
			s.metrics.unaryInterceptor,
		),
	}
	serverType := "non-TLS"
	if useTLS {
		serverType = "TLS"
		creds, err := credentials.NewServerTLSFromFile(
			s.config.TLSCertFilePath,
			s.config.TLSKeyFilePath,
		)
		if err != nil {
			return fmt.Errorf(
				"midnight grpc: load TLS keypair: %w",
				err,
			)
		}
		opts = append(opts, grpc.Creds(creds))
	}

	addr := net.JoinHostPort(
		s.config.Host,
		strconv.FormatUint(uint64(s.config.Port), 10),
	)

	s.mu.Lock()
	if s.grpcServer != nil {
		s.mu.Unlock()
		return errors.New("midnight grpc: server already started")
	}

	grpcServer = grpc.NewServer(opts...)
	// MidnightState service: the UTxO-event query RPCs are backed by
	// s.config.Metadata; the governance/parameters/block/epoch/stability RPCs
	// by s.config.Database and s.config.SlotTimer. Any RPC whose backend is
	// nil returns Unimplemented (embedded) or a clean FailedPrecondition.
	midnight.RegisterMidnightStateServer(grpcServer, &service{
		metadata:          s.config.Metadata,
		blockNumberByHash: s.config.BlockNumberByHash,
		db:                s.config.Database,
		slotTimer:         s.config.SlotTimer,
		logger:            s.config.Logger,
	})

	// Health service reporting SERVING for the overall server ("") and the
	// MidnightState service by name.
	healthSrv := health.NewServer()
	healthpb.RegisterHealthServer(
		grpcServer,
		rpchealth.UnaryServer(healthSrv),
	)
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(
		midnight.MidnightState_ServiceDesc.ServiceName,
		healthpb.HealthCheckResponse_SERVING,
	)

	if s.config.ReflectionEnabled {
		reflection.Register(grpcServer)
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		s.mu.Unlock()
		grpcServer.Stop()
		return fmt.Errorf("midnight grpc: listen on %s: %w", addr, err)
	}

	s.grpcServer = grpcServer
	s.health = healthSrv
	s.mu.Unlock()

	s.config.Logger.Info(
		fmt.Sprintf(
			"starting midnight gRPC %s listener on %s",
			serverType,
			addr,
		),
	)

	go func() {
		if serveErr := grpcServer.Serve(ln); serveErr != nil &&
			!errors.Is(serveErr, grpc.ErrServerStopped) {
			s.config.Logger.Error(
				"midnight gRPC server error",
				"error",
				serveErr,
			)
		}
	}()

	go func() { //nolint:gosec // goroutine intentionally outlives ctx to perform graceful shutdown
		<-ctx.Done()
		s.config.Logger.Debug(
			"context cancelled, shutting down midnight gRPC server",
		)
		s.gracefulStop(s.config.ShutdownTimeout)
	}()

	return nil
}

// Stop gracefully shuts the server down, bounded by ctx's deadline when set
// and otherwise by the configured shutdown timeout. It is safe to call
// repeatedly and concurrently with the context-cancellation path.
func (s *Server) Stop(ctx context.Context) error {
	timeout := s.config.ShutdownTimeout
	if deadline, ok := ctx.Deadline(); ok {
		// An already-elapsed deadline means the node's shutdown budget is
		// spent, so escalate straight to a hard stop rather than waiting out
		// the default grace window.
		if remaining := time.Until(deadline); remaining > 0 {
			timeout = remaining
		} else {
			timeout = 0
		}
	}
	s.gracefulStop(timeout)
	return nil
}

// gracefulStop attempts GracefulStop, escalating to a hard Stop if it does not
// complete within timeout. The first caller to claim the server wins; later
// calls observe a nil server and return immediately, making this idempotent.
func (s *Server) gracefulStop(timeout time.Duration) {
	s.mu.Lock()
	grpcServer := s.grpcServer
	healthSrv := s.health
	s.grpcServer = nil
	s.health = nil
	s.mu.Unlock()

	if grpcServer == nil {
		return
	}

	// Fail readiness checks and in-flight health watches before draining.
	if healthSrv != nil {
		healthSrv.Shutdown()
	}

	done := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(timeout):
		s.config.Logger.Warn(
			"midnight gRPC graceful shutdown timed out; forcing stop",
			"timeout",
			timeout,
		)
		grpcServer.Stop()
		<-done
	}
}

// service is the MidnightState implementation. Embedding
// UnimplementedMidnightStateServer makes every RPC not overridden below
// return codes.Unimplemented until its handler is added in follow-up work.
// The UTxO-event query RPCs use metadata/blockNumberByHash (midnight_state.go);
// the governance/parameters/block/epoch/stability RPCs use db/slotTimer
// (service.go).
//
// Any backend field may be nil: the server can be started for health,
// reflection, and lifecycle purposes without them. Handlers guard on their
// required backend (checkDatabase / checkBlockBackends in service.go, and
// the metadata/blockNumberByHash checks in midnight_state.go) so a missing
// dependency yields a clean status error rather than a nil-pointer panic. In
// production (node.go) all backends are wired.
type service struct {
	midnight.UnimplementedMidnightStateServer
	metadata          eventStore
	blockNumberByHash func(ctx context.Context, hash []byte) (blockNumber uint64, found bool, err error)
	db                MidnightDatabase
	slotTimer         SlotTimer
	// logger receives the diagnostic detail behind every codes.Internal
	// response (see internalError in service.go); it is never nil, so
	// handlers can log unconditionally.
	logger *slog.Logger
}
