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

package blockfrost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"

	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/internal/apiready"
	"github.com/blinklabs-io/dingo/internal/apitracing"
	"github.com/blinklabs-io/dingo/internal/httpcors"
)

const defaultListenHost = "127.0.0.1"

// Blockfrost is the Blockfrost-compatible REST API server.
type Blockfrost struct {
	config BlockfrostConfig
	logger *slog.Logger
	node   BlockfrostNode
	// mutationAdmission is nil unless the operator configured a mutation
	// limit; a nil admission admits every request.
	mutationAdmission *requestAdmission
	// poolListAdmission is nil unless the operator configured a pool list
	// limit. It is shared by the pool list and the retiring pool list, which
	// rank the pool registration and retirement certificates.
	poolListAdmission *requestAdmission
	// listener owns the start/stop protocol, including releasing the
	// listening socket as part of what Stop waits for -- see
	// internal/apilistener.
	listener *apilistener.Listener
	// ready gates IndexerDB-backed routes; nil serves every route.
	ready apiready.Check
}

// New creates a new Blockfrost API server instance.
func New(
	cfg BlockfrostConfig,
	node BlockfrostNode,
	logger *slog.Logger,
) *Blockfrost {
	if logger == nil {
		logger = slog.New(
			slog.NewJSONHandler(io.Discard, nil),
		)
	}
	logger = logger.With("component", "blockfrost")
	if cfg.ListenAddress == "" {
		cfg.ListenAddress = net.JoinHostPort(defaultListenHost, "3000")
	}
	return &Blockfrost{
		config: cfg,
		logger: logger,
		node:   node,
		mutationAdmission: newRequestAdmission(
			cfg.MaxConcurrentMutations,
			cfg.MaxConcurrentMutationsPerClient,
		),
		poolListAdmission: newRequestAdmission(
			cfg.MaxConcurrentPoolLists,
			cfg.MaxConcurrentPoolListsPerClient,
		),
		listener: apilistener.NewWithListenerFactory(
			"Blockfrost API",
			logger,
			cfg.Listen,
		),
	}
}

// requestAdmission bounds concurrent requests. A zero maxActive or maxClient
// leaves that bound off, and newRequestAdmission returns nil when both are
// off.
type requestAdmission struct {
	mu           sync.Mutex
	active       uint
	activeClient map[string]uint
	maxActive    uint
	maxClient    uint
}

func newRequestAdmission(maxActive, maxClient uint) *requestAdmission {
	if maxActive == 0 && maxClient == 0 {
		return nil
	}
	return &requestAdmission{
		activeClient: make(map[string]uint),
		maxActive:    maxActive,
		maxClient:    maxClient,
	}
}

func (a *requestAdmission) acquire(
	ctx context.Context,
	client string,
) (func(), bool) {
	if a == nil {
		return func() {}, true
	}
	select {
	case <-ctx.Done():
		return nil, false
	default:
	}

	a.mu.Lock()
	if (a.maxActive > 0 && a.active >= a.maxActive) ||
		(a.maxClient > 0 && a.activeClient[client] >= a.maxClient) {
		a.mu.Unlock()
		return nil, false
	}
	a.active++
	a.activeClient[client]++
	a.mu.Unlock()

	return func() {
		a.mu.Lock()
		a.active--
		a.activeClient[client]--
		if a.activeClient[client] == 0 {
			delete(a.activeClient, client)
		}
		a.mu.Unlock()
	}, true
}

func requestClient(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func (b *Blockfrost) mutationHandler(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		release, ok := b.mutationAdmission.acquire(
			r.Context(),
			requestClient(r),
		)
		if !ok {
			w.Header().Set("Retry-After", "1")
			writeError(
				w,
				http.StatusTooManyRequests,
				"Too Many Requests",
				"transaction mutation limit reached, try again later",
			)
			return
		}
		defer release()
		next(w, r)
	})
}

func (b *Blockfrost) buildMux() *http.ServeMux {
	mux := http.NewServeMux()
	// "GET /{$}" matches only the literal root path. Without
	// "{$}" the pattern would act as a subtree match and
	// silently catch every unimplemented route.
	mux.HandleFunc("GET /{$}", b.handleRoot)
	mux.HandleFunc("GET /api/v0/{$}", b.handleRoot)
	mux.HandleFunc("GET /health", b.handleHealth)
	mux.HandleFunc("GET /api/v0/health", b.handleHealth)
	mux.HandleFunc("GET /health/clock", b.handleHealthClock)
	mux.HandleFunc("GET /api/v0/health/clock", b.handleHealthClock)
	mux.HandleFunc(
		"GET /api/v0/blocks/latest",
		b.handleLatestBlock,
	)
	mux.HandleFunc(
		"GET /api/v0/blocks/latest/txs",
		b.handleLatestBlockTxs,
	)
	mux.HandleFunc(
		"GET /api/v0/blocks/latest/txs/cbor",
		b.handleLatestBlockTransactionsCBOR,
	)
	mux.HandleFunc(
		"GET /api/v0/blocks/{hash_or_number}",
		b.handleBlock,
	)
	mux.HandleFunc(
		"GET /api/v0/blocks/{hash_or_number}/{section}",
		b.handleBlockSection,
	)
	mux.HandleFunc(
		"GET /api/v0/blocks/{hash_or_number}/txs/cbor",
		b.handleBlockTransactionsCBOR,
	)
	mux.HandleFunc(
		"GET /api/v0/blocks/epoch/{epoch_number}/slot/{slot_number}",
		b.handleBlockByEpochSlot,
	)
	mux.HandleFunc(
		"GET /api/v0/epochs/latest",
		b.handleLatestEpoch,
	)
	mux.HandleFunc(
		"GET /api/v0/epochs/latest/parameters",
		b.handleLatestEpochParams,
	)
	mux.HandleFunc(
		"GET /api/v0/epochs/{number}/parameters",
		b.handleEpochParams,
	)
	mux.HandleFunc("GET /api/v0/epochs/{number}", b.handleEpoch)
	mux.HandleFunc("GET /api/v0/epochs/{number}/next", b.handleEpochNext)
	mux.HandleFunc(
		"GET /api/v0/epochs/{number}/previous",
		b.handleEpochPrevious,
	)
	mux.HandleFunc("GET /api/v0/epochs/{number}/stakes", b.handleEpochStakes)
	mux.HandleFunc(
		"GET /api/v0/epochs/{number}/stakes/{pool_id}",
		b.handleEpochPoolStakes,
	)
	mux.HandleFunc("GET /api/v0/epochs/{number}/blocks", b.handleEpochBlocks)
	mux.HandleFunc(
		"GET /api/v0/epochs/{number}/blocks/{pool_id}",
		b.handleEpochPoolBlocks,
	)
	mux.HandleFunc(
		"GET /api/v0/network",
		b.handleNetwork,
	)
	mux.HandleFunc(
		"GET /api/v0/network/eras",
		b.handleNetworkEras,
	)
	mux.HandleFunc(
		"GET /api/v0/genesis",
		b.handleGenesis,
	)
	mux.HandleFunc(
		"GET /api/v0/assets/{asset}",
		b.handleAsset,
	)
	mux.HandleFunc(
		"GET /api/v0/assets",
		b.handleAssets,
	)
	mux.HandleFunc(
		"GET /api/v0/assets/{asset}/{section}",
		b.handleAssetSection,
	)
	mux.HandleFunc(
		"GET /api/v0/swaps/{asset}",
		b.handleSwaps,
	)
	mux.HandleFunc(
		"GET /api/v0/scripts",
		b.handleScripts,
	)
	mux.HandleFunc(
		"GET /api/v0/scripts/{script_hash}",
		b.handleScript,
	)
	mux.HandleFunc(
		"GET /api/v0/scripts/{script_hash}/{section}",
		b.handleScriptSection,
	)
	mux.HandleFunc(
		"GET /api/v0/scripts/datum/{datum_hash}/cbor",
		b.handleDatumCBOR,
	)
	mux.HandleFunc(
		"GET /api/v0/mempool",
		b.handleMempool,
	)
	mux.HandleFunc(
		"GET /api/v0/mempool/{hash}",
		b.handleMempoolTransaction,
	)
	mux.HandleFunc(
		"GET /api/v0/mempool/addresses/{address}",
		b.handleMempoolAddress,
	)
	mux.HandleFunc(
		"GET /api/v0/pools",
		b.handlePoolsList,
	)
	mux.HandleFunc(
		"GET /api/v0/pools/extended",
		b.handlePoolsExtended,
	)
	mux.HandleFunc(
		"GET /api/v0/pools/retiring",
		b.handlePoolsRetiring,
	)
	mux.HandleFunc("GET /api/v0/pools/retired", b.handlePoolsRetired)
	mux.HandleFunc("GET /api/v0/pools/{pool_id}/history", b.handlePoolHistory)
	mux.HandleFunc("GET /api/v0/pools/{pool_id}/relays", b.handlePoolRelays)
	mux.HandleFunc(
		"GET /api/v0/pools/{pool_id}/delegators",
		b.handlePoolDelegators,
	)
	mux.HandleFunc("GET /api/v0/pools/{pool_id}/blocks", b.handlePoolBlocks)
	mux.HandleFunc("GET /api/v0/pools/{pool_id}/updates", b.handlePoolUpdates)
	mux.HandleFunc(
		"GET /api/v0/pools/{pool_id}/metadata",
		b.handlePoolMetadata,
	)
	mux.HandleFunc(
		"GET /api/v0/pools/{pool_id}",
		b.handlePoolDetail,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/dreps",
		b.handleDReps,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/dreps/{drep_id}",
		b.handleDRep,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/dreps/{drep_id}/delegators",
		b.handleDRepDelegators,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/dreps/{drep_id}/metadata",
		b.handleDRepMetadata,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/dreps/{drep_id}/updates",
		b.handleDRepUpdates,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/dreps/{drep_id}/votes",
		b.handleDRepVotes,
	)
	mux.HandleFunc("GET /api/v0/governance/committee", b.handleCommittee)
	mux.HandleFunc(
		"GET /api/v0/governance/committee/votes",
		b.handleCommitteeVotes,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/committee/{cc_id}/votes",
		b.handleCommitteeMemberVotes,
	)
	mux.HandleFunc("GET /api/v0/governance/proposals", b.handleProposals)
	mux.HandleFunc(
		"GET /api/v0/governance/proposals/{first}",
		b.handleProposalByID,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/proposals/{first}/{second}",
		b.handleProposalTwoSegments,
	)
	mux.HandleFunc(
		"GET /api/v0/governance/proposals/{first}/{second}/{third}",
		b.handleProposalThreeSegments,
	)
	mux.HandleFunc("GET /api/v0/pools/{pool_id}/votes", b.handlePoolVotes)
	mux.HandleFunc(
		"GET /api/v0/addresses/{address}",
		b.handleAddress,
	)
	mux.HandleFunc(
		"GET /api/v0/addresses/{address}/utxos",
		b.handleAddressUTXOs,
	)
	mux.HandleFunc(
		"GET /api/v0/addresses/{address}/transactions",
		b.handleAddressTransactions,
	)
	mux.HandleFunc(
		"GET /api/v0/addresses/{address}/txs",
		b.handleAddressTransactionHashes,
	)
	mux.HandleFunc(
		"GET /api/v0/addresses/{address}/extended",
		b.handleAddressExtended,
	)
	mux.HandleFunc(
		"GET /api/v0/addresses/{address}/total",
		b.handleAddressTotal,
	)
	mux.HandleFunc(
		"GET /api/v0/addresses/{address}/utxos/{asset}",
		b.handleAddressAssetUTXOs,
	)
	mux.HandleFunc(
		"GET /api/v0/metadata/txs/labels",
		b.handleMetadataLabels,
	)
	mux.HandleFunc(
		"GET /api/v0/metadata/txs/labels/{label}",
		b.handleMetadataTransactions,
	)
	mux.HandleFunc(
		"GET /api/v0/utils/addresses/xpub/{xpub}/{role}/{index}",
		b.handleXpubAddress,
	)
	mux.HandleFunc(
		"GET /api/v0/metadata/txs/labels/{label}/cbor",
		b.handleMetadataTransactionsCBOR,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}",
		b.handleTransaction,
	)
	mux.Handle(
		"POST /api/v0/tx/submit",
		b.mutationHandler(b.handleTransactionSubmit),
	)
	mux.Handle(
		"POST /api/v0/utils/txs/evaluate",
		b.mutationHandler(b.handleTransactionEvaluate),
	)
	mux.Handle(
		"POST /api/v0/utils/txs/evaluate/utxos",
		b.mutationHandler(b.handleTransactionEvaluateUtxos),
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/cbor",
		b.handleTransactionCBOR,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/metadata",
		b.handleTransactionMetadata,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/metadata/cbor",
		b.handleTransactionMetadataCBOR,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/utxos",
		b.handleTransactionUTXOs,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/delegations",
		b.handleTransactionDelegations,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/stakes",
		b.handleTransactionStakeAddresses,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/withdrawals",
		b.handleTransactionWithdrawals,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/mirs",
		b.handleTransactionMIRs,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/pool_updates",
		b.handleTransactionPoolUpdates,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/pool_retires",
		b.handleTransactionPoolRetires,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/redeemers",
		b.handleTransactionRedeemers,
	)
	mux.HandleFunc(
		"GET /api/v0/txs/{hash}/required_signers",
		b.handleTransactionRequiredSigners,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}",
		b.handleAccount,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/addresses",
		b.handleAccountAssociatedAddresses,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/history",
		b.handleAccountStakeHistory,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/mirs",
		b.handleAccountMIRs,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/addresses/assets",
		b.handleAccountAddressAssets,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/addresses/total",
		b.handleAccountAddressTotal,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/delegations",
		b.handleAccountDelegationHistory,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/registrations",
		b.handleAccountRegistrationHistory,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/rewards",
		b.handleAccountRewardHistory,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/utxos",
		b.handleAccountUTXOs,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/withdrawals",
		b.handleAccountWithdrawals,
	)
	mux.HandleFunc(
		"GET /api/v0/accounts/{stake_address}/transactions",
		b.handleAccountTransactions,
	)

	b.registerUnsupportedLiterals(mux)

	// Catch-all for any path not matched above. Registered
	// last so more specific patterns still take precedence;
	// ServeMux resolves by pattern specificity, not
	// registration order.
	mux.HandleFunc("/", b.handleNotFound)
	return mux
}

// handler builds the HTTP handler for the Blockfrost API,
// including route registration and middleware.
func (b *Blockfrost) handler() http.Handler {
	mux := b.buildMux()
	routed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if b.writeUnsupportedMethod(w, r) {
			return
		}
		mux.ServeHTTP(w, r)
	})
	gated := apiready.Middleware(
		b.ready, classifyRoute,
		func(w http.ResponseWriter, status int, message string) {
			writeError(w, status, "Service Unavailable", message)
		},
		routed,
	)
	return apitracing.Handler(mux, httpcors.Handler(
		gated,
		httpcors.Config{
			AllowedOrigins: b.config.CORSAllowedOrigins,
			ExposeHeaders:  []string{"Retry-After"},
		},
	), "blockfrost")
}

// Start starts the HTTP server in a background goroutine.
func (b *Blockfrost) Start(
	ctx context.Context,
) error {
	startDone, err := b.listener.BeginStart()
	if err != nil {
		return err
	}
	defer b.listener.EndStart(startDone)

	if _, _, err := net.SplitHostPort(b.config.ListenAddress); err != nil {
		return fmt.Errorf("blockfrost: invalid listen address: %w", err)
	}

	server, bindDone, err := b.listener.Publish(func() *http.Server {
		return &http.Server{
			Addr:        b.config.ListenAddress,
			Handler:     b.handler(),
			BaseContext: apitracing.BaseContext(ctx),
		}
	})
	if err != nil {
		return err
	}

	// Watched before the bind so a context cancelled mid-bind still tears the
	// server down: the detach is what makes an in-flight bind close its own
	// socket.
	b.listener.Watch(ctx, server, apilistener.Graceful)

	// Bound with deterministic error detection: the socket is opened
	// synchronously so a port conflict surfaces here rather than in a log line
	// from a goroutine nobody is watching.
	served, err := b.listener.Bind(server, bindDone, b.config.TLS)
	if err != nil {
		b.listener.Unpublish(server)
		return err
	}
	if !served {
		// A context cancellation detached this server while it was binding, so
		// Bind closed the socket rather than serving it. Saying the listener
		// came up would be false.
		return nil
	}

	b.logger.Info(
		"Blockfrost API listener started on " +
			b.config.ListenAddress,
	)

	return nil
}

// Stop gracefully shuts down the HTTP server, and does not return until the
// listening socket has been released -- see internal/apilistener.
func (b *Blockfrost) Stop(
	ctx context.Context,
) error {
	return b.listener.Stop(ctx, apilistener.Graceful)
}

// readRequestBody reads the request body. A body longer than the configured
// MaxRequestBodyBytes fails with *http.MaxBytesError after at most one byte
// past the limit is read.
func (b *Blockfrost) readRequestBody(
	w http.ResponseWriter,
	r *http.Request,
) ([]byte, error) {
	if b.config.MaxRequestBodyBytes <= 0 {
		return io.ReadAll(r.Body)
	}
	return io.ReadAll(
		http.MaxBytesReader(w, r.Body, b.config.MaxRequestBodyBytes),
	)
}

// writeBodyReadError reports a failed request-body read: 413 when the body
// exceeded MaxRequestBodyBytes, 400 otherwise.
func writeBodyReadError(w http.ResponseWriter, err error) {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		writeError(
			w,
			http.StatusRequestEntityTooLarge,
			"Payload Too Large",
			"request body is too large",
		)
		return
	}
	writeError(
		w,
		http.StatusBadRequest,
		"Bad Request",
		"failed to read transaction body",
	)
}
