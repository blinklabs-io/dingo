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

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	dingo "github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/node"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledgerstate"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/spf13/cobra"
)

const (
	syncStatusInProgress = "in_progress"
	syncStatusBackfill   = "backfill"
)

func mithrilCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "mithril",
		Short: "Mithril snapshot management commands",
	}

	cmd.AddCommand(mithrilListCommand())
	cmd.AddCommand(mithrilShowCommand())
	cmd.AddCommand(mithrilSyncCommand())
	cmd.AddCommand(mithrilSnapshotCommand())
	cmd.AddCommand(mithrilServeCommand())

	return cmd
}

// resolveAggregatorURL returns the Mithril aggregator URL from
// config, falling back to the network default.
func resolveAggregatorURL(
	cfgURL string,
	network string,
) (string, error) {
	if cfgURL != "" {
		return cfgURL, nil
	}
	url, err := mithril.AggregatorURLForNetwork(network)
	if err != nil {
		return "", fmt.Errorf(
			"resolving aggregator URL for network %s: %w",
			network, err,
		)
	}
	return url, nil
}

// mithrilClientOptions builds the mithril.ClientOption set implied by
// config, currently just the insecure-HTTP escape hatch.
func mithrilClientOptions(cfg *config.Config) []mithril.ClientOption {
	if cfg.Mithril.AllowInsecureHTTP {
		return []mithril.ClientOption{mithril.WithAllowInsecureHTTP()}
	}
	return nil
}

// resolveMithrilBackend normalizes the configured Mithril artifact
// backend, applying the node default (v2) when unset. The accepted set
// comes from mithril.AcceptedBackends so a backend added there is
// recognized here without a manual update.
func resolveMithrilBackend(backend string) (string, error) {
	if backend == "" {
		return mithril.BackendV2, nil
	}
	if backend == "v1" {
		return "", errors.New(
			"mithril.backend \"v1\" is no longer supported; " +
				"remove the setting or use \"v2\"",
		)
	}
	if slices.Contains(mithril.AcceptedBackends(), backend) {
		return backend, nil
	}
	return "", fmt.Errorf(
		"unsupported Mithril backend %q (expected one of %q)",
		backend,
		mithril.AcceptedBackends(),
	)
}

func mithrilListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List available Mithril snapshots",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg := config.FromContext(cmd.Context())
			if cfg == nil {
				return errors.New("no config found in context")
			}

			network := cfg.Network
			if network == "" {
				network = "preview"
			}

			aggregatorURL, err := resolveAggregatorURL(
				cfg.Mithril.AggregatorURL, network,
			)
			if err != nil {
				return err
			}

			if _, err := resolveMithrilBackend(
				cfg.Mithril.Backend,
			); err != nil {
				return err
			}

			client := mithril.NewClient(
				aggregatorURL, mithrilClientOptions(cfg)...,
			)
			return runMithrilListV2(cmd.Context(), client)
		},
	}
	return cmd
}

// runMithrilListV2 lists Cardano database (v2) artifacts.
func runMithrilListV2(ctx context.Context, client *mithril.Client) error {
	items, err := client.ListCardanoDatabaseSnapshots(ctx)
	if err != nil {
		return fmt.Errorf("listing Cardano database snapshots: %w", err)
	}
	if len(items) == 0 {
		fmt.Println("No Cardano database snapshots available.")
		return nil
	}
	fmt.Printf(
		"%-16s  %-8s  %-8s  %12s  %s\n",
		"HASH",
		"EPOCH",
		"IMMUT#",
		"SIZE",
		"CREATED",
	)
	for _, s := range items {
		hash := s.Hash
		if len(hash) > 16 {
			hash = hash[:16]
		}
		created := s.CreatedAt
		if len(created) > 19 {
			created = created[:19]
		}
		fmt.Printf(
			"%-16s  %-8d  %-8d  %12s  %s\n",
			mithril.EscapeText(hash),
			s.Beacon.Epoch,
			s.Beacon.ImmutableFileNumber,
			mithril.HumanBytes(s.TotalDbSizeUncompressed),
			mithril.EscapeText(created),
		)
	}
	return nil
}

func mithrilShowCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "show <hash>",
		Short: "Show details of a specific Mithril snapshot",
		Long: "Show details of a specific Mithril snapshot.\n\n" +
			"Pass the Cardano database artifact hash.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg := config.FromContext(cmd.Context())
			if cfg == nil {
				return errors.New("no config found in context")
			}

			network := cfg.Network
			if network == "" {
				network = "preview"
			}

			aggregatorURL, err := resolveAggregatorURL(
				cfg.Mithril.AggregatorURL, network,
			)
			if err != nil {
				return err
			}

			if _, err := resolveMithrilBackend(
				cfg.Mithril.Backend,
			); err != nil {
				return err
			}

			client := mithril.NewClient(
				aggregatorURL, mithrilClientOptions(cfg)...,
			)
			return runMithrilShowV2(
				cmd.Context(), client, args[0],
			)
		},
	}
	return cmd
}

// runMithrilShowV2 shows the details of a Cardano database (v2)
// artifact identified by its hash.
func runMithrilShowV2(
	ctx context.Context,
	client *mithril.Client,
	hash string,
) error {
	snapshot, err := client.GetCardanoDatabaseSnapshot(ctx, hash)
	if err != nil {
		return fmt.Errorf("getting Cardano database snapshot: %w", err)
	}

	fmt.Printf("Hash:                  %s\n", mithril.EscapeText(snapshot.Hash))
	fmt.Printf(
		"Merkle Root:           %s\n",
		mithril.EscapeText(snapshot.MerkleRoot),
	)
	fmt.Printf(
		"Network:               %s\n",
		mithril.EscapeText(snapshot.Network),
	)
	fmt.Printf(
		"Epoch:                 %d\n",
		snapshot.Beacon.Epoch,
	)
	fmt.Printf(
		"Immutable File Number: %d\n",
		snapshot.Beacon.ImmutableFileNumber,
	)
	fmt.Printf(
		"Total DB Size:         %s\n",
		mithril.HumanBytes(snapshot.TotalDbSizeUncompressed),
	)
	fmt.Printf(
		"Certificate Hash:      %s\n",
		mithril.EscapeText(snapshot.CertificateHash),
	)
	fmt.Printf(
		"Cardano Node Version:  %s\n",
		mithril.EscapeText(snapshot.CardanoNodeVersion),
	)
	fmt.Printf(
		"Created:               %s\n",
		mithril.EscapeText(snapshot.CreatedAt),
	)
	printLocations := func(label string, locs []mithril.CardanoDatabaseLocation) {
		fmt.Printf("%s Locations:\n", label)
		for _, loc := range locs {
			uri := loc.URI
			if uri == "" {
				uri = loc.URITemplate
			}
			fmt.Printf(
				"  - [%s] %s\n",
				mithril.EscapeText(loc.Type),
				mithril.EscapeText(uri),
			)
		}
	}
	printLocations("Digest", snapshot.Digests.Locations)
	printLocations("Immutable", snapshot.Immutables.Locations)
	printLocations("Ancillary", snapshot.Ancillary.Locations)

	return nil
}

func mithrilSyncCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Download latest Mithril snapshot and load into database",
		Long: `Download the latest Mithril snapshot from the aggregator,
extract it, and load the ImmutableDB blocks into the local database.
This is the fastest way to bootstrap a new node.`,
		RunE: mithrilSyncRunE,
	}
	return cmd
}

var runMithrilSyncForCommand = runMithrilSync

// mithrilSyncRunE is the shared RunE for both the "mithril sync"
// subcommand and the "sync --mithril" convenience command.
func mithrilSyncRunE(
	cmd *cobra.Command,
	_ []string,
) error {
	cfg := config.FromContext(cmd.Context())
	if cfg == nil {
		return errors.New("no config found in context")
	}
	// CIP-0163: a Mithril bootstrap cannot carry reward-account expiration
	// state (see errMithrilInactivityIncompatible), so refuse before touching
	// the network or the database.
	if cfg.DelegatorInactivityEnabled {
		return errMithrilInactivityIncompatible()
	}
	logger, err := commonRun(cmd.Context(), cfg)
	if err != nil {
		return err
	}
	applyDebugProfilingRates(logger, os.Stderr, cfg)
	network := cfg.Network
	if network == "" {
		network = "preview"
	}
	// Bind the probe here, in the command, so the socket production serves
	// on is the one the tests hand over too. A bind failure is not fatal to
	// a bootstrap: it loses the probe, not the snapshot.
	healthProbe, healthErr := bindHealthProbe(cfg)
	if healthErr != nil {
		logger.Warn(
			"failed to start health probe server; continuing",
			"component", "mithril",
			"port", cfg.HealthPort,
			"error", healthErr,
		)
	}
	defer startStandaloneTracing(cmd.Context(), cfg, logger)()
	return runMithrilSyncForCommand(
		cmd.Context(), cfg, logger, network, healthProbe,
	)
}

// openMithrilUtxoSet opens the live UTxO set at the database path, sized as
// the node sizes it.
func openMithrilUtxoSet(
	cfg *config.Config,
	logger *slog.Logger,
) (*utxoset.Set, error) {
	return utxoset.Open(utxoset.Config{
		Dir:            utxoset.DirFor(cfg.DatabasePath),
		Logger:         logger,
		MemTableSize:   cfg.LedgerUtxoMemTableSize,
		BlockCacheSize: cfg.LedgerUtxoBlockCacheSize,
	})
}

// startStandaloneTracing traces a Mithril bootstrap that runs before, or
// without, a Node, which is otherwise what installs the tracer. A tracing
// failure never stops the bootstrap. The returned function flushes it.
func startStandaloneTracing(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
) func() {
	noop := func() {}
	dingoCfg, err := dingo.NewConfigFromInternal(cfg, logger, nil, nil, nil)
	if err == nil {
		var shutdown func(context.Context) error
		shutdown, err = dingo.SetupStandaloneTracing(ctx, dingoCfg)
		if err == nil {
			return func() {
				flushCtx, cancel := context.WithTimeout(
					context.WithoutCancel(ctx),
					5*time.Second,
				)
				defer cancel()
				if err := shutdown(flushCtx); err != nil {
					logger.Warn(
						"tracing shutdown failed; bootstrap spans may be lost",
						"component", "mithril",
						"error", err,
					)
				}
			}
		}
	}
	logger.Warn(
		"tracing disabled for Mithril bootstrap",
		"component", "mithril",
		"error", err,
	)
	return noop
}

// errMithrilInactivityIncompatible reports why Mithril bootstrap and the
// CIP-0163 delegator-inactivity gate cannot be combined on the same node.
// Account.ExpirationEpoch is dingo-only ledger state with no representation in
// the cardano-ledger Mithril snapshot dingo imports, and it cannot be
// reconstructed from post-import witness history (a long-inactive account --
// exactly what CIP-0163 targets -- may have last witnessed before the import
// point). A Mithril-bootstrapped node would therefore compute different
// expiry-dependent stake, rewards, and governance than a genesis-synced node.
func errMithrilInactivityIncompatible() error {
	return errors.New(
		"cannot use Mithril bootstrap when delegatorInactivityEnabled " +
			"(CIP-0163) is set: reward-account expiration state is absent from " +
			"the cardano-ledger Mithril snapshot and cannot be reconstructed " +
			"after import, so a Mithril-bootstrapped node would diverge from a " +
			"genesis-synced one; sync from genesis instead",
	)
}

// runMithrilSync bootstraps from a Mithril snapshot, serving the metrics,
// health and pprof listeners for as long as it runs.
//
// healthProbe carries the already-bound health socket from the caller; nil
// means the operator disabled the probe or its port could not be bound, and
// the bootstrap runs without it.
func runMithrilSync(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
	network string,
	healthProbe *boundHealthProbe,
) (err error) {
	return runMithrilSyncWithRepair(
		ctx, cfg, logger, network, healthProbe, false,
	)
}

func runMithrilSyncForRewardRepair(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
	network string,
) error {
	return runMithrilSyncWithRepair(ctx, cfg, logger, network, nil, true)
}

func runMithrilSyncWithRepair(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
	network string,
	healthProbe *boundHealthProbe,
	repairRewardState bool,
) (err error) {
	metrics, metricsHandler := newMithrilSyncMetricsHandler(network)
	var metricsServer *prometheusMetricsServer
	if cfg.MetricsPort != 0 {
		metricsServer, err = startMithrilMetricsServer(
			logger, cfg, metricsHandler,
		)
		if err != nil {
			metrics.recordError()
			logger.Warn(
				"failed to start prometheus metrics server; continuing",
				"component", "mithril",
				"port", cfg.MetricsPort,
				"error", err,
			)
			err = nil
		}
	}
	defer func() {
		if err != nil {
			metrics.recordError()
		}
		if metricsServer == nil {
			return
		}
		shutdownCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			5*time.Second,
		)
		defer cancel()
		if shutdownErr := metricsServer.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Warn(
				"failed to stop prometheus metrics server",
				"component", "mithril",
				"error", shutdownErr,
			)
		}
	}()
	if metricsServer != nil {
		go func() {
			if serverErr := <-metricsServer.Err(); serverErr != nil {
				logger.Error(
					"prometheus metrics server stopped",
					"component", "mithril",
					"error", serverErr,
				)
			}
		}()
	}
	healthServer := serveHealthProbe(logger, "mithril", healthProbe)
	defer func() {
		if healthServer == nil {
			return
		}
		shutdownCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			5*time.Second,
		)
		defer cancel()
		if shutdownErr := healthServer.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Warn(
				"failed to stop health probe server",
				"component", "mithril",
				"error", shutdownErr,
			)
		}
	}()
	if healthServer != nil {
		go func() {
			if serverErr := <-healthServer.Err(); serverErr != nil {
				logger.Error(
					"health probe server stopped",
					"component", "mithril",
					"error", serverErr,
				)
			}
		}()
	}
	debugServer, debugErr := startDebugPprofServer(
		logger,
		cfg,
		"mithril",
	)
	if debugErr != nil {
		logger.Warn(
			"failed to start pprof debug server; continuing",
			"component", "mithril",
			"port", cfg.DebugPort,
			"error", debugErr,
		)
	}
	defer func() {
		if debugServer == nil {
			return
		}
		shutdownCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			5*time.Second,
		)
		defer cancel()
		if shutdownErr := debugServer.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Warn(
				"failed to stop pprof debug server",
				"component", "mithril",
				"error", shutdownErr,
			)
		}
	}()
	if debugServer != nil {
		go func() {
			if serverErr := <-debugServer.Err(); serverErr != nil {
				logger.Error(
					"pprof debug server stopped",
					"component", "mithril",
					"error", serverErr,
				)
			}
		}()
	}

	// Adapt SyncProgress onto the Prometheus metrics.
	onProgress := func(p mithril.SyncProgress) {
		metrics.setPhaseActive(string(p.Phase), p.Active)
		switch p.Phase {
		case mithril.PhaseBootstrap:
			metrics.recordDownloadProgress(mithril.DownloadProgress{
				BytesDownloaded: p.BytesDownloaded,
				TotalBytes:      p.TotalBytes,
				BytesPerSecond:  p.BytesPerSecond,
			})
		case mithril.PhaseImmutableCopy:
			metrics.recordImmutableProgress(node.LoadBlobsProgress{
				BlocksCopied:    p.Count,
				CurrentSlot:     p.CurrentSlot,
				TipSlot:         p.TipSlot,
				Percent:         p.Percent,
				BlocksPerSecond: p.BytesPerSecond,
			})
		case mithril.PhaseComplete:
			metrics.markComplete()
		case mithril.PhaseLedgerImport:
			if p.CurrentSlot > 0 {
				metrics.recordLedgerStateSlot(p.CurrentSlot)
			}
			if p.Description != "" || p.Percent > 0 {
				metrics.recordLedgerImportProgress(ledgerstate.ImportProgress{
					Stage:   p.Description,
					Current: p.Count,
					Total:   p.Total,
					Percent: p.Percent,
				})
			}
		case mithril.PhasePostLedger:
			// Phase-active gauge is updated above; no additional
			// per-phase Prometheus counter for this phase in the CLI.
		}
	}

	backend, err := resolveMithrilBackend(cfg.Mithril.Backend)
	if err != nil {
		return err
	}

	// The ledger state's UTxO set goes to the live UTxO set the node opens at
	// the same path.
	if cfg.DatabasePath == "" {
		return errors.New("mithril sync needs databasePath")
	}
	utxoSet, err := openMithrilUtxoSet(cfg, logger)
	if err != nil {
		return fmt.Errorf("open live UTxO set: %w", err)
	}
	// Closed once: a ledger replay releases the set for the replay's own, and
	// the deferred close then finds it closed.
	closeUtxoSet := sync.OnceValue(utxoSet.Close)
	defer func() { _ = closeUtxoSet() }()

	res, err := mithril.Sync(ctx, mithril.SyncConfig{
		Network:                 network,
		DataDir:                 cfg.DatabasePath,
		IndexerLayout:           mithrilSyncIndexerLayout(cfg),
		ServerCoreNamespace:     cfg.ServerCoreNamespace,
		UtxoSet:                 utxoSet,
		CardanoConfigPath:       cfg.CardanoConfig,
		Backend:                 backend,
		AggregatorURL:           cfg.Mithril.AggregatorURL,
		AllowInsecureHTTP:       cfg.Mithril.AllowInsecureHTTP,
		DownloadDir:             cfg.Mithril.DownloadDir,
		PinnedDigest:            cfg.Mithril.PinnedDigest,
		DownloadIdleTimeout:     cfg.Mithril.DownloadIdleTimeout,
		DownloadMaxIdleRetries:  cfg.Mithril.DownloadMaxIdleRetries,
		DownloadMaxBytes:        cfg.Mithril.DownloadMaxBytes,
		WindowChunks:            cfg.Mithril.WindowChunks,
		DownloadWorkers:         cfg.Mithril.DownloadWorkers,
		VerifyCertChain:         cfg.Mithril.VerifyCertificates,
		CleanupAfterLoad:        cfg.Mithril.CleanupAfterLoad,
		KeepChunks:              !cfg.HistoryExpiry.Enabled,
		RepairLegacyRewardState: repairRewardState,
		StoragePlugins: mithril.StoragePlugins{
			Blob:      cfg.Plugins.Storage.Blob,
			Immutable: cfg.Plugins.Storage.Immutable,
			Metadata:  cfg.Plugins.Storage.Metadata,
		},
		RunMode:         string(config.RunModeSync),
		DatabaseWorkers: cfg.DatabaseWorkers,
		Tracing:         cfg.Tracing,
		Logger:          logger,
		OnProgress:      onProgress,
		Metrics:         metrics.pipeline,
		ReplayLedger:    mithrilReplayLedger(cfg, logger, closeUtxoSet),
	})
	if err != nil {
		return err
	}
	if res.Snapshot != nil {
		metrics.recordSnapshot(res.Snapshot)
	}
	return nil
}

// mithrilReplayLedger is the ledger rebuild a bootstrap falls back to when the
// snapshot's ledger state cannot be imported: the replay `dingo load` does,
// over the bootstrap's own database and its history-expiry setting. It reads
// the blocks from the bootstrap's verified ImmutableDB, not by pathname.
//
// The replay opens the live UTxO set at the database's path with the node's
// checkpointing, so the bootstrap's set, which holds that directory, is
// released first.
func mithrilReplayLedger(
	cfg *config.Config,
	logger *slog.Logger,
	releaseUtxoSet func() error,
) func(
	context.Context, *database.Database, string, *immutable.ImmutableDb,
) error {
	return func(
		ctx context.Context,
		db *database.Database,
		immutableDir string,
		imm *immutable.ImmutableDb,
	) error {
		if err := releaseUtxoSet(); err != nil {
			return fmt.Errorf("releasing the UTxO set for replay: %w", err)
		}
		return node.LoadWithDB(
			ctx, cfg, logger, immutableDir, db, node.WithLoadImmutableDB(imm),
		)
	}
}

// mithrilSyncIndexerLayout returns the indexer layout a Mithril bootstrap
// records. The snapshot's ledger state is imported into the consensus store
// alone, and an API node's IndexerDB replays the blocks into itself once it
// runs.
func mithrilSyncIndexerLayout(cfg *config.Config) string {
	if cfg.HasIndexerDB() {
		return config.IndexerLayoutIndexerDB
	}
	return ""
}

// syncCommand creates the "sync" command with --mithril flag at the
// root level for convenience.
func syncCommand() *cobra.Command {
	var useMithril bool
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Synchronize node data",
		Long: `Synchronize the node database. Use --mithril to bootstrap
from a Mithril snapshot for fast initial sync.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if !useMithril {
				fmt.Fprintln(
					os.Stderr,
					"Please specify a sync method."+
						" Use --mithril for"+
						" Mithril snapshot sync.",
				)
				_ = cmd.Usage()
				return errors.New("no sync method specified")
			}
			return mithrilSyncRunE(cmd, args)
		},
	}
	cmd.Flags().BoolVar(
		&useMithril,
		"mithril",
		false,
		"use Mithril snapshot for fast initial sync",
	)
	return cmd
}
