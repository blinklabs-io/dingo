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
	"math/bits"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"syscall"
	"time"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/dingo/keystore"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/spf13/cobra"
)

func mithrilSnapshotCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "Produce Mithril snapshot artifacts",
	}
	cmd.AddCommand(mithrilSnapshotCreateCommand())
	return cmd
}

func mithrilSnapshotCreateCommand() *cobra.Command {
	var dbDir string
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a Mithril snapshot from a cardano-node database",
		Long: `Create a Mithril Cardano database (v2) artifact from a sealed
cardano-node database directory (immutable/ and ledger/) and write it to
mithril.server.artifactStore. The output is deterministic: running it again
over the same directory produces identical archives and the same hash.
When mithril.server.keepSnapshots is set, older snapshots are then removed.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg := config.FromContext(cmd.Context())
			if cfg == nil {
				return errors.New("no config found in context")
			}
			logger, err := commonRun(cmd.Context(), cfg)
			if err != nil {
				return err
			}
			// A signal cancels the uploads, and the run then removes the
			// objects it wrote instead of leaving them unlisted.
			ctx, stop := signal.NotifyContext(
				cmd.Context(), syscall.SIGINT, syscall.SIGTERM,
			)
			defer stop()
			artifact, err := runMithrilSnapshotCreate(
				ctx, cfg, dbDir, logger,
			)
			if err != nil {
				return err
			}
			fmt.Println(artifact.Hash)
			return nil
		},
	}
	cmd.Flags().StringVar(
		&dbDir, "db-dir", "", "cardano-node database directory (required)",
	)
	_ = cmd.MarkFlagRequired("db-dir")
	return cmd
}

// runMithrilSnapshotCreate produces a snapshot of dbDir into the configured
// artifact store and applies the configured retention.
func runMithrilSnapshotCreate(
	ctx context.Context,
	cfg *config.Config,
	dbDir string,
	logger *slog.Logger,
) (*mithril.CardanoDatabaseSnapshot, error) {
	server := cfg.Mithril.Server
	if server.AncillarySigningKeyFile == "" {
		return nil, errors.New(
			"mithril.server.ancillarySigningKeyFile is required",
		)
	}
	keyData, err := keystore.ReadSecretKeyFile(
		server.AncillarySigningKeyFile,
	)
	if err != nil {
		return nil, fmt.Errorf("reading ancillary signing key: %w", err)
	}
	key, err := mithril.ParseSigningKey(string(keyData))
	if err != nil {
		return nil, err
	}
	store, err := openMithrilArtifactStore(ctx, cfg)
	if err != nil {
		return nil, err
	}
	network := cfg.Network
	if network == "" {
		network = "preview"
	}
	artifact, err := mithril.CreateSnapshot(ctx, mithril.CreateSnapshotConfig{
		Network:             network,
		DBDir:               dbDir,
		AncillarySigningKey: key,
		CardanoNodeVersion:  "dingo " + version.GetVersionString(),
		Store:               store,
		Logger:              logger,
	})
	if err != nil {
		return nil, fmt.Errorf("creating snapshot: %w", err)
	}
	removed, err := mithril.PruneSnapshots(ctx, store, server.KeepSnapshots)
	if err != nil {
		return nil, fmt.Errorf("applying snapshot retention: %w", err)
	}
	for _, hash := range removed {
		logger.Info(
			"expired snapshot removed",
			"component", "mithril",
			"hash", hash,
		)
	}
	// A run reproducing a stored snapshot older than the retained ones
	// returns that snapshot, and retention has just removed it.
	if slices.Contains(removed, artifact.Hash) {
		return nil, fmt.Errorf(
			"snapshot %s is older than the newest %d and was removed by "+
				"mithril.server.keepSnapshots",
			artifact.Hash, server.KeepSnapshots,
		)
	}
	return artifact, nil
}

func openMithrilArtifactStore(
	ctx context.Context,
	cfg *config.Config,
) (mithril.ArtifactStore, error) {
	location := cfg.Mithril.Server.ArtifactStore
	if location == "" {
		return nil, errors.New("mithril.server.artifactStore is required")
	}
	return mithril.OpenArtifactStore(ctx, location)
}

func mithrilServeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Serve Mithril snapshot artifacts over HTTP",
		Long: `Serve the snapshots in mithril.server.artifactStore through the
Mithril aggregator artifact API, with range request support, on the shared
bindAddr and mithril.server.port. Set mithril.server.publicBaseUrl to the
absolute HTTP(S) origin clients use to reach this server. Artifact download
locations use this configured origin. All endpoints accept anonymous requests.
With mithril.server.aggregator.enabled, the aggregator collects signer
registrations and signatures and certifies stored snapshots.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg := config.FromContext(cmd.Context())
			if cfg == nil {
				return errors.New("no config found in context")
			}
			logger, err := commonRun(cmd.Context(), cfg)
			if err != nil {
				return err
			}
			// A signal shuts the server down gracefully.
			ctx, stop := signal.NotifyContext(
				cmd.Context(), syscall.SIGINT, syscall.SIGTERM,
			)
			defer stop()
			srv, err := newMithrilServer(ctx, cfg, logger)
			if err != nil {
				return err
			}
			ln, err := net.Listen("tcp", srv.Addr)
			if err != nil {
				return fmt.Errorf("listening on %s: %w", srv.Addr, err)
			}
			logger.Info(
				"serving Mithril snapshots on "+ln.Addr().String(),
				"component", "mithril",
			)
			return serveMithril(
				ctx, srv, ln, cfg.Mithril.Server.TLSEnabled,
				cfg.TlsCertFilePath, cfg.TlsKeyFilePath,
			)
		},
	}
}

// newMithrilServer builds the artifact server, bound to the shared bindAddr.
func newMithrilServer(
	ctx context.Context,
	cfg *config.Config,
	logger *slog.Logger,
) (*http.Server, error) {
	server := cfg.Mithril.Server
	if server.Port == 0 {
		return nil, errors.New("mithril.server.port must be set")
	}
	if server.PublicBaseURL == "" {
		return nil, errors.New("mithril.server.publicBaseUrl must be set")
	}
	if err := config.ValidateMithrilPublicBaseURL(server.PublicBaseURL); err != nil {
		return nil, fmt.Errorf("invalid mithril.server.publicBaseUrl: %w", err)
	}
	if server.TLSEnabled &&
		(cfg.TlsCertFilePath == "" || cfg.TlsKeyFilePath == "") {
		return nil, errors.New(
			"mithril.server.tlsEnabled requires tlsCertFilePath and " +
				"tlsKeyFilePath",
		)
	}
	store, err := openMithrilArtifactStore(ctx, cfg)
	if err != nil {
		return nil, err
	}
	aggregator, err := newMithrilAggregator(ctx, cfg, store)
	if err != nil {
		return nil, err
	}
	return &http.Server{
		Addr: net.JoinHostPort(
			cfg.BindAddr, strconv.FormatUint(uint64(server.Port), 10),
		),
		Handler: mithril.NewServerHandler(mithril.ServerConfig{
			Store:           store,
			PublicBaseURL:   server.PublicBaseURL,
			RedirectBaseURL: server.RedirectBaseURL,
			Aggregator:      aggregator,
			Logger:          logger,
		}),
	}, nil
}

// newMithrilAggregator builds the aggregator when mithril.server.aggregator is
// enabled, and returns nil when it is not.
func newMithrilAggregator(
	ctx context.Context,
	cfg *config.Config,
	store mithril.ArtifactStore,
) (*mithril.Aggregator, error) {
	agg := cfg.Mithril.Server.Aggregator
	if !agg.Enabled {
		return nil, nil
	}
	keyData, err := keystore.ReadSecretKeyFile(agg.GenesisSigningKeyFile)
	if err != nil {
		return nil, fmt.Errorf("reading genesis signing key: %w", err)
	}
	key, err := mithril.ParseSigningKey(string(keyData))
	if err != nil {
		return nil, err
	}
	signers, err := readMithrilStakeDistribution(agg.StakeDistributionFile)
	if err != nil {
		return nil, err
	}
	totalStake, err := sumMithrilStake(signers)
	if err != nil {
		return nil, err
	}
	network := cfg.Network
	if network == "" {
		network = "preview"
	}
	return mithril.NewAggregator(ctx, mithril.AggregatorConfig{
		Network: network,
		Epoch:   agg.Epoch,
		Parameters: mithril.ProtocolParameters{
			K: agg.K, M: agg.M, PhiF: agg.PhiF,
		},
		GenesisSigningKey:  key,
		Store:              store,
		TotalStake:         totalStake,
		CloseStakeFraction: agg.CloseStakeFraction,
		SignerOf: func(partyID string) (mithril.TrustedSigner, bool) {
			signer, ok := signers[partyID]
			return signer, ok
		},
	})
}

// sumMithrilStake returns the total stake of the distribution, and an error
// when it does not fit in a uint64.
func sumMithrilStake(
	signers map[string]mithril.TrustedSigner,
) (uint64, error) {
	var total uint64
	for party, signer := range signers {
		sum, carry := bits.Add64(total, signer.Stake, 0)
		if carry != 0 {
			return 0, fmt.Errorf(
				"stake distribution total overflows uint64 at party %q", party,
			)
		}
		total = sum
	}
	return total, nil
}

func readMithrilStakeDistribution(
	path string,
) (map[string]mithril.TrustedSigner, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening stake distribution: %w", err)
	}
	defer f.Close()
	signers, err := mithril.ParseStakeDistribution(f)
	if err != nil {
		return nil, fmt.Errorf("reading stake distribution %q: %w", path, err)
	}
	return signers, nil
}

// serveMithril serves srv on ln until ctx is done, then shuts it down. The
// listener is passed in so the bound address is known before serving starts.
func serveMithril(
	ctx context.Context,
	srv *http.Server,
	ln net.Listener,
	useTLS bool,
	certFile, keyFile string,
) error {
	errCh := make(chan error, 1)
	go func() {
		if useTLS {
			errCh <- srv.ServeTLS(ln, certFile, keyFile)
			return
		}
		errCh <- srv.Serve(ln)
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), 30*time.Second,
	)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutting down Mithril server: %w", err)
	}
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
