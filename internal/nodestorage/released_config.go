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

package nodestorage

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite"
	"github.com/blinklabs-io/dingo/internal/config"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	ouroboros "github.com/blinklabs-io/gouroboros"
)

// MigrateReleased returns the StorageDependencies.MigrateReleased of the
// ledger database cfg configures: the move of a v0.94.2 database's ledger
// state out of its metadata store, run before anything opens the ledger's
// database. nodeCfg may be nil, in which case it is loaded from cfg when a
// migration runs.
func MigrateReleased(
	cfg *config.Config,
	dbConfig *database.Config,
	nodeCfg *cardano.CardanoNodeConfig,
	logger *slog.Logger,
) func(
	context.Context,
	database.Stores,
	func(context.Context) (metadata.MetadataStore, func() error, error),
) error {
	return func(
		ctx context.Context,
		stores database.Stores,
		openMetadata func(context.Context) (metadata.MetadataStore, func() error, error),
	) error {
		state, err := database.ReadLedgerStoreState(stores.Blob)
		if err != nil {
			return err
		}
		if state == database.LedgerStoreCurrent {
			pending, err := HasReleasedSQLiteCleanupPending(stores.Blob)
			if err != nil || !pending {
				return err
			}
			metadataDir, err := resolveReleasedMetadataDataDir(cfg, dbConfig)
			if err != nil {
				return err
			}
			return ReleasedMigration{
				Config:          dbConfig,
				Blob:            stores.Blob,
				UtxoSet:         UtxoSetConfig{DataDir: cfg.DatabasePath},
				MetadataDataDir: metadataDir,
				Logger:          logger,
			}.ResumeSQLiteCleanup()
		}
		if state != database.LedgerStoreReleased {
			return nil
		}
		if nodeCfg == nil {
			if nodeCfg, err = LoadNodeConfig(cfg); err != nil {
				return err
			}
		}
		metadataDir, err := resolveReleasedMetadataDataDir(cfg, dbConfig)
		if err != nil {
			return err
		}
		_, err = ReleasedMigration{
			Config:                     dbConfig,
			Blob:                       stores.Blob,
			Immutable:                  stores.Immutable,
			OpenMetadata:               openMetadata,
			UtxoSet:                    releasedUtxoSetConfig(cfg, nodeCfg, logger),
			MetadataDataDir:            metadataDir,
			Logger:                     logger,
			RewindBlocks:               SecurityParam(nodeCfg),
			DelegatorInactivityEnabled: cfg.DelegatorInactivityEnabled,
			DelegatorInactivity:        cfg.DelegatorInactivity,
		}.Run(ctx)
		return err
	}
}

func resolveReleasedMetadataDataDir(
	cfg *config.Config,
	dbConfig *database.Config,
) (string, error) {
	if dbConfig == nil {
		return "", nil
	}
	return ResolveReleasedMetadataDataDir(
		dbConfig.MetadataPlugin,
		cfg.Plugins.Storage.Metadata.Config,
		cfg.DatabasePath,
	)
}

// ResolveReleasedMetadataDataDir resolves the directory holding the v0.94.2
// SQLite metadata database files for metadataPlugin and rawMetadataConfig,
// falling back to defaultDataDir when no provider-level dataDir override is
// configured. Returns "" when metadataPlugin is not "sqlite".
func ResolveReleasedMetadataDataDir(
	metadataPlugin string,
	rawMetadataConfig map[string]any,
	defaultDataDir string,
) (string, error) {
	if metadataPlugin != sqlite.ProviderName {
		return "", nil
	}
	var sqliteCfg sqlite.Config
	if err := hostplugin.DecodeConfig(
		rawMetadataConfig,
		&sqliteCfg,
	); err != nil {
		return "", fmt.Errorf("decode sqlite metadata config: %w", err)
	}
	return sqlite.ResolveDataDir(sqliteCfg, defaultDataDir), nil
}

// releasedUtxoSetConfig is the live UTxO set a v0.94.2 migration moves the
// ledger state into, opened at the database path cfg configures and sized as
// the node sizes it.
func releasedUtxoSetConfig(
	cfg *config.Config,
	nodeCfg *cardano.CardanoNodeConfig,
	logger *slog.Logger,
) UtxoSetConfig {
	return UtxoSetConfig{
		DataDir:           cfg.DatabasePath,
		Logger:            logger,
		CardanoNodeConfig: nodeCfg,
		BlockCacheSize:    cfg.LedgerUtxoBlockCacheSize,
		MemTableSize:      cfg.LedgerUtxoMemTableSize,
	}
}

// LoadNodeConfig loads the explicit Cardano configuration or selects the
// embedded configuration by network name, then magic. Only a caller with
// neither identity gets Preview.
//
// The default configuration seeds the network name with Preview, so a
// Preview name no source supplied is only a placeholder: when a magic of
// another network is set, the magic selects the configuration. A name an
// operator supplied (see config.Provenance) is kept, even against a
// conflicting magic; the node refuses that pairing when it compares the
// configured magic with the genesis.
func LoadNodeConfig(cfg *config.Config) (*cardano.CardanoNodeConfig, error) {
	path := cfg.CardanoConfig
	network := cfg.Network
	if path == "" {
		impliedPreview := network == ouroboros.NetworkCardanoPreview.Name &&
			!cfg.Provenance().IsExplicit("Network") &&
			cfg.NetworkMagic != ouroboros.NetworkCardanoPreview.NetworkMagic
		if (network == "" || impliedPreview) && cfg.NetworkMagic != 0 {
			known, ok := ouroboros.NetworkByNetworkMagic(cfg.NetworkMagic)
			if !ok {
				return nil, fmt.Errorf(
					"no embedded configuration for network magic %d: set cardanoConfig",
					cfg.NetworkMagic,
				)
			}
			network = known.Name
		}
		if network == "" {
			network = ouroboros.NetworkCardanoPreview.Name
		}
		path = cardano.EmbeddedConfigPath(network)
	}
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		path, network, cardano.EmbeddedConfigFS,
	)
	if err != nil {
		return nil, fmt.Errorf("loading cardano node config: %w", err)
	}
	return nodeCfg, nil
}
