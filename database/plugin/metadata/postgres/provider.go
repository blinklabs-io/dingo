//go:build dingo_extra_plugins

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

package postgres

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/plugin"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type Config struct {
	Host                string        `yaml:"host"`
	Port                uint          `yaml:"port"`
	User                string        `yaml:"user"`
	Password            string        `yaml:"password"`
	Database            string        `yaml:"database"`
	SSLMode             string        `yaml:"sslMode"`
	TimeZone            string        `yaml:"timeZone"`
	DSN                 string        `yaml:"dsn"`
	PoolMaxOpenConns    int           `yaml:"poolMaxOpenConns"`
	PoolMaxIdleConns    int           `yaml:"poolMaxIdleConns"`
	PoolConnMaxLifetime time.Duration `yaml:"poolConnMaxLifetime"`
	// StatementTimeout bounds how long the server will run a single
	// statement (Postgres GUC statement_timeout, applied in
	// milliseconds). Zero leaves the server default in effect. Ignored
	// when DSN is set explicitly, same as SSLMode/TimeZone.
	StatementTimeout time.Duration `yaml:"statementTimeout"`
	// LockTimeout bounds how long a statement will wait to acquire a
	// lock before erroring (Postgres GUC lock_timeout, milliseconds).
	// Zero leaves the server default (no limit) in effect.
	LockTimeout time.Duration `yaml:"lockTimeout"`
}

func defaultConfig() Config {
	return Config{
		Host:     "localhost",
		Port:     5432,
		User:     "postgres",
		Database: "postgres",
		SSLMode:  "verify-full",
		TimeZone: "UTC",
		// StatementTimeout/LockTimeout default to zero (server default,
		// i.e. unbounded) rather than an opinionated value: an aggressive
		// default could abort a legitimate long-running migration or
		// backfill query for existing deployments that never asked for a
		// bound. Operators opt in explicitly via config.
	}
}

func RegisterProvider(host *plugin.Host) error {
	return plugin.Register(
		host,
		plugin.Descriptor{
			Capability:   plugin.CapabilityStorageMetadata,
			Name:         "postgres",
			Description:  "PostgreSQL relational database",
			DurableClose: true,
		},
		defaultConfig,
		openProvider,
	)
}

// openProvider opens the store and keeps the DSN out of every error it or
// the returned instance's Start reports.
func openProvider(
	ctx context.Context,
	cfg Config,
	deps metadata.ProviderDependencies,
) (*sqlstore.Store, plugin.Instance, error) {
	store, inst, err := openProviderInstance(ctx, cfg, deps)
	if err != nil {
		return nil, nil, redactDSNError(err)
	}
	return store, inst, nil
}

func openProviderInstance(
	ctx context.Context,
	cfg Config,
	deps metadata.ProviderDependencies,
) (*sqlstore.Store, plugin.Instance, error) {
	profile := metadata.IndexerProfile(ctx)
	if deps.CoreNamespace && profile != "" {
		return nil, nil, errors.New(
			"PostgreSQL metadata store cannot select both core and IndexerDB profile namespaces",
		)
	}
	namespace := ""
	if deps.CoreNamespace {
		var err error
		cfg, namespace, err = prepareCoreNamespace(ctx, cfg)
		if err != nil {
			return nil, nil, err
		}
	} else if profile != "" {
		var err error
		cfg, namespace, err = prepareIndexerProfileNamespace(
			ctx,
			cfg,
			profile,
		)
		if err != nil {
			return nil, nil, err
		}
	}
	store, err := openScopedStoreProfile(cfg, deps, namespace, profile)
	if err != nil {
		return nil, nil, err
	}
	return store, plugin.Lifecycle{
		StartFunc: func(ctx context.Context) error {
			// The pgx driver parses the DSN on first connect, which for
			// the configured path is here rather than at open.
			return redactDSNError(store.Start(ctx))
		},
		StopFunc: func(ctx context.Context) error {
			return store.CloseContext(ctx)
		},
	}, nil
}

func openScopedStoreProfile(
	cfg Config,
	deps metadata.ProviderDependencies,
	namespace string,
	profile string,
) (*sqlstore.Store, error) {
	if cfg.PoolMaxOpenConns < 0 ||
		cfg.PoolMaxIdleConns < 0 ||
		cfg.PoolConnMaxLifetime < 0 {
		return nil, errors.New("PostgreSQL pool limits must not be negative")
	}
	if cfg.StatementTimeout < 0 || cfg.LockTimeout < 0 {
		return nil, errors.New("PostgreSQL timeouts must not be negative")
	}
	dsn := assembleDSN(cfg)
	db, err := sqlstore.OpenGuardedDB(
		"pgx",
		dsn,
		"postgresql",
		deps.TracingEnabled,
		deps.StatementGuard,
	)
	if err != nil {
		return nil, err
	}
	maxOpen := cfg.PoolMaxOpenConns
	if maxOpen == 0 {
		maxOpen = deps.MaxConnections
	}
	if maxOpen <= 0 {
		maxOpen = 100
	}
	maxIdle := cfg.PoolMaxIdleConns
	if maxIdle == 0 {
		maxIdle = 10
	}
	connMaxLifetime := cfg.PoolConnMaxLifetime
	if connMaxLifetime == 0 {
		connMaxLifetime = time.Hour
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(connMaxLifetime)
	scope := pgScope{schema: namespace}
	registry, err := migrations.PostgresRegistry()
	if profile != "" {
		registry, err = migrations.IndexerProfileRegistry(profile, "postgres")
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	store, err := sqlstore.New(sqlstore.Config{
		GenesisStakingEmpty: deps.GenesisStakingEmpty,
		ScratchDir:          deps.DataDir,
		WriteDB:             db,
		ReadDB:              db,
		Dialect:             sqlstore.PostgresDialect(),
		Logger:              deps.Logger,
		StorageMode:         deps.StorageMode,
		IndexerProfile:      profile,
		Namespace:           namespace,
		Migrations:          registry,
		MigrationLocker: migrations.NewAdvisoryLocker(
			"postgres",
			0x64696e676f6d6574,
			30*time.Second,
		),
		BackupTo: func(ctx context.Context, dstPath string) error {
			return backupPostgres(ctx, dsn, dstPath, scope)
		},
		RestoreFrom: func(ctx context.Context, srcPath string) error {
			return restorePostgres(ctx, dsn, srcPath, scope)
		},
		Reset: func(ctx context.Context) error {
			return resetDatabase(ctx, db, scope)
		},
		CheckRestoreTarget: func(ctx context.Context) error {
			_, err := tablesForReset(ctx, db, scope)
			if err != nil && namespace != "" {
				return fmt.Errorf(
					"the consensus schema %q beside the IndexerDB is not empty; drop it with DROP SCHEMA %s CASCADE to restore into it: %w",
					namespace,
					pgQuoteIdentifier(namespace),
					err,
				)
			}
			return err
		},
		ValidateBackup: validatePostgresBackup,
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func assembleDSN(cfg Config) string {
	if cfg.DSN != "" {
		return cfg.DSN
	}
	connectionURL := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, cfg.Password),
		Host: net.JoinHostPort(
			cfg.Host,
			strconv.FormatUint(uint64(cfg.Port), 10),
		),
		Path: cfg.Database,
	}
	query := connectionURL.Query()
	if cfg.SSLMode != "" {
		query.Set("sslmode", cfg.SSLMode)
	}
	if cfg.TimeZone != "" {
		query.Set("timezone", cfg.TimeZone)
	}
	// statement_timeout and lock_timeout are ordinary session GUCs; pgx
	// applies any DSN query key it doesn't recognize as a libpq connection
	// key as a runtime parameter set on every new connection, in the units
	// Postgres itself expects (milliseconds).
	if cfg.StatementTimeout > 0 {
		query.Set(
			"statement_timeout",
			strconv.FormatInt(millisecondsRoundUp(cfg.StatementTimeout), 10),
		)
	}
	if cfg.LockTimeout > 0 {
		query.Set(
			"lock_timeout",
			strconv.FormatInt(millisecondsRoundUp(cfg.LockTimeout), 10),
		)
	}
	connectionURL.RawQuery = query.Encode()
	return connectionURL.String()
}

// millisecondsRoundUp converts d to whole milliseconds, rounding a
// sub-millisecond remainder up rather than truncating it away like
// time.Duration.Milliseconds() does. Truncating would silently turn any
// positive sub-millisecond configured value (e.g. 500us) into "0", which
// disables the timeout instead of applying the shortest one the server can
// express. Only called for d > 0.
func millisecondsRoundUp(d time.Duration) int64 {
	ms := d / time.Millisecond
	if d%time.Millisecond != 0 {
		ms++
	}
	return int64(ms)
}
