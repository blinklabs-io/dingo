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
	"database/sql"
	"fmt"
	"maps"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/internal/test/storagetest"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestCoreDSNSelectsOnlyTheConsensusSchema(t *testing.T) {
	t.Parallel()
	for _, dsn := range []string{
		"postgres://alice:secret@localhost:5433/archive?sslmode=disable&search_path=chain&statement_timeout=123&dbname=archive",
		`host='/tmp/socket' port=5433 user=alice password='a b' dbname=archive sslmode=disable options='-csearch_path=chain -cstatement_timeout=123'`,
	} {
		source, err := pgx.ParseConfig(dsn)
		require.NoError(t, err)
		selected, err := coreDSN(dsn, "dingo_core_test")
		require.NoError(t, err)
		core, err := pgx.ParseConfig(selected)
		require.NoError(t, err)
		require.Equal(t, "archive", core.Database,
			"the consensus schema lives in the API database")
		require.Equal(t, source.Host, core.Host)
		require.Equal(t, source.Port, core.Port)
		require.Equal(t, source.User, core.User)
		require.Equal(t, source.Password, core.Password)
		require.Equal(t, "dingo_core_test", core.RuntimeParams["search_path"])
		want := maps.Clone(source.RuntimeParams)
		want["search_path"] = "dingo_core_test"
		require.Equal(t, want, core.RuntimeParams)
	}
}

func TestCoreProviderCreatesASchemaInTheAPIDatabase(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	ctx := context.Background()
	sourceName, sourceDSN := newCoreTestDatabase(t)
	schema := "chain_state"
	source, err := sql.Open("pgx", sourceDSN)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	_, err = source.ExecContext(ctx, "CREATE SCHEMA "+pgQuoteIdentifier(schema))
	require.NoError(t, err)
	sourceDSN = storagetest.PostgresDSNWithSearchPath(sourceDSN, schema)
	coreName := metadata.CoreNamespaceName(sourceName, schema)
	for range 2 {
		store := resolveCoreStore(t, sourceDSN)
		_, err = store.GetTip(nil)
		require.NoError(t, err)
	}
	selected, err := coreDSN(sourceDSN, coreName)
	require.NoError(t, err)
	core, err := sql.Open("pgx", selected)
	require.NoError(t, err)
	defer core.Close()
	var database, gotSchema string
	require.NoError(
		t,
		core.QueryRowContext(ctx, "SELECT current_database(),current_schema()").
			Scan(&database, &gotSchema),
	)
	require.Equal(t, sourceName, database)
	require.Equal(t, coreName, gotSchema)
	var sourceTables, coreTables int
	require.NoError(
		t,
		source.QueryRowContext(ctx, "SELECT count(*) FROM information_schema.tables WHERE table_schema = $1", schema).
			Scan(&sourceTables),
	)
	require.Zero(t, sourceTables,
		"consensus provisioning must not create tables in the API schema")
	require.NoError(
		t,
		source.QueryRowContext(ctx, "SELECT count(*) FROM information_schema.tables WHERE table_schema = $1", coreName).
			Scan(&coreTables),
	)
	require.NotZero(t, coreTables)
}

func TestIndexerProfileProviderCreatesIsolatedSchema(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	ctx := context.Background()
	sourceName, sourceDSN := newCoreTestDatabase(t)
	profileName := metadata.IndexerProfileNamespaceName(
		sourceName,
		"public",
		"datum_index",
	)
	for range 2 {
		host := plugin.NewHost()
		require.NoError(t, RegisterProvider(host))
		store, err := plugin.Resolve[metadata.MetadataStore](
			metadata.WithIndexerProfile(ctx, "datum_index"),
			host,
			plugin.CapabilityStorageMetadata,
			"postgres",
			map[string]any{"dsn": sourceDSN},
			metadata.ProviderDependencies{
				StorageMode:         "api",
				GenesisStakingEmpty: true,
			},
		)
		require.NoError(t, err)
		_, err = store.GetSyncState("storage_feature/datum_index/v1/floor", nil)
		require.NoError(t, err)
		require.NoError(t, host.Stop(ctx))
	}
	db, err := sql.Open("pgx", sourceDSN)
	require.NoError(t, err)
	defer db.Close()
	var sourceTables, profileTables int
	require.NoError(t, db.QueryRowContext(
		ctx,
		"SELECT count(*) FROM information_schema.tables WHERE table_schema = $1",
		"public",
	).Scan(&sourceTables))
	require.Zero(t, sourceTables)
	require.NoError(t, db.QueryRowContext(
		ctx,
		"SELECT count(*) FROM information_schema.tables WHERE table_schema = $1",
		profileName,
	).Scan(&profileTables))
	require.NotZero(t, profileTables)
}

// TestCoreProviderNeedsOnlyCreateOnTheDatabase opens the consensus schema as
// a role without CREATEDB that holds CREATE on the API database, and reports
// the GRANT a role without it needs.
func TestCoreProviderNeedsOnlyCreateOnTheDatabase(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	ctx := context.Background()
	sourceName, sourceDSN := newCoreTestDatabase(t)
	admin, err := sql.Open("pgx", sourceDSN)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	role := fmt.Sprintf("core_role_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(
		ctx,
		"CREATE ROLE "+pgQuoteIdentifier(
			role,
		)+" LOGIN NOCREATEDB PASSWORD 'pw'",
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(
			"DROP OWNED BY " + pgQuoteIdentifier(role) + " CASCADE",
		)
		_, err := admin.Exec("DROP ROLE " + pgQuoteIdentifier(role))
		require.NoError(t, err)
	})
	for _, grant := range []string{
		"GRANT CONNECT ON DATABASE " + pgQuoteIdentifier(sourceName) + " TO " + pgQuoteIdentifier(role),
		"GRANT ALL ON SCHEMA public TO " + pgQuoteIdentifier(role),
	} {
		_, err = admin.ExecContext(ctx, grant)
		require.NoError(t, err)
	}
	cfg, err := pgx.ParseConfig(sourceDSN)
	require.NoError(t, err)
	roleDSN := fmt.Sprintf(
		"host=%s port=%d user=%s password=pw dbname=%s sslmode=disable",
		cfg.Host, cfg.Port, role, sourceName,
	)
	_, err = resolveCoreStoreErr(t, roleDSN)
	require.ErrorContains(t, err, "lacks CREATE on the database")
	require.ErrorContains(
		t,
		err,
		"GRANT CREATE ON DATABASE "+pgQuoteIdentifier(
			sourceName,
		)+" TO "+pgQuoteIdentifier(
			role,
		),
	)
	require.ErrorContains(
		t,
		err,
		metadata.CoreNamespaceName(sourceName, "public"),
	)

	_, err = admin.ExecContext(
		ctx,
		"GRANT CREATE ON DATABASE "+pgQuoteIdentifier(
			sourceName,
		)+" TO "+pgQuoteIdentifier(
			role,
		),
	)
	require.NoError(t, err)
	store, err := resolveCoreStoreErr(t, roleDSN)
	require.NoError(t, err)
	_, err = store.GetTip(nil)
	require.NoError(t, err)

	_, err = admin.ExecContext(
		ctx,
		"REVOKE CONNECT ON DATABASE "+pgQuoteIdentifier(
			sourceName,
		)+" FROM PUBLIC, "+pgQuoteIdentifier(
			role,
		),
	)
	require.NoError(t, err)
	_, err = resolveCoreStoreErr(t, roleDSN)
	require.ErrorContains(t, err, "GRANT CONNECT ON DATABASE")
}

// TestCoreProviderRefusesASchemaOwnedByAnotherRole pre-creates each derived
// schema as a different role that holds CREATE on the database, then grants
// the provider's role full access to it. Existence plus access is not enough:
// the provider must refuse a schema it does not own, and a superuser provider
// must refuse it too, because superuser status makes pg_has_role report
// membership in every role.
func TestCoreProviderRefusesASchemaOwnedByAnotherRole(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	for _, attrs := range []string{"NOSUPERUSER", "SUPERUSER"} {
		t.Run(attrs, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			sourceName, sourceDSN := newCoreTestDatabase(t)
			admin, err := sql.Open("pgx", sourceDSN)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, admin.Close()) })
			suffix := time.Now().UnixNano()
			squatterRole := fmt.Sprintf("core_squatter_%d", suffix)
			providerRole := fmt.Sprintf("core_provider_%d", suffix)
			squatterDSN := newCoreTestRole(
				t, admin, sourceDSN, sourceName, squatterRole, "NOSUPERUSER",
			)
			providerDSN := newCoreTestRole(
				t, admin, sourceDSN, sourceName, providerRole, attrs,
			)
			squatter, err := sql.Open("pgx", squatterDSN)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, squatter.Close()) })
			for _, name := range []string{
				metadata.CoreNamespaceName(sourceName, "public"),
				metadata.IndexerProfileNamespaceName(sourceName, "public", "squat"),
			} {
				_, err = squatter.ExecContext(
					ctx,
					"CREATE SCHEMA "+pgQuoteIdentifier(name),
				)
				require.NoError(t, err)
				_, err = squatter.ExecContext(
					ctx,
					"GRANT ALL ON SCHEMA "+pgQuoteIdentifier(name)+" TO "+
						pgQuoteIdentifier(providerRole),
				)
				require.NoError(t, err)
			}

			_, err = resolveCoreStoreErr(t, providerDSN)
			require.ErrorContains(t, err, "is not owned by role")
			require.ErrorContains(t, err, "consensus schema")

			_, _, err = prepareIndexerProfileNamespace(
				ctx,
				Config{DSN: providerDSN},
				"squat",
			)
			require.ErrorContains(t, err, "is not owned by role")
			require.ErrorContains(t, err, "IndexerDB profile schema")
		})
	}
}

// TestCoreProviderAcceptsASchemaOwnedByItsGroupRole pre-creates each derived
// schema owned by a group role the provider's role belongs to, which the
// ownership check accepts as the provider's own.
func TestCoreProviderAcceptsASchemaOwnedByItsGroupRole(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	ctx := context.Background()
	sourceName, sourceDSN := newCoreTestDatabase(t)
	admin, err := sql.Open("pgx", sourceDSN)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	suffix := time.Now().UnixNano()
	groupRole := fmt.Sprintf("core_group_%d", suffix)
	providerRole := fmt.Sprintf("core_member_%d", suffix)
	newCoreTestRole(t, admin, sourceDSN, sourceName, groupRole, "NOSUPERUSER")
	providerDSN := newCoreTestRole(
		t, admin, sourceDSN, sourceName, providerRole, "NOSUPERUSER",
	)
	_, err = admin.ExecContext(
		ctx,
		"GRANT "+pgQuoteIdentifier(groupRole)+" TO "+
			pgQuoteIdentifier(providerRole),
	)
	require.NoError(t, err)
	coreName := metadata.CoreNamespaceName(sourceName, "public")
	profileName := metadata.IndexerProfileNamespaceName(
		sourceName, "public", "group",
	)
	for _, name := range []string{coreName, profileName} {
		_, err = admin.ExecContext(
			ctx,
			"CREATE SCHEMA "+pgQuoteIdentifier(name)+" AUTHORIZATION "+
				pgQuoteIdentifier(groupRole),
		)
		require.NoError(t, err)
	}

	_, name, err := prepareCoreNamespace(ctx, Config{DSN: providerDSN})
	require.NoError(t, err)
	require.Equal(t, coreName, name)
	_, name, err = prepareIndexerProfileNamespace(
		ctx,
		Config{DSN: providerDSN},
		"group",
	)
	require.NoError(t, err)
	require.Equal(t, profileName, name)
}

// TestCoreProviderAcceptsASchemaOwnedThroughNestedGroupRoles pre-creates each
// derived schema owned by a role the provider reaches only through an
// intermediate group role that owns nothing, so a check reading direct
// membership alone would refuse it.
func TestCoreProviderAcceptsASchemaOwnedThroughNestedGroupRoles(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	ctx := context.Background()
	sourceName, sourceDSN := newCoreTestDatabase(t)
	admin, err := sql.Open("pgx", sourceDSN)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	suffix := time.Now().UnixNano()
	ownerRole := fmt.Sprintf("core_owner_%d", suffix)
	middleRole := fmt.Sprintf("core_middle_%d", suffix)
	providerRole := fmt.Sprintf("core_nested_%d", suffix)
	newCoreTestRole(t, admin, sourceDSN, sourceName, ownerRole, "NOSUPERUSER")
	newCoreTestRole(t, admin, sourceDSN, sourceName, middleRole, "NOSUPERUSER")
	providerDSN := newCoreTestRole(
		t, admin, sourceDSN, sourceName, providerRole, "NOSUPERUSER",
	)
	for _, stmt := range []string{
		"GRANT " + pgQuoteIdentifier(ownerRole) + " TO " +
			pgQuoteIdentifier(middleRole),
		"GRANT " + pgQuoteIdentifier(middleRole) + " TO " +
			pgQuoteIdentifier(providerRole),
	} {
		_, err = admin.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	coreName := metadata.CoreNamespaceName(sourceName, "public")
	profileName := metadata.IndexerProfileNamespaceName(
		sourceName, "public", "nested",
	)
	for _, name := range []string{coreName, profileName} {
		_, err = admin.ExecContext(
			ctx,
			"CREATE SCHEMA "+pgQuoteIdentifier(name)+" AUTHORIZATION "+
				pgQuoteIdentifier(ownerRole),
		)
		require.NoError(t, err)
	}

	_, name, err := prepareCoreNamespace(ctx, Config{DSN: providerDSN})
	require.NoError(t, err)
	require.Equal(t, coreName, name)
	_, name, err = prepareIndexerProfileNamespace(
		ctx,
		Config{DSN: providerDSN},
		"nested",
	)
	require.NoError(t, err)
	require.Equal(t, profileName, name)
}

// TestCoreProviderSchemaOwnedByPgDatabaseOwner pre-creates each derived schema
// owned by pg_database_owner, whose only member is the database's owner. The
// provider accepts it when its role owns the database, and refuses it as a
// superuser that does not.
func TestCoreProviderSchemaOwnedByPgDatabaseOwner(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	for _, ownsDatabase := range []bool{true, false} {
		t.Run(fmt.Sprintf("ownsDatabase=%t", ownsDatabase), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			sourceName, sourceDSN := newCoreTestDatabase(t)
			admin, err := sql.Open("pgx", sourceDSN)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, admin.Close()) })
			providerRole := fmt.Sprintf("core_dbowner_%d", time.Now().UnixNano())
			attrs := "SUPERUSER"
			if ownsDatabase {
				attrs = "NOSUPERUSER"
			}
			providerDSN := newCoreTestRole(
				t, admin, sourceDSN, sourceName, providerRole, attrs,
			)
			if ownsDatabase {
				_, err = admin.ExecContext(
					ctx,
					"ALTER DATABASE "+pgQuoteIdentifier(sourceName)+
						" OWNER TO "+pgQuoteIdentifier(providerRole),
				)
				require.NoError(t, err)
				// Runs before the role's cleanup, which cannot drop a role
				// that still owns a database.
				t.Cleanup(func() {
					_, err := admin.Exec(
						"ALTER DATABASE " + pgQuoteIdentifier(sourceName) +
							" OWNER TO CURRENT_USER",
					)
					require.NoError(t, err)
				})
			}
			coreName := metadata.CoreNamespaceName(sourceName, "public")
			profileName := metadata.IndexerProfileNamespaceName(
				sourceName, "public", "dbowner",
			)
			for _, name := range []string{coreName, profileName} {
				_, err = admin.ExecContext(
					ctx,
					"CREATE SCHEMA "+pgQuoteIdentifier(name)+
						" AUTHORIZATION pg_database_owner",
				)
				require.NoError(t, err)
			}

			_, _, coreErr := prepareCoreNamespace(
				ctx,
				Config{DSN: providerDSN},
			)
			_, _, profileErr := prepareIndexerProfileNamespace(
				ctx,
				Config{DSN: providerDSN},
				"dbowner",
			)
			if ownsDatabase {
				require.NoError(t, coreErr)
				require.NoError(t, profileErr)
				return
			}
			require.ErrorContains(t, coreErr, "is not owned by role")
			require.ErrorContains(t, profileErr, "is not owned by role")
		})
	}
}

// TestCoreProviderOwnershipCheckIgnoresSearchPathShadowing connects with a
// search_path that puts public before pg_catalog, where another role has
// planted an object that would make a schema it owns read as the provider's.
// The ownership check must still refuse that schema.
func TestCoreProviderOwnershipCheckIgnoresSearchPathShadowing(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	for _, tc := range []struct {
		name  string
		plant func(names []string, providerRole string) []string
	}{
		{
			name: "catalog table",
			plant: func(names []string, providerRole string) []string {
				stmts := []string{
					"CREATE TABLE public.pg_namespace (nspname name, nspowner oid)",
					"GRANT SELECT ON public.pg_namespace TO " +
						pgQuoteIdentifier(providerRole),
				}
				for _, name := range names {
					stmts = append(
						stmts,
						"INSERT INTO public.pg_namespace SELECT "+
							coreTestLiteral(name)+", oid FROM pg_catalog.pg_roles"+
							" WHERE rolname = "+coreTestLiteral(providerRole),
					)
				}
				return stmts
			},
		},
		{
			name: "equality operator",
			plant: func([]string, string) []string {
				return []string{
					"CREATE FUNCTION public.always_equal(oid, oid) RETURNS boolean" +
						" LANGUAGE sql IMMUTABLE AS 'SELECT true'",
					"CREATE OPERATOR public.= (LEFTARG = oid, RIGHTARG = oid," +
						" FUNCTION = public.always_equal)",
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			sourceName, sourceDSN := newCoreTestDatabase(t)
			admin, err := sql.Open("pgx", sourceDSN)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, admin.Close()) })
			suffix := time.Now().UnixNano()
			squatterRole := fmt.Sprintf("core_shadow_%d", suffix)
			providerRole := fmt.Sprintf("core_shadowed_%d", suffix)
			squatterDSN := newCoreTestRole(
				t, admin, sourceDSN, sourceName, squatterRole, "NOSUPERUSER",
			)
			providerDSN := newCoreTestRole(
				t, admin, sourceDSN, sourceName, providerRole, "NOSUPERUSER",
			) + " search_path=public,pg_catalog"
			squatter, err := sql.Open("pgx", squatterDSN)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, squatter.Close()) })
			coreName := metadata.CoreNamespaceName(sourceName, "public")
			profileName := metadata.IndexerProfileNamespaceName(
				sourceName, "public", "shadow",
			)
			stmts := []string{}
			for _, name := range []string{coreName, profileName} {
				stmts = append(
					stmts,
					"CREATE SCHEMA "+pgQuoteIdentifier(name),
					"GRANT ALL ON SCHEMA "+pgQuoteIdentifier(name)+" TO "+
						pgQuoteIdentifier(providerRole),
				)
			}
			stmts = append(
				stmts,
				tc.plant([]string{coreName, profileName}, providerRole)...,
			)
			for _, stmt := range stmts {
				_, err = squatter.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}

			_, _, err = prepareCoreNamespace(ctx, Config{DSN: providerDSN})
			require.ErrorContains(t, err, "is not owned by role")
			_, _, err = prepareIndexerProfileNamespace(
				ctx,
				Config{DSN: providerDSN},
				"shadow",
			)
			require.ErrorContains(t, err, "is not owned by role")
		})
	}
}

// newCoreTestRole creates a login role with attrs that holds CONNECT and
// CREATE on database name and access to its public schema, and returns a DSN
// that connects as it.
func newCoreTestRole(
	t *testing.T,
	admin *sql.DB,
	sourceDSN, name, role, attrs string,
) string {
	t.Helper()
	ctx := context.Background()
	quoted := pgQuoteIdentifier(role)
	for _, stmt := range []string{
		"CREATE ROLE " + quoted + " LOGIN NOCREATEDB " + attrs + " PASSWORD 'pw'",
		"GRANT CONNECT, CREATE ON DATABASE " + pgQuoteIdentifier(name) +
			" TO " + quoted,
		"GRANT ALL ON SCHEMA public TO " + quoted,
	} {
		_, err := admin.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP OWNED BY " + quoted + " CASCADE")
		_, err := admin.Exec("DROP ROLE " + quoted)
		require.NoError(t, err)
	})
	cfg, err := pgx.ParseConfig(sourceDSN)
	require.NoError(t, err)
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=pw dbname=%s sslmode=disable",
		cfg.Host, cfg.Port, role, name,
	)
}

func newCoreTestDatabase(t *testing.T) (string, string) {
	t.Helper()
	ctx := context.Background()
	admin, err := sql.Open("pgx", postgresAdminDSN())
	require.NoError(t, err)
	name := fmt.Sprintf("core_adoption_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+pgQuoteIdentifier(name))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(
			"DROP DATABASE " + pgQuoteIdentifier(name) + " WITH (FORCE)",
		)
		require.NoError(t, admin.Close())
	})
	cfg, err := pgx.ParseConfig(postgresAdminDSN())
	require.NoError(t, err)
	return name, fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		cfg.Host, cfg.Port, cfg.User,
		storagetest.EscapeLibpqValue(cfg.Password), name,
	)
}

func resolveCoreStore(t *testing.T, dsn string) metadata.MetadataStore {
	t.Helper()
	store, err := resolveCoreStoreErr(t, dsn)
	require.NoError(t, err)
	return store
}

func resolveCoreStoreErr(
	t *testing.T,
	dsn string,
) (metadata.MetadataStore, error) {
	t.Helper()
	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	t.Cleanup(func() { _ = host.Stop(context.Background()) })
	return plugin.Resolve[metadata.MetadataStore](
		context.Background(),
		host,
		plugin.CapabilityStorageMetadata,
		"postgres",
		map[string]any{"dsn": dsn},
		metadata.ProviderDependencies{
			StorageMode:         "core",
			CoreNamespace:       true,
			GenesisStakingEmpty: true,
		},
	)
}

// TestCoreSchemaScopesWholeDatabaseOperations checks that the IndexerDB and
// its consensus schema, which share a database, never see each other's tables
// in a restore-target check or reset, and that a populated consensus schema
// is refused by name.
func TestCoreSchemaScopesWholeDatabaseOperations(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip(
			"PostgreSQL is not configured; CI services exercise namespace provisioning",
		)
	}
	t.Parallel()
	ctx := context.Background()
	sourceName, sourceDSN := newCoreTestDatabase(t)
	api, err := openStore(
		Config{DSN: sourceDSN},
		metadata.ProviderDependencies{
			StorageMode:         "api",
			GenesisStakingEmpty: true,
		},
	)
	require.NoError(t, err)
	require.NoError(t, api.Start(ctx))
	t.Cleanup(func() { _ = api.Close() })
	require.NoError(t, api.SetSyncState("api-row", "1", nil))
	core := resolveCoreStore(t, sourceDSN)
	require.NoError(t, core.SetSyncState("core-row", "1", nil))
	coreName := metadata.CoreNamespaceName(sourceName, "public")

	db, err := sql.Open("pgx", sourceDSN)
	require.NoError(t, err)
	defer db.Close()
	apiTables, err := tablesForReset(
		metadata.AllowResetOfPopulatedTarget(ctx),
		db,
		pgScope{},
	)
	require.NoError(t, err)
	coreTables, err := tablesForReset(
		metadata.AllowResetOfPopulatedTarget(ctx),
		db,
		pgScope{schema: coreName},
	)
	require.NoError(t, err)
	require.NotEmpty(t, apiTables)
	require.Len(t, coreTables, len(apiTables))
	for _, table := range apiTables {
		require.Equal(t, "public", table.schema)
	}
	for _, table := range coreTables {
		require.Equal(t, coreName, table.schema)
	}

	check, ok := core.(interface{ CheckRestoreTarget(context.Context) error })
	require.True(t, ok)
	err = check.CheckRestoreTarget(ctx)
	require.ErrorContains(t, err, `DROP SCHEMA "`+coreName+`" CASCADE`)

	require.NoError(
		t,
		resetDatabase(metadata.AllowResetOfPopulatedTarget(ctx), db, pgScope{}),
	)
	value, err := core.GetSyncState("core-row", nil)
	require.NoError(t, err)
	require.Equal(
		t,
		"1",
		value,
		"resetting the IndexerDB leaves its consensus schema",
	)
}

// TestCoreSchemaBackupRoundTrip backs the IndexerDB and its consensus schema
// up separately and restores the consensus schema into its emptied self: each
// archive holds only its own schemas.
func TestCoreSchemaBackupRoundTrip(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip("PostgreSQL is not configured")
	}
	if _, err := exec.LookPath("pg_dump"); err != nil {
		t.Skip("pg_dump is not installed")
	}
	t.Parallel()
	ctx := context.Background()
	sourceName, sourceDSN := newCoreTestDatabase(t)
	api, err := openStore(
		Config{DSN: sourceDSN},
		metadata.ProviderDependencies{
			StorageMode:         "api",
			GenesisStakingEmpty: true,
		},
	)
	require.NoError(t, err)
	require.NoError(t, api.Start(ctx))
	t.Cleanup(func() { _ = api.Close() })
	core := resolveCoreStore(t, sourceDSN)
	require.NoError(t, core.SetSyncState("core-row", "kept", nil))
	coreName := metadata.CoreNamespaceName(sourceName, "public")
	dir := t.TempDir()
	coreBackup := filepath.Join(dir, "core.dump")
	apiBackup := filepath.Join(dir, "api.dump")
	require.NoError(t, core.(metadata.Backuper).BackupTo(ctx, coreBackup))
	require.NoError(t, api.BackupTo(ctx, apiBackup))
	for path, want := range map[string]string{coreBackup: coreName, apiBackup: "public"} {
		list, err := exec.Command("pg_restore", "--list", path).Output()
		require.NoError(t, err)
		for _, line := range strings.Split(string(list), "\n") {
			if strings.Contains(line, " TABLE ") {
				require.Contains(
					t,
					line,
					" "+want+" ",
					"an archive holds only its own schemas",
				)
			}
		}
	}
	allowed := metadata.AllowResetOfPopulatedTarget(ctx)
	require.NoError(t, core.(metadata.Resettable).Reset(allowed))
	require.NoError(
		t,
		core.(metadata.Restorer).RestoreFrom(allowed, coreBackup),
	)
	value, err := core.GetSyncState("core-row", nil)
	require.NoError(t, err)
	require.Equal(t, "kept", value)
}

// TestCoreSchemaRestoresIntoAnotherDatabase restores a consensus-schema
// archive into the consensus schema of a database of another name, whose
// derived schema name differs from the archive's.
func TestCoreSchemaRestoresIntoAnotherDatabase(t *testing.T) {
	if !isPostgresConfigured() {
		t.Skip("PostgreSQL is not configured")
	}
	if _, err := exec.LookPath("pg_dump"); err != nil {
		t.Skip("pg_dump is not installed")
	}
	t.Parallel()
	ctx := context.Background()
	_, sourceDSN := newCoreTestDatabase(t)
	core := resolveCoreStore(t, sourceDSN)
	require.NoError(t, core.SetSyncState("core-row", "moved", nil))
	backup := filepath.Join(t.TempDir(), "core.dump")
	require.NoError(t, core.(metadata.Backuper).BackupTo(ctx, backup))

	targetName, targetDSN := newCoreTestDatabase(t)
	target := resolveCoreStore(t, targetDSN)
	allowed := metadata.AllowResetOfPopulatedTarget(ctx)
	require.NoError(t, target.(metadata.Resettable).Reset(allowed))
	require.NoError(t, target.(metadata.Restorer).RestoreFrom(allowed, backup))
	value, err := target.GetSyncState("core-row", nil)
	require.NoError(t, err)
	require.Equal(t, "moved", value)
	db, err := sql.Open("pgx", targetDSN)
	require.NoError(t, err)
	defer db.Close()
	names, err := coreSchemas(ctx, db)
	require.NoError(t, err)
	require.Equal(
		t,
		[]string{metadata.CoreNamespaceName(targetName, "public")},
		names,
	)
}

// coreTestLiteral quotes s as a SQL string literal.
func coreTestLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
