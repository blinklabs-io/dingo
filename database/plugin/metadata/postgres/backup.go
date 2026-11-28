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
	"bytes"
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	"github.com/jackc/pgx/v5/pgconn"
)

// runPgDump invokes pg_dump, indirected through a variable so a test can
// inject a failure at this exact point deterministically, mirroring
// sqlite's runVacuumInto seam.
var runPgDump = func(ctx context.Context, env []string, dstPath string, scope []string) error {
	args := append([]string{
		"--format=custom",
		"--no-password",
		"--file=" + dstPath,
	}, scope...)
	cmd := exec.CommandContext( //nolint:gosec // G204: dstPath is our own staging temp path and scope a derived schema name, not user input
		ctx,
		"pg_dump",
		args...,
	)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("pg_dump: %w: %s", err, stderr.String())
	}
	return nil
}

// pgRestoreArgs builds pg_restore's argv, factored out of runPgRestore so a
// unit test can check the built flags directly without actually running
// pg_restore (which needs a real server). Unlike pg_dump, pg_restore does
// not fall back to PGDATABASE alone to pick a connection target -- it
// requires one of -d/--dbname or -f/--file explicitly on the command line,
// and previously omitting it here made every restore fail outright with
// "one of -d/--dbname and -f/--file must be specified" -- so the database
// name is passed as an argument even though every other connection
// parameter travels via env (see connEnv).
func pgRestoreArgs(database, srcPath string) []string {
	return []string{
		"--no-password", "--exit-on-error", "--dbname=" + database, srcPath,
	}
}

// runPgRestore invokes pg_restore against an already-empty target database,
// indirected the same way runPgDump is.
var runPgRestore = func(ctx context.Context, env []string, database, srcPath string) error {
	cmd := exec.CommandContext( //nolint:gosec // G204: database/srcPath come from validated provider config and our own staging path, not user input
		ctx,
		"pg_restore",
		pgRestoreArgs(database, srcPath)...,
	)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("pg_restore: %w: %s", err, stderr.String())
	}
	return nil
}

// runPgRestoreList invokes "pg_restore --list" against srcPath, indirected
// the same way runPgDump/runPgRestore are. Unlike a real restore, --list
// only parses the archive's table of contents and prints it -- it never
// connects to any database or applies anything -- so this is a cheap,
// genuine structural check that srcPath is an intact, uncorrupted pg_dump
// custom-format archive, safe to run before restoreMetadataStore's
// Resettable.Reset destroys the live target's real tables. See
// metadata.BackupValidator's doc comment for why that ordering matters.
var runPgRestoreList = func(ctx context.Context, srcPath string) error {
	cmd := exec.CommandContext( //nolint:gosec // G204: srcPath is our own staging/snapshot path, not user input
		ctx,
		"pg_restore",
		"--list",
		srcPath,
	)
	cmd.Stdout = io.Discard
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("pg_restore --list: %w: %s", err, stderr.String())
	}
	return nil
}

// validatePostgresBackup is the sqlstore.Config.ValidateBackup hook (see
// metadata.BackupValidator's doc comment).
func validatePostgresBackup(ctx context.Context, srcPath string) error {
	if err := runPgRestoreList(ctx, srcPath); err != nil {
		return fmt.Errorf("postgres backup validation: %w", err)
	}
	return nil
}

// connEnv resolves dsn into the PG* environment variables pg_dump/pg_restore
// read, so credentials never appear in a subprocess's argv (visible to any
// other user on the host via ps/procfs) the way embedding them in a
// connection-string argument would. pgconn.ParseConfig accepts either DSN
// style (URI or keyword=value) dingo's own postgres provider might be
// configured with, unlike a bespoke parser tied to one style.
//
// Any DSN query parameter pgconn doesn't recognize as one of the fields
// above (e.g. an operator-set "timezone", or a "search_path" isolating
// tests -- see database/plugin/metadata/sqlstore/dialect_integration_test.go's postgresDSNWithSearchPath) is
// preserved in cfg.RuntimeParams, not silently dropped: real libpq (which
// pg_dump/pg_restore link against, unlike pgx's own lenient Go parser)
// rejects an unrecognized top-level connection keyword outright, so
// forwarding it as a raw PG<NAME> variable would break the dump/restore
// call for any DSN using one. PGOPTIONS is libpq's own sanctioned
// mechanism for exactly this: a "-c name=value" flag per session GUC,
// applied after connecting rather than treated as a connection keyword.
func connEnv(dsn string) (env []string, database string, err error) {
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return nil, "", fmt.Errorf("parse connection string: %w", err)
	}
	sslmode, err := postgresSSLMode(cfg.TLSConfig)
	if err != nil {
		return nil, "", err
	}
	// A multi-host DSN's additional hosts land in cfg.Fallbacks, not
	// cfg.Host/cfg.Port (which only ever hold the first one) -- forward
	// them all via libpq's own comma-separated PGHOST/PGPORT syntax (a
	// documented feature since PG 10) so pg_dump/pg_restore get the same
	// candidate host list the app's own pgx pool would try, instead of
	// failing outright the moment the first-listed host happens to be down
	// or is serving as a read-only standby. target_session_attrs (e.g.
	// "primary", to skip a standby that does answer) cannot be forwarded
	// the same way, though: pgconn consumes it purely for its own internal
	// connection-selection logic during ParseConfig and does not expose it
	// back on Config or in RuntimeParams -- confirmed empirically, the
	// value is simply gone once parsed, the same class of one-way loss as
	// sslrootcert's file path in postgresSSLMode above. A libpq client
	// (pg_dump/pg_restore included) does support target_session_attrs
	// itself, but only via that original string, which this package never
	// has a hold of.
	hosts := []string{cfg.Host}
	ports := []string{strconv.Itoa(int(cfg.Port))}
	for _, fb := range cfg.Fallbacks {
		hosts = append(hosts, fb.Host)
		ports = append(ports, strconv.Itoa(int(fb.Port)))
	}
	env = append(os.Environ(),
		"PGHOST="+strings.Join(hosts, ","),
		"PGPORT="+strings.Join(ports, ","),
		"PGUSER="+cfg.User,
		"PGDATABASE="+cfg.Database,
		"PGSSLMODE="+sslmode,
	)
	if cfg.Password != "" {
		env = append(env, "PGPASSWORD="+cfg.Password)
	}
	if len(cfg.RuntimeParams) > 0 {
		env = append(
			env,
			"PGOPTIONS="+runtimeParamsToOptions(cfg.RuntimeParams),
		)
	}
	return env, cfg.Database, nil
}

// postgresSSLMode recovers the PGSSLMODE pg_dump/pg_restore should use from
// pgconn's already-resolved *tls.Config, which -- unlike the original DSN
// -- no longer carries the operator's own sslmode string directly.
// Collapsing every non-nil TLSConfig to a blanket "require" silently
// downgrades an operator's verify-ca/verify-full configuration to
// "encrypted but unverified," a real MITM exposure for exactly the
// deployments that asked for stronger verification. pgconn's own
// configTLS sets these tls.Config fields distinctly per mode -- verified
// empirically against pgconn.ParseConfig directly, not just read from its
// source, since the DSN-to-tls.Config mapping is exactly the fact this
// function depends on: ServerName is set for require/prefer/verify-ca
// *and* verify-full alike whenever the DSN names a host rather than a bare
// IP (it's used for SNI regardless of verification level), so it does NOT
// distinguish verify-full from the others on its own -- an earlier version
// of this function used ServerName != "" as its first, catch-all check and
// so misclassified require/prefer/verify-ca-against-a-named-host as
// verify-full. The fields that actually discriminate are
// VerifyPeerCertificate (a custom callback, set only for verify-ca and the
// require-with-sslrootcert-present case pgconn treats identically) and
// InsecureSkipVerify (false only for verify-full; true for
// require/prefer/verify-ca alike).
//
// A custom root CA or client certificate configured for verify-ca/
// verify-full cannot be forwarded, though: pgconn parses sslrootcert/
// sslcert/sslkey into in-memory certificate material (x509.CertPool /
// tls.Certificate) and discards the original file paths entirely, and
// pg_dump/pg_restore's PGSSLROOTCERT/PGSSLCERT/PGSSLKEY need real files
// on disk. Rather than silently falling back to weaker verification (or
// the system trust store instead of the operator's own CA) in that case,
// this fails loudly -- the caller learns backup/restore can't run safely
// against this connection instead of getting one that quietly skipped
// identity verification. (This does mean a legitimate sslrootcert=system
// configuration is also rejected here, since a system-trust CertPool and
// a custom-file CertPool are indistinguishable once resolved -- an
// accepted, documented false-positive in favor of never weakening a
// misclassified custom CA.)
func postgresSSLMode(tlsConfig *tls.Config) (string, error) {
	if tlsConfig == nil {
		return "disable", nil
	}
	if len(tlsConfig.Certificates) > 0 {
		return "", errors.New(
			"postgres backup/restore: connection is configured with a client " +
				"TLS certificate (sslcert/sslkey), which pg_dump/pg_restore " +
				"cannot be given -- the original key/certificate files are " +
				"not recoverable from the parsed connection",
		)
	}
	switch {
	case tlsConfig.VerifyPeerCertificate != nil:
		// sslmode=verify-ca (and the require-with-sslrootcert-present case,
		// which pgconn treats identically): checked before InsecureSkipVerify
		// below, since pgconn sets InsecureSkipVerify=true for this mode too
		// -- VerifyPeerCertificate is what actually singles it out.
		if tlsConfig.RootCAs != nil {
			return "", errors.New(
				"postgres backup/restore: connection uses sslmode=verify-ca " +
					"with a custom root CA (sslrootcert), which pg_dump/pg_restore " +
					"cannot be given -- the original CA file is not recoverable " +
					"from the parsed connection",
			)
		}
		return "verify-ca", nil
	case tlsConfig.InsecureSkipVerify:
		// sslmode=require/prefer: TLS attempted with no certificate
		// verification at all. ServerName may still be set here purely for
		// SNI -- its presence is not evidence of verify-full.
		return "require", nil
	default:
		// Only verify-full leaves InsecureSkipVerify false: full chain and
		// hostname (via ServerName) verification.
		if tlsConfig.RootCAs != nil {
			return "", errors.New(
				"postgres backup/restore: connection uses sslmode=verify-full " +
					"with a custom root CA (sslrootcert), which pg_dump/pg_restore " +
					"cannot be given -- the original CA file is not recoverable " +
					"from the parsed connection",
			)
		}
		return "verify-full", nil
	}
}

// runtimeParamsToOptions renders pgconn's parsed RuntimeParams as a PGOPTIONS
// value. An "options" entry is already a raw "-c name=value"-style fragment
// (pgconn stores a DSN's own "options=" parameter under this key verbatim,
// presumably already correctly escaped by whoever wrote it) and is passed
// through as-is; every other key is a plain GUC name/value pair rendered
// as its own "-c" flag, with the value escaped via escapePGOption. Sorted
// for deterministic output.
func runtimeParamsToOptions(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for key := range params {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		if key == "options" {
			parts = append(parts, params[key])
			continue
		}
		parts = append(
			parts,
			fmt.Sprintf("-c %s=%s", key, escapePGOption(params[key])),
		)
	}
	return strings.Join(parts, " ")
}

// escapePGOption backslash-escapes a PGOPTIONS value's embedded spaces and
// backslashes. The server parses the whole options startup parameter with
// its own whitespace-splitting tokenizer (pg_split_opts), which treats a
// backslash as an escape for the following character -- without this, a
// value containing a literal space (e.g. a search_path or a quoted
// identifier) would be read as two separate tokens, and a value containing
// a literal backslash (e.g. a Windows-style path) would be misinterpreted
// as escaping whatever character follows it.
func escapePGOption(value string) string {
	var b strings.Builder
	for _, r := range value {
		if r == '\\' || r == ' ' {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// backupPostgres writes a pg_dump custom-format archive of the database dsn
// points at to dstPath (which must not already exist).
func backupPostgres(ctx context.Context, dsn, dstPath string, scope pgScope) error {
	env, _, err := connEnv(dsn)
	if err != nil {
		return fmt.Errorf("postgres backup: %w", err)
	}
	err = sqlstore.PublishBackupFile(dstPath, func(stagedPath string) error {
		return runPgDump(ctx, env, stagedPath, scope.dumpArgs())
	})
	if err != nil {
		return fmt.Errorf("postgres backup: %w", err)
	}
	return nil
}

// restorePostgres loads a pg_dump custom-format archive at srcPath into the
// database dsn points at. The target must not already contain any dingo
// tables -- pg_restore has no equivalent of a fresh, never-created data
// directory to enforce this the way badger/sqlite's file-based Restore
// contracts do, so this checks explicitly instead of silently merging into
// (or partially overwriting) a populated schema.
func restorePostgres(ctx context.Context, dsn, srcPath string, scope pgScope) error {
	env, database, err := connEnv(dsn)
	if err != nil {
		return fmt.Errorf("postgres restore: %w", err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("postgres restore: open connection: %w", err)
	}
	defer db.Close() //nolint:errcheck
	empty, err := databaseIsEmpty(ctx, db, scope)
	if err != nil {
		return fmt.Errorf("postgres restore: %w", err)
	}
	if !empty {
		return errors.New(
			"postgres restore: target database already contains tables -- " +
				"restore must only be called against an empty database",
		)
	}
	// A consensus schema's archive creates the schema itself, under the name
	// derived from the database it was taken from.
	var before []string
	if scope.schema != "" {
		if _, err := db.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+pgQuoteIdentifier(scope.schema)); err != nil {
			return fmt.Errorf("postgres restore: drop empty schema %q: %w", scope.schema, err)
		}
		if before, err = coreSchemas(ctx, db); err != nil {
			return fmt.Errorf("postgres restore: %w", err)
		}
	}
	if err := runPgRestore(ctx, env, database, srcPath); err != nil {
		return fmt.Errorf("postgres restore: %w", err)
	}
	if scope.schema == "" {
		return nil
	}
	after, err := coreSchemas(ctx, db)
	if err != nil {
		return fmt.Errorf("postgres restore: %w", err)
	}
	var created []string
	for _, name := range after {
		if !slices.Contains(before, name) {
			created = append(created, name)
		}
	}
	switch {
	case slices.Contains(created, scope.schema):
		return nil
	case len(created) == 1:
		// Taken from a database of another name: move it to this one's.
		if _, err := db.ExecContext(ctx, "ALTER SCHEMA "+pgQuoteIdentifier(created[0])+" RENAME TO "+pgQuoteIdentifier(scope.schema)); err != nil {
			return fmt.Errorf("postgres restore: rename schema %q to %q: %w", created[0], scope.schema, err)
		}
		return nil
	default:
		return fmt.Errorf(
			"postgres restore: the archive created schemas %v, not one consensus schema to restore as %q",
			created, scope.schema,
		)
	}
}

// coreSchemas lists the consensus schemas of the connected database.
func coreSchemas(ctx context.Context, db *sql.DB) ([]string, error) {
	//nolint:gosec // G202: the condition is a constant prefix pattern
	rows, err := db.QueryContext(ctx, `SELECT nspname FROM pg_namespace WHERE `+
		(pgScope{}).negated("nspname"))
	if err != nil {
		return nil, fmt.Errorf("list consensus schemas: %w", err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// databaseIsEmpty reports whether the connected database has no tables in
// any user schema. pg_dump/pg_restore operate on the whole database dsn
// points at, not just the caller's default search_path schema (a plain
// DSN with no --schema flag dumps every schema), so this checks across all
// of them -- checking only the search_path-visible schemas would let a
// table sitting in some other schema go undetected here, surfacing as a
// raw pg_restore conflict instead of this package's own clean error.
// Restricted to table_type = 'BASE TABLE' so a view (or foreign table)
// doesn't count as occupying the database: resetDatabase below can't
// clear one with DROP TABLE, so counting it here would make an
// otherwise-empty database wrongly report "not empty" with no way to fix it.
func databaseIsEmpty(ctx context.Context, db *sql.DB, scope pgScope) (bool, error) {
	var count int
	err := db.QueryRowContext(ctx, `
		SELECT count(*) FROM information_schema.tables
		WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
		AND table_type = 'BASE TABLE' AND `+scope.predicate("table_schema"),
	).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("check target database: %w", err)
	}
	return count == 0, nil
}

// resetDatabase drops every table in every user schema of the database db
// is connected to, using the same schema scope as databaseIsEmpty. This is
// the sqlstore.Config.Reset hook (see metadata.Resettable's doc comment):
// database/lifecycle/restore.go's restore orchestration briefly resolves
// and starts the metadata plugin against the real target server just to
// type-assert it, which for postgres means running real migrations
// against a real remote database -- a plain directory wipe (the mechanism
// that works for sqlite/badger) does nothing to undo that, so this clears
// the tables those migrations created instead. Dropping tables rather
// than the schema itself avoids assuming the connection's search_path is
// exactly "public" (an operator-configured non-default search_path is
// exactly what postgresDSNWithSearchPath-style DSNs use). CASCADE handles
// FK dependency ordering without needing a specific drop order.
//
// Restricted to table_type = 'BASE TABLE', matching databaseIsEmpty: a
// view or foreign table sitting alongside dingo's own tables would make
// DROP TABLE fail outright (postgres rejects dropping a view that way),
// aborting the whole reset over something dingo's migrations never
// created and has no reason to touch.
//
// CASCADE handling dependency ordering means it isn't limited to other
// tables, though: confirmed live against a real Postgres server, DROP
// TABLE ... CASCADE also drops any VIEW that depends on the table, not
// just other tables referencing it via foreign keys. Silently destroying
// an operator's own view that way would be exactly the kind of collateral
// damage table_type = 'BASE TABLE' filtering above exists to prevent, so
// refuseIfDependentViewsExist checks for that first and fails loudly
// instead -- there is no way to recreate the view correctly at this point
// in the restore flow even if this function captured its definition
// first, since RestoreFrom (which runs after Reset, not before) is what
// recreates the tables such a view would depend on.
func resetDatabase(ctx context.Context, db *sql.DB, scope pgScope) error {
	tables, err := tablesForReset(ctx, db, scope)
	if err != nil {
		return err
	}
	if len(tables) == 0 {
		return nil
	}
	for _, t := range tables {
		quoted := pgQuoteIdentifier(t.schema) + "." + pgQuoteIdentifier(t.name)
		if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+quoted+" CASCADE"); err != nil {
			return fmt.Errorf("drop table %s: %w", quoted, err)
		}
	}
	return nil
}

func tablesForReset(ctx context.Context, db *sql.DB, scope pgScope) ([]qualifiedTable, error) {
	//nolint:gosec // G202: the predicate quotes a derived schema name
	rows, err := db.QueryContext(ctx, `
		SELECT table_schema, table_name FROM information_schema.tables
		WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
		AND table_type = 'BASE TABLE' AND `+scope.predicate("table_schema"),
	)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	var tables []qualifiedTable
	for rows.Next() {
		var t qualifiedTable
		if err := rows.Scan(&t.schema, &t.name); err != nil {
			return nil, fmt.Errorf("scan table name: %w", err)
		}
		tables = append(tables, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	if err := refuseIfDependentViewsExist(ctx, db, tables); err != nil {
		return nil, err
	}
	if err := refuseIfTargetHasData(ctx, db, tables); err != nil {
		return nil, err
	}
	return tables, nil
}

// refuseIfDependentViewsExist errors out, before resetDatabase drops
// anything, if any view (or materialized view) depends on a table about to
// be dropped -- see resetDatabase's own doc comment for why CASCADE makes
// this a real risk and why failing loudly is the only safe option here.
//
// Queries pg_depend/pg_rewrite/pg_class directly rather than
// information_schema.view_table_usage: confirmed live against a real
// Postgres server, that information_schema view only ever covers
// SQL-standard views (pg_class.relkind = 'v') and returns zero rows for a
// materialized view's dependency on its source table -- even though DROP
// TABLE ... CASCADE cascades to a dependent materialized view exactly the
// same way it does to a regular one ("NOTICE: drop cascades to
// materialized view"). Restricting to relkind IN ('v', 'm') catches both.
func refuseIfDependentViewsExist(
	ctx context.Context,
	db *sql.DB,
	tables []qualifiedTable,
) error {
	for _, t := range tables {
		var viewSchema, viewName string
		err := db.QueryRowContext(ctx, `
			SELECT dependent_ns.nspname, dependent_view.relname
			FROM pg_depend
			JOIN pg_rewrite
				ON pg_depend.objid = pg_rewrite.oid
			JOIN pg_class AS dependent_view
				ON pg_rewrite.ev_class = dependent_view.oid
			JOIN pg_class AS source_table
				ON pg_depend.refobjid = source_table.oid
			JOIN pg_namespace AS source_ns
				ON source_ns.oid = source_table.relnamespace
			JOIN pg_namespace AS dependent_ns
				ON dependent_ns.oid = dependent_view.relnamespace
			WHERE source_ns.nspname = $1
			AND source_table.relname = $2
			AND dependent_view.relkind IN ('v', 'm')
			LIMIT 1
		`, t.schema, t.name).Scan(&viewSchema, &viewName)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf(
				"check table %s.%s for dependent views: %w",
				t.schema, t.name, err,
			)
		}
		return fmt.Errorf(
			"postgres reset: view %s.%s depends on table %s.%s -- "+
				"refusing to reset, since dropping the table would "+
				"cascade-drop the view; drop or redefine the view "+
				"before restoring",
			viewSchema, viewName, t.schema, t.name,
		)
	}
	return nil
}

type qualifiedTable struct{ schema, name string }

const (
	// migrationsTableName is sqlstore/migrations' bookkeeping table.
	migrationsTableName = "schema_migrations"
	// nodeSettingsGateTableName receives the v20 Alonzo-unit provenance
	// marker while migrations bootstrap an otherwise-empty database.
	nodeSettingsGateTableName = "node_settings_gate"
	// drepDormancyStateTableName receives the zero-epoch baseline row while
	// migrations bootstrap an otherwise-empty database.
	drepDormancyStateTableName = "drep_dormancy_state"
)

// refuseIfTargetHasData errors out, before resetDatabase drops anything,
// if any table contains data other than migration bookkeeping. Migration
// v20 seeds node_settings_gate with the Alonzo per-word provenance marker,
// and the DRep dormancy-state migration seeds drep_dormancy_state with a zero
// epoch count. Those exact
// rows are bootstrap data; any other row/value remains evidence of a
// previously used target. A nonzero count anywhere else means this target
// is most plausibly a live node's own database,
// pointed at by a reused or misconfigured DSN, whose accumulated real data
// resetDatabase's unconditional DROP TABLE would otherwise destroy with no
// way back.
//
// The exemption is scoped to (schema, name), not name alone: resetDatabase
// scans every non-system schema, and migrations/runner.go's own
// hasUserTables query creates schema_migrations in current_schema()
// (typically "public", but operator-configurable via search_path) -- a
// same-named table an operator's own tooling created in some OTHER schema
// is not dingo's bookkeeping table, and a name-only exemption would let a
// populated one of those slip past this check and then get dropped anyway.
//
// Skipped entirely when metadata.ResetOfPopulatedTargetAllowed(ctx) --
// see its doc comment: a live node restoring itself from its own earlier
// snapshot always targets exactly the database it already owns, real
// accumulated data and all, which is precisely what this guard would
// otherwise (incorrectly) treat as the misconfigured-DSN case it exists
// to catch.
func refuseIfTargetHasData(
	ctx context.Context,
	db *sql.DB,
	tables []qualifiedTable,
) error {
	if metadata.ResetOfPopulatedTargetAllowed(ctx) {
		return nil
	}
	var migrationsSchema string
	if err := db.QueryRowContext(
		ctx, "SELECT current_schema()",
	).Scan(&migrationsSchema); err != nil {
		return fmt.Errorf("determine current schema: %w", err)
	}
	for _, t := range tables {
		if t.name == migrationsTableName && t.schema == migrationsSchema {
			continue
		}
		quoted := pgQuoteIdentifier(t.schema) + "." + pgQuoteIdentifier(t.name)
		query := "SELECT EXISTS (SELECT 1 FROM " + quoted + ")"
		var args []any
		switch {
		case t.name == nodeSettingsGateTableName && t.schema == migrationsSchema:
			query = "SELECT EXISTS (SELECT 1 FROM " + quoted +
				" WHERE NOT (name = $1 AND value = $2" +
				" AND recorded_epoch = 0 AND recorded_slot = 0))"
			args = []any{
				nodesettings.AlonzoPParamsUnitGateName,
				nodesettings.AlonzoPParamsUnitWordV1,
			}
		case t.name == drepDormancyStateTableName && t.schema == migrationsSchema:
			query = "SELECT EXISTS (SELECT 1 FROM " + quoted +
				" WHERE NOT (id = 1 AND dormant_epochs = 0))"
		}
		var hasData bool
		err := db.QueryRowContext(ctx, query, args...).Scan(&hasData)
		if err != nil {
			return fmt.Errorf("check table %s for data: %w", quoted, err)
		}
		if hasData {
			return fmt.Errorf(
				"postgres reset: table %s already contains data -- "+
					"refusing to reset a target that isn't a freshly "+
					"migrated, empty database (this looks like a live "+
					"database's own data, not something restoreMetadataStore's "+
					"brief resolve-and-start just created)",
				quoted,
			)
		}
	}
	return nil
}

// pgQuoteIdentifier double-quotes a Postgres identifier, doubling any
// embedded quote character -- table/schema names here come from
// information_schema itself (already-valid identifiers reflected back by
// the server), not external input, but quoting defensively costs nothing.
func pgQuoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// pgScope bounds the whole-database operations of a store to its own schemas.
// Consensus and partial-IndexerDB schemas share the configured API database;
// each derived store covers only its exact schema, while the default store
// excludes every derived namespace.
type pgScope struct {
	// schema is the consensus schema, empty for a store on its configured
	// schema.
	schema string
}

// predicate returns an SQL condition on column, a schema-name column,
// selecting the schemas in scope.
func (p pgScope) predicate(column string) string {
	if p.schema != "" {
		return column + " = '" + strings.ReplaceAll(p.schema, "'", "''") + "'"
	}
	return "(" + column + ` NOT LIKE '` +
		strings.ReplaceAll(metadata.CoreNamespacePrefix, "_", `\_`) + `%' AND ` +
		column + ` NOT LIKE '` +
		strings.ReplaceAll(metadata.IndexerProfileNamespacePrefix, "_", `\_`) +
		`%')`
}

// negated returns an SQL condition on column selecting the derived schemas a
// scope without a schema leaves out.
func (p pgScope) negated(column string) string {
	return "(" + column + ` LIKE '` +
		strings.ReplaceAll(metadata.CoreNamespacePrefix, "_", `\_`) + `%' OR ` +
		column + ` LIKE '` +
		strings.ReplaceAll(metadata.IndexerProfileNamespacePrefix, "_", `\_`) +
		`%')`
}

// dumpArgs returns the pg_dump arguments selecting the schemas in scope.
func (p pgScope) dumpArgs() []string {
	if p.schema != "" {
		return []string{"--schema=" + p.schema}
	}
	return []string{
		"--exclude-schema=" + metadata.CoreNamespacePrefix + "*",
		"--exclude-schema=" + metadata.IndexerProfileNamespacePrefix + "*",
	}
}
