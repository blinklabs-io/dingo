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

package migrations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/sqlitebulk"
)

const sqlitePragmaRestoreTimeout = 5 * time.Second

// LockTableName is the MySQL table holding the secret the migration lock name
// derives from. It is migration bookkeeping, not schema: the runner does not
// count it as a user table, and backup, restore and consensus copy ignore it.
const LockTableName = "dingo_migration_lock"

type Runner struct {
	// AfterBackfillCommit runs with the reserved connection idle, after data and
	// cursor commit together, between batches only: the final batch is followed
	// by the contract phase, so maintenance there could only fail a finished
	// backfill. It must not borrow DB's reserved connection.
	// An error stops the run with that batch already durably resumable.
	AfterBackfillCommit func(context.Context) error
	// BeforeUpgrade checks startup prerequisites under the migration lock,
	// after compatibility validation and before any schema or state writes.
	BeforeUpgrade func(context.Context, *sql.Conn) error
	DB            *sql.DB
	Dialect       string
	Registry      []Migration
	Locker        Locker
	Logger        *slog.Logger
	Now           func() time.Time
	// Rebind converts ? placeholders to the dialect's own form for data-driven
	// backfills. Leave nil to use the runner's own Dialect-derived rebinder;
	// an identity default would feed ? straight to a dialect that rejects it.
	Rebind func(string) string
}

type state struct {
	version     int64
	name        string
	checksum    string
	phase       Phase
	cursor      string
	dirty       bool
	completedAt sql.NullInt64
}

// Run holds the backend migration lock for the entire compatibility check and
// upgrade. A failure prevents the caller from advertising store readiness.
func (r *Runner) Run(ctx context.Context) (runErr error) {
	if r.DB == nil {
		return errors.New("metadata migrations: database is required")
	}
	if err := validateRegistry(r.Registry, r.Dialect); err != nil {
		return err
	}
	if r.Locker == nil {
		return errors.New("metadata migrations: locker is required")
	}
	if r.Logger == nil {
		r.Logger = slog.Default()
	}
	if r.Now == nil {
		r.Now = time.Now
	}
	conn, err := r.DB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("metadata migrations: reserve connection: %w", err)
	}
	defer conn.Close()
	release, err := r.Locker.Acquire(ctx, conn)
	if err != nil {
		return fmt.Errorf("metadata migrations: acquire lock: %w", err)
	}
	defer func() {
		runErr = errors.Join(runErr, release())
	}()

	hasUserTables, err := r.hasUserTables(ctx, conn)
	if err != nil {
		return err
	}
	stateTableExists, err := r.stateTableExists(ctx, conn)
	if err != nil {
		return err
	}
	if hasUserTables && !stateTableExists {
		return fmt.Errorf(
			"%w: existing metadata tables are from an unsupported database version; delete the data directory (metadata and blob stores) and resync from genesis",
			ErrLegacySchema,
		)
	}
	states := make(map[int64]state)
	if stateTableExists {
		states, err = r.readStates(ctx, conn)
		if err != nil {
			return err
		}
	}
	if err := r.validateDatabase(states); err != nil {
		return err
	}
	if r.BeforeUpgrade != nil {
		if err := r.BeforeUpgrade(ctx, conn); err != nil {
			return fmt.Errorf(
				"metadata migrations: startup prerequisites: %w",
				err,
			)
		}
	}
	if !stateTableExists {
		if err := r.ensureStateTable(ctx, conn); err != nil {
			return err
		}
	}

	completed := 0
	for _, migration := range r.Registry {
		migrationState, exists := states[migration.Version]
		if exists && migrationState.phase == PhaseComplete {
			completed++
		}
	}
	r.Logger.Info(
		"metadata schema upgrade check",
		"completed_migrations", completed,
		"target_migrations", len(r.Registry),
	)

	applyPending := func() error {
		for _, migration := range r.Registry {
			migrationState, exists := states[migration.Version]
			if exists && migrationState.phase == PhaseComplete {
				continue
			}
			if err := r.runMigration(ctx, conn, migration, migrationState, exists); err != nil {
				return err
			}
		}
		return nil
	}
	if r.Dialect == "sqlite" && completed < len(r.Registry) {
		return sqlitebulk.Run(ctx, conn, applyPending)
	}
	return applyPending()
}

func (r *Runner) runMigration(
	ctx context.Context,
	conn *sql.Conn,
	migration Migration,
	current state,
	exists bool,
) (runErr error) {
	var restoreSQLiteForeignKeys func() error
	if r.Dialect == "sqlite" {
		var enabled int
		if err := conn.QueryRowContext(
			ctx, "PRAGMA foreign_keys",
		).Scan(&enabled); err != nil {
			return r.upgradeError(migration, PhaseExpand, err)
		}
		restoreSQLiteForeignKeys = func() error {
			restoreCtx, cancel := context.WithTimeout(
				context.WithoutCancel(ctx),
				sqlitePragmaRestoreTimeout,
			)
			defer cancel()
			_, err := conn.ExecContext(
				restoreCtx,
				fmt.Sprintf("PRAGMA foreign_keys = %d", enabled),
			)
			return err
		}
		defer func() {
			if err := restoreSQLiteForeignKeys(); err != nil {
				runErr = errors.Join(runErr, r.upgradeError(
					migration,
					PhaseContract,
					fmt.Errorf("restore foreign_keys pragma: %w", err),
				))
			}
		}()
		if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = OFF"); err != nil {
			return r.upgradeError(migration, PhaseExpand, err)
		}
	}
	checksum := migration.checksum()
	if !exists {
		current = state{
			version:  migration.Version,
			name:     migration.Name,
			checksum: checksum,
			phase:    PhaseExpand,
			dirty:    true,
		}
		if err := r.insertState(ctx, conn, current); err != nil {
			return r.upgradeError(migration, PhaseExpand, err)
		}
	}
	sqlPhases := migration.SQL[r.Dialect]
	if current.phase == PhaseExpand {
		if err := r.setDirty(ctx, conn, migration.Version, PhaseExpand); err != nil {
			return r.upgradeError(migration, PhaseExpand, err)
		}
		if err := r.runExpand(ctx, conn, migration, current, sqlPhases.Expand); err != nil {
			return r.upgradeError(migration, PhaseExpand, err)
		}
		current.phase = PhaseBackfill
	}
	if current.phase == PhaseBackfill {
		cursor, err := r.runBackfill(ctx, conn, migration, current.cursor)
		if err != nil {
			return r.upgradeError(migration, PhaseBackfill, err)
		}
		current.cursor = cursor
		current.phase = PhaseContract
	}
	if current.phase == PhaseContract {
		if err := r.setDirty(ctx, conn, migration.Version, PhaseContract); err != nil {
			return r.upgradeError(migration, PhaseContract, err)
		}
		if err := execDDL(ctx, conn, sqlPhases.Contract, r.Dialect); err != nil {
			return r.upgradeError(migration, PhaseContract, err)
		}
		if err := r.complete(ctx, conn, migration.Version, current.cursor); err != nil {
			return r.upgradeError(migration, PhaseContract, err)
		}
	}
	r.Logger.Info(
		"metadata schema migration complete",
		"version", migration.Version,
		"name", migration.Name,
	)
	return nil
}

func (r *Runner) runExpand(
	ctx context.Context,
	conn *sql.Conn,
	migration Migration,
	current state,
	statements []string,
) error {
	if r.Dialect != "sqlite" {
		if err := execDDL(ctx, conn, statements, r.Dialect); err != nil {
			return err
		}
		return r.setPhase(
			ctx, conn, migration.Version, PhaseBackfill, current.cursor, false,
		)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := execDDL(ctx, tx, statements, r.Dialect); err != nil {
		return err
	}
	if err := r.setPhase(
		ctx, tx, migration.Version, PhaseBackfill, current.cursor, false,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *Runner) runBackfill(
	ctx context.Context,
	conn *sql.Conn,
	migration Migration,
	cursor string,
) (string, error) {
	if migration.Backfill == nil {
		if err := r.setPhase(
			ctx,
			conn,
			migration.Version,
			PhaseContract,
			cursor,
			false,
		); err != nil {
			return cursor, err
		}
		return cursor, nil
	}
	limit := migration.BatchSize
	if limit == 0 {
		limit = DefaultBatchSize
	}
	for {
		if err := ctx.Err(); err != nil {
			return cursor, err
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return cursor, err
		}
		rebind := r.backfillRebind()
		result, err := migration.Backfill(
			ctx,
			Batch{
				Tx:     tx,
				Cursor: cursor,
				Limit:  limit,
				Rebind: rebind,
				Logger: r.Logger,
			},
		)
		if err != nil {
			_ = tx.Rollback()
			return cursor, err
		}
		if !result.Done && result.Cursor == cursor {
			_ = tx.Rollback()
			return cursor, errors.New(
				"backfill did not finish or advance its cursor",
			)
		}
		nextPhase := PhaseBackfill
		if result.Done {
			nextPhase = PhaseContract
		}
		if err := r.setPhase(
			ctx,
			tx,
			migration.Version,
			nextPhase,
			result.Cursor,
			!result.Done,
		); err != nil {
			_ = tx.Rollback()
			return cursor, err
		}
		if err := tx.Commit(); err != nil {
			return cursor, err
		}
		cursor = result.Cursor
		if r.AfterBackfillCommit != nil && !result.Done {
			if err := r.AfterBackfillCommit(ctx); err != nil {
				return cursor, fmt.Errorf("after backfill commit: %w", err)
			}
		}
		r.Logger.Info(
			"metadata migration backfill batch",
			"version", migration.Version,
			"rows", result.Rows,
			"cursor", boundedCursor(cursor),
			"done", result.Done,
		)
		if result.Done {
			return cursor, nil
		}
	}
}

func (r *Runner) validateDatabase(states map[int64]state) error {
	target := r.Registry[len(r.Registry)-1].Version
	registered := make(map[int64]Migration, len(r.Registry))
	for _, migration := range r.Registry {
		registered[migration.Version] = migration
	}
	for version, migrationState := range states {
		migration, exists := registered[version]
		if !exists {
			return fmt.Errorf(
				"%w: database migration version %d is not registered (latest binary version %d)",
				ErrNewerSchema,
				version,
				target,
			)
		}
		if version < 1 {
			return fmt.Errorf(
				"metadata migration state contains invalid version %d",
				version,
			)
		}
		checksum := migration.checksum()
		if migrationState.name != migration.Name ||
			migrationState.checksum != checksum {
			return fmt.Errorf(
				"%w at version %d (%s)",
				ErrChecksumDrift,
				version,
				migration.Name,
			)
		}
		switch migrationState.phase {
		case PhaseExpand, PhaseBackfill, PhaseContract, PhaseComplete:
		default:
			return fmt.Errorf(
				"metadata migration version %d has unknown phase %q",
				version,
				migrationState.phase,
			)
		}
		if migrationState.phase == PhaseComplete &&
			(migrationState.dirty || !migrationState.completedAt.Valid) {
			return fmt.Errorf(
				"metadata migration version %d has inconsistent "+
					"completed state",
				version,
			)
		}
	}
	for version := range states {
		migration := registered[version]
		if migration.After == 0 {
			continue
		}
		predecessor, exists := states[migration.After]
		if !exists || predecessor.phase != PhaseComplete {
			return fmt.Errorf(
				"metadata migration state for version %d has no completed predecessor %d",
				version,
				migration.After,
			)
		}
	}
	return nil
}

func (r *Runner) hasUserTables(
	ctx context.Context,
	conn *sql.Conn,
) (bool, error) {
	var query string
	var args []any
	switch r.Dialect {
	case "sqlite":
		query = "SELECT 1 FROM sqlite_master WHERE type = 'table' " +
			"AND name NOT LIKE 'sqlite_%' AND name <> 'schema_migrations' LIMIT 1"
	case "postgres":
		query = "SELECT 1 FROM information_schema.tables " +
			"WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' " +
			"AND table_name <> 'schema_migrations' LIMIT 1"
	case "mysql":
		query = "SELECT 1 FROM information_schema.tables " +
			"WHERE table_schema = DATABASE() AND table_name NOT IN (?, ?) LIMIT 1"
		args = []any{"schema_migrations", LockTableName}
	default:
		return false, fmt.Errorf("unsupported metadata dialect %q", r.Dialect)
	}
	var found int
	err := conn.QueryRowContext(ctx, query, args...).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect metadata tables: %w", err)
	}
	return found != 0, nil
}

func (r *Runner) ensureStateTable(
	ctx context.Context,
	conn *sql.Conn,
) error {
	var statement string
	switch r.Dialect {
	case "sqlite", "postgres":
		statement = `CREATE TABLE IF NOT EXISTS schema_migrations (
			version BIGINT PRIMARY KEY,
			name TEXT NOT NULL,
			checksum TEXT NOT NULL,
			phase TEXT NOT NULL,
			cursor TEXT NOT NULL DEFAULT '',
			dirty BOOLEAN NOT NULL,
			started_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL,
			completed_at BIGINT NULL
		)`
	case "mysql":
		statement = `CREATE TABLE IF NOT EXISTS schema_migrations (
			version BIGINT PRIMARY KEY,
			name VARCHAR(255) NOT NULL,
			checksum VARCHAR(64) NOT NULL,
			phase VARCHAR(16) NOT NULL,
			` + r.cursorColumn() + ` TEXT NOT NULL,
			dirty BOOLEAN NOT NULL,
			started_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL,
			completed_at BIGINT NULL
		)`
	default:
		return fmt.Errorf("unsupported metadata dialect %q", r.Dialect)
	}
	if _, err := conn.ExecContext(ctx, statement); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	return nil
}

func (r *Runner) stateTableExists(
	ctx context.Context,
	conn *sql.Conn,
) (bool, error) {
	var query string
	switch r.Dialect {
	case "sqlite":
		query = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'"
	case "postgres":
		query = "SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'schema_migrations'"
	case "mysql":
		query = "SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'schema_migrations'"
	default:
		return false, fmt.Errorf("unsupported metadata dialect %q", r.Dialect)
	}
	var found int
	err := conn.QueryRowContext(ctx, query).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect schema_migrations: %w", err)
	}
	return found != 0, nil
}

func (r *Runner) readStates(
	ctx context.Context,
	conn *sql.Conn,
) (map[int64]state, error) {
	rows, err := conn.QueryContext(
		ctx,
		strings.ReplaceAll(
			"SELECT version, name, checksum, phase, __cursor__, dirty, completed_at "+
				"FROM schema_migrations ORDER BY version",
			"__cursor__",
			r.cursorColumn(),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("read schema_migrations: %w", err)
	}
	defer rows.Close()
	states := make(map[int64]state)
	for rows.Next() {
		var migrationState state
		if err := rows.Scan(
			&migrationState.version,
			&migrationState.name,
			&migrationState.checksum,
			&migrationState.phase,
			&migrationState.cursor,
			&migrationState.dirty,
			&migrationState.completedAt,
		); err != nil {
			return nil, err
		}
		states[migrationState.version] = migrationState
	}
	return states, rows.Err()
}

func (r *Runner) insertState(
	ctx context.Context,
	conn *sql.Conn,
	migrationState state,
) error {
	now := r.Now().UnixMilli()
	query := r.rebind(
		"INSERT INTO schema_migrations " +
			"(version, name, checksum, phase, " + r.cursorColumn() + ", dirty, started_at, updated_at) " +
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
	)
	_, err := conn.ExecContext(
		ctx,
		query,
		migrationState.version,
		migrationState.name,
		migrationState.checksum,
		migrationState.phase,
		migrationState.cursor,
		migrationState.dirty,
		now,
		now,
	)
	return err
}

func (r *Runner) setDirty(
	ctx context.Context,
	conn *sql.Conn,
	version int64,
	phase Phase,
) error {
	_, err := conn.ExecContext(
		ctx,
		r.rebind(
			"UPDATE schema_migrations SET phase = ?, dirty = ?, updated_at = ? "+
				"WHERE version = ?",
		),
		phase,
		true,
		r.Now().UnixMilli(),
		version,
	)
	return err
}

type stateExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type ddlExecer interface {
	stateExecer
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (r *Runner) setPhase(
	ctx context.Context,
	exec stateExecer,
	version int64,
	phase Phase,
	cursor string,
	dirty bool,
) error {
	_, err := exec.ExecContext(
		ctx,
		r.rebind(
			"UPDATE schema_migrations SET phase = ?, "+r.cursorColumn()+" = ?, dirty = ?, "+
				"updated_at = ? WHERE version = ?",
		),
		phase,
		cursor,
		dirty,
		r.Now().UnixMilli(),
		version,
	)
	return err
}

func (r *Runner) complete(
	ctx context.Context,
	conn *sql.Conn,
	version int64,
	cursor string,
) error {
	now := r.Now().UnixMilli()
	_, err := conn.ExecContext(
		ctx,
		r.rebind(
			"UPDATE schema_migrations SET phase = ?, "+r.cursorColumn()+" = ?, dirty = ?, "+
				"updated_at = ?, completed_at = ? WHERE version = ?",
		),
		PhaseComplete,
		cursor,
		false,
		now,
		now,
		version,
	)
	return err
}

func (r *Runner) cursorColumn() string {
	if r.Dialect == "mysql" {
		return "`cursor`"
	}
	return "cursor"
}

// backfillRebind returns the placeholder rewriter a data-driven backfill must
// use. An explicit Rebind wins; otherwise the runner's own Dialect-derived
// rebinder applies, because an identity default would feed ? placeholders to a
// dialect that rejects them and fail the backfill.
func (r *Runner) backfillRebind() func(string) string {
	if r.Rebind != nil {
		return r.Rebind
	}
	return r.rebind
}

func (r *Runner) rebind(query string) string {
	if r.Dialect != "postgres" {
		return query
	}
	var result strings.Builder
	parameter := 0
	for _, character := range query {
		if character == '?' {
			parameter++
			fmt.Fprintf(&result, "$%d", parameter)
		} else {
			result.WriteRune(character)
		}
	}
	return result.String()
}

func (r *Runner) upgradeError(
	migration Migration,
	phase Phase,
	err error,
) error {
	return &UpgradeError{
		Version: migration.Version,
		Name:    migration.Name,
		Phase:   phase,
		Err:     err,
	}
}

func execDDL(
	ctx context.Context,
	exec ddlExecer,
	statements []string,
	dialect string,
) error {
	for index, statement := range statements {
		if _, err := exec.ExecContext(ctx, statement); err != nil {
			if dialect == "mysql" &&
				(isMySQLDDLAlreadyAppliedOnConn(ctx, exec, statement, err) ||
					isMySQLDropAlreadyAppliedOnConn(ctx, exec, statement, err)) {
				continue
			}
			if dialect == "sqlite" &&
				(isSQLiteDDLAlreadyAppliedOnConn(ctx, exec, statement, err) ||
					isSQLiteDropColumnAlreadyAppliedOnConn(ctx, exec, statement, err)) {
				continue
			}
			if dialect == "postgres" &&
				(isPostgresDDLAlreadyAppliedOnConn(ctx, exec, statement, err) ||
					isPostgresDropColumnAlreadyAppliedOnConn(ctx, exec, statement, err)) {
				continue
			}
			return fmt.Errorf("statement %d: %w", index+1, err)
		}
	}
	return nil
}

// parseAddColumnStatement extracts the table and column named by an
// ALTER TABLE <table> ADD COLUMN <column> ... statement. Identifier quoting
// differs per dialect, so every supported quote character is trimmed.
func parseAddColumnStatement(statement string) (string, string, string, bool) {
	fields := strings.Fields(
		strings.TrimSuffix(strings.TrimSpace(statement), ";"),
	)
	if len(fields) < 6 ||
		!strings.EqualFold(fields[0], "ALTER") ||
		!strings.EqualFold(fields[1], "TABLE") ||
		!strings.EqualFold(fields[3], "ADD") ||
		!strings.EqualFold(fields[4], "COLUMN") {
		return "", "", "", false
	}
	table := strings.Trim(fields[2], "`\"")
	column := strings.Trim(fields[5], "`\"")
	if table == "" || column == "" {
		return "", "", "", false
	}
	return table, column, strings.TrimSpace(strings.Join(fields[6:], " ")), true
}

var columnConstraintKeywords = map[string]struct{}{
	"as": {}, "auto_increment": {}, "check": {}, "collate": {},
	"comment": {}, "constraint": {}, "default": {}, "generated": {},
	"not": {}, "null": {}, "primary": {}, "references": {}, "unique": {},
}

var columnTypeAliases = map[string]string{
	"character varying":           "varchar",
	"timestamp with time zone":    "timestamptz",
	"timestamp without time zone": "timestamp",
}

var columnTypeArgsPattern = regexp.MustCompile(`\s*\([^)]*\)`)

var sqlFieldPattern = regexp.MustCompile(
	`[^\s'"]*(?:'(?:''|[^'])*'|"(?:""|[^"])*")[^\s'"]*|[^\s]+`,
)

func splitColumnDefinition(definition string) (string, []string) {
	fields := splitSQLFields(definition)
	end := len(fields)
	for index, field := range fields {
		name, _, _ := strings.Cut(field, "(")
		if _, stop := columnConstraintKeywords[strings.ToLower(name)]; stop {
			end = index
			break
		}
	}
	return strings.Join(fields[:end], " "), fields[end:]
}

// splitSQLFields splits a column definition on whitespace outside quoted SQL
// literals. The replay guard only needs individual constraint tokens, but a
// DEFAULT string remains one value even when it contains spaces.
func splitSQLFields(value string) []string {
	fields := sqlFieldPattern.FindAllString(value, -1)
	if fields == nil {
		return []string{}
	}
	return fields
}

func declaredColumnType(definition string) string {
	declared, _ := splitColumnDefinition(definition)
	return declared
}

// declaredColumnConstraints reads the nullability and default out of a column
// definition. It reports false for any other constraint (UNIQUE, CHECK,
// REFERENCES, ...), which the catalog queries here cannot read back, so a
// definition carrying one is never accepted as already applied.
func declaredColumnConstraints(
	definition string,
) (notNull bool, dflt string, hasDefault bool, ok bool) {
	_, tokens := splitColumnDefinition(definition)
	for i := 0; i < len(tokens); i++ {
		switch strings.ToLower(tokens[i]) {
		case "null":
		case "not":
			if i+1 >= len(tokens) || !strings.EqualFold(tokens[i+1], "null") {
				return false, "", false, false
			}
			notNull = true
			i++
		case "default":
			if i+1 >= len(tokens) {
				return false, "", false, false
			}
			if !sqlQuotesBalanced(tokens[i+1]) {
				return false, "", false, false
			}
			dflt, hasDefault = tokens[i+1], true
			i++
		default:
			return false, "", false, false
		}
	}
	return notNull, dflt, hasDefault, true
}

func findOutsideSQLQuotes(value, target string) (int, bool) {
	var quote byte
	for index := 0; index < len(value); index++ {
		current := value[index]
		if quote != 0 {
			if current == quote {
				if index+1 < len(value) && value[index+1] == quote {
					index++
				} else {
					quote = 0
				}
			}
			continue
		}
		if current == '\'' || current == '"' {
			quote = current
			continue
		}
		if strings.HasPrefix(value[index:], target) {
			return index, true
		}
	}
	return -1, quote == 0
}

func sqlQuotesBalanced(value string) bool {
	_, balanced := findOutsideSQLQuotes(value, "\x00")
	return balanced
}

// normalizeColumnDefault reduces the spellings the three catalogs report for
// one default ('x'::text, "false", 0) to a comparable form.
func normalizeColumnDefault(value string) string {
	value = strings.TrimSpace(value)
	if cast, _ := findOutsideSQLQuotes(value, "::"); cast >= 0 {
		value = value[:cast]
	}
	value = strings.Trim(value, "()")
	if len(value) >= 2 &&
		((value[0] == '\'' && value[len(value)-1] == '\'') ||
			(value[0] == '"' && value[len(value)-1] == '"')) {
		return value[1 : len(value)-1]
	}
	switch strings.ToLower(value) {
	case "true":
		return "1"
	case "false":
		return "0"
	case "null", "current_date", "current_time", "current_timestamp":
		return strings.ToLower(value)
	}
	return value
}

// addColumnConstraintsMatch reports whether an existing column's reported
// nullability and default agree with the ADD COLUMN definition.
func addColumnConstraintsMatch(
	reportedNotNull bool,
	reportedDefault sql.NullString,
	definition string,
) bool {
	notNull, dflt, hasDefault, ok := declaredColumnConstraints(definition)
	if !ok || notNull != reportedNotNull ||
		hasDefault != reportedDefault.Valid {
		return false
	}
	return !hasDefault ||
		normalizeColumnDefault(dflt) ==
			normalizeColumnDefault(reportedDefault.String)
}

func normalizeColumnType(value string) string {
	normalized := columnTypeArgsPattern.ReplaceAllString(
		strings.ToLower(value),
		"",
	)
	normalized = strings.Join(strings.Fields(normalized), " ")
	if alias, ok := columnTypeAliases[normalized]; ok {
		return alias
	}
	return normalized
}

func addColumnTypeMatches(reported sql.NullString, definition string) bool {
	return reported.Valid && normalizeColumnType(reported.String) ==
		normalizeColumnType(declaredColumnType(definition))
}

func mysqlColumnTypeMatches(reported sql.NullString, definition string) bool {
	if !reported.Valid {
		return false
	}
	actual := normalizeColumnType(reported.String)
	declared := normalizeColumnType(declaredColumnType(definition))
	if declared == "boolean" {
		declared = "tinyint"
	}
	return actual == declared
}

// mysqlColumnAlreadyPresent confirms the column an ADD COLUMN statement names
// exists in the current schema with the declared definition before the
// duplicate-column error is treated as an idempotent replay.
func mysqlColumnAlreadyPresent(
	ctx context.Context,
	conn ddlExecer,
	statement string,
) bool {
	table, column, definition, ok := parseAddColumnStatement(statement)
	if !ok {
		return false
	}
	var reported, nullable, dflt sql.NullString
	return conn.QueryRowContext(ctx, `
SELECT data_type, is_nullable, column_default
FROM information_schema.columns
WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?
LIMIT 1`, table, column).Scan(&reported, &nullable, &dflt) == nil &&
		mysqlColumnTypeMatches(reported, definition) &&
		addColumnConstraintsMatch(nullable.String == "NO", dflt, definition)
}

// isPostgresDDLAlreadyAppliedOnConn reports whether an ADD COLUMN statement
// failed only because a previous run of the same expand phase already added
// the column.
//
// The runner records PhaseExpand before running the DDL and advances to
// PhaseBackfill after, and each statement commits in autocommit, so a process
// that dies between the two replays the whole expand phase on the next start.
// PostgreSQL has no ADD COLUMN IF NOT EXISTS that can be used here: the
// migration checksum covers the dialect-translated statements, so rewriting
// released SQL would trip checksum drift on every existing database.
//
// The column is confirmed present before the error is treated as benign, so an
// unrelated "already exists" failure is never silently swallowed. Matching is
// on message text rather than a pgconn error type because the postgres driver
// is only linked under the dingo_extra_plugins build tag.
func isPostgresDDLAlreadyAppliedOnConn(
	ctx context.Context,
	conn ddlExecer,
	statement string,
	err error,
) bool {
	if !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		return false
	}
	if conn == nil {
		// Without a connection the column cannot be confirmed; never turn an
		// unrelated duplicate-definition error into a no-op.
		return false
	}
	table, column, definition, ok := parseAddColumnStatement(statement)
	if !ok {
		return false
	}
	var reported, nullable, dflt sql.NullString
	if queryErr := conn.QueryRowContext(
		ctx,
		postgresColumnTypeQuery,
		table,
		column,
	).Scan(&reported, &nullable, &dflt); queryErr != nil {
		return false
	}
	return addColumnTypeMatches(reported, definition) &&
		addColumnConstraintsMatch(nullable.String == "NO", dflt, definition)
}

// postgresColumnTypeQuery reports an existing column's declared type,
// nullability and default, scoped
// to the one relation the migration's own unqualified DDL resolved against.
//
// to_regclass applies the connection's search_path exactly as the ALTER TABLE
// statement did, so the answer describes the table the statement touched. A
// bare "WHERE table_name = $1" would instead match a same-named table in any
// schema of the same database, and a Dingo metadata schema is not necessarily
// alone in its database: the postgres provider's schema is operator-selectable
// through search_path (see storagetest.PostgresDSNWithSearchPath), the
// conformance and storage-migration suites pin one schema per run inside a
// shared database, and DATABASE.md already records why resetDatabase's
// schema_migrations exemption is keyed on (schema, name) rather than on name
// alone. Resolving to NULL yields no rows, which each caller treats as "not
// determinable" rather than as a confirmed answer.
const postgresColumnTypeQuery = `SELECT c.data_type, c.is_nullable, c.column_default
FROM pg_class rel
JOIN pg_namespace ns ON ns.oid = rel.relnamespace
JOIN information_schema.columns c
  ON c.table_schema = ns.nspname AND c.table_name = rel.relname
WHERE rel.oid = to_regclass($1) AND c.column_name = $2`

// postgresRelationExists reports whether an unqualified table name resolves to
// a relation on this connection. A DROP COLUMN guard needs it to tell "the
// column is already gone" apart from "the whole table is missing"; only the
// former is an idempotent replay.
func postgresRelationExists(
	ctx context.Context,
	conn ddlExecer,
	table string,
) bool {
	var resolved sql.NullString
	if err := conn.QueryRowContext(
		ctx,
		`SELECT to_regclass($1)::text`,
		table,
	).Scan(&resolved); err != nil {
		return false
	}
	return resolved.Valid
}

func isSQLiteDDLAlreadyAppliedOnConn(
	ctx context.Context,
	conn ddlExecer,
	statement string,
	err error,
) bool {
	if !strings.Contains(
		strings.ToLower(err.Error()),
		"duplicate column name",
	) {
		return false
	}
	table, column, definition, ok := parseAddColumnStatement(statement)
	if !ok {
		return false
	}
	var reported, dflt sql.NullString
	var notNull bool
	if queryErr := conn.QueryRowContext(
		ctx,
		`SELECT type, "notnull", dflt_value FROM pragma_table_info(?) WHERE name = ?`,
		table,
		column,
	).Scan(&reported, &notNull, &dflt); queryErr != nil {
		return false
	}
	return addColumnTypeMatches(reported, definition) &&
		addColumnConstraintsMatch(notNull, dflt, definition)
}

// parseDropColumnStatement extracts the table and column named by an
// ALTER TABLE <table> DROP COLUMN <column> statement, mirroring
// parseAddColumnStatement's quoting handling.
func parseDropColumnStatement(statement string) (string, string, bool) {
	fields := strings.Fields(
		strings.TrimSuffix(strings.TrimSpace(statement), ";"),
	)
	if len(fields) != 6 ||
		!strings.EqualFold(fields[0], "ALTER") ||
		!strings.EqualFold(fields[1], "TABLE") ||
		!strings.EqualFold(fields[3], "DROP") ||
		!strings.EqualFold(fields[4], "COLUMN") {
		return "", "", false
	}
	table := strings.Trim(fields[2], "`\"")
	column := strings.Trim(fields[5], "`\"")
	if table == "" || column == "" {
		return "", "", false
	}
	return table, column, true
}

// parseMySQLDropIndexStatement extracts the index and table names from the
// translated "DROP INDEX <name> ON <table>" MySQL form (see
// translateSchemaSQLInSchema's `idx_asset_name_hex`/`idx_asset_amount`/
// `idx_asset_fingerprint`/`idx_committee_member_cold_cred_hash`/`hash_slot` rewrites).
// SQLite and PostgreSQL keep
// "DROP INDEX IF EXISTS", which those engines already tolerate on replay
// without reaching this guard at all, so only the MySQL form needs it.
func parseMySQLDropIndexStatement(statement string) (string, string, bool) {
	fields := strings.Fields(
		strings.TrimSuffix(strings.TrimSpace(statement), ";"),
	)
	if len(fields) != 5 ||
		!strings.EqualFold(fields[0], "DROP") ||
		!strings.EqualFold(fields[1], "INDEX") ||
		!strings.EqualFold(fields[3], "ON") {
		return "", "", false
	}
	name := strings.Trim(fields[2], "`\"")
	table := strings.Trim(fields[4], "`\"")
	if name == "" || table == "" {
		return "", "", false
	}
	return name, table, true
}

// isSQLiteDropColumnAlreadyAppliedOnConn is the DROP COLUMN mirror of
// isSQLiteDDLAlreadyAppliedOnConn's ADD COLUMN handling: it reports whether
// an ALTER TABLE ... DROP COLUMN expand statement failed only because a
// previous run of the same expand phase already dropped it. Needed once a
// migration removes rather than adds a column (asset.name_hex was
// the first).
func isSQLiteDropColumnAlreadyAppliedOnConn(
	ctx context.Context,
	conn ddlExecer,
	statement string,
	err error,
) bool {
	if !strings.Contains(strings.ToLower(err.Error()), "no such column") {
		return false
	}
	table, column, ok := parseDropColumnStatement(statement)
	if !ok {
		return false
	}
	var present sql.NullString
	queryErr := conn.QueryRowContext(
		ctx,
		"SELECT name FROM pragma_table_info(?) WHERE name = ?",
		table,
		column,
	).Scan(&present)
	// A row means the column is still there, so the "no such column" error
	// names something else (a stale index expression, a typo) and must not be
	// swallowed.
	return errors.Is(queryErr, sql.ErrNoRows)
}

// isPostgresDropColumnAlreadyAppliedOnConn is the DROP COLUMN mirror of
// isPostgresDDLAlreadyAppliedOnConn's ADD COLUMN handling.
func isPostgresDropColumnAlreadyAppliedOnConn(
	ctx context.Context,
	conn ddlExecer,
	statement string,
	err error,
) bool {
	if !strings.Contains(strings.ToLower(err.Error()), "does not exist") {
		return false
	}
	table, column, ok := parseDropColumnStatement(statement)
	if !ok {
		return false
	}
	// A table that does not resolve at all means the "does not exist" error
	// names the relation rather than the column, which is not a replay.
	if !postgresRelationExists(ctx, conn, table) {
		return false
	}
	var present sql.NullString
	queryErr := conn.QueryRowContext(
		ctx,
		postgresColumnTypeQuery,
		table,
		column,
	).Scan(&present)
	return errors.Is(queryErr, sql.ErrNoRows)
}

// isMySQLDropAlreadyAppliedOnConn reports whether a DROP COLUMN or the
// translated "DROP INDEX ... ON ..." expand statement failed only because a
// previous run of the same expand phase already dropped it. MySQL raises
// error 1091 ("check that column/key exists") for both a missing column and a
// missing index, so one message check dispatches to whichever existence
// query the statement shape calls for.
func isMySQLDropAlreadyAppliedOnConn(
	ctx context.Context,
	conn ddlExecer,
	statement string,
	err error,
) bool {
	if !strings.Contains(
		strings.ToLower(err.Error()),
		"check that column/key exists",
	) {
		return false
	}
	if table, column, ok := parseDropColumnStatement(statement); ok {
		var present sql.NullString
		queryErr := conn.QueryRowContext(
			ctx,
			`SELECT column_name FROM information_schema.columns
WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`,
			table,
			column,
		).Scan(&present)
		return errors.Is(queryErr, sql.ErrNoRows)
	}
	if name, table, ok := parseMySQLDropIndexStatement(statement); ok {
		var present sql.NullString
		queryErr := conn.QueryRowContext(
			ctx,
			`SELECT index_name FROM information_schema.statistics
WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?`,
			table,
			name,
		).Scan(&present)
		return errors.Is(queryErr, sql.ErrNoRows)
	}
	if table, name, ok := parseMySQLDropForeignKeyStatement(statement); ok {
		var present sql.NullString
		queryErr := conn.QueryRowContext(
			ctx,
			`SELECT constraint_name FROM information_schema.table_constraints
WHERE table_schema = DATABASE() AND table_name = ? AND constraint_name = ?
  AND constraint_type = 'FOREIGN KEY'`,
			table,
			name,
		).Scan(&present)
		return errors.Is(queryErr, sql.ErrNoRows)
	}
	return false
}

// parseMySQLDropForeignKeyStatement extracts the table and constraint named
// by an "ALTER TABLE <table> DROP FOREIGN KEY <name>" statement.
func parseMySQLDropForeignKeyStatement(
	statement string,
) (string, string, bool) {
	fields := strings.Fields(
		strings.TrimSuffix(strings.TrimSpace(statement), ";"),
	)
	if len(fields) != 7 ||
		!strings.EqualFold(fields[0], "ALTER") ||
		!strings.EqualFold(fields[1], "TABLE") ||
		!strings.EqualFold(fields[3], "DROP") ||
		!strings.EqualFold(fields[4], "FOREIGN") ||
		!strings.EqualFold(fields[5], "KEY") {
		return "", "", false
	}
	table := strings.Trim(fields[2], "`\"")
	name := strings.Trim(fields[6], "`\"")
	if table == "" || name == "" {
		return "", "", false
	}
	return table, name, true
}

func boundedCursor(cursor string) string {
	const maxCursorLogBytes = 256
	if len(cursor) <= maxCursorLogBytes {
		return cursor
	}
	return cursor[:maxCursorLogBytes] + "…"
}
