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

package sqlstore

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
)

// CoreCopyCompleteKey is written after the consensus namespace holds every
// copied row and the adopted IndexerDB's tip and offsets are durable. Its presence prevents a later startup copying stale API state
// over consensus state that has advanced independently.
const CoreCopyCompleteKey = "dingo:storage:core-copy:complete"

// CoreCopyAdoptedKey is written to the adopted source store once the
// consensus namespace beside it holds CoreCopyCompleteKey. A source carrying
// it beside a namespace without that key lost the namespace after adoption:
// copying the source again would rebuild consensus state from the source's
// tip, which the IndexerDB writer has since moved past the ledger's history.
const CoreCopyAdoptedKey = "dingo:storage:core-copy:adopted"

const (
	coreCopyPrefix = "dingo:storage:core-copy:"
	// CoreCopyCursorPrefix starts the sync_state key of each table's copy
	// cursor in the consensus namespace.
	CoreCopyCursorPrefix = coreCopyPrefix + "cursor:"
	coreCopyBatchRows    = 500
)

// coreCopyAPITables are tables only API storage mode writes or reads. They
// stay in the adopted IndexerDB, which serves them; the consensus namespace
// never reads them.
var coreCopyAPITables = []string{
	"address_transaction",
	"address_transaction_rebuild_source",
	"asset_holding",
	"asset_identity",
	"minted_asset",
	"redeemer_data",
	"redeemer_script",
	"transaction_metadata_label",
}

// coreCopyFixedExclusions are tables a consensus copy never carries: the
// destination's own migration bookkeeping,
// including the MySQL migration lock secret. Every other table of the schema
// that is not API-only is copied, so a table a later release adds reaches the
// consensus namespace by default.
var coreCopyFixedExclusions = []string{
	"schema_migrations", migrations.LockTableName,
}

type coreCopyCursor struct {
	After string `json:"after"`
	Int   bool   `json:"int,omitempty"`
	Done  bool   `json:"done"`
	// Keys is the last primary key of a table keyed by several columns, in
	// key order. After and Int serve a single-column key.
	Keys []coreCopyKeyValue `json:"keys,omitempty"`
}

// coreCopyKeyValue is one column of a composite key in a copy cursor. Kind is
// "i" for an integer, "b" for bytes, "s" for text and "t" for a boolean.
type coreCopyKeyValue struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
}

func (c coreCopyCursor) started() bool {
	return c.After != "" || len(c.Keys) != 0
}

func (v coreCopyKeyValue) bound() (any, error) {
	switch v.Kind {
	case "i":
		return strconv.ParseInt(v.Value, 10, 64)
	case "b":
		return base64.StdEncoding.DecodeString(v.Value)
	case "s":
		return v.Value, nil
	case "t":
		return strconv.ParseBool(v.Value)
	}
	return nil, fmt.Errorf("unknown migration key kind %q", v.Kind)
}

// newCoreCopyKeyValue encodes one scanned key column. A driver returns text
// as bytes on some providers, so textual is the column's declared type name.
func newCoreCopyKeyValue(value any, typeName string) (coreCopyKeyValue, error) {
	switch v := value.(type) {
	case int64:
		return coreCopyKeyValue{"i", strconv.FormatInt(v, 10)}, nil
	case bool:
		return coreCopyKeyValue{"t", strconv.FormatBool(v)}, nil
	case string:
		return coreCopyKeyValue{"s", v}, nil
	case []byte:
		name := strings.ToUpper(typeName)
		if strings.Contains(name, "TEXT") || strings.Contains(name, "CHAR") {
			return coreCopyKeyValue{"s", string(v)}, nil
		}
		return coreCopyKeyValue{
			"b", base64.StdEncoding.EncodeToString(v),
		}, nil
	}
	return coreCopyKeyValue{}, fmt.Errorf(
		"unexpected migration key type %T", value,
	)
}

// CopyConsensusStateTo copies the rows a core-mode store reads from this
// API store into dst, a separate consensus namespace whose schema is at the
// same version. It is the server counterpart of the SQLite adoption, where the
// released file keeps every table and becomes the consensus store: the copy
// carries every table except the API-only ones and every table whose foreign
// keys point into one of those. The UTxO rows and the ledger-state families
// are copied too: the node reverts the namespace below its tip before it
// moves them into the LedgerDB, and the revert reads them. Tables are copied
// parents first. Every bounded batch and
// its cursor commit together, so interruption never advances past missing
// rows; the first batch of a table also clears what dst's own migrations
// seeded there. afterBatch is an optional fault-injection hook called after a
// durable batch. The caller writes CoreCopyCompleteKey only after completing
// adoption.
func (s *Store) CopyConsensusStateTo(
	ctx context.Context,
	dst *Store,
	afterBatch func(string) error,
) error {
	if dst == nil || dst == s || dst.writeDB == s.writeDB {
		return errors.New(
			"consensus state needs a separate destination store",
		)
	}
	if dst.dialect.Name() != s.dialect.Name() {
		return errors.New(
			"consensus state copies only between stores of one provider",
		)
	}
	tables, err := dst.coreCopyTables(ctx)
	if err != nil {
		return fmt.Errorf("plan consensus copy: %w", err)
	}
	for _, table := range tables {
		if err := s.copyConsensusTable(ctx, dst, table, afterBatch); err != nil {
			return fmt.Errorf("copy consensus table %s: %w", table, err)
		}
	}
	return nil
}

// coreCopyTables returns the tables of this store's schema a consensus copy
// carries, parents before the tables whose foreign keys reference them.
func (s *Store) coreCopyTables(
	ctx context.Context,
) ([]string, error) {
	all, err := s.schemaTables(ctx)
	if err != nil {
		return nil, err
	}
	edges, err := s.foreignKeyEdges(ctx)
	if err != nil {
		return nil, err
	}
	skipped := map[string]bool{}
	for _, list := range [][]string{
		coreCopyFixedExclusions, coreCopyAPITables,
	} {
		for _, name := range list {
			skipped[name] = true
		}
	}
	// A row of a copied table must not reference one left behind.
	for changed := true; changed; {
		changed = false
		for _, e := range edges {
			if skipped[e.parent] && !skipped[e.child] {
				skipped[e.child] = true
				changed = true
			}
		}
	}
	remaining := make([]string, 0, len(all))
	for _, name := range all {
		if !skipped[name] {
			remaining = append(remaining, name)
		}
	}
	slices.Sort(remaining)
	ordered := make([]string, 0, len(remaining))
	placed := map[string]bool{}
	for len(remaining) != 0 {
		next := remaining[:0:0]
		progress := false
		for _, name := range remaining {
			ready := true
			for _, e := range edges {
				if e.child == name && e.parent != name &&
					!skipped[e.parent] && !placed[e.parent] {
					ready = false
					break
				}
			}
			if ready {
				ordered = append(ordered, name)
				placed[name] = true
				progress = true
			} else {
				next = append(next, name)
			}
		}
		if !progress {
			return nil, fmt.Errorf(
				"foreign keys among %s form a cycle",
				strings.Join(next, ", "),
			)
		}
		remaining = next
	}
	return ordered, nil
}

func (s *Store) schemaTables(ctx context.Context) ([]string, error) {
	var query string
	switch s.dialect.Name() {
	case "postgres":
		query = `SELECT table_name FROM information_schema.tables
WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'`
	case "mysql":
		query = `SELECT table_name FROM information_schema.tables
WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'`
	default:
		query = `SELECT name FROM sqlite_master
WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`
	}
	return queryStrings(ctx, s.writeDB, query)
}

type foreignKeyEdge struct{ child, parent string }

func (s *Store) foreignKeyEdges(ctx context.Context) ([]foreignKeyEdge, error) {
	var query string
	switch s.dialect.Name() {
	case "postgres":
		query = `SELECT c.relname, p.relname FROM pg_constraint k
JOIN pg_class c ON c.oid = k.conrelid
JOIN pg_class p ON p.oid = k.confrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE k.contype = 'f' AND n.nspname = current_schema()`
	case "mysql":
		query = `SELECT table_name, referenced_table_name
FROM information_schema.key_column_usage
WHERE table_schema = DATABASE() AND referenced_table_name IS NOT NULL`
	default:
		query = `SELECT m.name, f."table" FROM sqlite_master m,
pragma_foreign_key_list(m.name) f WHERE m.type = 'table'`
	}
	rows, err := s.writeDB.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list foreign keys: %w", err)
	}
	defer rows.Close()
	var edges []foreignKeyEdge
	for rows.Next() {
		var e foreignKeyEdge
		if err := rows.Scan(&e.child, &e.parent); err != nil {
			return nil, err
		}
		edges = append(edges, e)
	}
	return edges, rows.Err()
}

// primaryKey returns the columns of table's primary key in key order, or none
// when the table has no primary key.
func (s *Store) primaryKey(ctx context.Context, table string) ([]string, error) {
	var query string
	switch s.dialect.Name() {
	case "postgres":
		query = `SELECT a.attname FROM pg_index i
CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
WHERE i.indrelid = to_regclass(quote_ident($1)) AND i.indisprimary
ORDER BY k.ord`
	case "mysql":
		query = `SELECT column_name FROM information_schema.key_column_usage
WHERE table_schema = DATABASE() AND table_name = ? AND constraint_name = 'PRIMARY'
ORDER BY ordinal_position`
	default:
		query = `SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk`
	}
	return queryStrings(ctx, s.writeDB, query, table)
}

func queryStrings(
	ctx context.Context,
	db *sql.DB,
	query string,
	args ...any,
) ([]string, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		out = append(out, value)
	}
	return out, rows.Err()
}

// compositeKeyColumns is the number of cursor Keys a table keyed by keys
// carries: none for a single-column key, which the cursor holds in After.
func compositeKeyColumns(keys []string) int {
	if len(keys) > 1 {
		return len(keys)
	}
	return 0
}

// copyKeyBound is the condition selecting the rows whose key sorts after
// bound. MySQL does not turn a row-value comparison into an index range: it
// walks the primary key from its first row, so every batch would reread all
// the rows already copied. It gets the expanded form behind a range on the
// leading column, which the index serves. Other dialects keep the row value.
func copyKeyBound(
	dialect string,
	quotedKeys []string,
	bound []any,
) (string, []any) {
	if dialect != "mysql" || len(quotedKeys) == 1 {
		placeholders := strings.TrimSuffix(
			strings.Repeat("?, ", len(quotedKeys)), ", ",
		)
		return "(" + strings.Join(quotedKeys, ", ") + ") > (" +
			placeholders + ")", bound
	}
	var expand func(i int) (string, []any)
	expand = func(i int) (string, []any) {
		if i == len(quotedKeys)-1 {
			return quotedKeys[i] + " > ?", []any{bound[i]}
		}
		rest, restArgs := expand(i + 1)
		return "(" + quotedKeys[i] + " > ? OR (" + quotedKeys[i] +
				" = ? AND " + rest + "))",
			append([]any{bound[i], bound[i]}, restArgs...)
	}
	expanded, args := expand(0)
	return quotedKeys[0] + " >= ? AND " + expanded,
		append([]any{bound[0]}, args...)
}

func (s *Store) copyConsensusTable(
	ctx context.Context,
	dst *Store,
	name string,
	afterBatch func(string) error,
) error {
	marker := CoreCopyCursorPrefix + name
	var raw string
	err := dst.writeDB.QueryRowContext(ctx, dst.dialect.Rebind("SELECT value FROM sync_state WHERE sync_key = ?"), marker).
		Scan(&raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var cursor coreCopyCursor
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &cursor); err != nil {
			return fmt.Errorf("read migration cursor: %w", err)
		}
	}
	if cursor.Done {
		return nil
	}
	keys, err := dst.primaryKey(ctx, name)
	if err != nil {
		return fmt.Errorf("read primary key: %w", err)
	}
	if len(keys) == 0 {
		if err := s.copyConsensusTableWhole(ctx, dst, name, marker); err != nil {
			return err
		}
		if afterBatch != nil {
			return afterBatch(name)
		}
		return nil
	}
	// A cursor written before the table's key took its present shape (a
	// single id before a five-column natural key) names no position in
	// this key. Clear the cursor: the first batch empties the table and the
	// copy restarts from the first row.
	if cursor.started() && len(cursor.Keys) != compositeKeyColumns(keys) {
		cursor = coreCopyCursor{}
	}
	sourceTable := s.dialect.QuoteIdentifier(name)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		query := "SELECT * FROM " + sourceTable
		var args []any
		quotedKeys := make([]string, len(keys))
		for i, key := range keys {
			quotedKeys[i] = s.dialect.QuoteIdentifier(key)
		}
		sourceKey := strings.Join(quotedKeys, ", ")
		if cursor.started() {
			bound := make([]any, 0, len(keys))
			if len(keys) > 1 {
				for _, k := range cursor.Keys {
					value, err := k.bound()
					if err != nil {
						return fmt.Errorf("invalid migration cursor: %w", err)
					}
					bound = append(bound, value)
				}
			} else {
				var value any = cursor.After
				if cursor.Int {
					value, err = strconv.ParseInt(cursor.After, 10, 64)
					if err != nil {
						return fmt.Errorf("invalid migration cursor: %w", err)
					}
				}
				bound = []any{value}
			}
			clause, clauseArgs := copyKeyBound(
				s.dialect.Name(), quotedKeys, bound,
			)
			query += " WHERE " + clause
			args = append(args, clauseArgs...)
		}
		query += fmt.Sprintf(
			" ORDER BY %s LIMIT %d",
			sourceKey,
			coreCopyBatchRows,
		)
		columns, batch, err := s.readCopyBatch(ctx, query, args, name, keys)
		if err != nil {
			return err
		}
		next := cursor
		if len(batch.rows) != 0 && len(keys) > 1 {
			next.Keys = next.Keys[:0:0]
			for i, value := range batch.lastKeys {
				encoded, err := newCoreCopyKeyValue(value, batch.keyTypes[i])
				if err != nil {
					return err
				}
				next.Keys = append(next.Keys, encoded)
			}
		} else if len(batch.rows) != 0 {
			switch value := batch.lastKeys[0].(type) {
			case int64:
				next.After = strconv.FormatInt(value, 10)
				next.Int = true
			case string:
				next.After = value
			case []byte:
				next.After = string(value)
			default:
				return fmt.Errorf(
					"unexpected migration key type %T",
					value,
				)
			}
		}
		next.Done = batch.read < coreCopyBatchRows
		if err := dst.writeCopyBatch(ctx, name, columns, batch.rows, !cursor.started(), next, marker); err != nil {
			return err
		}
		if afterBatch != nil {
			if err := afterBatch(name); err != nil {
				return err
			}
		}
		if next.Done {
			return nil
		}
		cursor = next
	}
}

// copyConsensusTableWhole copies a table without a primary key, which
// has no cursor to resume from, in one destination transaction: a stop leaves
// the table absent rather than partial. The rows are read and written
// coreCopyBatchRows at a time, so the table is never held in memory.
func (s *Store) copyConsensusTableWhole(
	ctx context.Context,
	dst *Store,
	name, marker string,
) (err error) {
	encoded, err := json.Marshal(coreCopyCursor{Done: true})
	if err != nil {
		return err
	}
	rows, err := s.writeDB.QueryContext(
		ctx,
		"SELECT * FROM "+s.dialect.QuoteIdentifier(name), //nolint:gosec // G202: name is a quoted schema identifier
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	tx, err := dst.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, tx.Rollback())
		}
	}()
	if _, err := tx.ExecContext(
		ctx,
		"DELETE FROM "+dst.dialect.QuoteIdentifier(name), //nolint:gosec // G202: name is a quoted schema identifier
	); err != nil {
		return err
	}
	if name == "asset_identity" {
		dst.assetIDs.reset()
	}
	batch := make([][]any, 0, coreCopyBatchRows)
	flush := func() error {
		err := dst.insertCopyRows(ctx, tx, name, columns, batch)
		batch = batch[:0]
		return err
	}
	for rows.Next() {
		values, err := scanCopyRow(rows, len(columns))
		if err != nil {
			return err
		}
		batch = append(batch, values)
		if len(batch) == coreCopyBatchRows {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	if err := dst.advanceSequences(ctx, tx, name); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		dst.dialect.Rebind(
			consensusUpsert(
				dst.dialect,
				"sync_state",
				[]string{"sync_key", "value"},
				"sync_key",
			),
		),
		marker,
		string(encoded),
	); err != nil {
		return err
	}
	return tx.Commit()
}

// scanCopyRow reads the current row of rows, copying the byte slices the
// driver reuses.
func scanCopyRow(rows *sql.Rows, columns int) ([]any, error) {
	values := make([]any, columns)
	targets := make([]any, columns)
	for i := range values {
		targets[i] = &values[i]
	}
	if err := rows.Scan(targets...); err != nil {
		return nil, err
	}
	for i, value := range values {
		if raw, ok := value.([]byte); ok {
			values[i] = append([]byte(nil), raw...)
		}
	}
	return values, nil
}

type copyBatch struct {
	rows [][]any
	read int
	// lastKeys and keyTypes hold the key columns of the last row read, in
	// key order, with each column's declared type name.
	lastKeys []any
	keyTypes []string
}

func (s *Store) readCopyBatch(
	ctx context.Context,
	query string,
	args []any,
	name string,
	keys []string,
) ([]string, copyBatch, error) {
	var batch copyBatch
	rows, err := s.writeDB.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, batch, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, batch, err
	}
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, batch, err
	}
	keyIndexes := make([]int, len(keys))
	for i, key := range keys {
		keyIndexes[i] = slices.Index(columns, key)
		if keyIndexes[i] < 0 {
			return nil, batch, fmt.Errorf("missing migration key %q", key)
		}
		batch.keyTypes = append(batch.keyTypes, types[keyIndexes[i]].DatabaseTypeName())
	}
	syncKeyIndex := -1
	for i, column := range columns {
		if name == "sync_state" && column == "sync_key" {
			syncKeyIndex = i
		}
	}
	for rows.Next() {
		values, err := scanCopyRow(rows, len(columns))
		if err != nil {
			return nil, batch, err
		}
		batch.read++
		batch.lastKeys = batch.lastKeys[:0]
		for _, index := range keyIndexes {
			batch.lastKeys = append(batch.lastKeys, values[index])
		}
		if syncKeyIndex >= 0 &&
			strings.HasPrefix(stringValue(values[syncKeyIndex]), coreCopyPrefix) {
			continue
		}
		batch.rows = append(batch.rows, values)
	}
	return columns, batch, rows.Err()
}

func stringValue(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

// writeCopyBatch inserts one batch and records its cursor in a single
// transaction. The first batch of a table first removes the rows dst's
// migrations seeded, keeping the copy's own cursors.
func (s *Store) writeCopyBatch(
	ctx context.Context,
	name string,
	columns []string,
	batch [][]any,
	first bool,
	next coreCopyCursor,
	marker string,
) error {
	encoded, err := json.Marshal(next)
	if err != nil {
		return err
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	writeErr := func() error {
		table := s.dialect.QuoteIdentifier(name)
		if first {
			clear := "DELETE FROM " + table //nolint:gosec // G202: table is a quoted schema identifier
			if name == "sync_state" {
				clear += " WHERE sync_key NOT LIKE 'dingo:storage:core-copy:%'"
			}
			if _, err := tx.ExecContext(ctx, clear); err != nil {
				return err
			}
			if name == "asset_identity" {
				s.assetIDs.reset()
			}
		}
		if err := s.insertCopyRows(ctx, tx, name, columns, batch); err != nil {
			return err
		}
		if next.Done {
			if err := s.advanceSequences(ctx, tx, name); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(
			ctx,
			s.dialect.Rebind(
				consensusUpsert(
					s.dialect,
					"sync_state",
					[]string{"sync_key", "value"},
					"sync_key",
				),
			),
			marker,
			string(encoded),
		)
		return err
	}()
	if writeErr != nil {
		return errors.Join(writeErr, tx.Rollback())
	}
	return tx.Commit()
}

// insertCopyRows inserts copied rows of table name through tx.
func (s *Store) insertCopyRows(
	ctx context.Context,
	tx *sql.Tx,
	name string,
	columns []string,
	batch [][]any,
) error {
	if len(batch) == 0 {
		return nil
	}
	quoted := make([]string, len(columns))
	for i, column := range columns {
		quoted[i] = s.dialect.QuoteIdentifier(column)
	}
	row := "(" + strings.TrimSuffix(
		strings.Repeat("?,", len(columns)), ",",
	) + ")"
	perStatement := max(1, s.dialect.ParameterLimit()/len(columns))
	for start := 0; start < len(batch); start += perStatement {
		end := min(start+perStatement, len(batch))
		placeholders := make([]string, 0, end-start)
		args := make([]any, 0, (end-start)*len(columns))
		for _, values := range batch[start:end] {
			placeholders = append(placeholders, row)
			args = append(args, values...)
		}
		insert := "INSERT INTO " + s.dialect.QuoteIdentifier(name) + " (" +
			strings.Join(quoted, ", ") + ") VALUES " +
			strings.Join(placeholders, ", ")
		if _, err := tx.ExecContext(ctx, s.dialect.Rebind(insert), args...); err != nil {
			return err
		}
	}
	return nil
}

// advanceSequences moves each PostgreSQL serial sequence of table past the
// copied keys, which were inserted explicitly and so never drew from it.
// MySQL and SQLite advance their counters on an explicit insert.
func (s *Store) advanceSequences(
	ctx context.Context,
	tx *sql.Tx,
	name string,
) error {
	if s.dialect.Name() != "postgres" {
		return nil
	}
	columns, err := serialColumns(ctx, tx, name)
	if err != nil {
		return err
	}
	table := s.dialect.QuoteIdentifier(name)
	for _, column := range columns {
		quoted := s.dialect.QuoteIdentifier(column)
		if _, err := tx.ExecContext(
			ctx,
			//nolint:gosec // G202: quoted and table are quoted schema identifiers
			"SELECT setval(pg_get_serial_sequence($1, $2), COALESCE(MAX("+
				quoted+"), 1), MAX("+quoted+") IS NOT NULL) FROM "+table,
			table,
			column,
		); err != nil {
			return fmt.Errorf("advance sequence of %s.%s: %w", name, column, err)
		}
	}
	return nil
}

func consensusUpsert(
	dialect Dialect,
	name string,
	columns []string,
	key string,
) string {
	quoted := make([]string, len(columns))
	updates := make([]string, 0, len(columns)-1)
	for i, column := range columns {
		quoted[i] = dialect.QuoteIdentifier(column)
		if column != key {
			value := "excluded." + quoted[i]
			if dialect.Name() == "mysql" {
				value = "VALUES(" + quoted[i] + ")"
			}
			updates = append(updates, quoted[i]+" = "+value)
		}
	}
	q := fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s)",
		dialect.QuoteIdentifier(name),
		strings.Join(quoted, ", "),
		strings.TrimSuffix(strings.Repeat("?,", len(columns)), ","),
	)
	if dialect.Name() == "mysql" {
		return q + " ON DUPLICATE KEY UPDATE " + strings.Join(updates, ", ")
	}
	return q + " ON CONFLICT (" + dialect.QuoteIdentifier(
		key,
	) + ") DO UPDATE SET " + strings.Join(
		updates,
		", ",
	)
}

// FinishConsensusSettingsCopy records the independent core role only after
// the IndexerDB is durable. The role latches and the completion marker commit
// together. The namespace is left as a released consensus store is: its UTxO
// rows and ledger-state families are still in SQL, for the node to revert
// below the tip and move into the LedgerDB.
func (s *Store) FinishConsensusSettingsCopy(
	ctx context.Context,
	epoch, slot uint64,
) error {
	if epoch > math.MaxInt64 || slot > math.MaxInt64 {
		return errors.New(
			"consensus migration epoch or slot exceeds SQL integer range",
		)
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "UPDATE node_settings SET storage_mode = 'core' WHERE id = 1"); err != nil {
		return err
	}
	gates := map[string]string{
		"storage_mode":   "core",
		"indexer_layout": "split",
	}
	for key, value := range gates {
		_, err := tx.ExecContext(
			ctx,
			s.dialect.Rebind(
				consensusUpsert(
					s.dialect,
					"node_settings_gate",
					[]string{
						"name",
						"value",
						"recorded_epoch",
						"recorded_slot",
					},
					"name",
				),
			),
			key,
			value,
			int64(epoch),
			int64(slot),
		)
		if err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM sync_state WHERE sync_key = 'ledger.utxo_set_migration'"); err != nil {
		return err
	}
	_, err = tx.ExecContext(
		ctx,
		s.dialect.Rebind(
			consensusUpsert(
				s.dialect,
				"sync_state",
				[]string{"sync_key", "value"},
				"sync_key",
			),
		),
		CoreCopyCompleteKey,
		"1",
	)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// serialColumns returns the PostgreSQL columns of table that draw defaults
// from a sequence.
func serialColumns(ctx context.Context, tx *sql.Tx, table string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT column_name FROM information_schema.columns
WHERE table_schema = current_schema() AND table_name = $1
AND column_default LIKE 'nextval(%'`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	return columns, rows.Err()
}
