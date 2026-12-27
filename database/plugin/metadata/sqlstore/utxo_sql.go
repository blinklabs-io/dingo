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
	"database/sql"
	"math"
	"math/bits"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
)

// Statements that name an output by its transaction hash and output index
// resolve the hash to the producer's transaction row id in a scalar subquery
// and look the row up by the unique (tx_id, output_idx) index. One predicate,
// refEq, serves every dialect and every kind of output: an output produced by
// an applied transaction, an imported one and a collateral return all carry
// the producer's row id in tx_id. A hash with no transaction row resolves to
// NULL and matches nothing.
//
// Statements over a variable number of references come in a fixed set of
// sizes on SQLite. A caller pads its arguments up to the next size with NULL,
// which matches no row, so each size is one statement text and one prepared
// statement. The texts are composed once, at package initialisation, by
// sqliteRefStatements; nothing builds SQL text per call. PostgreSQL and MySQL
// build the text of the exact length.

// A spend is a row of utxo_spend keyed by the spent output, not a column of
// the output. An output with no spend row is live. Every statement that reads
// spend state composes these fragments, so the meaning of "live" and "spent"
// is stated once. A migrated row with a NULL slot preserves legacy unknown
// availability and is excluded from live and as-of reads.
const (
	utxoLiveHead = "NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = "

	// liveUtxo selects the outputs of a statement that names the table
	// utxo.
	liveUtxo = utxoLiveHead + "utxo.id)"

	// utxoSpendJoin is the left join that makes s.slot and s.spender_tx_id
	// readable beside the output; s.utxo_id IS NULL selects the live ones.
	utxoSpendJoin = " LEFT JOIN utxo_spend s ON s.utxo_id = utxo.id"

	// utxoSpentJoin is the inner join of outputs with a recorded spend slot.
	utxoSpentJoin = " JOIN utxo_spend s ON s.utxo_id = utxo.id AND s.slot IS NOT NULL"
)

// Statements that already join utxo_spend as s (utxoSpendJoin) test liveness
// on the join instead of probing the spend table a second time.
const (
	liveJoined       = "s.utxo_id IS NULL"
	liveAtSlotJoined = "(s.utxo_id IS NULL OR s.slot > ?)"
)

// liveAtSlot tests that an output of the table utxo was not yet spent as of a
// slot. An unknown deletion slot cannot establish that the output was live.
const liveAtSlot = utxoLiveHead + "utxo.id AND (s.slot IS NULL OR s.slot <= ?))"

// liveUtxoOf is liveUtxo over the output id column idColumn, for a statement
// that aliases the output table or reads the id from a child row such as
// asset_holding.utxo_id.
func liveUtxoOf(idColumn string) string {
	return utxoLiveHead + idColumn + ")"
}

const (
	// refEq is the reference predicate of every statement over one output.
	refEq      = `tx_id = (SELECT id FROM "transaction" WHERE hash = ?) AND output_idx = ?`
	refEqAlias = `u.tx_id = (SELECT id FROM "transaction" WHERE hash = ?) AND u.output_idx = ?`

	// refByID and refByIDAlias are the reference predicates while the hash
	// indexes are dropped: the output's row id comes from the live map.
	refByID      = `id = ? AND output_idx = ?`
	refByIDAlias = `u.id = ? AND u.output_idx = ?`

	utxoRowByIDWhere = ` WHERE t.id IN (`

	utxoRowByHashFrom  = ` FROM "transaction" AS t `
	utxoRowByHashOn    = ` utxo AS u ON u.tx_id = t.id`
	utxoRowByHashSpend = ` LEFT JOIN utxo_spend AS s ON s.utxo_id = u.id`
	utxoRowByHashWhere = ` WHERE t.hash IN (`
)

// utxoRowByHashJoin selects the rows of the outputs of the transactions whose
// hashes follow it, with s.slot and s.spender_tx_id for the spent ones. On
// SQLite the join starts from the transaction hash index; a plain JOIN lets
// SQLite choose to scan utxo instead, and CROSS JOIN fixes the loop order.
// PostgreSQL does not accept ON after CROSS JOIN and plans the lookup from
// the hash index on its own.
func utxoRowByHashJoin(sqlite bool) string {
	join := "JOIN"
	if sqlite {
		join = "CROSS JOIN"
	}
	return utxoRowByHashFrom + join + utxoRowByHashOn + utxoRowByHashSpend +
		utxoRowByHashWhere
}

// utxoSQL holds the statement text of one dialect family for every statement
// that names an output by reference. The SQLite and shared sets differ only
// in the single-row insert forms.
type utxoSQL struct {
	sqlite bool
	// live is set on the statement set used while the hash indexes are
	// dropped. Its statements name rows by id, which the bind methods read
	// from it.
	live *liveOutputs

	getSpendState      string
	repairConflicted   string
	getLiveByRef       string
	getIncludingSpent  string
	idByRef            string
	idByOutput         string
	amountByOutput     string
	spendScriptHash    string
	countByRef         string
	hydrate            string
	clearStaleSpend    string
	insertIgnore       string
	insertResult       string
	insertResultIgnore string
	historyTxFilter    string
}

var sharedUtxoSQL = newUtxoSQL(false)

var sqliteUtxoSQL = newUtxoSQL(true)

func newUtxoSQL(sqlite bool) *utxoSQL {
	u := &utxoSQL{
		sqlite:            sqlite,
		getSpendState:     getUtxoSpendStateHead + refEq,
		repairConflicted:  repairConflictedUtxoHead + refEq + repairConflictedUtxoTail,
		getLiveByRef:      getLiveUtxoByRefHead + refEq + " AND s.utxo_id IS NULL",
		getIncludingSpent: getUtxoIncludingSpentByRefHead + refEq,
		idByRef:           utxoIDByRefHead + refEq,
		idByOutput:        utxoIDByOutputHead + refEq,
		amountByOutput:    utxoAmountByOutputHead + refEq,
		spendScriptHash:   spendScriptHashHead + refEq,
		countByRef:        countUtxoByRefHead + refEq,
		hydrate:           hydrateUtxoHead + refEq,
		clearStaleSpend:   clearStaleUtxoSpendHead + refEq + ") AND slot IS NOT NULL",
		insertIgnore:      insertUtxoIgnoreConflictStatement,
		historyTxFilter:   " AND utxo.tx_id = (SELECT id FROM \"transaction\" WHERE hash = ?)",
	}
	if sqlite {
		u.insertResult = insertUtxoResultStatement
		u.insertResultIgnore = insertUtxoResultIgnoreStatement
	}
	return u
}

var liveStatementRewrite = strings.NewReplacer(
	refEqAlias, refByIDAlias,
	refEq, refByID,
	utxoRowByHashWhere, utxoRowByIDWhere,
)

var sharedLiveUtxoSQL = newLiveUtxoSQL(sharedUtxoSQL)

var sqliteLiveUtxoSQL = newLiveUtxoSQL(sqliteUtxoSQL)

// newLiveUtxoSQL is base with every reference predicate naming rows by id.
func newLiveUtxoSQL(base *utxoSQL) *utxoSQL {
	u := *base
	u.live = &liveOutputs{}
	for _, statement := range []*string{
		&u.getSpendState, &u.repairConflicted, &u.getLiveByRef,
		&u.getIncludingSpent, &u.idByRef, &u.idByOutput,
		&u.amountByOutput, &u.spendScriptHash, &u.countByRef,
		&u.hydrate, &u.clearStaleSpend,
	} {
		*statement = liveStatementRewrite.Replace(*statement)
	}
	return &u
}

// utxoSQL returns the statement set of the store's dialect, naming rows by id
// while the live map answers lookups.
func (s *Store) utxoSQL() *utxoSQL {
	sqlite := s.dialect.Name() == "sqlite"
	if !s.live.loaded() {
		if sqlite {
			return sqliteUtxoSQL
		}
		return sharedUtxoSQL
	}
	base := sharedLiveUtxoSQL
	if sqlite {
		base = sqliteLiveUtxoSQL
	}
	u := *base
	u.live = &s.live
	return &u
}

// text returns query as this statement set writes it.
func (u *utxoSQL) text(query string) string {
	if u.live == nil {
		return query
	}
	return liveStatementRewrite.Replace(query)
}

// refs is the SQLite statements over lists of this statement set.
func (u *utxoSQL) refs() *sqliteRefStatements {
	if u.live == nil {
		return sqliteRefs
	}
	return sqliteLiveRefs
}

// bindRef appends the arguments of one reference predicate. A reference the
// live map does not hold binds NULL, which matches no row.
func (u *utxoSQL) bindRef(args []any, hash, idx any) []any {
	if u.live == nil {
		return append(args, hash, idx)
	}
	var id any
	if h, ok := hash.([]byte); ok {
		if index, ok := refIndex(idx); ok {
			if found, ok := u.live.outputID(h, index); ok {
				id = found
			}
		}
	}
	return append(args, id, idx)
}

// refIndex reads an output index from the forms bindRef's callers pass.
func refIndex(idx any) (uint32, bool) {
	var value int64
	switch v := idx.(type) {
	case uint32:
		return v, true
	case int64:
		value = v
	case sql.NullInt64:
		if !v.Valid {
			return 0, false
		}
		value = v.Int64
	default:
		return 0, false
	}
	if value < 0 || value > math.MaxUint32 {
		return 0, false
	}
	return uint32(value), true
}

// refArgs is the argument list of a statement whose only placeholders are
// one reference predicate.
func (u *utxoSQL) refArgs(hash, idx any) []any {
	return u.bindRef(make([]any, 0, 2), hash, idx)
}

// refParams is the number of bound arguments one reference takes.
func (u *utxoSQL) refParams() int {
	return 2
}

// bindHashes appends the arguments of a list of hashes, padded with NULL up
// to size.
func (u *utxoSQL) bindHashes(args []any, hashes [][]byte, size int) []any {
	for _, hash := range hashes {
		if u.live == nil {
			args = append(args, hash)
			continue
		}
		var id any
		if found, ok := u.live.txID(hash); ok {
			id = found
		}
		args = append(args, id)
	}
	for i := len(hashes); i < size; i++ {
		args = append(args, nil)
	}
	return args
}

// Heads and tails of the statements that name one output. The reference
// predicate sits between them.
const (
	getUtxoSpendStateHead = `-- name: GetUtxoSpendState :one
SELECT COALESCE(s.slot, 0), s.spender_tx_id, (SELECT spender.hash FROM "transaction" AS spender
    WHERE spender.id = s.spender_tx_id)
FROM utxo` + utxoSpendJoin + ` WHERE `

	// repairConflictedUtxoHead marks the collateral return of a producer
	// whose output an import stored before the producer was applied; the
	// row already carries the producer's id. A replay that applies the
	// producer, for the first time or at another position, also restamps the
	// creation position from its application row, as utxoInsertValues does
	// for a new output, and stores the entry the replay carries.
	repairConflictedUtxoHead = `-- name: RepairConflictedUtxo :one
UPDATE utxo
SET collateral_return_for_tx_id = COALESCE(collateral_return_for_tx_id, ?),
    created_slot = COALESCE(
        (SELECT a.slot FROM applied_transaction AS a WHERE a.tx_id = utxo.tx_id),
        added_slot
    ),
    created_block_index = COALESCE(
        (SELECT a.block_index FROM applied_transaction AS a
         WHERE a.tx_id = utxo.tx_id),
        0
    ),
    cbor_offset = COALESCE(?, cbor_offset)
WHERE `
	repairConflictedUtxoTail = `
RETURNING id`

	getLiveUtxoByRefHead = "-- name: GetLiveUtxoByRef :one\nSELECT " +
		utxoRowColumns + " FROM utxo" + utxoSpendJoin + " WHERE "
	getUtxoIncludingSpentByRefHead = "-- name: GetUtxoIncludingSpentByRef :one\nSELECT " +
		utxoRowColumns + " FROM utxo" + utxoSpendJoin + " WHERE "

	utxoIDByRefHead        = "-- name: ResolveUtxoIDByRef :one\nSELECT id FROM utxo WHERE "
	utxoIDByOutputHead     = "-- name: GetUtxoIDByOutput :one\nSELECT id FROM utxo WHERE "
	utxoAmountByOutputHead = "-- name: GetUtxoAmountByOutput :one\nSELECT amount FROM utxo WHERE "

	spendScriptHashHead = `-- name: GetSpendScriptHashByOutput :one
SELECT ` + utxoPaymentKeyExpr + `, payment_script FROM utxo
WHERE `

	countUtxoByRefHead = `
SELECT COUNT(*) FROM utxo WHERE `

	// hydrateUtxoHead restamps added_slot, so the creation position, which
	// falls back to it while the producer is unapplied, takes the new value
	// from a bound argument: MySQL evaluates a SET list left to right, so the
	// column would read differently there than on the other engines.
	hydrateUtxoHead = `-- name: HydrateUtxo :execrows
UPDATE utxo
SET added_slot = ?,
    collateral_return_for_tx_id = COALESCE(collateral_return_for_tx_id, ?),
    created_slot = COALESCE(
        (SELECT a.slot FROM applied_transaction AS a WHERE a.tx_id = utxo.tx_id),
        ?
    ),
    created_block_index = COALESCE(
        (SELECT a.block_index FROM applied_transaction AS a
         WHERE a.tx_id = utxo.tx_id),
        0
    )
WHERE `

	clearStaleUtxoSpendHead = `-- name: ClearStaleUtxoSpend :execrows
DELETE FROM utxo_spend
WHERE utxo_id = (SELECT id FROM utxo WHERE `

	utxoInsertColumns = `
    tx_id, output_idx, collateral_return_for_tx_id,
    payment_key_id, staking_key_id, credential_tag, datum_id, amount,
    payment_script, added_slot, created_slot,
    created_block_index, cbor_offset`

	// utxoInsertValues are the placeholders of utxoInsertColumns. The
	// creation position is read from the producer's application row when it
	// has one, so every insert path stores the position the history read
	// orders by: an output applied with its producer takes the producer's
	// slot and block index, an imported one added_slot and 0. The bound
	// fallbacks are the position the writer applies the producer at, which
	// a replay batch's queued application row holds until it is written.
	utxoInsertValues = `?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    COALESCE(
        (SELECT a.slot FROM applied_transaction AS a WHERE a.tx_id = ?), ?
    ),
    COALESCE(
        (SELECT a.block_index FROM applied_transaction AS a WHERE a.tx_id = ?),
        ?
    ),
    ?`

	// overlayUtxoInsertValues is utxoInsertValues without the bound block
	// index fallback. A batch UTxO overlay writes its outputs after their
	// producers' application rows, so the position always comes from the
	// row, and one parameter fewer per output fits more outputs in a
	// statement.
	overlayUtxoInsertValues = `?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    COALESCE(
        (SELECT a.slot FROM applied_transaction AS a WHERE a.tx_id = ?), ?
    ),
    COALESCE(
        (SELECT a.block_index FROM applied_transaction AS a WHERE a.tx_id = ?),
        0
    ),
    ?`

	insertUtxoIgnoreConflictStatement = `-- name: InsertUtxoIfAbsent :one
INSERT INTO utxo (` + utxoInsertColumns + `
) VALUES (` + utxoInsertValues + `)
ON CONFLICT (tx_id, output_idx) DO NOTHING
RETURNING id`
)

// insertUtxoResultStatement and insertUtxoResultIgnoreStatement are the
// SQLite Exec-result forms of the single-row inserts: they capture the
// inserted id in the Exec result before releasing the connection, avoiding a
// RETURNING cursor. A skipped conflict leaves LastInsertId unchanged, so
// callers check RowsAffected first.
const (
	insertUtxoResultStatement = `-- name: InsertUtxoResult :execresult
INSERT INTO utxo (` + utxoInsertColumns + `
) VALUES (` + utxoInsertValues + `)`

	insertUtxoResultIgnoreStatement = `-- name: InsertUtxoIfAbsentResult :execresult
INSERT INTO utxo (` + utxoInsertColumns + `
) VALUES (` + utxoInsertValues + `)
ON CONFLICT (tx_id, output_idx) DO NOTHING`
)

// Statement sizes of the SQLite statements over lists. A list shorter than
// its size is padded with NULL arguments.
var (
	// sqliteInListSizes are the hash-list sizes, up to the 400 hashes one
	// statement may name, under SQLite's conservative 999-parameter limit.
	sqliteInListSizes = [...]int{1, 2, 4, 8, 16, 32, 64, 128, 256, 400}
	// sqliteExactRefSizes are the reference counts of the exact-reference
	// lookup, up to utxoRefsMaxPerQuery.
	sqliteExactRefSizes = [...]int{1, 2, 4, 8, 16, 32, 64, 128, 200}
	// sqliteOrRefSizes are the reference counts of the OR-of-references
	// delete: 128 references bind 256 arguments.
	sqliteOrRefSizes = [...]int{1, 2, 4, 8, 16, 32, 64, 128}
)

// statementRowCounts splits n rows, in order, into statements of at most
// limit rows whose row counts come from a bounded set: limit, then the powers
// of two below it. A multi-row statement's text depends on its row count, and
// a write transaction prepares each text once, so a bounded set of counts lets
// later flushes in the transaction reuse the statement instead of parsing a
// new text for every count.
func statementRowCounts(n, limit int) []int {
	var counts []int
	for ; n >= limit; n -= limit {
		counts = append(counts, limit)
	}
	for n > 0 {
		size := 1 << (bits.Len(uint(n)) - 1)
		counts = append(counts, size)
		n -= size
	}
	return counts
}

// sizeFor returns the smallest of sizes that holds n, or the largest.
func sizeFor(sizes []int, n int) int {
	for _, size := range sizes {
		if n <= size {
			return size
		}
	}
	return sizes[len(sizes)-1]
}

// sqliteRefStatements are the SQLite statement texts over lists of
// references, keyed by size. They are composed once and read-only.
type sqliteRefStatements struct {
	spendLookup      map[int]string
	stakeRefsByTxIDs map[int]string
	deletionRows     map[int]string
	exactRefs        map[int]string
	deleteRefs       map[int]string
	addressInputs    map[int]string
	edgeInsert       map[string]map[int]string
	spendInsert      map[int]string
	insertBatch      map[int]string
}

// sqliteRefs is the statement set of SQLite. This is the one place that
// composes SQL text over a variable count: each statement is a fixed head,
// a list fragment repeated size times, and a fixed tail, and the sizes are
// the bounded sets above (the apply path's batch sizes, powers of two, and
// the 200 and 400 caps), so the set of distinct texts is finite.
var sqliteRefs = newSQLiteRefStatements()

var sqliteLiveRefs = sqliteRefs.live()

// live is st with every reference predicate naming rows by id.
func (st *sqliteRefStatements) live() *sqliteRefStatements {
	rewrite := func(statements map[int]string) map[int]string {
		ret := make(map[int]string, len(statements))
		for size, statement := range statements {
			ret[size] = liveStatementRewrite.Replace(statement)
		}
		return ret
	}
	edges := make(map[string]map[int]string, len(st.edgeInsert))
	for table, statements := range st.edgeInsert {
		edges[table] = rewrite(statements)
	}
	return &sqliteRefStatements{
		spendLookup:      rewrite(st.spendLookup),
		stakeRefsByTxIDs: rewrite(st.stakeRefsByTxIDs),
		deletionRows:     rewrite(st.deletionRows),
		exactRefs:        rewrite(st.exactRefs),
		deleteRefs:       rewrite(st.deleteRefs),
		addressInputs:    rewrite(st.addressInputs),
		edgeInsert:       edges,
		spendInsert:      st.spendInsert,
		insertBatch:      st.insertBatch,
	}
}

func newSQLiteRefStatements() *sqliteRefStatements {
	st := &sqliteRefStatements{
		spendLookup:      make(map[int]string),
		stakeRefsByTxIDs: make(map[int]string),
		deletionRows:     make(map[int]string),
		exactRefs:        make(map[int]string),
		deleteRefs:       make(map[int]string),
		addressInputs:    make(map[int]string),
		edgeInsert: map[string]map[int]string{
			utxoCollateralEdgeTable: {},
			utxoReferenceEdgeTable:  {},
		},
		spendInsert: make(map[int]string),
		insertBatch: make(map[int]string),
	}
	for _, n := range sqliteInListSizes {
		st.spendLookup[n] = utxoSpendLookupQuery(n, true)
		st.stakeRefsByTxIDs[n] = utxoStakeRefsByTxIDQuery(n, true)
		st.deletionRows[n] = utxoDeletionRowsQuery(n, false, true)
	}
	for _, n := range sqliteExactRefSizes {
		st.exactRefs[n] = utxoRefsExactQuery(n)
	}
	for _, n := range sqliteOrRefSizes {
		st.deleteRefs[n] = "DELETE FROM utxo WHERE " + joinN(
			n, " OR ", "("+refEq+")",
		)
	}
	for _, n := range [...]int{1, 2, 4, 8, 16, 32} {
		st.addressInputs[n] = addressTransactionInputQuery(n)
		for table, bySize := range st.edgeInsert {
			bySize[n] = utxoReferenceInsertBatchQuery(table, n)
		}
	}
	for n := 1; n <= utxoInsertBatchSize; n++ {
		st.spendInsert[n] = utxoSpendInsertQuery(n)
	}
	const row = "(" + utxoInsertValues + ")"
	for n := 1; n <= utxoInsertBatchSize; n++ {
		st.insertBatch[n] = "-- name: InsertUtxoBatch :many\n" +
			"INSERT INTO utxo (" + utxoInsertColumns + "\n) VALUES " +
			joinN(n, ",", row) + "\n" +
			"ON CONFLICT (tx_id, output_idx) DO NOTHING\n" +
			"RETURNING id, tx_id, output_idx"
	}
	return st
}

// utxoSpendInsertQuery is the insert of n spend rows; each takes the spent
// output's id, the spender's transaction id and the slot.
func utxoSpendInsertQuery(n int) string {
	return "-- name: InsertUtxoSpends :exec\n" +
		"INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) VALUES " +
		joinN(n, ",", "(?, ?, ?)")
}

func joinN(n int, sep, item string) string {
	return strings.TrimSuffix(strings.Repeat(item+sep, n), sep)
}

// utxoSpendLookupQuery is the lookup of the outputs a spend names, with the
// stake credential and amount their spend removes from the live stake, the
// spend row, if any, that already covers them, and the payment credential a
// replay batch indexes the spending transaction's addresses by. It reads every output of each
// named transaction and the caller matches (hash, output_idx) in Go, so the
// lookup stays on the leading column of the unique output index however many
// references the batch names.
func utxoSpendLookupQuery(n int, sqlite bool) string {
	return "-- name: GetUtxoSpendLookup :many\n" +
		"SELECT t.hash, u.output_idx, u.id, u.credential_tag, " +
		uStakingKeyExpr + ", u.amount, s.spender_tx_id, s.utxo_id, s.slot, " +
		uPaymentKeyExpr + ", u.payment_script" +
		utxoRowByHashJoin(sqlite) + bindPlaceholders(n) + ")"
}

// utxoStakeRefsByTxIDQuery is the lookup of the stake credentials of every
// output of the transactions named by n hashes. It carries no liveness
// predicate, which would let the planner drive the lookup from the spend
// table; the caller checks for a spend row in Go.
func utxoStakeRefsByTxIDQuery(n int, sqlite bool) string {
	return "-- name: GetUtxoStakeRefsByTxIDs :many\n" +
		"SELECT t.hash, u.output_idx, s.utxo_id, u.credential_tag, " +
		uStakingKeyExpr + utxoRowByHashJoin(sqlite) + bindPlaceholders(n) + ")"
}

// utxoDeletionRowsQuery is the lookup of every output row of the
// transactions named by n hashes. lockRows adds the row lock PostgreSQL and
// MySQL take, which SQLite has no use for.
func utxoDeletionRowsQuery(n int, lockRows, sqlite bool) string {
	name := "GetUtxoRowsByTxIDs"
	if lockRows {
		name = "LockUtxoRowsByTxIDs"
	}
	query := "-- name: " + name + " :many\n" +
		"SELECT u.id, t.hash, u.output_idx, s.utxo_id, " +
		"u.credential_tag, " + uStakingKeyExpr +
		utxoRowByHashJoin(sqlite) + bindPlaceholders(n) + ")"
	if lockRows {
		query += " ORDER BY u.id FOR UPDATE OF u"
	}
	return query
}

// utxoRefsExactQuery builds the predicate selecting exactly the n outputs
// bound to it. Each term is its own equality lookup, so the planner stays on
// the unique output index for every reference, which a wide OR of pairs does
// not guarantee. Only the requested outputs, and so only their assets, are
// read.
func utxoRefsExactQuery(n int) string {
	return "id IN (" + joinN(
		n, " UNION ALL ", "SELECT id FROM utxo WHERE "+refEq,
	) + ")"
}

// spendLookup is the lookup of the outputs a spend names by transaction hash,
// for up to the 400 hashes of one batch.
func (u *utxoSQL) spendLookup(hashes [][]byte) (string, []any) {
	if !u.sqlite {
		return u.text(utxoSpendLookupQuery(len(hashes), false)),
			u.bindHashes(make([]any, 0, len(hashes)), hashes, len(hashes))
	}
	size := sizeFor(sqliteInListSizes[:], len(hashes))
	return u.refs().spendLookup[size],
		u.bindHashes(make([]any, 0, size), hashes, size)
}

// spendLookupQuery is the statement text of spendLookup for a list of size
// hashes.
func (u *utxoSQL) spendLookupQuery(size int) string {
	if !u.sqlite {
		return u.text(utxoSpendLookupQuery(size, false))
	}
	return u.refs().spendLookup[size]
}

// spendInsert is the insert of n spend rows, at most utxoInsertBatchSize on
// SQLite.
func (u *utxoSQL) spendInsert(n int) string {
	if !u.sqlite {
		return utxoSpendInsertQuery(n)
	}
	return u.refs().spendInsert[n]
}

// stakeRefsByTxIDs is the lookup of the stake credentials of every output of
// the given transactions, for up to 400 hashes.
func (u *utxoSQL) stakeRefsByTxIDs(hashes [][]byte) (string, []any) {
	if !u.sqlite {
		return u.text(utxoStakeRefsByTxIDQuery(len(hashes), false)),
			u.bindHashes(make([]any, 0, len(hashes)), hashes, len(hashes))
	}
	size := sizeFor(sqliteInListSizes[:], len(hashes))
	return u.refs().stakeRefsByTxIDs[size],
		u.bindHashes(make([]any, 0, size), hashes, size)
}

// deletionRows is the lookup of the live rows of every output of the given
// transactions, for up to 400 hashes.
func (u *utxoSQL) deletionRows(
	hashes [][]byte,
	lockRows bool,
) (string, []any) {
	if !u.sqlite {
		return u.text(utxoDeletionRowsQuery(len(hashes), lockRows, false)),
			u.bindHashes(make([]any, 0, len(hashes)), hashes, len(hashes))
	}
	size := sizeFor(sqliteInListSizes[:], len(hashes))
	return u.refs().deletionRows[size],
		u.bindHashes(make([]any, 0, size), hashes, size)
}

// deleteRefsChunk is the number of references one DELETE names.
func (u *utxoSQL) deleteRefsChunk(parameterLimit int) int {
	if u.sqlite {
		return sqliteOrRefSizes[len(sqliteOrRefSizes)-1]
	}
	return parameterLimit / 2
}

// deleteRefs is the DELETE of the outputs named by ids, at most
// deleteRefsChunk of them. On SQLite the list is padded to its size by
// repeating the last reference, which a DELETE of a set of rows does not
// notice.
func (u *utxoSQL) deleteRefs(ids []models.UtxoId) (string, []any) {
	if !u.sqlite {
		parts := make([]string, len(ids))
		args := make([]any, 0, len(ids)*2)
		for i := range ids {
			parts[i] = "(" + u.text(refEq) + ")"
			args = u.bindRef(args, ids[i].Hash, ids[i].Idx)
		}
		return "DELETE FROM utxo WHERE " + strings.Join(parts, " OR "), args
	}
	size := sizeFor(sqliteOrRefSizes[:], len(ids))
	args := make([]any, 0, size*2)
	for _, id := range ids {
		args = u.bindRef(args, id.Hash, id.Idx)
	}
	last := ids[len(ids)-1]
	for i := len(ids); i < size; i++ {
		args = u.bindRef(args, last.Hash, last.Idx)
	}
	return u.refs().deleteRefs[size], args
}

// exactRefs is the predicate selecting exactly the outputs named by refs, at
// most utxoRefsMaxPerQuery of them, and its arguments. On SQLite the list is
// padded to its size with NULL references, which match no row.
func (u *utxoSQL) exactRefs(refs []models.UtxoId) (string, []any) {
	if !u.sqlite {
		args := make([]any, 0, len(refs)*2)
		for _, ref := range refs {
			args = u.bindRef(args, ref.Hash, ref.Idx)
		}
		return u.text(utxoRefsExactQuery(len(refs))), args
	}
	size := sizeFor(sqliteExactRefSizes[:], len(refs))
	args := make([]any, 0, size*2)
	for _, ref := range refs {
		args = u.bindRef(args, ref.Hash, ref.Idx)
	}
	for i := len(refs); i < size; i++ {
		args = append(args, nil, nil)
	}
	return u.refs().exactRefs[size], args
}

// addressInputsQuery is the input-address lookup of size references.
func (u *utxoSQL) addressInputsQuery(size int) string {
	if !u.sqlite {
		return u.text(addressTransactionInputQuery(size))
	}
	return u.refs().addressInputs[size]
}

// edgeInsertQuery is the insert of the edges of size references into
// edgeTable.
func (u *utxoSQL) edgeInsertQuery(edgeTable string, size int) string {
	if !u.sqlite {
		return u.text(utxoReferenceInsertBatchQuery(edgeTable, size))
	}
	return u.refs().edgeInsert[edgeTable][size]
}
