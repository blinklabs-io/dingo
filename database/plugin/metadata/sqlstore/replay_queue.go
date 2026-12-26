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
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// replayQueue queues the spends and the address_transaction rows of a
// historical replay batch, so a batch writes them with a few multi-row
// statements instead of lookups and inserts per transaction. DATABASE.md
// describes the contract; its invariants are:
//
//   - An output the batch created is resolved in memory. Any other output a
//     spend or an input names is resolved against the stored rows when the
//     queue is written, by one lookup per 400 producing transactions.
//   - A spend's stake delta joins the accumulator's queued deltas when its
//     row is written, never before, so a reader that nets the queued deltas
//     against the utxo table counts every spend exactly once.
//   - Nothing reads utxo_spend or reward_live_stake while spends are
//     queued: the read barrier (barrierQueryer) writes them first.
//   - The outputs of a transaction applied for the first time, whose
//     identity row the batch inserted, have no stored row to conflict with.
//     They take row ids above every id the utxo sequence has handed out, in
//     the order the per-row inserts would take them, and are written
//     together. While outputs are queued, every statement that names utxo or
//     a table keyed by an output's row id writes them first
//     (barrierQueryer), except reference-specific payment-credential reads
//     resolved from the queued view, so no other insert of the batch's
//     transaction takes
//     an id below a queued one and every reader sees them. Reserved ids are
//     discarded whenever nothing is queued, because an insert since may
//     have taken a higher one.
//   - The collateral and reference edges of the batch's transactions are
//     written with the queue, an output the batch created resolved in
//     memory and any other by the same lookup. While edges are queued,
//     every statement that names an edge table writes them first
//     (barrierQueryer).
//   - Nothing reads applied_transaction while application rows are queued,
//     except an insert or update of utxo, which writes an output of the
//     transaction being applied: it binds that transaction's position as
//     the fallback for the queued row. A stored output names a stored
//     identity row, and the outputs of every transaction whose identity row
//     was stored are restamped when its application row is written.
type replayQueue struct {
	// outputs holds the outputs the batch inserted, by reference.
	outputs map[overlayKey]batchOutput
	// spenders holds the spender row id of every spend the batch queued
	// or wrote, by reference.
	spenders map[overlayKey]int64
	pending  []pendingSpend
	// addresses holds each transaction's address rows, in application order,
	// until FlushBatch; addressAt indexes it by transaction row id, so a
	// transaction applied again replaces its rows.
	addresses []*pendingAddresses
	addressAt map[int64]int
	// stagedAddresses are the address rows of the transaction being written,
	// which commit queues.
	stagedAddresses *pendingAddresses
	// edges holds the collateral and reference edges, in application order,
	// until they are written; stagedEdges are those of the transaction being
	// written, which commit queues.
	edges       []pendingEdge
	stagedEdges []pendingEdge
	// applied holds the queued application rows, in application order, and
	// appliedAt indexes them by transaction row id. appliedIDs holds every
	// transaction the batch applied, written or not.
	applied    [][]any
	appliedAt  map[int64]int
	appliedIDs map[int64]struct{}
	// restamp holds the transactions whose stored outputs take their
	// creation position from the application row once it is written.
	restamp map[int64]struct{}
	// queuedOutputs are the outputs the batch has reserved ids for and not
	// written; stagedOutputs are those of the transaction being written,
	// which commit queues. stagedFresh reports that the transaction being
	// written may stage its outputs.
	queuedOutputs replayOutputs
	stagedOutputs replayOutputs
	stagedFresh   bool
	// outputIDs are PostgreSQL utxo ids drawn from the sequence and not
	// yet assigned, ascending.
	outputIDs      []int64
	writingOutputs bool
	writing        bool
	err            error
}

// replayOutputs are utxo rows, each its reserved id followed by the
// utxoInsertValues arguments, and their pointer and reference-script rows.
type replayOutputs struct {
	rows      [][]any
	relations rowBatch
	// payments describes only queued rows, so immutable payment-credential
	// reads need not flush unrelated outputs. Flushing clears this view too.
	payments map[overlayKey]replayPaymentCredential
	// locked is the change the queued script outputs make to the
	// script-locked supply, written with the rows.
	locked scriptLockedDeltas
}

type replayPaymentCredential struct {
	key    []byte
	script bool
}

// replayUtxoInsertColumns is the bind parameter count of a queued output.
const replayUtxoInsertColumns = 16

var (
	utxoPointerShape = rowShape{
		name:  "UpsertUtxoPointerBatch",
		table: "utxo_pointer",
		columns: []string{
			"utxo_id", "ptr_slot", "ptr_tx_index", "ptr_cert_index",
		},
		suffix: `ON CONFLICT (utxo_id) DO UPDATE SET
    ptr_slot = excluded.ptr_slot,
    ptr_tx_index = excluded.ptr_tx_index,
    ptr_cert_index = excluded.ptr_cert_index`,
	}
	utxoReferenceScriptShape = rowShape{
		name:    "UpsertUtxoReferenceScriptBatch",
		table:   "utxo_reference_script",
		columns: []string{"utxo_id", "script_hash"},
		suffix: "ON CONFLICT (utxo_id) DO UPDATE SET " +
			"script_hash = excluded.script_hash",
	}
)

// utxoSequenceSQL reads the last utxo row id SQLite has handed out: the
// AUTOINCREMENT sequence, or the highest id while the sequence has no row.
const utxoSequenceSQL = `-- name: GetUtxoSequence :one
SELECT MAX(
    COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'utxo'), 0),
    COALESCE((SELECT MAX(id) FROM utxo), 0)
)`

// reserveUtxoIDsSQL draws utxo ids from the PostgreSQL sequence. The table
// name is bound rather than written: a statement naming utxo would make the
// read barrier write the queued outputs first, which this one does not
// need.
const reserveUtxoIDsSQL = `-- name: ReserveUtxoIDs :many
SELECT nextval(pg_get_serial_sequence(?, 'id')) FROM generate_series(1, ?)`

// replayOutputIDBlock is the fewest ids one PostgreSQL reservation draws, so
// a batch draws ids once per block of outputs. Ids left unassigned when
// nothing is queued are never used.
const replayOutputIDBlock = 1024

// mysqlAutoIncrementPattern reads the AUTO_INCREMENT table option, the
// next id InnoDB hands out, from SHOW CREATE TABLE. information_schema
// reports a cached copy, and the table has no option before its first id.
var mysqlAutoIncrementPattern = regexp.MustCompile(
	`\bAUTO_INCREMENT=([0-9]+)`,
)

// reserveReplayOutputIDs returns n utxo row ids, ascending and above every
// id an insert has taken, for outputs b stages. SQLite and MySQL continue
// the sequence past the last queued id, reading it whenever nothing is
// queued; an explicit id there advances the sequence for later inserts.
// PostgreSQL draws the ids from its sequence, which later inserts then
// skip.
func (s *Store) reserveReplayOutputIDs(
	ctx context.Context,
	db queryer,
	b *replayQueue,
	n int,
) ([]int64, error) {
	if n == 0 {
		return []int64{}, nil
	}
	queued := b.queuedOutputs.rows
	if len(queued) == 0 {
		b.outputIDs = nil
	}
	if s.dialect.Name() == "postgres" {
		ids := make([]int64, 0, n)
		for len(ids) < n {
			pool := b.outputIDs
			if len(pool) == 0 {
				var err error
				pool, err = s.drawUtxoIDs(
					ctx, db, max(n-len(ids), replayOutputIDBlock),
				)
				if err != nil {
					return nil, err
				}
			}
			take := min(n-len(ids), len(pool))
			ids = append(ids, pool[:take]...)
			b.outputIDs = pool[take:]
		}
		return ids, nil
	}
	var last int64
	if len(queued) > 0 {
		last, _ = queued[len(queued)-1][0].(int64)
	} else {
		// With nothing queued, no reserved id is unwritten, so the
		// sequence is the next insert's.
		var err error
		if last, err = s.lastUtxoID(ctx, db); err != nil {
			return nil, err
		}
	}
	ids := make([]int64, n)
	for i := range ids {
		last++
		ids[i] = last
	}
	return ids, nil
}

// lastUtxoID reads the last utxo row id SQLite or MySQL has handed out.
func (s *Store) lastUtxoID(ctx context.Context, db queryer) (int64, error) {
	if s.dialect.Name() != "mysql" {
		var last int64
		if err := s.queryRowCached(ctx, db, utxoSequenceSQL).
			Scan(&last); err != nil {
			return 0, fmt.Errorf("read utxo id sequence: %w", err)
		}
		return last, nil
	}
	var table, definition string
	if err := db.QueryRowContext(
		ctx, "-- name: GetUtxoAutoIncrement :one\nSHOW CREATE TABLE utxo",
	).Scan(&table, &definition); err != nil {
		return 0, fmt.Errorf("read utxo id sequence: %w", err)
	}
	match := mysqlAutoIncrementPattern.FindStringSubmatch(definition)
	if match == nil {
		return 0, nil
	}
	next, err := strconv.ParseInt(match[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("read utxo id sequence: %w", err)
	}
	return next - 1, nil
}

// drawUtxoIDs draws n ids from the PostgreSQL utxo sequence, ascending.
func (s *Store) drawUtxoIDs(
	ctx context.Context,
	db queryer,
	n int,
) ([]int64, error) {
	rows, err := s.queryRowsCached(ctx, db, reserveUtxoIDsSQL, "utxo", n)
	if err != nil {
		return nil, fmt.Errorf("reserve utxo ids: %w", err)
	}
	defer rows.Close()
	ids := make([]int64, 0, n)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("reserve utxo ids: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reserve utxo ids: %w", err)
	}
	if len(ids) != n {
		return nil, fmt.Errorf(
			"reserve utxo ids: drew %d of %d", len(ids), n,
		)
	}
	slices.Sort(ids)
	return ids, nil
}

// stageReplayOutputs reserves row ids for the outputs of a transaction the
// batch may stage them for and stages their rows. It queues their address
// and asset rows on rows, as the per-row insert does, and reports every
// output as inserted.
func (s *Store) stageReplayOutputs(
	ctx context.Context,
	db queryer,
	b *replayQueue,
	utxos []*models.Utxo,
	rows *rowBatch,
) ([]bool, error) {
	ids, err := s.reserveReplayOutputIDs(ctx, db, b, len(utxos))
	if err != nil {
		return nil, err
	}
	staged := replayOutputs{
		rows:     make([][]any, 0, len(utxos)),
		payments: make(map[overlayKey]replayPaymentCredential, len(utxos)),
	}
	inserted := make([]bool, len(utxos))
	allParams := make([]utxoInsertParams, len(utxos))
	paramRefs := make([]*utxoInsertParams, len(utxos))
	for i, utxo := range utxos {
		params, err := createUtxoParams(utxo)
		if err != nil {
			return nil, err
		}
		allParams[i] = params
		paramRefs[i] = &allParams[i]
	}
	// The dictionary ids are resolved in the batch's transaction, so a
	// rollback leaves none behind.
	if err := s.resolveUtxoParams(ctx, db, paramRefs); err != nil {
		return nil, err
	}
	for i, utxo := range utxos {
		params := allParams[i]
		staged.rows = append(
			staged.rows, append([]any{ids[i]}, params.args()...),
		)
		if err := staged.locked.addInsertedOutput(params); err != nil {
			return nil, err
		}
		staged.payments[newOverlayKey(utxo.TxId, utxo.OutputIdx)] = replayPaymentCredential{
			key:    utxo.PaymentKey,
			script: utxo.PaymentScript,
		}
		s.live.addOutput(utxo.TxId, params.TxID, utxo.OutputIdx, ids[i])
		id := uint(ids[i]) //nolint:gosec // row ids are positive
		if err := s.queueUtxoRelations(
			ctx, db, utxo, id, rows, &staged.relations,
		); err != nil {
			return nil, err
		}
		inserted[i] = true
	}
	b.stagedOutputs = staged
	return inserted, nil
}

// writeReplayOutputs writes accumulator's queued outputs, then their pointer
// and reference-script rows.
func (s *Store) writeReplayOutputs(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	b := accumulator.replay
	if b == nil || b.writingOutputs || len(b.queuedOutputs.rows) == 0 {
		return nil
	}
	if b.err != nil {
		return b.err
	}
	b.writingOutputs = true
	defer func() { b.writingOutputs = false }()
	queued := b.queuedOutputs
	err := func() error {
		perStatement := max(
			1, s.dialect.ParameterLimit()/replayUtxoInsertColumns,
		)
		start := 0
		for _, count := range statementRowCounts(
			len(queued.rows), perStatement,
		) {
			chunk := queued.rows[start : start+count]
			start += count
			args := make([]any, 0, len(chunk)*replayUtxoInsertColumns)
			for _, row := range chunk {
				args = append(args, row...)
			}
			query := "-- name: InsertReplayUtxoBatch :exec\n" +
				"INSERT INTO utxo (id," + utxoInsertColumns + "\n) VALUES " +
				joinN(len(chunk), ", ", "(?, "+utxoInsertValues+")")
			if err := s.execBatch(ctx, db, query, args...); err != nil {
				return fmt.Errorf("insert replay outputs: %w", err)
			}
		}
		if err := s.applyScriptLockedDeltas(ctx, db, queued.locked); err != nil {
			return err
		}
		return queued.relations.flush(ctx, db, s, s.dialect.ParameterLimit())
	}()
	if err != nil {
		b.err = err
		return err
	}
	b.queuedOutputs = replayOutputs{}
	return nil
}

// batchOutput is an output the batch inserted, with what its spend removes
// from the live stake.
type batchOutput struct {
	id            int64
	tag           uint8
	stakingKey    []byte
	amount        uint64
	paymentKey    []byte
	paymentScript bool
}

// pendingAddresses are a transaction's address_transaction rows: the
// addresses known when it was written and the inputs whose address is read
// when the queue is written.
type pendingAddresses struct {
	transactionID int64
	slot          uint64
	index         uint32
	known         addressSet
	unresolved    []models.UtxoId
}

// pendingEdge is a queued collateral or reference edge. utxoID is the output
// the batch created, or 0 when the output is resolved when the queue is
// written; row ids are positive.
type pendingEdge struct {
	shape         rowShape
	ref           models.UtxoId
	utxoID        int64
	transactionID int64
}

var (
	utxoCollateralEdgeShape = rowShape{
		name:    "InsertUtxoCollateralEdgeBatch",
		table:   utxoCollateralEdgeTable,
		columns: []string{"utxo_id", "tx_id"},
		suffix:  "ON CONFLICT (utxo_id, tx_id) DO NOTHING",
	}
	utxoReferenceEdgeShape = rowShape{
		name:    "InsertUtxoReferenceEdgeBatch",
		table:   utxoReferenceEdgeTable,
		columns: []string{"utxo_id", "tx_id"},
		suffix:  "ON CONFLICT (utxo_id, tx_id) DO NOTHING",
	}
)

// stageEdges stages the collateral and reference edges of transaction
// transactionID, in input order, each set naming an output once.
func (b *replayQueue) stageEdges(
	transactionID int64,
	collateral, references []lcommon.TransactionInput,
) {
	b.stagedEdges = nil
	for _, set := range []struct {
		shape  rowShape
		inputs []lcommon.TransactionInput
	}{
		{utxoCollateralEdgeShape, collateral},
		{utxoReferenceEdgeShape, references},
	} {
		seen := make(map[overlayKey]struct{}, len(set.inputs))
		for _, input := range set.inputs {
			ref := models.UtxoId{Hash: input.Id().Bytes(), Idx: input.Index()}
			key := newOverlayKey(ref.Hash, ref.Idx)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			edge := pendingEdge{
				shape: set.shape, ref: ref, transactionID: transactionID,
			}
			if out, ok := b.outputs[key]; ok {
				edge.utxoID = out.id
			}
			b.stagedEdges = append(b.stagedEdges, edge)
		}
	}
}

func (b *replayQueue) edgesDirty() bool {
	return b != nil && len(b.edges) > 0
}

// unresolvedEdgeRefs returns the outputs queued edges name that the batch
// did not create.
func (b *replayQueue) unresolvedEdgeRefs() []models.UtxoId {
	var refs []models.UtxoId
	for _, edge := range b.edges {
		if edge.utxoID == 0 {
			refs = append(refs, edge.ref)
		}
	}
	return refs
}

// writeReplayEdges writes the queued edges, resolving those of an output the
// batch did not create from stored. An output with no stored row has no
// edge, as the per-transaction insert finds none. The queue's outputs must
// be written already.
func (s *Store) writeReplayEdges(
	ctx context.Context,
	db queryer,
	b *replayQueue,
	stored map[string]utxoSpendTarget,
) error {
	// Taken off the queue first: the insert names an edge table, which
	// would otherwise call back here.
	edges := b.edges
	b.edges = nil
	var rows rowBatch
	for _, edge := range edges {
		id := edge.utxoID
		if id == 0 {
			target, ok := stored[utxoIdentityKey(edge.ref.Hash, edge.ref.Idx)]
			if !ok {
				continue
			}
			id = target.id
		}
		rows.add(edge.shape, id, edge.transactionID)
	}
	return rows.flush(ctx, db, s, s.dialect.ParameterLimit())
}

// writeQueuedEdges writes accumulator's queued edges on their own, for a
// statement that names an edge table before the queue is written.
func (s *Store) writeQueuedEdges(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	b := accumulator.replay
	if !b.edgesDirty() {
		return nil
	}
	if b.err != nil {
		return b.err
	}
	err := func() error {
		// An edge may name a queued output's row id.
		if err := s.writeReplayOutputs(ctx, db, accumulator); err != nil {
			return err
		}
		stored, err := s.lookupUtxoSpendTargets(
			ctx, db, b.unresolvedEdgeRefs(),
		)
		if err != nil {
			return err
		}
		return s.writeReplayEdges(ctx, db, b, stored)
	}()
	if err != nil {
		b.err = err
	}
	return err
}

// pendingSpend is a queued spend. output is nil when the spent output was
// not created by the batch and is resolved when the queue is written.
type pendingSpend struct {
	ref     models.UtxoId
	output  *batchOutput
	spender int64
	slot    uint64
}

func newReplayQueue() *replayQueue {
	return &replayQueue{
		outputs:    make(map[overlayKey]batchOutput),
		spenders:   make(map[overlayKey]int64),
		addressAt:  make(map[int64]int),
		appliedAt:  make(map[int64]int),
		appliedIDs: make(map[int64]struct{}),
		restamp:    make(map[int64]struct{}),
	}
}

// Columns of a queued application row.
const (
	appliedBlockIDCol       = 1
	appliedSlotCol          = 3
	appliedCollateralFeeCol = 6
	appliedBlockIndexCol    = 8
	appliedCborOffsetCol    = 10
)

// appliedTransactionShape writes the queued application rows. A transaction
// already applied keeps its content and takes the new position, collateral
// fee and, when the row carries one, entry, as the per-row update does.
var appliedTransactionShape = rowShape{
	name:  "UpsertAppliedTransactionBatch",
	table: "applied_transaction",
	columns: []string{
		"tx_id", "block_id", "metadata", "slot", "type", "fee",
		"collateral_fee", "ttl", "block_index", "valid", "cbor_offset",
	},
	suffix: `ON CONFLICT (tx_id) DO UPDATE SET
    block_id = excluded.block_id,
    block_index = excluded.block_index,
    slot = excluded.slot,
    collateral_fee = excluded.collateral_fee,
    cbor_offset = COALESCE(excluded.cbor_offset, applied_transaction.cbor_offset)`,
}

// restampUtxoCreatedPositionsHead restamps the creation position of the
// outputs of a list of transactions from their application rows.
const restampUtxoCreatedPositionsHead = `-- name: RestampUtxoCreatedPositions :exec
UPDATE utxo
SET created_slot = (
        SELECT a.slot FROM applied_transaction AS a WHERE a.tx_id = utxo.tx_id
    ),
    created_block_index = (
        SELECT a.block_index FROM applied_transaction AS a
        WHERE a.tx_id = utxo.tx_id
    )
WHERE tx_id IN (`

func (b *replayQueue) appliedInBatch(id int64) bool {
	if b == nil {
		return false
	}
	_, ok := b.appliedIDs[id]
	return ok
}

func (b *replayQueue) appliedDirty() bool {
	return b != nil && (len(b.applied) > 0 || len(b.restamp) > 0)
}

// queueApplied queues the application row of the transaction identity names
// and reports whether the row is new. A transaction the batch applied
// before keeps the content its first application wrote and takes this
// one's position, as does one whose row was stored.
func (b *replayQueue) queueApplied(identity batchIdentity, row []any) bool {
	id := identity.id
	_, again := b.appliedIDs[id]
	b.appliedIDs[id] = struct{}{}
	b.stagedFresh = !again && !identity.stored
	if again || identity.stored {
		// insertTransactionRows restamps the outputs of every transaction
		// whose identity row it did not insert.
		b.restamp[id] = struct{}{}
	}
	if at, ok := b.appliedAt[id]; ok {
		merged := slices.Clone(b.applied[at])
		for _, col := range []int{
			appliedBlockIDCol, appliedSlotCol, appliedCollateralFeeCol,
			appliedBlockIndexCol,
		} {
			merged[col] = row[col]
		}
		if offset, _ := row[appliedCborOffsetCol].([]byte); offset != nil {
			merged[appliedCborOffsetCol] = row[appliedCborOffsetCol]
		}
		b.applied[at] = merged
		return false
	}
	b.appliedAt[id] = len(b.applied)
	b.applied = append(b.applied, row)
	return !again && !identity.applied
}

// writeQueuedApplied writes accumulator's queued application rows and then
// restamps the outputs that take their position from them.
func (s *Store) writeQueuedApplied(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	b := accumulator.replay
	if !b.appliedDirty() {
		return nil
	}
	if b.err != nil {
		return b.err
	}
	// Taken off the queue first: the statements below name
	// applied_transaction, which would otherwise call back here.
	rows := b.applied
	restamp := slices.Sorted(maps.Keys(b.restamp))
	b.applied = nil
	clear(b.appliedAt)
	clear(b.restamp)
	err := func() error {
		var batch rowBatch
		for _, row := range rows {
			batch.add(appliedTransactionShape, row...)
		}
		if err := batch.flush(
			ctx, db, s, s.dialect.ParameterLimit(),
		); err != nil {
			return err
		}
		if len(restamp) > 0 {
			// The restamp updates outputs, which must be stored.
			if err := s.writeReplayOutputs(ctx, db, accumulator); err != nil {
				return err
			}
		}
		limit := sqliteInListSizes[len(sqliteInListSizes)-1]
		for start := 0; start < len(restamp); start += limit {
			chunk := restamp[start:min(start+limit, len(restamp))]
			size := sizeFor(sqliteInListSizes[:], len(chunk))
			args := make([]any, 0, size)
			for _, id := range chunk {
				args = append(args, id)
			}
			for len(args) < size {
				args = append(args, nil)
			}
			if err := s.execBatch(
				ctx, db,
				restampUtxoCreatedPositionsHead+bindPlaceholders(size)+")",
				args...,
			); err != nil {
				return fmt.Errorf(
					"restamp UTxO creation position: %w", err,
				)
			}
		}
		return nil
	}()
	if err != nil {
		b.err = err
	}
	return err
}

func (b *replayQueue) outputsDirty() bool {
	return b != nil && len(b.queuedOutputs.rows) > 0
}

func (b *replayQueue) dirty() bool {
	return b != nil && len(b.pending) > 0
}

// stageSpends returns the spends of one transaction's unique inputs, checked
// against the spends the batch already holds. An input this same transaction
// already spent is skipped, as the per-row spend skips it; one another
// transaction spent is a types.ErrUtxoConflict unless tolerateConflict is set.
// Nothing changes until commit.
func (b *replayQueue) stageSpends(
	refs []models.UtxoId,
	slot uint64,
	spender int64,
	tolerateConflict bool,
) ([]pendingSpend, error) {
	staged := make([]pendingSpend, 0, len(refs))
	for _, ref := range refs {
		key := newOverlayKey(ref.Hash, ref.Idx)
		if prior, ok := b.spenders[key]; ok {
			if prior == spender || tolerateConflict {
				continue
			}
			return nil, fmt.Errorf(
				"%w: %x:%d (already spent by tx_id=%d, this_tx_id=%d)",
				types.ErrUtxoConflict, ref.Hash, ref.Idx, prior, spender,
			)
		}
		spend := pendingSpend{ref: ref, spender: spender, slot: slot}
		if out, ok := b.outputs[key]; ok {
			spend.output = &out
		}
		staged = append(staged, spend)
	}
	return staged, nil
}

// commit records a transaction's produced outputs and staged spends once
// the transaction's write succeeded.
func (b *replayQueue) commit(
	produced []models.Utxo,
	inserted []bool,
	staged []pendingSpend,
) {
	if outputs := b.stagedOutputs; len(outputs.rows) > 0 {
		b.stagedOutputs = replayOutputs{}
		b.queuedOutputs.rows = append(b.queuedOutputs.rows, outputs.rows...)
		b.queuedOutputs.relations.merge(&outputs.relations)
		if err := b.queuedOutputs.locked.addAll(outputs.locked); err != nil {
			b.err = err
		}
		if b.queuedOutputs.payments == nil {
			b.queuedOutputs.payments = outputs.payments
		} else {
			maps.Copy(b.queuedOutputs.payments, outputs.payments)
		}
	}
	for i := range produced {
		if i >= len(inserted) || !inserted[i] {
			// An output stored before the batch may carry a spend the
			// batch cannot see; the stored row stays authoritative.
			continue
		}
		model := &produced[i]
		b.outputs[newOverlayKey(model.TxId, model.OutputIdx)] = batchOutput{
			id:            int64(model.ID), //nolint:gosec // row ids are positive
			tag:           model.CredentialTag,
			stakingKey:    model.StakingKey,
			amount:        uint64(model.Amount),
			paymentKey:    model.PaymentKey,
			paymentScript: model.PaymentScript,
		}
	}
	if staged := b.stagedAddresses; staged != nil {
		b.stagedAddresses = nil
		if at, ok := b.addressAt[staged.transactionID]; ok {
			b.addresses[at] = staged
		} else {
			b.addressAt[staged.transactionID] = len(b.addresses)
			b.addresses = append(b.addresses, staged)
		}
	}
	b.edges = append(b.edges, b.stagedEdges...)
	b.stagedEdges = nil
	for _, spend := range staged {
		b.spenders[newOverlayKey(spend.ref.Hash, spend.ref.Idx)] = spend.spender
	}
	b.pending = append(b.pending, staged...)
}

// writeReplaySpends writes the queued spends of accumulator in queue order
// and queues their stake deltas. The read barrier calls it.
func (s *Store) writeReplaySpends(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	return s.writeReplay(ctx, db, accumulator, false)
}

// flushReplayQueue writes everything accumulator's queue holds: the spends,
// and the address rows, which it queues on the accumulator's rows.
func (s *Store) flushReplayQueue(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	return s.writeReplay(ctx, db, accumulator, true)
}

func (s *Store) writeReplay(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
	final bool,
) error {
	b := accumulator.replay
	if b == nil || b.writing {
		return nil
	}
	if b.err != nil {
		return b.err
	}
	if len(b.pending) == 0 &&
		(!final || (len(b.addresses) == 0 && len(b.edges) == 0)) {
		return nil
	}
	b.writing = true
	defer func() { b.writing = false }()
	var refs []models.UtxoId
	for _, spend := range b.pending {
		if spend.output == nil {
			refs = append(refs, spend.ref)
		}
	}
	if final {
		for _, pending := range b.addresses {
			refs = append(refs, pending.unresolved...)
		}
		refs = append(refs, b.unresolvedEdgeRefs()...)
	}
	err := func() error {
		// A queued spend may name a queued output's row id.
		if err := s.writeReplayOutputs(ctx, db, accumulator); err != nil {
			return err
		}
		stored, err := s.lookupUtxoSpendTargets(ctx, db, refs)
		if err != nil {
			return err
		}
		if err := s.writeQueuedSpends(ctx, db, accumulator, stored); err != nil {
			return err
		}
		if final {
			queueReplayAddresses(&accumulator.rows, b.addresses, stored)
			return s.writeReplayEdges(ctx, db, b, stored)
		}
		return nil
	}()
	if err != nil {
		b.err = err
		return err
	}
	b.pending = nil
	if final {
		b.addresses = nil
		clear(b.addressAt)
	}
	return nil
}

// queueReplayAddresses queues the address rows of every pending transaction,
// with the addresses of its stored inputs.
func queueReplayAddresses(
	rows *rowBatch,
	pending []*pendingAddresses,
	stored map[string]utxoSpendTarget,
) {
	for _, p := range pending {
		known := maps.Clone(p.known)
		for _, ref := range p.unresolved {
			target, ok := stored[utxoIdentityKey(ref.Hash, ref.Idx)]
			if !ok {
				continue
			}
			known.add(
				target.paymentKey, target.paymentScript.Bool,
				uint8(target.credentialTag), target.stakingKey, //nolint:gosec // credential tags are 0 or 1
			)
		}
		known.queue(rows, p.transactionID, p.slot, p.index)
	}
}

func (s *Store) writeQueuedSpends(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
	targets map[string]utxoSpendTarget,
) error {
	b := accumulator.replay
	rows := make([]utxoSpendRow, 0, len(b.pending))
	type spendDelta struct {
		delta stakeCredentialDelta
		slot  uint64
	}
	deltas := make([]spendDelta, 0, len(b.pending))
	for _, spend := range b.pending {
		var (
			id     int64
			tag    int64
			key    []byte
			amount sql.NullString
		)
		if out := spend.output; out != nil {
			id, tag, key = out.id, int64(out.tag), out.stakingKey
			amount = sql.NullString{
				String: decimalUint64(types.Uint64(out.amount)), Valid: true,
			}
		} else {
			target, ok := targets[utxoIdentityKey(spend.ref.Hash, spend.ref.Idx)]
			if !ok {
				// A reference with no stored output spends nothing.
				continue
			}
			if target.spent {
				if target.spenderTxID.Valid &&
					target.spenderTxID.Int64 == spend.spender {
					continue
				}
				return fmt.Errorf(
					"%w: %x:%d (already unavailable: spender_tx_id=%v, slot=%v, this_tx_id=%d)",
					types.ErrUtxoConflict,
					spend.ref.Hash,
					spend.ref.Idx,
					target.spenderTxID.Int64,
					target.slot,
					spend.spender,
				)
			}
			id, tag, key, amount = target.id, target.credentialTag,
				target.stakingKey, target.amount
		}
		slot, err := checkedInt64(spend.slot)
		if err != nil {
			return err
		}
		rows = append(rows, utxoSpendRow{
			hash:        spend.ref.Hash,
			index:       spend.ref.Idx,
			utxoID:      id,
			spenderTxID: sql.NullInt64{Int64: spend.spender, Valid: true},
			slot:        slot,
		})
		delta, ok, err := consumedUtxoStakeDelta(tag, key, amount)
		if err != nil {
			return err
		}
		if ok {
			deltas = append(deltas, spendDelta{delta: delta, slot: spend.slot})
		}
	}
	if err := s.insertUtxoSpends(ctx, db, rows); err != nil {
		return err
	}
	for _, d := range deltas {
		if err := accumulator.addStakeDeltas(
			[]stakeCredentialDelta{d.delta}, d.slot,
		); err != nil {
			return err
		}
	}
	return nil
}

// clone copies the queue for a transaction or savepoint checkpoint, which a
// rollback restores. Queued entries are never changed in place.
func (b *replayQueue) clone() *replayQueue {
	if b == nil {
		return nil
	}
	return &replayQueue{
		outputs:    maps.Clone(b.outputs),
		spenders:   maps.Clone(b.spenders),
		pending:    slices.Clone(b.pending),
		addresses:  slices.Clone(b.addresses),
		addressAt:  maps.Clone(b.addressAt),
		edges:      slices.Clone(b.edges),
		applied:    slices.Clone(b.applied),
		appliedAt:  maps.Clone(b.appliedAt),
		appliedIDs: maps.Clone(b.appliedIDs),
		restamp:    maps.Clone(b.restamp),
		queuedOutputs: replayOutputs{
			rows:      slices.Clone(b.queuedOutputs.rows),
			relations: b.queuedOutputs.relations.clone(),
			payments:  maps.Clone(b.queuedOutputs.payments),
			locked:    b.queuedOutputs.locked.clone(),
		},
		outputIDs: slices.Clone(b.outputIDs),
		err:       b.err,
	}
}
