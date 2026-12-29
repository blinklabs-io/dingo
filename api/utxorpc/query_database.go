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

package utxorpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/apiready"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// QueryDatabase is the store the QueryService reads UTxOs, datums and
// transaction records from. An API-tier node uses the IndexerDB; a core-tier
// node uses the ledger's live UTxO set, with optional plugin SDK datum and
// transaction-history indexes. Sync, watch, submit and evaluation stay on the
// ledger.
type QueryDatabase interface {
	// Datums returns the datums in request order and the tip they cover.
	Datums(
		ctx context.Context,
		hashes [][]byte,
	) ([]*models.Datum, ochainsync.Tip, error)
	// TransactionByHash returns the transaction, or nil if absent, and
	// the tip of the snapshot searched.
	TransactionByHash(
		ctx context.Context,
		hash []byte,
	) (*models.Transaction, ochainsync.Tip, error)
	// UtxosByRefsBounded returns the live outputs of refs and the tip of the
	// state they were read from, so that a block committed during the call is
	// either wholly reflected in both or in neither.
	UtxosByRefsBounded(
		ctx context.Context,
		refs []models.UtxoId,
		maxBytes int64,
	) ([]models.Utxo, ochainsync.Tip, error)
	// UtxosByAddressBoundedPage returns a page of the live outputs matching q
	// and the tip of the state it was read from, as UtxosByRefsBounded does.
	UtxosByAddressBoundedPage(
		ctx context.Context,
		q *models.UtxoWithOrderingQuery,
		maxCandidates int,
		maxBytes int64,
	) (models.UtxoAddressPage, ochainsync.Tip, error)
	// UtxoByRefIncludingSpent returns the output txId#outputIdx whether or
	// not it has been spent, or database.ErrUtxoNotFound when the store holds
	// no row for it.
	UtxoByRefIncludingSpent(
		ctx context.Context,
		txId []byte,
		outputIdx uint32,
	) (*models.Utxo, error)
	// Tip is the chain position the stored rows cover.
	Tip() (ochainsync.Tip, error)
	// Ready reports whether endpoints of kind may answer.
	Ready(kind indexerdb.Kind) (bool, error)
}

// ReadinessKind identifies the independently populated data an endpoint
// needs. API storage maps both historical kinds to its history readiness;
// core storage can populate the datum and transaction indexes separately.
type ReadinessKind uint8

const (
	ReadinessCurrent ReadinessKind = iota
	ReadinessDatumIndex
	ReadinessTxHistory
)

// QueryFeatureReadiness optionally reports readiness for datum and transaction
// history independently. QueryDatabase implementations that do not implement
// this extension retain the shared indexerdb.KindHistory readiness gate.
type QueryFeatureReadiness interface {
	ReadyFeature(kind ReadinessKind) (bool, error)
}

// committedTransactionLookup is implemented by a QueryDatabase that holds
// transaction history the ledger's own transaction index may lack.
type committedTransactionLookup interface {
	// CommittedTransactionSlots maps each of hashes the store holds as an
	// applied transaction, as a string of its raw bytes, to its slot. It
	// reads one read transaction.
	CommittedTransactionSlots(
		ctx context.Context,
		hashes [][]byte,
	) (map[string]uint64, error)
}

// LiveUtxoReader reads outputs by reference from the ledger's live UTxO set.
type LiveUtxoReader interface {
	// UtxosByRefsBounded returns the live outputs of refs and the ledger tip
	// of the state they were read from.
	UtxosByRefsBounded(
		ctx context.Context,
		refs []models.UtxoId,
		maxBytes int64,
	) ([]models.Utxo, ochainsync.Tip, error)
}

// indexerQueryDatabase reads UTxOs, datums and transactions from the
// IndexerDB db, reporting store's tip and ready's readiness. With live set,
// outputs by reference come from the ledger's live UTxO set instead.
type indexerQueryDatabase struct {
	db    *database.Database
	store *indexerdb.Store
	ready apiready.Check
	live  LiveUtxoReader
}

// NewIndexerQueryDatabase returns the QueryDatabase over the IndexerDB db,
// whose tip store reports and whose readiness ready decides.
func NewIndexerQueryDatabase(
	db *database.Database,
	store *indexerdb.Store,
	ready apiready.Check,
) QueryDatabase {
	return &indexerQueryDatabase{db: db, store: store, ready: ready}
}

// NewAPIQueryDatabase is the QueryDatabase of an API-tier node: as
// NewIndexerQueryDatabase, except that outputs by reference are read from
// live, the ledger's live UTxO set. The IndexerDB follows the ledger, so after
// a fork it rolls back to the fork point and applies the replacing block in
// separate commits, seconds after the ledger switched in one; reading the
// live set answers from the ledger's chain throughout, as node-to-client
// does.
func NewAPIQueryDatabase(
	db *database.Database,
	store *indexerdb.Store,
	ready apiready.Check,
	live LiveUtxoReader,
) QueryDatabase {
	return &indexerQueryDatabase{
		db: db, store: store, ready: ready, live: live,
	}
}

func (q *indexerQueryDatabase) Datums(
	ctx context.Context,
	hashes [][]byte,
) ([]*models.Datum, ochainsync.Tip, error) {
	var datums []*models.Datum
	tip, err := q.readAtTip(ctx, func(txn *database.Txn) error {
		var err error
		datums, err = q.db.GetDatumsTxn(ctx, hashes, txn)
		return err
	})
	return datums, tip, err
}

func (q *indexerQueryDatabase) TransactionByHash(
	ctx context.Context,
	hash []byte,
) (*models.Transaction, ochainsync.Tip, error) {
	var tx *models.Transaction
	tip, err := q.readAtTip(ctx, func(txn *database.Txn) error {
		var err error
		tx, err = q.db.GetTransactionByHash(ctx, hash, txn)
		return err
	})
	return tx, tip, err
}

func (q *indexerQueryDatabase) CommittedTransactionSlots(
	ctx context.Context,
	hashes [][]byte,
) (map[string]uint64, error) {
	slots := make(map[string]uint64, len(hashes))
	txn := q.db.Transaction(ctx, false)
	defer txn.Release()
	for _, hash := range hashes {
		slot, ok, err := q.db.GetTransactionSlotByHash(ctx, hash, txn)
		if err != nil {
			return nil, err
		}
		if ok {
			slots[string(hash)] = slot
		}
	}
	return slots, nil
}

func (q *indexerQueryDatabase) UtxosByRefsBounded(
	ctx context.Context,
	refs []models.UtxoId,
	maxBytes int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	if q.live != nil {
		return q.live.UtxosByRefsBounded(ctx, refs, maxBytes)
	}
	var utxos []models.Utxo
	tip, err := q.readAtTip(ctx, func(txn *database.Txn) error {
		var err error
		utxos, err = q.db.UtxosByRefsBounded(ctx, refs, maxBytes, txn)
		return err
	})
	return utxos, tip, err
}

func (q *indexerQueryDatabase) UtxosByAddressBoundedPage(
	ctx context.Context,
	query *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
) (models.UtxoAddressPage, ochainsync.Tip, error) {
	var page models.UtxoAddressPage
	tip, err := q.readAtTip(ctx, func(txn *database.Txn) error {
		var err error
		page, err = q.db.UtxosByAddressBoundedPage(
			ctx, query, maxCandidates, maxBytes, txn,
		)
		return err
	})
	return page, tip, err
}

// readAtTip runs read in one read snapshot of the IndexerDB and returns the
// tip recorded in that snapshot. The writer commits a block's rows and the
// tip together, so separate reads could pair rows from before a block with
// the tip after it.
func (q *indexerQueryDatabase) readAtTip(
	ctx context.Context,
	read func(*database.Txn) error,
) (ochainsync.Tip, error) {
	txn, _, err := database.NewReadSnapshotContext(ctx, q.db)
	if err != nil {
		return ochainsync.Tip{}, err
	}
	defer txn.Release()
	tip, err := q.store.Tip(txn)
	if err != nil {
		return ochainsync.Tip{}, connect.NewError(
			connect.CodeUnavailable,
			errIndexerNotReady,
		)
	}
	if err := read(txn); err != nil {
		return ochainsync.Tip{}, err
	}
	return indexerChainTip(tip), nil
}

func indexerChainTip(tip indexerdb.Tip) ochainsync.Tip {
	return ochainsync.Tip{
		Point:       ocommon.NewPoint(tip.Slot, tip.Hash),
		BlockNumber: tip.BlockNumber,
	}
}

// UtxoByRefIncludingSpent reads the IndexerDB's output row, which a spend
// does not remove. The IndexerDB replays history from genesis, so it holds
// outputs the ledger never applied, such as those created before a Mithril
// snapshot.
func (q *indexerQueryDatabase) UtxoByRefIncludingSpent(
	ctx context.Context,
	txId []byte,
	outputIdx uint32,
) (*models.Utxo, error) {
	utxo, err := q.db.UtxoByRefIncludingSpent(ctx, txId, outputIdx, nil)
	if err != nil {
		return nil, err
	}
	if utxo == nil {
		return nil, database.ErrUtxoNotFound
	}
	return utxo, nil
}

func (q *indexerQueryDatabase) Tip() (ochainsync.Tip, error) {
	tip, err := q.store.Tip(nil)
	if err != nil {
		return ochainsync.Tip{}, err
	}
	return indexerChainTip(tip), nil
}

func (q *indexerQueryDatabase) Ready(kind indexerdb.Kind) (bool, error) {
	if q.ready == nil {
		return true, nil
	}
	return q.ready(kind)
}

func (q *indexerQueryDatabase) ReadyFeature(
	kind ReadinessKind,
) (bool, error) {
	return q.Ready(indexerReadinessKind(kind))
}

func (u *Utxorpc) queryDB() QueryDatabase {
	return u.config.QueryDatabase
}

// requireReady refuses a query the IndexerDB cannot yet answer. A store whose
// tip cannot be read is refused too: answering from rows the tip does not
// cover could report a position the data does not match.
func (s *queryServiceServer) requireReady(kind ReadinessKind) error {
	db := s.utxorpc.queryDB()
	var ok bool
	var err error
	if featureDB, supportsFeatures := db.(QueryFeatureReadiness); supportsFeatures {
		ok, err = featureDB.ReadyFeature(kind)
	} else {
		ok, err = db.Ready(indexerReadinessKind(kind))
	}
	if err != nil || !ok {
		return connect.NewError(
			connect.CodeUnavailable,
			errIndexerNotReady,
		)
	}
	return nil
}

// requireReadyRefs is requireReady for outputs by reference. A store that
// reads them from the ledger's live UTxO set answers whatever the IndexerDB's
// lag: the IndexerDB trails the ledger through every fork it rolls back.
func (s *queryServiceServer) requireReadyRefs() error {
	if db, ok := s.utxorpc.queryDB().(*indexerQueryDatabase); ok &&
		db.live != nil {
		return nil
	}
	return s.requireReady(ReadinessCurrent)
}

func indexerReadinessKind(kind ReadinessKind) indexerdb.Kind {
	if kind == ReadinessCurrent {
		return indexerdb.KindCurrent
	}
	return indexerdb.KindHistory
}

// queryTip is the chain point query responses report.
func (s *queryServiceServer) queryTip() (ochainsync.Tip, error) {
	tip, err := s.utxorpc.queryDB().Tip()
	if err != nil {
		return ochainsync.Tip{}, connect.NewError(
			connect.CodeUnavailable,
			errIndexerNotReady,
		)
	}
	return tip, nil
}

var errIndexerNotReady = errors.New("indexer is not ready for this endpoint")

// QueryLedger is the ledger state a core-tier QueryService reads: the live
// outputs of the ledger's UTxO set by reference, by address and by inline
// datum, and the ledger tip.
type QueryLedger interface {
	// UtxosByRefsBounded returns the live outputs of refs and the ledger tip
	// of the state they were read from.
	UtxosByRefsBounded(
		ctx context.Context,
		refs []models.UtxoId,
		maxBytes int64,
	) ([]models.Utxo, ochainsync.Tip, error)
	// UtxosByAddressBoundedPageAtTip returns a page of the live outputs
	// matching q and the ledger tip of the state it was read from.
	UtxosByAddressBoundedPageAtTip(
		ctx context.Context,
		q *models.UtxoWithOrderingQuery,
		maxCandidates int,
		maxBytes int64,
	) (models.UtxoAddressPage, ochainsync.Tip, error)
	InlineDatumsAtTip(
		ctx context.Context,
		hashes [][]byte,
	) ([]*models.Datum, ochainsync.Tip, error)
	Tip() ochainsync.Tip
}

// ErrQueryNeedsAPIStorage refuses a query a core-tier node cannot answer: it
// keeps only the live UTxO set, with no transaction history, which the
// IndexerDB of api storage mode holds.
var ErrQueryNeedsAPIStorage = errors.New(
	"this query needs api storage mode: a core node keeps no transaction history",
)

// ledgerQueryDatabase serves a core-tier node's QueryService from the ledger.
type ledgerQueryDatabase struct {
	ledger          QueryLedger
	datumDB         *database.Database
	datumGeneration func() (uint64, bool)
	txEnabled       bool
	ready           func(ReadinessKind) (bool, error)
}

// NewLedgerQueryDatabase returns the QueryDatabase of a node without an
// IndexerDB: reads of outputs by reference or address, of inline datums and
// of the tip come from ledger's live UTxO set, and the ledger is always
// ready. Outputs are ordered by reference, not by creation, and datums that
// only a transaction witness set carried are not found. Transactions are
// refused with ErrQueryNeedsAPIStorage.
func NewLedgerQueryDatabase(ledger QueryLedger) QueryDatabase {
	return &ledgerQueryDatabase{ledger: ledger}
}

// NewFeatureLedgerQueryDatabase returns the core QueryService database with
// independently gated datum and transaction-history indexes. A nil
// datumGeneration disables the datum index even if stale rows are present.
// Otherwise it returns the generation and whether the index is readable.
// Invalidating the index must change the generation before it can be read again.
func NewFeatureLedgerQueryDatabase(
	ledger QueryLedger,
	datumDB *database.Database,
	datumGeneration func() (uint64, bool),
	txEnabled bool,
	ready func(ReadinessKind) (bool, error),
) QueryDatabase {
	return &ledgerQueryDatabase{
		ledger:          ledger,
		datumDB:         datumDB,
		datumGeneration: datumGeneration,
		txEnabled:       txEnabled,
		ready:           ready,
	}
}

func needsAPIStorage() error {
	return connect.NewError(
		connect.CodeFailedPrecondition,
		ErrQueryNeedsAPIStorage,
	)
}

func (q *ledgerQueryDatabase) Datums(
	ctx context.Context,
	hashes [][]byte,
) ([]*models.Datum, ochainsync.Tip, error) {
	if q.datumGeneration == nil {
		return q.ledger.InlineDatumsAtTip(ctx, hashes)
	}
	if q.datumDB == nil {
		return nil, ochainsync.Tip{}, errors.New("datum index is unavailable")
	}

	// A rollback and a new backfill can restore both the ledger tip and
	// readiness while the query still holds rows from the discarded index.
	generation, readable := q.datumGeneration()
	if !readable {
		return nil, ochainsync.Tip{}, connect.NewError(
			connect.CodeUnavailable, errIndexerNotReady,
		)
	}
	before, err := q.settledTip(ctx)
	if err != nil {
		return nil, ochainsync.Tip{}, err
	}
	indexed, err := q.datumDB.GetDatums(ctx, hashes)
	if err != nil {
		return nil, ochainsync.Tip{}, err
	}
	if len(indexed) != len(hashes) {
		return nil, ochainsync.Tip{}, fmt.Errorf(
			"datum index returned %d results for %d hashes",
			len(indexed),
			len(hashes),
		)
	}
	var missing [][]byte
	var missingIndexes []int
	for i, datum := range indexed {
		if datum == nil {
			missing = append(missing, hashes[i])
			missingIndexes = append(missingIndexes, i)
		}
	}
	var tip ochainsync.Tip
	if len(missing) == 0 {
		// No live data is needed, but the index read must still be
		// bracketed by matching ledger tips.
		if err := ctx.Err(); err != nil {
			return nil, ochainsync.Tip{}, err
		}
		tip, err = q.settledTip(ctx)
		if err != nil {
			return nil, ochainsync.Tip{}, err
		}
	} else {
		var live []*models.Datum
		live, tip, err = q.ledger.InlineDatumsAtTip(ctx, missing)
		if err != nil {
			return nil, ochainsync.Tip{}, err
		}
		if len(live) != len(missingIndexes) {
			return nil, ochainsync.Tip{}, fmt.Errorf(
				"inline datum lookup returned %d results for %d hashes",
				len(live),
				len(missingIndexes),
			)
		}
		for i, datum := range live {
			indexed[missingIndexes[i]] = datum
		}
	}
	ready, err := q.ReadyFeature(ReadinessDatumIndex)
	after, readable := q.datumGeneration()
	if err != nil || !ready || !readable || generation != after ||
		before.BlockNumber != tip.BlockNumber ||
		before.Point.Slot != tip.Point.Slot ||
		!bytes.Equal(before.Point.Hash, tip.Point.Hash) {
		return nil, ochainsync.Tip{}, connect.NewError(
			connect.CodeUnavailable,
			errIndexerNotReady,
		)
	}
	return indexed, tip, nil
}

func (q *ledgerQueryDatabase) TransactionByHash(
	ctx context.Context,
	hash []byte,
) (*models.Transaction, ochainsync.Tip, error) {
	if !q.txEnabled {
		return nil, ochainsync.Tip{}, needsAPIStorage()
	}
	ledger, ok := q.ledger.(interface {
		TransactionByHashAtTip(
			context.Context, []byte,
		) (*models.Transaction, ochainsync.Tip, error)
	})
	if !ok {
		return nil, ochainsync.Tip{}, errors.New(
			"ledger transaction index is unavailable",
		)
	}
	return ledger.TransactionByHashAtTip(ctx, hash)
}

func (q *ledgerQueryDatabase) UtxosByRefsBounded(
	ctx context.Context,
	refs []models.UtxoId,
	maxBytes int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	return q.ledger.UtxosByRefsBounded(ctx, refs, maxBytes)
}

func (q *ledgerQueryDatabase) UtxosByAddressBoundedPage(
	ctx context.Context,
	query *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
) (models.UtxoAddressPage, ochainsync.Tip, error) {
	return q.ledger.UtxosByAddressBoundedPageAtTip(
		ctx, query, maxCandidates, maxBytes,
	)
}

// UtxoByRefIncludingSpent is refused: the live UTxO set keeps no spent
// outputs.
func (q *ledgerQueryDatabase) UtxoByRefIncludingSpent(
	context.Context,
	[]byte,
	uint32,
) (*models.Utxo, error) {
	return nil, needsAPIStorage()
}

// visibleTipLedger is implemented by a ledger that can hold readers at the
// tip before a fork switch while it rewinds to the fork's ancestor.
type visibleTipLedger interface {
	VisibleTip() ochainsync.Tip
}

// settledLedger is implemented by a ledger that can hold readers while a
// fork switch rewinds it to the fork's ancestor.
type settledLedger interface {
	SettledTip(ctx context.Context) (ochainsync.Tip, error)
}

// settledTip is the ledger tip once no fork switch holds readers, the tip a
// read of the live set brackets.
func (q *ledgerQueryDatabase) settledTip(
	ctx context.Context,
) (ochainsync.Tip, error) {
	if s, ok := q.ledger.(settledLedger); ok {
		return s.SettledTip(ctx)
	}
	return q.ledger.Tip(), nil
}

// Tip is the tip readers are shown, never a fork switch's ancestor.
func (q *ledgerQueryDatabase) Tip() (ochainsync.Tip, error) {
	if v, ok := q.ledger.(visibleTipLedger); ok {
		return v.VisibleTip(), nil
	}
	return q.ledger.Tip(), nil
}

func (q *ledgerQueryDatabase) Ready(kind indexerdb.Kind) (bool, error) {
	if kind == indexerdb.KindCurrent || q.ready == nil {
		return true, nil
	}
	datumReady, err := q.ReadyFeature(ReadinessDatumIndex)
	if err != nil || !datumReady {
		return datumReady, err
	}
	return q.ReadyFeature(ReadinessTxHistory)
}

func (q *ledgerQueryDatabase) ReadyFeature(
	kind ReadinessKind,
) (bool, error) {
	if q.ready == nil {
		return true, nil
	}
	return q.ready(kind)
}
