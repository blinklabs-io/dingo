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

package kupo

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/dingo/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

func isMetadataBlockUnavailable(err error) bool {
	return errors.Is(err, models.ErrBlockNotFound) ||
		errors.Is(err, types.ErrHistoryExpired)
}

// metadataBlockAtOrAfterSlot resolves the block a Kupo metadata request
// answers with: the first canonical block whose slot is at least slot and at
// most maxSlot, the checkpoint the response advertises. The shared block store
// can hold blocks beyond the IndexerDB tip, and a response must not name a
// block newer than its own checkpoint.
//
// Point and block lookups are separate because the point index survives local
// history expiry while the block CBOR does not. An expired target is reported
// as unavailable rather than answered from a neighbouring block: history
// expiry is contiguous from genesis, so the block Kupo would return is not
// retained here at any depth, and any other block carries different metadata
// and a different header hash.
func metadataBlockAtOrAfterSlot(
	ctx context.Context,
	txn *database.Txn,
	slot uint64,
	maxSlot uint64,
) (models.Block, error) {
	point, err := database.BlockPointAtOrAfterSlotTxn(ctx, txn, slot)
	if err != nil {
		return models.Block{}, err
	}
	if point.Slot > maxSlot {
		return models.Block{}, models.ErrBlockNotFound
	}
	return database.BlockByPointTxn(txn, point)
}

// NodeAdapter translates Kupo's package-local API contract into narrow
// LedgerState and coordinated database calls.
type NodeAdapter struct {
	ledgerState *ledger.LedgerState
	// indexer is the IndexerDB the API rows are read from.
	indexer *indexerdb.Store
	// pageSizeOverride replaces matchPageSize when positive, so tests can
	// cross page boundaries without seeding hundreds of rows.
	pageSizeOverride int
}

// db is the database API rows are read from.
func (a *NodeAdapter) db() *database.Database {
	return a.indexer.Database()
}

func (a *NodeAdapter) matchPageLimit() int {
	if a.pageSizeOverride > 0 {
		return a.pageSizeOverride
	}
	return matchPageSize
}

// NewNodeAdapter builds a Kupo node adapter that reads API rows from indexer.
func NewNodeAdapter(
	ls *ledger.LedgerState,
	indexer *indexerdb.Store,
) (*NodeAdapter, error) {
	if ls == nil {
		return nil, errors.New(
			"new Kupo node adapter: ledger state must not be nil",
		)
	}
	if indexer == nil {
		return nil, errors.New(
			"new Kupo node adapter: IndexerDB store must not be nil",
		)
	}
	return &NodeAdapter{ledgerState: ls, indexer: indexer}, nil
}

// dataTip is the chain position the served rows cover: the IndexerDB's tip.
func (a *NodeAdapter) dataTip() (slot, blockNumber uint64, hash []byte, err error) {
	tip, err := a.indexer.Tip(nil)
	if err != nil {
		return 0, 0, nil, err
	}
	return tip.Slot, tip.BlockNumber, tip.Hash, nil
}

func (a *NodeAdapter) Tip() (Point, error) {
	slot, _, hash, err := a.dataTip()
	if err != nil {
		return Point{}, err
	}
	return Point{SlotNo: slot, HeaderHash: hex.EncodeToString(hash)}, nil
}

const matchPageSize = 512

type nodeMatchIterator struct {
	ctx     context.Context
	adapter *NodeAdapter
	txn     *database.Txn
	tip     Point
	pattern parsedPattern
	query   MatchQuery
	storage *models.UtxoHistoryQuery
	// matches is the hydrated current page; its snapshot is already
	// released.
	matches    []Match
	matchIndex int
	exhausted  bool
	closed     bool
	spenders   map[string]*spendingTransactionDetails
}

type spendingTransactionDetails struct {
	inputIndexes map[string]uint32
	redeemers    map[uint32]string
}

func (a *NodeAdapter) Matches(
	ctx context.Context,
	query MatchQuery,
) (MatchIterator, error) {
	pattern, err := parsePattern(query.Pattern)
	if err != nil {
		return nil, err
	}
	matchAll, addressPatterns, err := pattern.addressQuery()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	var outputIndex *uint32
	outputIndexOutsideStorage := false
	if query.OutputIndex != nil {
		requested := *query.OutputIndex
		if requested <= math.MaxUint32 {
			idx := uint32(requested)
			outputIndex = &idx
		} else {
			outputIndexOutsideStorage = true
		}
	}
	storageQuery := &models.UtxoHistoryQuery{
		MatchAllAddresses: matchAll,
		AddressPatterns:   addressPatterns,
		Descending:        !query.OldestFirst,
		TransactionID:     append([]byte(nil), query.TransactionID...),
		OutputIndex:       outputIndex,
	}
	switch query.Status {
	case MatchStatusAny:
		storageQuery.Status = models.UtxoHistoryStatusAll
	case MatchStatusSpent:
		storageQuery.Status = models.UtxoHistoryStatusSpent
	case MatchStatusUnspent:
		storageQuery.Status = models.UtxoHistoryStatusUnspent
	default:
		return nil, fmt.Errorf("%w: invalid match status", ErrInvalidRequest)
	}
	if len(query.PolicyID) > 0 {
		storageQuery.FilterByAsset = true
		storageQuery.AssetPolicyID = query.PolicyID
		if query.AssetName != nil {
			storageQuery.AssetName = query.AssetName
		}
	}
	empty := outputIndexOutsideStorage || applyPatternFilters(storageQuery, pattern)
	db := a.db()
	txn, dbTip, err := database.NewReadSnapshotContext(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("open Kupo query snapshot: %w", err)
	}
	releaseOnError := true
	defer func() {
		if releaseOnError {
			txn.Release()
		}
	}()
	if err := a.applyPointBounds(storageQuery, query, txn); err != nil {
		return nil, err
	}
	// Keep an ascending stream bounded to the ledger view advertised by Tip.
	// Later pages use fresh read snapshots so they do not retain one SQLite
	// snapshot for the lifetime of the HTTP response.
	if storageQuery.CreatedBefore == nil ||
		*storageQuery.CreatedBefore > dbTip.Point.Slot {
		createdBefore := dbTip.Point.Slot
		storageQuery.CreatedBefore = &createdBefore
	}
	releaseOnError = false
	return &nodeMatchIterator{
		ctx:     ctx,
		adapter: a,
		txn:     txn,
		tip: Point{
			SlotNo:     dbTip.Point.Slot,
			HeaderHash: hex.EncodeToString(dbTip.Point.Hash),
		},
		pattern:   pattern,
		query:     query,
		storage:   storageQuery,
		exhausted: empty,
	}, nil
}

func (i *nodeMatchIterator) Tip() Point {
	return i.tip
}

func (i *nodeMatchIterator) Next() (Match, bool, error) {
	for {
		if err := i.ctx.Err(); err != nil {
			return Match{}, false, err
		}
		if i.matchIndex < len(i.matches) {
			match := i.matches[i.matchIndex]
			i.matches[i.matchIndex] = Match{}
			i.matchIndex++
			return match, true, nil
		}
		if i.exhausted {
			i.releaseSnapshot()
			return Match{}, false, nil
		}
		if err := i.loadPage(); err != nil {
			return Match{}, false, err
		}
	}
}

// checkSameChain verifies that the response's first snapshot is still part of
// the chain a later page snapshot observes: that snapshot's tip is the same
// point, or a newer one. Headers and earlier pages are already with the
// client, so a rolled-back chain cannot be repaired mid-stream; the stream
// ends with ErrChainChanged rather than mixing matches from two chains under
// one checkpoint.
//
// A newer tip is accepted only when the ledger block index, read in the same
// snapshot, holds both the original tip and the new tip. The page rows come
// from the chain ending at the new tip; the original tip being canonical is not
// enough, because the indexer can still sit on an abandoned fork that the
// ledger has already left, and that fork need not contain the original tip.
// Two points on one canonical chain are ordered by slot, so the original tip is
// then an ancestor of the new one.
//
// A GCS or S3 block store does not pin a read version, so each membership read
// sees the index as it is when it runs and a rollback can commit between two
// of them. The original tip is therefore read again after the new tip, which
// catches a switch away from the original tip's chain. A switch that leaves
// every membership read true, or lands between the ID and index reads of one,
// is caught by loadPage, which fails the page when a destructive transition
// began or finished at any point after the snapshot was opened.
func (i *nodeMatchIterator) checkSameChain(current ocommon.Point) error {
	want := i.tip
	if want.HeaderHash == "" {
		return nil
	}
	wantHash, err := hex.DecodeString(want.HeaderHash)
	if err != nil {
		return fmt.Errorf("decode Kupo response tip hash: %w", err)
	}
	if current.Slot == want.SlotNo && bytes.Equal(current.Hash, wantHash) {
		return nil
	}
	if current.Slot <= want.SlotNo {
		return ErrChainChanged
	}
	original := ocommon.NewPoint(want.SlotNo, wantHash)
	for _, point := range []ocommon.Point{original, current, original} {
		canonical, err := i.ledgerIndexContains(point)
		if err != nil {
			return err
		}
		if !canonical {
			return ErrChainChanged
		}
	}
	return nil
}

// ledgerIndexContains reports whether the ledger block index names point at
// the index position of its block.
func (i *nodeMatchIterator) ledgerIndexContains(
	point ocommon.Point,
) (bool, error) {
	id, err := database.BlockIDByPointLocalTxn(i.txn, point)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read Kupo response tip block: %w", err)
	}
	indexed, err := i.txn.DB().BlockPointByIndex(id, i.txn)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read Kupo response tip index: %w", err)
	}
	return indexed.Slot == point.Slot &&
		bytes.Equal(indexed.Hash, point.Hash), nil
}

// loadPage reads and fully hydrates the next storage page, then releases its
// read snapshot before any of it is handed to the client. A stream is paced
// by its client's reads, so holding the snapshot across them would let one
// slow reader pin a read-pool connection and a snapshot admission slot for
// the whole response. Each page is therefore its own consistent view; the
// first page shares the snapshot that produced the response's tip headers.
func (i *nodeMatchIterator) loadPage() error {
	if i.txn == nil {
		txn, tip, err := database.NewReadSnapshotContext(
			i.ctx,
			i.adapter.db(),
		)
		if err != nil {
			return fmt.Errorf("open Kupo query page snapshot: %w", err)
		}
		i.txn = txn
		if err := i.checkSameChain(tip.Point); err != nil {
			// A snapshot left in place would make a retried Next skip the
			// check and serve rows from the chain that was just refused.
			i.releaseSnapshot()
			return err
		}
	}
	defer i.releaseSnapshot()
	pageSize := i.adapter.matchPageLimit()
	i.storage.Limit = pageSize
	page, err := i.adapter.db().UtxosWithHistory(
		i.storage,
		i.txn,
	)
	if err != nil {
		return fmt.Errorf("query historical UTxOs: %w", err)
	}
	i.exhausted = len(page) < pageSize
	if len(page) > 0 {
		last := page[len(page)-1]
		i.storage.After = &models.UtxoOrderingCursor{
			Slot:       last.TxSlot,
			BlockIndex: last.TxBlockIndex,
			OutputIdx:  last.OutputIdx,
			TxId:       append([]byte(nil), last.TxId...),
		}
	}
	// Bound spender hydration to the current result page. A consuming
	// transaction commonly spends several returned outputs, while a
	// full-history query may encounter an unbounded number of spenders.
	i.spenders = make(map[string]*spendingTransactionDetails)
	defer func() { i.spenders = nil }()
	matches := make([]Match, 0, len(page))
	for _, utxo := range page {
		output, err := utxo.Decode()
		if err != nil {
			return fmt.Errorf(
				"decode output %x#%d: %w",
				utxo.TxId,
				utxo.OutputIdx,
				err,
			)
		}
		if !i.pattern.matchesAddress(output.Address()) ||
			!i.pattern.matchesAssets(utxo.Assets) ||
			len(utxo.CreatedBlockHash) == 0 ||
			(utxo.DeletedSlot != 0 &&
				(len(utxo.SpentBlockHash) == 0 || len(utxo.SpentAtTxHash) == 0)) {
			continue
		}
		match, err := i.adapter.matchFromUtxo(
			i.ctx,
			utxo,
			i.query.ResolveHashes,
			i.txn,
		)
		if err != nil {
			return err
		}
		if match.SpentAt != nil {
			inputIndex, redeemer, err := i.spentFields(utxo)
			if err != nil {
				return err
			}
			match.SpentAt.InputIndex = inputIndex
			match.SpentAt.Redeemer = redeemer
		}
		matches = append(matches, match)
	}
	// A block store without snapshot reads serves the membership and row
	// reads above from the live store, so a rollback committed during them
	// leaves rows of a chain the check did not see. Nothing of the page has
	// reached the client yet, so it is discarded.
	if err := i.txn.CheckNoDestructiveTransition(); err != nil {
		return fmt.Errorf("%w: %w", ErrChainChanged, err)
	}
	i.matches = matches
	i.matchIndex = 0
	return nil
}

func (i *nodeMatchIterator) spentFields(
	utxo models.UtxoWithHistory,
) (*uint32, *string, error) {
	cacheKey := string(utxo.SpentAtTxHash)
	details, ok := i.spenders[cacheKey]
	if !ok {
		transaction, err := i.adapter.db().
			GetTransactionByHash(
				i.ctx,
				utxo.SpentAtTxHash,
				i.txn,
			)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"load Kupo spending transaction %x: %w",
				utxo.SpentAtTxHash,
				err,
			)
		}
		if transaction != nil {
			details = newSpendingTransactionDetails(transaction)
		}
		i.spenders[cacheKey] = details
	}
	if details == nil {
		// Older API databases can retain the output's spending point without
		// the consuming transaction associations. Kupo declares these fields
		// nullable, so preserve the match instead of inventing an ordinal.
		return nil, nil, nil
	}
	inputIndex, ok := details.inputIndexes[utxoReference(utxo.Utxo)]
	if !ok {
		return nil, nil, nil
	}
	retIndex := inputIndex
	redeemer, ok := details.redeemers[inputIndex]
	if !ok {
		return &retIndex, nil, nil
	}
	retRedeemer := redeemer
	return &retIndex, &retRedeemer, nil
}

func newSpendingTransactionDetails(
	transaction *models.Transaction,
) *spendingTransactionDetails {
	inputs := append([]models.Utxo(nil), transaction.Inputs...)
	slices.SortFunc(inputs, func(a, b models.Utxo) int {
		if comparison := bytes.Compare(a.TxId, b.TxId); comparison != 0 {
			return comparison
		}
		return cmp.Compare(a.OutputIdx, b.OutputIdx)
	})
	details := &spendingTransactionDetails{
		inputIndexes: make(map[string]uint32, len(inputs)),
		redeemers:    make(map[uint32]string),
	}
	for index := range inputs {
		details.inputIndexes[utxoReference(inputs[index])] = uint32(
			index,
		) // #nosec G115 -- a transaction input count is bounded by transaction size
	}
	for _, redeemer := range transaction.Redeemers {
		if redeemer.Tag != uint8(lcommon.RedeemerTagSpend) {
			continue
		}
		details.redeemers[redeemer.Index] = hex.EncodeToString(redeemer.Data)
	}
	return details
}

func utxoReference(utxo models.Utxo) string {
	return hex.EncodeToString(utxo.TxId) + "#" +
		strconv.FormatUint(uint64(utxo.OutputIdx), 10)
}

func (i *nodeMatchIterator) Close() {
	if i.closed {
		return
	}
	i.closed = true
	i.releaseSnapshot()
}

func (i *nodeMatchIterator) releaseSnapshot() {
	if i.txn == nil {
		return
	}
	i.txn.Release()
	i.txn = nil
}

func applyPatternFilters(
	query *models.UtxoHistoryQuery,
	pattern parsedPattern,
) bool {
	switch pattern.kind {
	case patternAsset:
		if query.FilterByAsset {
			// The metadata query has no asset-name-only predicate. Keep the
			// candidate set broad and apply this path pattern to hydrated
			// assets. A query-param asset filter is independent: one output
			// may contain both assets, so differing identifiers do not imply
			// an empty intersection.
			return false
		}
		query.FilterByAsset = true
		query.AssetPolicyID = pattern.policyID
		if !pattern.assetAny {
			query.AssetName = pattern.assetName
		}
	case patternReference:
		if len(query.TransactionID) > 0 &&
			!bytes.Equal(query.TransactionID, pattern.txID) {
			return true
		}
		query.TransactionID = pattern.txID
		if pattern.output != nil {
			if query.OutputIndex != nil &&
				*query.OutputIndex != *pattern.output {
				return true
			}
			query.OutputIndex = pattern.output
		}
	case patternMetadata:
		query.MetadataLabel = pattern.metadata
	case patternAll, patternShelley, patternAddress, patternCredentials:
		// These patterns are fully represented by the address query above.
	}
	return false
}

func (a *NodeAdapter) applyPointBounds(
	storage *models.UtxoHistoryQuery,
	query MatchQuery,
	txn *database.Txn,
) error {
	selectors := []struct {
		selector *PointSelector
		dest     **uint64
	}{
		{query.CreatedAfter, &storage.CreatedAfter},
		{query.CreatedBefore, &storage.CreatedBefore},
		{query.SpentAfter, &storage.SpentAfter},
		{query.SpentBefore, &storage.SpentBefore},
	}
	for _, item := range selectors {
		if item.selector == nil {
			continue
		}
		if item.selector.HeaderHash != "" {
			point, err := database.BlockPointBySlotTxn(
				txn,
				item.selector.SlotNo,
			)
			if errors.Is(err, models.ErrBlockNotFound) ||
				(err == nil && !stringsEqualFoldHex(
					point.Hash,
					item.selector.HeaderHash,
				)) {
				return fmt.Errorf(
					"%w: point is not an indexed checkpoint",
					ErrInvalidRequest,
				)
			}
			if err != nil {
				return fmt.Errorf("validate Kupo point: %w", err)
			}
		}
		slot := item.selector.SlotNo
		*item.dest = &slot
	}
	return nil
}

func stringsEqualFoldHex(raw []byte, encoded string) bool {
	decoded, err := hex.DecodeString(encoded)
	return err == nil && bytes.Equal(raw, decoded)
}

func (a *NodeAdapter) matchFromUtxo(
	ctx context.Context,
	utxo models.UtxoWithHistory,
	resolve bool,
	txn *database.Txn,
) (Match, error) {
	output, err := utxo.Decode()
	if err != nil {
		return Match{}, err
	}
	ret := Match{
		TransactionIndex: utxo.TxBlockIndex,
		TransactionID:    hex.EncodeToString(utxo.TxId),
		OutputIndex:      utxo.OutputIdx,
		Address:          output.Address().String(),
		Value: Value{
			Coins:  uint64(utxo.Amount),
			Assets: make(map[string]uint64, len(utxo.Assets)),
		},
		CreatedAt: Point{
			SlotNo:     utxo.TxSlot,
			HeaderHash: hex.EncodeToString(utxo.CreatedBlockHash),
		},
	}
	for _, asset := range utxo.Assets {
		assetID := hex.EncodeToString(
			asset.PolicyId,
		) + "." + hex.EncodeToString(
			asset.Name,
		)
		ret.Value.Assets[assetID] = uint64(asset.Amount)
	}
	if len(utxo.DatumHash) > 0 {
		hash := hex.EncodeToString(utxo.DatumHash)
		ret.DatumHash = &hash
		ret.DatumType = "hash"
	}
	if inline := output.Datum(); inline != nil {
		ret.DatumType = "inline"
		if resolve {
			raw := hex.EncodeToString(inline.Cbor())
			ret.Datum = &raw
		}
	}
	if scriptRef := output.ScriptRef(); scriptRef != nil {
		hash := hex.EncodeToString(scriptRef.Hash().Bytes())
		ret.ScriptHash = &hash
		if resolve {
			ret.Script = scriptFromLedger(scriptRef)
		}
	}
	if utxo.DeletedSlot != 0 {
		spender := hex.EncodeToString(utxo.SpentAtTxHash)
		ret.SpentAt = &SpentPoint{
			SlotNo:        utxo.DeletedSlot,
			HeaderHash:    hex.EncodeToString(utxo.SpentBlockHash),
			TransactionID: &spender,
		}
	}
	if resolve && ret.DatumHash != nil && ret.Datum == nil {
		datum, err := a.db().GetDatum(
			ctx,
			utxo.DatumHash,
			txn,
		)
		if err != nil && !errors.Is(err, database.ErrDatumNotFound) {
			return Match{}, fmt.Errorf(
				"resolve datum %x: %w",
				utxo.DatumHash,
				err,
			)
		}
		if datum != nil {
			raw := hex.EncodeToString(datum.RawDatum)
			ret.Datum = &raw
		}
	}
	return ret, nil
}

func scriptFromLedger(script lcommon.Script) *Script {
	if script == nil {
		return nil
	}
	language := "native"
	switch script.(type) {
	case lcommon.PlutusV1Script:
		language = "plutus:v1"
	case lcommon.PlutusV2Script:
		language = "plutus:v2"
	case lcommon.PlutusV3Script:
		language = "plutus:v3"
	case lcommon.PlutusV4Script:
		return nil
	}
	return &Script{
		Language: language,
		Script:   hex.EncodeToString(script.RawScriptBytes()),
	}
}

func (a *NodeAdapter) Datum(
	ctx context.Context,
	hash []byte,
) (*Datum, Point, error) {
	db := a.db()
	txn, tip, err := database.NewReadSnapshotContext(ctx, db)
	if err != nil {
		return nil, Point{}, fmt.Errorf("open Kupo datum snapshot: %w", err)
	}
	defer txn.Release()
	snapshotTip := pointFromChainPoint(tip.Point)
	datum, err := db.GetDatum(ctx, hash, txn)
	if errors.Is(err, database.ErrDatumNotFound) {
		return nil, snapshotTip, nil
	}
	if err != nil {
		return nil, Point{}, err
	}
	return &Datum{Datum: hex.EncodeToString(datum.RawDatum)}, snapshotTip, nil
}

func (a *NodeAdapter) Script(
	ctx context.Context,
	hash []byte,
) (*Script, Point, error) {
	db := a.db()
	txn, tip, err := database.NewReadSnapshotContext(ctx, db)
	if err != nil {
		return nil, Point{}, fmt.Errorf("open Kupo script snapshot: %w", err)
	}
	defer txn.Release()
	snapshotTip := pointFromChainPoint(tip.Point)
	script, err := db.GetScript(ctx, hash, txn)
	if errors.Is(err, database.ErrScriptNotFound) {
		return nil, snapshotTip, nil
	}
	if err != nil {
		return nil, Point{}, err
	}
	language, err := scriptLanguage(script.Type)
	if err != nil {
		return nil, Point{}, err
	}
	if language == "" {
		return nil, snapshotTip, nil
	}
	return &Script{
		Language: language,
		Script:   hex.EncodeToString(script.Content),
	}, snapshotTip, nil
}

func scriptLanguage(scriptType uint8) (string, error) {
	switch scriptType {
	case lcommon.ScriptRefTypeNativeScript:
		return "native", nil
	case lcommon.ScriptRefTypePlutusV1:
		return "plutus:v1", nil
	case lcommon.ScriptRefTypePlutusV2:
		return "plutus:v2", nil
	case lcommon.ScriptRefTypePlutusV3:
		return "plutus:v3", nil
	case lcommon.ScriptRefTypePlutusV4:
		return "", nil
	default:
		return "", fmt.Errorf("unsupported Kupo script type %d", scriptType)
	}
}

func (a *NodeAdapter) Checkpoints(
	ctx context.Context,
) ([]Point, Point, error) {
	db := a.db()
	txn, tip, err := database.NewReadSnapshotContext(ctx, db)
	if err != nil {
		return nil, Point{}, fmt.Errorf(
			"open Kupo checkpoint snapshot: %w",
			err,
		)
	}
	defer txn.Release()
	snapshotTip := pointFromChainPoint(tip.Point)
	if len(tip.Point.Hash) == 0 {
		return []Point{}, snapshotTip, nil
	}
	tipID, err := database.BlockIDByPointLocalTxn(txn, tip.Point)
	if err != nil {
		return nil, Point{}, err
	}
	rollbackWindow := max(a.ledgerState.SecurityParam(), 1)
	offsets := []uint64{0}
	for offset := uint64(1); offset < uint64(rollbackWindow); offset *= 2 {
		offsets = append(offsets, offset)
	}
	if last := uint64(rollbackWindow); offsets[len(offsets)-1] != last {
		offsets = append(offsets, last)
	}
	ret := make([]Point, 0, len(offsets))
	lastID := ^uint64(0)
	for _, offset := range offsets {
		blockID := uint64(database.BlockInitialIndex)
		if offset < tipID {
			blockID = tipID - offset
		}
		if blockID == lastID {
			continue
		}
		point, err := db.BlockPointByIndex(blockID, txn)
		if errors.Is(err, models.ErrBlockNotFound) {
			continue
		}
		if err != nil {
			return nil, Point{}, err
		}
		ret = append(ret, Point{
			SlotNo:     point.Slot,
			HeaderHash: hex.EncodeToString(point.Hash),
		})
		lastID = blockID
	}
	return ret, snapshotTip, nil
}

func (a *NodeAdapter) Checkpoint(
	ctx context.Context,
	slot uint64,
	strict bool,
) (*Point, Point, error) {
	db := a.db()
	txn, tip, err := database.NewReadSnapshotContext(ctx, db)
	if err != nil {
		return nil, Point{}, fmt.Errorf(
			"open Kupo checkpoint snapshot: %w",
			err,
		)
	}
	defer txn.Release()
	snapshotTip := pointFromChainPoint(tip.Point)
	var (
		point    ocommon.Point
		queryErr error
	)
	if strict {
		point, queryErr = database.BlockPointBySlotTxn(txn, slot)
	} else {
		// The at-or-before lookup is bounded by the snapshot tip block
		// rather than scanning the block keyspace backwards: a reverse blob
		// iterator lists every key under its prefix before the seek runs on
		// the s3 and gcs plugins, so one anonymous GET /checkpoints/{slot_no}
		// would cost a full listing of the block keyspace there. The tip ID
		// is a single key read and bounds a binary search over the ordered
		// block index instead.
		if len(tip.Point.Hash) == 0 {
			return nil, snapshotTip, nil
		}
		var tipID uint64
		tipID, queryErr = database.BlockIDByPointLocalTxn(txn, tip.Point)
		if queryErr == nil {
			point, queryErr = database.BlockPointAtOrBeforeSlotBoundedTxn(
				txn,
				slot,
				tipID,
			)
		}
	}
	if errors.Is(queryErr, models.ErrBlockNotFound) {
		return nil, snapshotTip, nil
	}
	if queryErr != nil {
		return nil, Point{}, queryErr
	}
	ret := pointFromChainPoint(point)
	return &ret, snapshotTip, nil
}

func (a *NodeAdapter) Metadata(
	ctx context.Context,
	slot uint64,
	transactionID []byte,
) ([]Metadata, string, Point, error) {
	db := a.db()
	txn, tip, err := database.NewReadSnapshotContext(ctx, db)
	if err != nil {
		return nil, "", Point{}, fmt.Errorf(
			"open Kupo metadata snapshot: %w",
			err,
		)
	}
	defer txn.Release()
	snapshotTip := pointFromChainPoint(tip.Point)
	if slot == 0 {
		return []Metadata{}, "", snapshotTip, nil
	}
	// Kupo answers /metadata/{slot_no} with the block that follows the last
	// checkpoint strictly before slot_no: handleGetMetadata passes
	// listAncestorsDesc(slot_no, 1) to a FetchBlockClient documented as
	// fetching the block immediately following the given point, and Kupo
	// records one checkpoint per block. Where slot_no holds a block that is
	// the block itself; where it does not, it is the next block on chain,
	// not the previous one. Selecting the first canonical block at or after
	// slot_no reproduces both cases.
	block, err := metadataBlockAtOrAfterSlot(
		ctx, txn, slot, tip.Point.Slot,
	)
	if err != nil {
		if isMetadataBlockUnavailable(err) {
			return nil, "", Point{}, fmt.Errorf(
				"%w: no readable block at or after slot %d",
				ErrInvalidRequest,
				slot,
			)
		}
		return nil, "", Point{}, err
	}
	decodedBlock, err := block.Decode()
	if err != nil {
		return nil, "", Point{}, fmt.Errorf("decode metadata block: %w", err)
	}
	ledgerTxs := decodedBlock.Transactions()
	ret := []Metadata{}
	for i := range ledgerTxs {
		txHash := ledgerTxs[i].Hash().Bytes()
		if len(transactionID) > 0 && !bytes.Equal(txHash, transactionID) {
			continue
		}
		auxiliary := ledgerTxs[i].AuxiliaryData()
		if auxiliary == nil || len(auxiliary.Cbor()) == 0 {
			continue
		}
		schema := map[string]any{}
		if ledgerTxs[i].Metadata() != nil {
			_, entries, err := labelcodec.EncodeAndExtract(
				ledgerTxs[i].Metadata(),
			)
			if err != nil {
				return nil, "", Point{}, fmt.Errorf(
					"decode transaction metadata: %w",
					err,
				)
			}
			for _, entry := range entries {
				metadatum, err := lcommon.DecodeMetadatumRaw(entry.CborValue)
				if err != nil {
					return nil, "", Point{}, err
				}
				schema[strconv.FormatUint(entry.Label, 10)] = metadatumSchema(
					metadatum,
				)
			}
		}
		raw := auxiliary.Cbor()
		ret = append(ret, Metadata{
			Hash:   lcommon.Blake2b256Hash(raw).String(),
			Raw:    hex.EncodeToString(raw),
			Schema: schema,
		})
	}
	return ret, hex.EncodeToString(block.Hash), snapshotTip, nil
}

func pointFromChainPoint(point ocommon.Point) Point {
	return Point{
		SlotNo:     point.Slot,
		HeaderHash: hex.EncodeToString(point.Hash),
	}
}

func metadatumSchema(value lcommon.TransactionMetadatum) any {
	switch typed := value.(type) {
	case lcommon.MetaInt:
		if typed.Value == nil {
			return map[string]any{"int": 0}
		}
		return map[string]any{"int": typed.Value}
	case lcommon.MetaText:
		return map[string]any{"string": typed.Value}
	case lcommon.MetaBytes:
		return map[string]any{"bytes": hex.EncodeToString(typed.Value)}
	case lcommon.MetaList:
		items := make([]any, len(typed.Items))
		for i := range typed.Items {
			items[i] = metadatumSchema(typed.Items[i])
		}
		return map[string]any{"list": items}
	case lcommon.MetaMap:
		pairs := make([]map[string]any, len(typed.Pairs))
		for i := range typed.Pairs {
			pairs[i] = map[string]any{
				"k": metadatumSchema(typed.Pairs[i].Key),
				"v": metadatumSchema(typed.Pairs[i].Value),
			}
		}
		return map[string]any{"map": pairs}
	default:
		return nil
	}
}

func (a *NodeAdapter) Health() (Health, Point, int, error) {
	ledgerTip := a.ledgerState.Tip()
	tipSlot, tipBlock, tipHash, err := a.dataTip()
	if err != nil {
		return Health{}, Point{}, 0, err
	}
	checkpoint := Point{
		SlotNo:     tipSlot,
		HeaderHash: hex.EncodeToString(tipHash),
	}
	targetSlot, connected := a.ledgerState.UpstreamSyncStatus()
	ret := Health{
		ConnectionStatus: "disconnected",
		Version:          version.GetVersionString(),
	}
	ret.Configuration.Indexes = "installed"
	if len(tipHash) > 0 {
		checkpointSlot := tipSlot
		ret.MostRecentCheckpoint = &checkpointSlot
	}
	if !connected {
		return ret, checkpoint, http.StatusServiceUnavailable, nil
	}
	ret.ConnectionStatus = "connected"
	ret.MostRecentNodeTip = &targetSlot
	progress := a.ledgerState.SyncProgress()
	if targetSlot == 0 {
		progress = 0
	}
	progress = math.Max(0, math.Min(1, progress))
	ret.NetworkSynchronization = &progress
	status := http.StatusAccepted
	if progress >= 1 && tipBlock >= ledgerTip.BlockNumber {
		status = http.StatusOK
	}
	return ret, checkpoint, status, nil
}
