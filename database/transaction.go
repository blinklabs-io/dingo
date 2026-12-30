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

package database

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// mithrilLedgerSlotSyncKey is the sync_state key an IndexerDB records its
// copy of the imported ledger-state boundary slot under, and the row a v0.94.2
// database held the boundary in.
const mithrilLedgerSlotSyncKey = ImportedLedgerStateSlotKey

type metadataOnlyTransaction struct {
	lcommon.Transaction
}

// GuardingCredentials forwards the wrapped transaction's Dijkstra guards,
// which the embedded interface does not expose, so guarding redeemers are
// still attributed to their scripts.
func (tx metadataOnlyTransaction) GuardingCredentials() []lcommon.Credential {
	if guarded, ok := tx.Transaction.(interface {
		GuardingCredentials() []lcommon.Credential
	}); ok {
		return guarded.GuardingCredentials()
	}
	return nil
}

func (tx metadataOnlyTransaction) Inputs() []lcommon.TransactionInput {
	return nil
}

func (tx metadataOnlyTransaction) Outputs() []lcommon.TransactionOutput {
	return nil
}

func (tx metadataOnlyTransaction) ReferenceInputs() []lcommon.TransactionInput {
	return nil
}

func (tx metadataOnlyTransaction) Collateral() []lcommon.TransactionInput {
	return nil
}

func (tx metadataOnlyTransaction) CollateralReturn() lcommon.TransactionOutput {
	return nil
}

func (tx metadataOnlyTransaction) Withdrawals() map[*lcommon.Address]*big.Int {
	return nil
}

func (tx metadataOnlyTransaction) Consumed() []lcommon.TransactionInput {
	return nil
}

func (tx metadataOnlyTransaction) Produced() []lcommon.Utxo {
	return nil
}

// MithrilTrustBoundarySlot returns the recorded Mithril trust boundary slot,
// or 0 if none is recorded (genesis sync, or a non-genesis chainsync
// intersect point with no snapshot import). A failure to read the sync
// state is logged and also treated as 0 (the caller cannot distinguish it
// from "no boundary recorded" by return value alone), but the log lets an
// operator tell a transient storage problem apart from a genuinely
// unrecoverable UTxO when StrictUtxoValidation turns the latter into an
// ingest error.
//
// This fail-open behavior is intentional for that caller (a best-effort
// recovery heuristic), but wrong for a caller enforcing a safety check —
// see MithrilTrustBoundarySlotStrict, used by database/lifecycle.Truncate,
// where treating a failed read as "no boundary recorded" would silently
// let a truncate proceed past a boundary that could not actually be
// verified, rather than merely under-informing a heuristic.
func (d *Database) MithrilTrustBoundarySlot(txn *Txn) uint64 {
	// Deliberately not MithrilTrustBoundarySlotStrict: consumed-input recovery
	// needs only a best-effort boundary when a producer is missing. The strict
	// variant pays an extra sync_state enumeration on the empty-value path,
	// which is common for a genesis-synced node with no boundary row.
	// This caller discards every failure as 0 regardless, so the distinction
	// that enumeration buys is worth nothing to it.
	slot, err := d.mithrilTrustBoundarySlot(txn)
	if err != nil {
		d.logger.Warn(
			"failed to read Mithril trust boundary from sync state; "+
				"treating consumed-utxo recovery failures as past the boundary",
			"error", err,
		)
		return 0
	}
	return slot
}

// ImportedLedgerStateBoundarySlot returns the boundary of ledger state loaded
// without replaying the blocks below it. The stored name says Mithril because
// released databases hold it under that name; the boundary applies to every
// ledger-state loader.
func (d *Database) ImportedLedgerStateBoundarySlot(txn *Txn) uint64 {
	return d.MithrilTrustBoundarySlot(txn)
}

// MithrilTrustBoundarySlotStrict is MithrilTrustBoundarySlot, but returns
// the underlying read error instead of swallowing it as "no boundary
// recorded" — for a caller that must fail closed (refuse the operation)
// rather than fail open when the boundary can't be verified. A malformed
// stored value is also propagated as an error here (unlike
// MithrilTrustBoundarySlot, which still treats it as absent): a corrupted
// persisted boundary must not be indistinguishable from "no snapshot was
// ever imported" for a caller enforcing a safety check, or the check is
// defeated exactly when it matters most.
//
// That includes a recorded empty value: "no snapshot was ever imported" and
// "a boundary is recorded and holds nothing" are different answers, and only
// the second is malformed. The ledger's database asks the block store whether
// the value exists; an IndexerDB, whose GetSyncState reports an absent key as
// the empty string, asks its sync_state keyspace, on that path only.
func (d *Database) MithrilTrustBoundarySlotStrict(txn *Txn) (uint64, error) {
	if !d.isIndexer() {
		val, recorded, err := d.LookupChainState(ImportedLedgerStateSlotKey)
		if err != nil {
			return 0, fmt.Errorf("read Mithril trust boundary: %w", err)
		}
		if !recorded {
			return 0, nil
		}
		if val == "" {
			return 0, errors.New(
				"parse Mithril trust boundary: empty value",
			)
		}
		return parseMithrilTrustBoundary(val)
	}
	val, err := d.GetSyncState(mithrilLedgerSlotSyncKey, txn)
	if err != nil {
		return 0, fmt.Errorf("read Mithril trust boundary: %w", err)
	}
	if val == "" {
		recorded, err := d.mithrilTrustBoundaryRecorded(txn)
		if err != nil {
			return 0, err
		}
		if recorded {
			return 0, errors.New(
				"parse Mithril trust boundary: empty value",
			)
		}
		return 0, nil
	}
	return parseMithrilTrustBoundary(val)
}

// ImportedLedgerStateBoundarySlotStrict is the fail-closed form of
// ImportedLedgerStateBoundarySlot.
func (d *Database) ImportedLedgerStateBoundarySlotStrict(
	txn *Txn,
) (uint64, error) {
	return d.MithrilTrustBoundarySlotStrict(txn)
}

// SetImportedLedgerStateBoundary records the point at which a ledger state was
// loaded without replaying earlier blocks. All ledger-state loaders use this
// boundary. The ledger's database keeps it with the blocks it describes; txn
// carries the write when it holds a blob handle.
func (d *Database) SetImportedLedgerStateBoundary(
	point ocommon.Point,
	txn *Txn,
) error {
	if !d.isIndexer() {
		return d.setImportedLedgerStateBoundary(point, txn)
	}
	if err := d.SetSyncState(
		mithrilLedgerSlotSyncKey,
		strconv.FormatUint(point.Slot, 10),
		txn,
	); err != nil {
		return fmt.Errorf("record imported ledger-state slot: %w", err)
	}
	if len(point.Hash) == 0 {
		if err := d.DeleteSyncState(ImportedLedgerStateHashKey, txn); err != nil {
			return fmt.Errorf("clear imported ledger-state hash: %w", err)
		}
		return nil
	}
	if err := d.SetSyncState(
		ImportedLedgerStateHashKey,
		hex.EncodeToString(point.Hash),
		txn,
	); err != nil {
		return fmt.Errorf("record imported ledger-state hash: %w", err)
	}
	return nil
}

// mithrilTrustBoundarySlot is MithrilTrustBoundarySlotStrict without the
// absent-versus-empty distinction, for the fail-open accessor that discards
// it anyway. An absent key and a key recorded with an empty value both come
// back as 0 with no error.
func (d *Database) mithrilTrustBoundarySlot(txn *Txn) (uint64, error) {
	if !d.isIndexer() {
		val, err := d.GetChainState(ImportedLedgerStateSlotKey, nil)
		if err != nil {
			return 0, fmt.Errorf("read Mithril trust boundary: %w", err)
		}
		if val == "" {
			return 0, nil
		}
		return parseMithrilTrustBoundary(val)
	}
	val, err := d.GetSyncState(mithrilLedgerSlotSyncKey, txn)
	if err != nil {
		return 0, fmt.Errorf("read Mithril trust boundary: %w", err)
	}
	if val == "" {
		return 0, nil
	}
	return parseMithrilTrustBoundary(val)
}

func parseMithrilTrustBoundary(val string) (uint64, error) {
	slot, err := strconv.ParseUint(val, 10, 64)
	if err != nil {
		return 0, fmt.Errorf(
			"parse Mithril trust boundary %q: %w",
			val,
			err,
		)
	}
	return slot, nil
}

// mithrilTrustBoundaryRecorded reports whether a mithril_ledger_slot
// sync_state row exists, which GetSyncState's empty-string return cannot
// express on its own (the metadata store maps the driver's no-rows error to
// ""). ListSyncStateKeysByPrefix enumerates the small sync_state keyspace and
// matches the byte prefix in Go, so the exact key is checked here rather than
// trusting the prefix match alone.
func (d *Database) mithrilTrustBoundaryRecorded(txn *Txn) (bool, error) {
	keys, err := d.ListSyncStateKeysByPrefix(mithrilLedgerSlotSyncKey, txn)
	if err != nil {
		return false, fmt.Errorf(
			"read Mithril trust boundary: %w",
			err,
		)
	}
	return slices.Contains(keys, mithrilLedgerSlotSyncKey), nil
}

func ledgerHashBytes(hash lcommon.Blake2b256) []byte {
	return hash[:]
}

func ledgerHashPrefix(hash lcommon.Blake2b256) []byte {
	return hash[:8]
}

func ledgerInputIDBytes(input lcommon.TransactionInput) []byte {
	id := input.Id()
	return id[:]
}

// consumedInputKey is a comparable, allocation-free dedup key for a
// transaction input's hash+index. ensureTransactionConsumedUtxos uses it to
// skip repeated processing of an input a
// transaction's Consumed() set lists more than once. Both fields are plain
// value types (a fixed-size byte array and a uint32), so using this struct
// as a map key never allocates, unlike the fmt.Sprintf-formatted hex string
// this replaced on the block-application hot path.
type consumedInputKey struct {
	id    lcommon.Blake2b256
	index uint32
}

func newConsumedInputKey(input lcommon.TransactionInput) consumedInputKey {
	return consumedInputKey{id: input.Id(), index: input.Index()}
}

func bytePrefix(data []byte) []byte {
	const count = 8
	if len(data) < count {
		return data
	}
	return data[:count]
}

func (d *Database) SetTransaction(
	ctx context.Context,
	tx lcommon.Transaction,
	point ocommon.Point,
	idx uint32,
	updateEpoch uint64,
	pparamUpdates map[lcommon.Blake2b224]lcommon.ProtocolParameterUpdate,
	certDeposits map[int]uint64,
	offsets *BlockIngestionResult,
	txn *Txn,
	protocolMajor uint64,
) error {
	return d.SetTransactionWithOpts(
		ctx,
		tx,
		point,
		idx,
		updateEpoch,
		pparamUpdates,
		certDeposits,
		offsets,
		txn,
		BatchedTxIngestOpts{ProtocolMajor: protocolMajor},
	)
}

// SetTransactionWithOpts is SetTransaction with control over UTxO ingest
// behavior via opts. Certified Leios endorser-block closure application
// passes SkipConsumedInputRecovery after validating the complete ordered
// closure, so a transaction's effects are applied without the consumed-utxo
// recovery/repair pass: produced
// outputs and input spends are written, but a consumed input that is absent from
// the store is left as a no-op instead of triggering blob recovery. This matches
// the reference ledger's endorser-closure apply, which folds the closure's
// transactions onto the ledger state without storage recovery.
func (d *Database) SetTransactionWithOpts(
	ctx context.Context,
	tx lcommon.Transaction,
	point ocommon.Point,
	idx uint32,
	updateEpoch uint64,
	pparamUpdates map[lcommon.Blake2b224]lcommon.ProtocolParameterUpdate,
	certDeposits map[int]uint64,
	offsets *BlockIngestionResult,
	txn *Txn,
	opts BatchedTxIngestOpts,
) error {
	owned := false
	if txn == nil {
		txn = d.Transaction(ctx, true)
		owned = true
		defer txn.Rollback() //nolint:errcheck
	}

	blob := txn.BlobStore()
	if blob == nil {
		return types.ErrBlobStoreUnavailable
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return types.ErrNilTxn
	}

	// Store transaction CBOR offset - offsets MUST be available
	txHash := tx.Hash()
	txHashBytes := ledgerHashBytes(txHash)
	var txHashArray [32]byte
	copy(txHashArray[:], txHashBytes)

	if offsets == nil {
		return fmt.Errorf(
			"missing offsets for transaction %s at slot %d: offsets must be computed",
			hex.EncodeToString(ledgerHashPrefix(txHash)),
			point.Slot,
		)
	}
	txOffset, ok := offsets.TxOffsets[txHashArray]
	if !ok {
		return fmt.Errorf(
			"missing TX offset for %s at slot %d: offset must be computed by block indexer",
			hex.EncodeToString(ledgerHashPrefix(txHash)),
			point.Slot,
		)
	}
	// Store offset reference
	offsetData := EncodeTxOffset(&txOffset)
	inRow := entriesRideWithRows(blob)
	if !opts.OffsetsPersisted && !inRow {
		if err := blob.SetTx(blobTxn, txHashBytes, offsetData); err != nil {
			return fmt.Errorf("set tx offset: %w", err)
		}
	}

	// Store all produced UTxOs - tx.Produced() returns correct indices for both
	// valid transactions (regular outputs at indices 0, 1, ...) and invalid
	// transactions (collateral return at index len(Outputs()))
	// UTxO offsets MUST be available - no fallback to full CBOR storage
	produced := tx.Produced()
	// Producing no UTxOs is a legal shape: a valid transaction can spend its
	// whole input on deposits plus the fee and return no change,
	// and an invalid transaction without a collateral return produces nothing
	// either. Produced() is Outputs() for a valid transaction and the
	// collateral return for an invalid one, so an empty set means outputs were
	// dropped before storage only when the matching declaration is non-empty.
	// Each branch reports its own declaration: the two are different fields, so
	// one shared message would name the wrong one for half the warnings.
	if len(produced) == 0 {
		// Each accessor is read once into a local: every era's Outputs()
		// allocates a fresh slice per call, and reading CollateralReturn()
		// once closes the gap between the nil test and the dereference.
		outputs := tx.Outputs()
		collateralReturn := tx.CollateralReturn()
		txHashHex := hex.EncodeToString(ledgerHashPrefix(txHash))
		switch {
		case tx.IsValid() && len(outputs) > 0:
			d.logger.Warn(
				"valid transaction produced no UTxOs despite declaring outputs",
				"txHash", txHashHex,
				"outputs", len(outputs),
				"slot", point.Slot,
			)
		case !tx.IsValid() && collateralReturn != nil:
			d.logger.Warn(
				"invalid transaction produced no UTxOs despite "+
					"declaring a collateral return",
				"txHash", txHashHex,
				"collateralReturnLovelace", collateralReturn.Amount().String(),
				"slot", point.Slot,
			)
		}
	}
	for _, utxo := range produced {
		txId := ledgerInputIDBytes(utxo.Id)
		outputIdx := utxo.Id.Index()
		var utxoTxHashArray [32]byte
		copy(utxoTxHashArray[:], txId)

		ref := UtxoRef{
			TxId:      utxoTxHashArray,
			OutputIdx: outputIdx,
		}
		offset, ok := offsets.UtxoOffsets[ref]
		if !ok {
			return fmt.Errorf(
				"missing UTxO offset for %s#%d at slot %d: offset must be computed by block indexer",
				hex.EncodeToString(bytePrefix(txId)),
				outputIdx,
				point.Slot,
			)
		}
		// Store offset reference. The live UTxO set holds output bytes
		// itself.
		if opts.OffsetsPersisted || d.liveUtxo || inRow {
			continue
		}
		offsetData := EncodeUtxoOffset(&offset)
		if err := blob.SetUtxo(blobTxn, txId, outputIdx, offsetData); err != nil {
			return fmt.Errorf(
				"set utxo offset %x#%d: %w",
				bytePrefix(txId),
				outputIdx,
				err,
			)
		}
	}

	// The ledger's database keeps no metadata store: the live UTxO set and the
	// LedgerDB hold the transaction's effects.
	if txn.Metadata() == nil {
		if owned {
			return txn.Commit()
		}
		return nil
	}
	if err := d.ensureTransactionConsumedUtxos(tx, point, txn, nil, opts); err != nil {
		return err
	}
	// On the Leios endorser-block closure path (SkipConsumedInputRecovery), a
	// consumed input already spent by a different certified endorser-block
	// transaction is a no-op, matching the reference ledger's applyLeiosClosure,
	// rather than wedging the pipeline with ErrUtxoConflict on a
	// legitimate cross-EB double-consume. Ranking-block application keeps the
	// hard conflict check.
	bindPayloadLocator(txn.Metadata(), offsets)
	bindCborOffsets(blob, txn.Metadata(), offsets)
	setTxErr := error(nil)
	if opts.LedgerContextSlot != nil {
		if !opts.SkipConsumedInputRecovery {
			return errors.New("ledger context requires a prototype closure")
		}
		setTxErr = d.transactionStore().SetTransactionLeiosClosureInContext(
			tx, point, idx, certDeposits,
			opts.SkipWithdrawalWitnessWrite, *opts.LedgerContextSlot,
			txn.Metadata(), opts.ProtocolMajor,
		)
	} else if opts.SkipConsumedInputRecovery {
		setTxErr = d.transactionStore().SetTransactionLeiosClosure(
			tx, point, idx, certDeposits,
			opts.SkipWithdrawalWitnessWrite, txn.Metadata(),
			opts.ProtocolMajor,
		)
	} else {
		setTxErr = d.transactionStore().SetTransaction(
			tx, point, idx, certDeposits,
			opts.SkipWithdrawalWitnessWrite, txn.Metadata(),
			opts.ProtocolMajor)
	}
	if setTxErr != nil {
		return fmt.Errorf(
			"set transaction metadata for tx %s (block idx %d, slot %d): %w",
			tx.Hash(), idx, point.Slot, setTxErr,
		)
	}

	if len(pparamUpdates) > 0 && tx.IsValid() && !d.pparamsFromSource() {
		for genesisHash, update := range pparamUpdates {
			if err := d.SetPParamUpdate(genesisHash.Bytes(), update.Cbor(), point.Slot, updateEpoch, txn); err != nil {
				return fmt.Errorf("set pparam update: %w", err)
			}
		}
	}

	if owned {
		if err := txn.Commit(); err != nil {
			return err
		}
	}

	return nil
}

// bindPayloadLocator tells the metadata transaction which block the next
// transaction it writes was decoded from, so the payload columns record
// offsets into that block.
func bindPayloadLocator(metadataTxn types.Txn, offsets *BlockIngestionResult) {
	if setter, ok := metadataTxn.(types.PayloadLocatorSetter); ok &&
		offsets != nil {
		setter.SetPayloadLocator(offsets.Payloads)
	}
}

// SetTransactionMetadataOnly records transaction metadata, certificates, and
// other non-UTxO metadata without writing blob offsets, produced outputs, spent
// inputs, collateral, reference inputs, reward withdrawals, or pparam updates.
//
// This is a general primitive for recording a transaction's certificate and
// governance data without applying its UTxO effects. It is no longer on the
// Leios endorser-block apply path, which applies certified endorser
// transactions with their full effects (see ledger/leios_apply.go and
// SetTransactionWithOpts), matching the reference ledger.
func (d *Database) SetTransactionMetadataOnly(
	ctx context.Context,
	tx lcommon.Transaction,
	point ocommon.Point,
	idx uint32,
	certDeposits map[int]uint64,
	txn *Txn,
	protocolMajor uint64,
) error {
	owned := false
	if txn == nil {
		txn = d.Transaction(ctx, true)
		owned = true
		defer txn.Rollback() //nolint:errcheck
	}
	metadataTxn := txn.Metadata()
	if metadataTxn == nil {
		return types.ErrNilTxn
	}
	if err := d.requireStore("SetTransactionMetadataOnly"); err != nil {
		return err
	}
	if err := d.transactionStore().SetTransaction(
		metadataOnlyTransaction{Transaction: tx},
		point,
		idx,
		certDeposits,
		// skipWithdrawalWitness: value is moot since
		// metadataOnlyTransaction.Withdrawals() is always empty, so the loop
		// it would gate never runs either way. false (rather than true) for
		// readability: it reads as the honest "do it normally" default
		// instead of implying real gate logic applies here.
		false,
		metadataTxn,
		protocolMajor); err != nil {
		return fmt.Errorf(
			"set transaction metadata only for tx %s (block idx %d, slot %d): %w",
			tx.Hash(),
			idx,
			point.Slot,
			err,
		)
	}
	if owned {
		if err := txn.Commit(); err != nil {
			return err
		}
	}
	return nil
}

// SetGapBlockTransaction stores a transaction from a mithril gap block.
// It records the transaction's blob offset for CBOR resolution and creates
// the transaction and certificate metadata records. It writes no UTxO rows
// or stake changes: the LedgerDB UTxO set is already at or past the block.
func (d *Database) SetGapBlockTransaction(
	ctx context.Context,
	tx lcommon.Transaction,
	point ocommon.Point,
	idx uint32,
	certDeposits map[int]uint64,
	offsets *BlockIngestionResult,
	txn *Txn,
	protocolMajor uint64,
) error {
	owned := false
	if txn == nil {
		txn = d.Transaction(ctx, true)
		owned = true
		defer txn.Rollback() //nolint:errcheck
	}

	blob := txn.BlobStore()
	if blob == nil {
		return types.ErrBlobStoreUnavailable
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return types.ErrNilTxn
	}

	txHash := tx.Hash()
	txHashBytes := ledgerHashBytes(txHash)
	var txHashArray [32]byte
	copy(txHashArray[:], txHashBytes)

	if offsets == nil {
		return fmt.Errorf(
			"missing offsets for gap block transaction %s at slot %d",
			hex.EncodeToString(ledgerHashPrefix(txHash)),
			point.Slot,
		)
	}
	txOffset, ok := offsets.TxOffsets[txHashArray]
	if !ok {
		return fmt.Errorf(
			"missing TX offset for gap block %s at slot %d",
			hex.EncodeToString(ledgerHashPrefix(txHash)),
			point.Slot,
		)
	}
	if !entriesRideWithRows(blob) {
		if err := blob.SetTx(
			blobTxn, txHashBytes, EncodeTxOffset(&txOffset),
		); err != nil {
			return fmt.Errorf("set gap block tx offset: %w", err)
		}
	}
	// The produced outputs live in the LedgerDB UTxO set, so only their
	// offsets' presence is checked here.
	for _, utxo := range tx.Produced() {
		txId := ledgerInputIDBytes(utxo.Id)
		outputIdx := utxo.Id.Index()
		var utxoTxHashArray [32]byte
		copy(utxoTxHashArray[:], txId)
		ref := UtxoRef{
			TxId:      utxoTxHashArray,
			OutputIdx: outputIdx,
		}
		if _, ok := offsets.UtxoOffsets[ref]; !ok {
			return fmt.Errorf(
				"missing UTxO offset for gap block %s#%d at slot %d",
				hex.EncodeToString(bytePrefix(txId)),
				outputIdx,
				point.Slot,
			)
		}
	}

	if err := d.requireStore("SetGapBlockTransaction"); err != nil {
		return err
	}
	bindCborOffsets(blob, txn.Metadata(), offsets)
	if err := d.transactionStore().SetGapBlockTransaction(
		tx, point, idx, certDeposits, txn.Metadata(), protocolMajor,
	); err != nil {
		return fmt.Errorf(
			"set gap block transaction metadata: %w", err,
		)
	}
	if owned {
		return txn.Commit()
	}
	return nil
}

func (d *Database) consumedUtxoSpendState(
	txID []byte,
	index uint32,
	txn *Txn,
) (*models.UtxoSpendState, error) {
	store := d.utxoStore()
	if reader, ok := store.(metadata.UtxoSpendStateReader); ok {
		return reader.GetUtxoSpendState(txID, index, txn.Metadata())
	}
	utxo, err := store.GetUtxoIncludingSpent(txID, index, txn.Metadata())
	if err != nil || utxo == nil {
		return nil, err
	}
	return &models.UtxoSpendState{
		DeletedSlot:   utxo.DeletedSlot,
		SpentAtTxHash: utxo.SpentAtTxHash,
	}, nil
}

func (d *Database) ensureTransactionConsumedUtxos(
	tx lcommon.Transaction,
	point ocommon.Point,
	txn *Txn,
	acc BatchAccumulator,
	opts BatchedTxIngestOpts,
) error {
	consumed := tx.Consumed()
	if len(consumed) == 0 || d.liveUtxo {
		return nil
	}

	// During Mithril historical backfill or a trusted immutable replay, blocks
	// are applied in slot order against a store containing the earlier
	// producers. Consumed inputs are therefore already represented in the
	// metadata store, so per-input blob recovery is redundant.
	if opts.SkipConsumedInputRecovery || opts.TrustedImmutableReplay {
		// Return early: skip GetUtxoIncludingSpent, SetUtxoDeletedAtSlot,
		// recoverConsumedUtxo, and ImportUtxos. The in-flight producer
		// optimization is moot when the recovery path is disabled.
		return nil
	}

	inFlight, _ := acc.(inFlightProducerLookup)
	spenderTxHash := ledgerHashBytes(tx.Hash())
	recoveredUtxos := make([]models.Utxo, 0, len(consumed))
	seen := make(map[consumedInputKey]struct{}, len(consumed))
	var mithrilBoundarySlot uint64
	var boundaryRead bool
	for _, input := range consumed {
		inputTxId := ledgerInputIDBytes(input)
		inputKey := newConsumedInputKey(input)
		if _, ok := seen[inputKey]; ok {
			continue
		}
		seen[inputKey] = struct{}{}
		existingUtxo, err := d.consumedUtxoSpendState(
			inputTxId, input.Index(), txn,
		)
		if err != nil {
			return fmt.Errorf(
				"check transaction input utxo %s: %w",
				input.String(),
				err,
			)
		}
		if existingUtxo != nil {
			// Backfill the spender link on a same-slot row that was
			// marked deleted by an earlier code path (e.g., a previous
			// partial run) without recording the consumer tx hash.
			// Without this, metadata.SetTransaction's batch consume
			// would fail with ErrUtxoConflict and rollback cleanup
			// could not restore the row.
			if existingUtxo.SpentAtTxHash == nil &&
				existingUtxo.DeletedSlot == point.Slot {
				if err := d.utxoStore().SetUtxoDeletedAtSlot(
					input,
					point.Slot,
					spenderTxHash,
					txn.Metadata(),
				); err != nil &&
					!errors.Is(err, types.ErrUtxoNotFound) &&
					!errors.Is(err, types.ErrUtxoConflict) {
					return fmt.Errorf(
						"backfill spender for input utxo %s at slot %d: %w",
						input.String(),
						point.Slot,
						err,
					)
				}
			}
			continue
		}
		// The row is absent from the store. If it was produced earlier in
		// this same batch it has not been flushed yet: FlushBatch creates the
		// producer row before applying spends, and SetTransactionBatched
		// records the spend independently, so skip the expensive blob
		// recovery rather than reconstructing a row the flush will write.
		// This check is deliberately after the existing-row repair above so a
		// partially-written row from a resumed backfill (DeletedSlot ==
		// point.Slot, SpentAtTxHash == nil) still gets its spender link
		// backfilled — the batched spend only spends outputs with no spend
		// row and would not fix it later.
		if inFlight != nil &&
			inFlight.HasInFlightProducer(inputTxId, input.Index()) {
			continue
		}
		// The boundary is relevant only when a producer is actually missing.
		// Keep it local to this transaction's recovery, never a cross-txn memo.
		if !boundaryRead {
			mithrilBoundarySlot = d.ImportedLedgerStateBoundarySlot(txn)
			boundaryRead = true
		}
		// For a validated block past the Mithril trust boundary, recover a
		// missing producer only when its block is still on the applied primary
		// chain. Core-mode cleanup can remove a spent row before a
		// rollback needs to restore it, even though the producer itself remains
		// canonical. The primary-chain check preserves the
		// input-conservation guard: an abandoned-fork producer is still refused.
		recoveredUtxo, err := d.recoverConsumedUtxo(
			input,
			txn,
			d.config.StrictUtxoValidation && point.Slot > mithrilBoundarySlot,
		)
		if err != nil {
			// Past the Mithril trust boundary the node should have complete
			// producer history for every input it is asked to spend, so an
			// unrecoverable UTxO there indicates real corruption or a bug
			// rather than an expected gap. Below the boundary (or when none
			// is recorded and we did not sync from genesis) the UTxO may
			// legitimately predate the data we imported.
			if d.config.StrictUtxoValidation &&
				point.Slot > mithrilBoundarySlot {
				return fmt.Errorf(
					"consumed utxo %s not found at slot %d and could not be recovered: %w",
					input.String(),
					point.Slot,
					err,
				)
			}
			d.logger.Debug(
				"skipping unrecoverable transaction input utxo repair",
				"input",
				input.String(),
				"error",
				err,
			)
			continue
		}
		recoveredUtxos = append(recoveredUtxos, *recoveredUtxo)
	}
	if len(recoveredUtxos) == 0 {
		return nil
	}
	if err := d.utxoStore().ImportUtxos(
		recoveredUtxos,
		txn.Metadata(),
	); err != nil {
		return fmt.Errorf(
			"import recovered transaction input utxos: %w",
			err,
		)
	}
	return nil
}

// recoveredProducerOnPrimaryChain reports whether the block that produced a
// blob-recovered UTxO is the block currently indexed on the applied primary
// chain at that height. The append-only blob store retains blocks from
// abandoned forks, so a producer found in the blob is not necessarily on the
// applied chain. Mirrors LedgerState.primaryChainContainsPoint at the database
// layer: BlockByIndex reveals which block is canonical at the producer's
// height, and a hash mismatch means the producer was abandoned.
//
// The producer's block ID is supplied by the caller rather than resolved here.
// Every recovery path has already loaded the producer -- from the blob's block
// metadata in the offset case, or as a *models.Block in the others -- so
// looking it up again by point would download the same full block CBOR from
// cold cloud storage a second time, once per recovered input, on exactly the
// Mithril catch-up path this check runs on.
func (d *Database) recoveredProducerOnPrimaryChain(
	txn *Txn,
	producerID uint64,
	hash []byte,
) (bool, error) {
	indexed, err := d.BlockByIndex(producerID, txn)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return false, nil
		}
		return false, err
	}
	return bytes.Equal(indexed.Hash, hash), nil
}

// refuseOffPrimaryChainProducer returns a wrapped ErrUtxoNotFound when the
// producer block of a blob-recovered consumed input is not on the applied
// primary chain. Recovering such a producer would splice in a UTxO the applied
// chain never produced (a cross-fork input-conservation violation).
// It is enforced for validated blocks past the Mithril trust boundary, where
// the producer must be a live, applied, on-chain UTxO, so an abandoned-fork
// producer is never legitimate. Below the boundary and on the Mithril
// gap-closure path the check is not applied, because imported history need not
// carry a block-index entry for the producer.
func (d *Database) refuseOffPrimaryChainProducer(
	txn *Txn,
	producerID uint64,
	slot uint64,
	hash []byte,
	input lcommon.TransactionInput,
) error {
	onChain, err := d.recoveredProducerOnPrimaryChain(txn, producerID, hash)
	if err != nil {
		return fmt.Errorf(
			"check producer primary-chain membership for %s: %w",
			input.String(),
			err,
		)
	}
	if !onChain {
		return fmt.Errorf(
			"producer block %x at slot %d for consumed utxo %s is not on the "+
				"applied primary chain: refusing abandoned-fork blob recovery "+
				"that would persist an input-conservation violation "+
				"(issue #3005): %w",
			hash,
			slot,
			input.String(),
			ErrUtxoNotFound,
		)
	}
	return nil
}

// refuseOffPrimaryChainClosure applies the primary-chain check to a UTxO
// recovered from an endorser block's closure. A closure is not a chain block
// and has no block index, so its producer is the ranking block that certifies
// it: the producing transaction's metadata row is recorded under that block,
// and rollback deletes the row with the block's application. A row that is
// absent, or whose ranking block is not the block indexed at its height, means
// the closure belongs to an abandoned fork.
func (d *Database) refuseOffPrimaryChainClosure(
	txn *Txn,
	input lcommon.TransactionInput,
) error {
	producerTx, found, err := d.appliedTransaction(
		txn,
		ledgerInputIDBytes(input),
	)
	if err != nil {
		return fmt.Errorf(
			"lookup certifying block of closure for %s: %w",
			input.String(),
			err,
		)
	}
	if !found || len(producerTx.BlockHash) == 0 {
		return ErrUtxoNotFound
	}
	block, err := BlockByPointTxn(
		txn,
		ocommon.NewPoint(producerTx.Slot, producerTx.BlockHash),
	)
	if errors.Is(err, models.ErrBlockNotFound) ||
		errors.Is(err, types.ErrBlobKeyNotFound) {
		return ErrUtxoNotFound
	}
	if err != nil {
		return fmt.Errorf(
			"load certifying block of closure for %s: %w",
			input.String(),
			err,
		)
	}
	return d.refuseOffPrimaryChainProducer(
		txn, block.ID, block.Slot, block.Hash, input,
	)
}

func (d *Database) recoverConsumedUtxo(
	input lcommon.TransactionInput,
	txn *Txn,
	enforcePrimaryChain bool,
) (*models.Utxo, error) {
	blob := txn.BlobStore()
	if blob == nil {
		return nil, types.ErrBlobStoreUnavailable
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return nil, types.ErrNilTxn
	}
	offsetTxn, releaseRead := txn.utxoBlobHandle(
		ledgerInputIDBytes(input),
		input.Index(),
	)
	defer releaseRead()
	utxoData, err := blob.GetUtxo(
		offsetTxn,
		ledgerInputIDBytes(input),
		input.Index(),
	)
	if err != nil && !errors.Is(err, types.ErrBlobKeyNotFound) {
		return nil, fmt.Errorf("lookup blob data: %w", err)
	}
	addedSlot := uint64(0)
	outputCbor := utxoData
	fromClosure := false
	switch {
	case err == nil && IsUtxoOffsetStorage(utxoData):
		offset, err := DecodeUtxoOffset(utxoData)
		if err != nil {
			return nil, fmt.Errorf("decode utxo offset: %w", err)
		}
		blockCbor, producerMeta, err := blob.GetBlock(
			blobTxn,
			offset.BlockSlot,
			offset.BlockHash[:],
		)
		if errors.Is(err, types.ErrBlobKeyNotFound) {
			// An endorser block's closure lives in the LeiosDB and has no
			// block metadata.
			if closure, closureErr := d.leiosClosure(
				offset.BlockSlot, offset.BlockHash[:],
			); closureErr == nil {
				blockCbor, producerMeta, err = closure, types.BlockMetadata{}, nil
				fromClosure = true
			}
		}
		if err != nil {
			return nil, fmt.Errorf("load producer block: %w", err)
		}
		end := uint64(offset.ByteOffset) + uint64(offset.ByteLength)
		if end > uint64(len(blockCbor)) {
			return nil, fmt.Errorf(
				"utxo offset out of bounds: offset=%d, length=%d, block_size=%d",
				offset.ByteOffset,
				offset.ByteLength,
				len(blockCbor),
			)
		}
		outputCbor = blockCbor[offset.ByteOffset:end]
		addedSlot = offset.BlockSlot
		if enforcePrimaryChain && fromClosure {
			if err := d.refuseOffPrimaryChainClosure(txn, input); err != nil {
				return nil, err
			}
		} else if enforcePrimaryChain {
			if err := d.refuseOffPrimaryChainProducer(
				txn,
				producerMeta.ID,
				offset.BlockSlot,
				offset.BlockHash[:],
				input,
			); err != nil {
				return nil, err
			}
		}
	case err == nil:
		// Legacy format: raw output CBOR is already present in utxoData.
		// Resolve the producer slot so addedSlot reflects when the UTxO
		// was actually created; otherwise recovered legacy rows would look
		// like genesis entries (added_slot = 0) and be invisible to
		// slot-bounded queries and rollback cleanup. We only need the slot
		// here, so the metadata-driven slot lookup avoids a full block
		// fetch.
		slot, found, slotErr := utxoRecoverySlotForTx(
			txn.DB(),
			txn,
			ledgerInputIDBytes(input),
		)
		if slotErr != nil {
			return nil, fmt.Errorf(
				"lookup producer slot for legacy utxo recovery: %w",
				slotErr,
			)
		}
		if !found {
			return nil, ErrUtxoNotFound
		}
		addedSlot = slot
		if enforcePrimaryChain {
			// The legacy metadata slot lookup yields neither the producer
			// block hash nor its ID, so resolve the producer block to check
			// primary-chain membership. Legacy raw-CBOR blob entries do not
			// occur past the Mithril boundary in practice, so this extra
			// lookup is exceptional.
			prodBlock, bErr := utxoRecoveryBlockForTx(
				txn.DB(), txn, ledgerInputIDBytes(input),
			)
			if bErr != nil {
				return nil, fmt.Errorf(
					"resolve producer block for primary-chain check: %w", bErr,
				)
			}
			if prodBlock == nil {
				return nil, ErrUtxoNotFound
			}
			if err := d.refuseOffPrimaryChainProducer(
				txn, prodBlock.ID, prodBlock.Slot, prodBlock.Hash, input,
			); err != nil {
				return nil, err
			}
		}
	default:
		block, err := utxoRecoveryBlockForTx(
			txn.DB(),
			txn,
			ledgerInputIDBytes(input),
		)
		if err != nil {
			return nil, fmt.Errorf("lookup producer block: %w", err)
		}
		if block == nil {
			return nil, ErrUtxoNotFound
		}
		decodedBlock, err := block.Decode()
		if err != nil {
			return nil, fmt.Errorf(
				"decode producer block for input recovery at slot %d: %w",
				block.Slot,
				err,
			)
		}
		outputCbor, err = utxoCborFromDecodedBlock(
			decodedBlock,
			ledgerInputIDBytes(input),
			input.Index(),
		)
		if err != nil {
			return nil, err
		}
		addedSlot = block.Slot
		if enforcePrimaryChain {
			if err := d.refuseOffPrimaryChainProducer(
				txn, block.ID, block.Slot, block.Hash, input,
			); err != nil {
				return nil, err
			}
		}
		indexer := NewBlockIndexer(block.Slot, block.Hash)
		offsets, indexErr := indexer.ComputeOffsets(block.Cbor, decodedBlock)
		if indexErr == nil {
			var txHashArray [32]byte
			copy(txHashArray[:], ledgerInputIDBytes(input))
			ref := UtxoRef{TxId: txHashArray, OutputIdx: input.Index()}
			if offset, ok := offsets.UtxoOffsets[ref]; ok {
				if repairErr := repairUtxoBlob(
					txn.DB(),
					txn,
					ledgerInputIDBytes(input),
					input.Index(),
					&offset,
				); repairErr != nil {
					d.logger.Debug(
						"failed to repair missing consumed input utxo blob",
						"input",
						input.String(),
						"error",
						repairErr,
					)
				}
			}
		}
	}
	output, err := gledger.NewTransactionOutputFromCbor(outputCbor)
	if err != nil {
		return nil, fmt.Errorf("decode transaction output: %w", err)
	}
	ret, err := models.UtxoLedgerToModel(
		lcommon.Utxo{
			Id:     input,
			Output: output,
		},
		addedSlot,
	)
	if err != nil {
		return nil, fmt.Errorf("convert recovered utxo: %w", err)
	}
	// Populate the producer transaction FK so that joins on
	// utxo.transaction_id and Preload("Outputs") from the producer
	// Transaction see this row after a rollback reanimates it. The
	// producer tx record may genuinely be absent (the very condition
	// that drove recovery in some branches); in that case we leave
	// the FK nil and the row stays unjoinable until backfilled by a
	// later path that has the producer.
	producerID, found, lookupErr := d.transactionStore().GetTransactionIDByHash(
		ledgerInputIDBytes(input),
		txn.Metadata(),
	)
	if lookupErr != nil {
		d.logger.Debug(
			"failed to resolve producer transaction id for recovered utxo",
			"input",
			input.String(),
			"error",
			lookupErr,
		)
	} else if found {
		ret.TransactionID = &producerID
	}
	return &ret, nil
}

// SetGenesisTransaction stores a genesis transaction with its UTxO outputs.
// Genesis transactions have no inputs, witnesses, or fees - just outputs.
// The offsets map contains pre-computed byte offsets into the synthetic genesis block.
func (d *Database) SetGenesisTransaction(
	ctx context.Context,
	txHash []byte,
	blockHash []byte,
	outputs []lcommon.Utxo,
	offsets map[UtxoRef]CborOffset,
	txn *Txn,
) error {
	owned := false
	if txn == nil {
		txn = d.Transaction(ctx, true)
		owned = true
		defer txn.Rollback() //nolint:errcheck
	}

	blob := txn.BlobStore()
	if blob == nil {
		return types.ErrBlobStoreUnavailable
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return types.ErrNilTxn
	}

	// Store UTxO CBOR in blob store using offset references
	var txHashArray [32]byte
	copy(txHashArray[:], txHash)

	utxoModels := make([]models.Utxo, len(outputs))
	for i, utxo := range outputs {
		txId := ledgerInputIDBytes(utxo.Id)
		outputIdx := utxo.Id.Index()

		ref := UtxoRef{
			TxId:      txHashArray,
			OutputIdx: outputIdx,
		}

		offset, ok := offsets[ref]
		if !ok {
			return fmt.Errorf(
				"missing offset for genesis utxo %x:%d",
				bytePrefix(txId),
				outputIdx,
			)
		}

		// The metadata store still needs the model of a live-set output: its
		// stake credential feeds reward_live_stake.
		inRow := entriesRideWithRows(blob)
		if !d.liveUtxo && !inRow {
			offsetData := EncodeUtxoOffset(&offset)
			if err := blob.SetUtxo(
				blobTxn, txId, outputIdx, offsetData,
			); err != nil {
				return fmt.Errorf(
					"set genesis utxo offset %x#%d: %w",
					bytePrefix(txId),
					outputIdx,
					err,
				)
			}
		}

		if txn.Metadata() == nil {
			continue
		}
		// Build model for metadata store
		model, err := models.UtxoLedgerToModel(utxo, 0)
		if err != nil {
			return fmt.Errorf(
				"convert genesis utxo %x:%d: %w",
				bytePrefix(txId),
				outputIdx,
				err,
			)
		}
		if inRow {
			model.CborOffset = EncodeUtxoOffset(&offset)
		}
		utxoModels[i] = model
	}

	// The ledger's database keeps no metadata store: the live UTxO set holds
	// the outputs and the transaction index.
	if txn.Metadata() == nil {
		if owned {
			return txn.Commit()
		}
		return nil
	}
	if err := d.transactionStore().SetGenesisTransaction(
		txHash,
		blockHash,
		utxoModels,
		txn.Metadata(),
	); err != nil {
		return fmt.Errorf(
			"SetGenesisTransaction failed for tx %x block %x: %w",
			bytePrefix(txHash),
			bytePrefix(blockHash),
			err,
		)
	}

	if owned {
		if err := txn.Commit(); err != nil {
			return fmt.Errorf("commit transaction: %w", err)
		}
	}

	return nil
}

// SetGenesisStaking stores genesis pool registrations and stake
// delegations. This is metadata-only (no blob operations needed).
func (d *Database) SetGenesisStaking(
	pools map[string]lcommon.PoolRegistrationCertificate,
	stakeDelegations map[string]string,
	keyDeposit uint64,
	blockHash []byte,
	txn *Txn,
) error {
	return d.SetGenesisStakingWithDeposits(
		pools,
		stakeDelegations,
		keyDeposit,
		0,
		blockHash,
		txn,
	)
}

// SetGenesisStakingWithDeposits stores genesis staking with the key and pool
// deposits that the reference ledger retains for later refunds.
func (d *Database) SetGenesisStakingWithDeposits(
	pools map[string]lcommon.PoolRegistrationCertificate,
	stakeDelegations map[string]string,
	keyDeposit uint64,
	poolDeposit uint64,
	blockHash []byte,
	txn *Txn,
) error {
	if err := d.requireStore("SetGenesisStakingWithDeposits"); err != nil {
		return err
	}
	if txn == nil {
		if err := d.metadata.SetGenesisStakingWithDeposits(
			pools,
			stakeDelegations,
			keyDeposit,
			poolDeposit,
			blockHash,
			nil,
		); err != nil {
			return fmt.Errorf("set genesis staking: %w", err)
		}
		return nil
	}
	if err := d.metadata.SetGenesisStakingWithDeposits(
		pools,
		stakeDelegations,
		keyDeposit,
		poolDeposit,
		blockHash,
		txn.Metadata(),
	); err != nil {
		return fmt.Errorf("set genesis staking: %w", err)
	}
	return nil
}

// SetGenesisGovernance stores initial DReps and delegations from the
// Conway genesis bootstrap section. This is metadata-only.
func (d *Database) SetGenesisGovernance(
	initialDReps conway.ConwayGenesisInitialDReps,
	delegs conway.ConwayGenesisDelegs,
	blockHash []byte,
	txn *Txn,
) error {
	if err := d.requireStore("SetGenesisGovernance"); err != nil {
		return err
	}
	if txn == nil {
		if err := d.metadata.SetGenesisGovernance(
			initialDReps,
			delegs,
			blockHash,
			nil,
		); err != nil {
			return fmt.Errorf("set genesis governance: %w", err)
		}
		return nil
	}
	if err := d.metadata.SetGenesisGovernance(
		initialDReps,
		delegs,
		blockHash,
		txn.Metadata(),
	); err != nil {
		return fmt.Errorf("set genesis governance: %w", err)
	}
	return nil
}

// appliedTransaction returns where the transaction with hash was applied on
// the chain, and false when it was not: from the LedgerDB's transaction
// index when it holds one, else from the metadata store's transaction row.
func (d *Database) appliedTransaction(
	txn *Txn,
	hash []byte,
) (types.TxLocation, bool, error) {
	if d.txIndex != nil {
		return d.txIndex.TxLocation(txn.Metadata(), hash)
	}
	row, err := d.metadata.GetTransactionByHash(hash, txn.Metadata())
	if err != nil || row == nil {
		return types.TxLocation{}, false, err
	}
	return types.TxLocation{
		BlockHash:  row.BlockHash,
		Slot:       row.Slot,
		BlockIndex: row.BlockIndex,
		Type:       uint8(row.Type), //nolint:gosec // era ids fit a byte
		Valid:      row.Valid,
	}, true, nil
}

func (d *Database) GetTransactionByHash(
	ctx context.Context,
	hash []byte,
	txn *Txn,
) (*models.Transaction, error) {
	if len(hash) == 0 {
		return nil, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetTransactionByHash"); err != nil {
		return nil, err
	}
	return d.transactionStore().GetTransactionByHash(hash, txn.Metadata())
}

// GetTransactionByHashWithAddresses is GetTransactionByHash with the on-chain
// address filled on every input, output, collateral and collateral-return
// UTxO. The store's utxo rows carry credential columns only, which cannot
// express Byron or pointer addresses, so the address comes from the API-mode
// utxo_address index, or from the output CBOR for a row the index lacks.
func (d *Database) GetTransactionByHashWithAddresses(
	ctx context.Context,
	hash []byte,
	txn *Txn,
) (*models.Transaction, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	tx, err := d.GetTransactionByHash(ctx, hash, txn)
	if err != nil || tx == nil {
		return tx, err
	}
	if err := d.fillTransactionAddresses(
		[]*models.Transaction{tx}, txn,
	); err != nil {
		return nil, err
	}
	return tx, nil
}

// GetTransactionsByBlockHashWithAddresses is GetTransactionsByBlockHash with
// the addresses filled as GetTransactionByHashWithAddresses does.
func (d *Database) GetTransactionsByBlockHashWithAddresses(
	ctx context.Context,
	blockHash []byte,
	txn *Txn,
) ([]models.Transaction, error) {
	if len(blockHash) == 0 {
		return nil, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	txs, err := d.GetTransactionsByBlockHash(ctx, blockHash, txn)
	if err != nil {
		return nil, err
	}
	ptrs := make([]*models.Transaction, len(txs))
	for i := range txs {
		ptrs[i] = &txs[i]
	}
	if err := d.fillTransactionAddresses(ptrs, txn); err != nil {
		return nil, err
	}
	return txs, nil
}

// fillTransactionAddresses sets Address on each UTxO of txs that lacks one.
// The utxo_address index keeps the address of spent outputs too, so a block
// is answered with one indexed read and without the output CBOR, which history
// expiry removes for spent outputs. A row the index lacks, as before the
// API-mode backfill finishes, is decoded from its CBOR; one whose CBOR cannot
// be resolved fails the read rather than reporting a reconstructed address.
func (d *Database) fillTransactionAddresses(
	txs []*models.Transaction,
	txn *Txn,
) error {
	var pending []*models.Utxo
	add := func(list []models.Utxo) {
		for i := range list {
			if len(list[i].Address) == 0 {
				pending = append(pending, &list[i])
			}
		}
	}
	for _, tx := range txs {
		add(tx.Inputs)
		add(tx.Outputs)
		add(tx.Collateral)
		if tx.CollateralReturn != nil {
			if len(tx.CollateralReturn.Address) == 0 {
				pending = append(pending, tx.CollateralReturn)
			}
		}
	}
	if len(pending) == 0 {
		return nil
	}
	if d.StorageMode() == types.StorageModeAPI {
		ids := make([]uint, 0, len(pending))
		for _, u := range pending {
			if u.ID != 0 {
				ids = append(ids, u.ID)
			}
		}
		addresses, err := d.utxoStore().GetUtxoAddresses(ids, txn.Metadata())
		if err != nil {
			return err
		}
		unresolved := pending[:0]
		for _, u := range pending {
			if address, ok := addresses[u.ID]; ok && len(address) > 0 {
				u.Address = address
				continue
			}
			unresolved = append(unresolved, u)
		}
		pending = unresolved
	}
	for _, u := range pending {
		if err := loadCbor(u, txn); err != nil {
			return fmt.Errorf(
				"load UTxO %x#%d address: %w", u.TxId, u.OutputIdx, err,
			)
		}
		output, err := u.Decode()
		u.Cbor = nil
		if err != nil {
			return fmt.Errorf(
				"decode UTxO %x#%d address: %w", u.TxId, u.OutputIdx, err,
			)
		}
		u.Address = []byte(output.Address().String())
	}
	return nil
}

// GetTransactionSlotByHash returns the slot of the applied transaction with
// hash. Identity-only transaction rows are not applied transactions.
func (d *Database) GetTransactionSlotByHash(
	ctx context.Context,
	hash []byte,
	txn *Txn,
) (uint64, bool, error) {
	if len(hash) == 0 {
		return 0, false, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	return d.transactionStore().GetTransactionSlotByHash(
		hash,
		txn.Metadata(),
	)
}

// GetTransactionMetadataByHash returns only the stored metadata blob for the
// transaction with the given hash, without loading any associations. Returns
// (nil, nil) when no such transaction exists or it carries no metadata.
func (d *Database) GetTransactionMetadataByHash(
	ctx context.Context,
	hash []byte,
	txn *Txn,
) ([]byte, error) {
	if len(hash) == 0 {
		return nil, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetTransactionMetadataByHash"); err != nil {
		return nil, err
	}
	return d.transactionStore().
		GetTransactionMetadataByHash(hash, txn.Metadata())
}

// GetTransactionsByHashes returns transactions for the provided hashes.
func (d *Database) GetTransactionsByHashes(
	ctx context.Context,
	hashes [][]byte,
	txn *Txn,
) ([]models.Transaction, error) {
	if len(hashes) == 0 {
		return nil, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetTransactionsByHashes"); err != nil {
		return nil, err
	}
	txs, err := d.transactionStore().GetTransactionsByHashes(
		hashes,
		txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf("get txs by hashes: %w", err)
	}
	return txs, nil
}

// GetTransactionBlockHashes maps each applied transaction hash, as a string of
// its raw bytes, to its block hash. It loads no transaction associations.
func (d *Database) GetTransactionBlockHashes(
	ctx context.Context,
	hashes [][]byte,
	txn *Txn,
) (map[string][]byte, error) {
	if len(hashes) == 0 {
		return map[string][]byte{}, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetTransactionBlockHashes"); err != nil {
		return nil, err
	}
	blockHashes, err := d.transactionStore().GetTransactionBlockHashes(
		hashes,
		txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf("get tx block hashes: %w", err)
	}
	return blockHashes, nil
}

// GetTransactionsByBlockHash returns all transactions for a given
// block hash, ordered by their position within the block.
func (d *Database) GetTransactionsByBlockHash(
	ctx context.Context,
	blockHash []byte,
	txn *Txn,
) ([]models.Transaction, error) {
	if len(blockHash) == 0 {
		return nil, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetTransactionsByBlockHash"); err != nil {
		return nil, err
	}
	txs, err := d.transactionStore().GetTransactionsByBlockHash(
		blockHash,
		txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get txs by block hash: %w", err,
		)
	}
	return txs, nil
}

// GetTransactionsByAddressWithOrder returns transactions
// involving a given address with explicit ordering, restricted to the
// inclusive (slot, block index) range [from, to]. A nil bound is open.
func (d *Database) GetTransactionsByAddressWithOrder(
	ctx context.Context,
	addr lcommon.Address,
	limit int,
	offset int,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn *Txn,
) ([]models.Transaction, error) {
	return d.getTransactionsByExactAddress(
		ctx,
		addr,
		limit,
		offset,
		order,
		from,
		to,
		txn,
	)
}

func addressTransactionKeys(
	addr lcommon.Address,
) ([]byte, uint8, []byte, error) {
	zeroHash := lcommon.NewBlake2b224(nil)
	var paymentKey []byte
	var credentialTag uint8
	var stakingKey []byte
	if models.HasPaymentCredential(addr) {
		paymentKey = addr.PaymentKeyHash().Bytes()
	}
	if skh := addr.StakeKeyHash(); skh != zeroHash {
		var ok bool
		credentialTag, ok = models.StakeCredentialTagFromAddress(addr)
		if !ok {
			return nil, 0, nil, errors.New(
				"derive stake credential tag from address",
			)
		}
		stakingKey = skh.Bytes()
	}
	return paymentKey, credentialTag, stakingKey, nil
}

func (d *Database) getTransactionsByExactAddress(
	ctx context.Context,
	addr lcommon.Address,
	limit int,
	offset int,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn *Txn,
) ([]models.Transaction, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	paymentKey, credentialTag, stakingKey, err := addressTransactionKeys(addr)
	if err != nil {
		return nil, err
	}
	indexed, err := d.ExactAddressIndexComplete(txn)
	if err != nil {
		return nil, err
	}
	if indexed {
		return d.transactionStore().GetTransactionsByExactAddress(
			[]byte(addr.String()),
			paymentKey,
			credentialTag,
			stakingKey,
			limit,
			offset,
			order,
			from,
			to,
			txn.Metadata(),
		)
	}
	// Without a complete utxo_address index, match each candidate's decoded
	// outputs instead. This hydrates every candidate up to the page.
	exactAddress, err := addr.Bytes()
	if err != nil {
		return nil, fmt.Errorf("encode exact transaction address: %w", err)
	}

	const candidateBatchSize = 128
	initialCapacity := min(max(limit, 0), candidateBatchSize)
	ret := make([]models.Transaction, 0, initialCapacity)
	candidateOffset := 0
	matchesSkipped := 0
	for {
		batchSize := candidateBatchSize
		candidates, err := d.transactionStore().GetTransactionsByAddress(
			paymentKey,
			credentialTag,
			stakingKey,
			batchSize,
			candidateOffset,
			order,
			from,
			to,
			txn.Metadata(),
		)
		if err != nil {
			return nil, fmt.Errorf(
				"get exact-address transaction candidates: %w",
				err,
			)
		}
		for i := range candidates {
			// Output CBOR is read from the blob store, which takes no
			// context, so a caller-supplied transaction would otherwise keep
			// the scan running after the caller's context ends.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			match, err := transactionContainsExactAddress(
				&candidates[i],
				exactAddress,
				txn,
			)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
			if matchesSkipped < offset {
				matchesSkipped++
				continue
			}
			ret = append(ret, candidates[i])
			if limit > 0 && len(ret) == limit {
				return ret, nil
			}
		}
		if len(candidates) < batchSize {
			return ret, nil
		}
		candidateOffset += len(candidates)
	}
}

func transactionContainsExactAddress(
	tx *models.Transaction,
	exactAddress []byte,
	txn *Txn,
) (bool, error) {
	// Reference inputs only read an output; db-sync's address history
	// leaves them out.
	utxos := make([]*models.Utxo, 0,
		len(tx.Inputs)+len(tx.Outputs)+len(tx.Collateral)+1,
	)
	for i := range tx.Inputs {
		utxos = append(utxos, &tx.Inputs[i])
	}
	for i := range tx.Outputs {
		utxos = append(utxos, &tx.Outputs[i])
	}
	for i := range tx.Collateral {
		utxos = append(utxos, &tx.Collateral[i])
	}
	if tx.CollateralReturn != nil {
		utxos = append(utxos, tx.CollateralReturn)
	}
	for _, utxo := range utxos {
		if err := loadCbor(utxo, txn); err != nil {
			return false, fmt.Errorf(
				"load transaction UTxO %x#%d for exact address match: %w",
				utxo.TxId,
				utxo.OutputIdx,
				err,
			)
		}
		output, err := utxo.Decode()
		if err != nil {
			return false, fmt.Errorf(
				"decode transaction UTxO %x#%d for exact address match: %w",
				utxo.TxId,
				utxo.OutputIdx,
				err,
			)
		}
		addressBytes, err := output.Address().Bytes()
		if err != nil {
			return false, fmt.Errorf("encode transaction UTxO address: %w", err)
		}
		if bytes.Equal(addressBytes, exactAddress) {
			return true, nil
		}
	}
	return false, nil
}

// CountTransactionsByAddress returns the total number of
// transactions involving a given address within the inclusive
// (slot, block index) range [from, to]. A nil bound is open.
func (d *Database) CountTransactionsByAddress(
	ctx context.Context,
	addr lcommon.Address,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn *Txn,
) (int, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	indexed, err := d.ExactAddressIndexComplete(txn)
	if err != nil {
		return 0, err
	}
	if indexed {
		paymentKey, credentialTag, stakingKey, err := addressTransactionKeys(addr)
		if err != nil {
			return 0, err
		}
		return d.transactionStore().CountTransactionsByExactAddress(
			[]byte(addr.String()),
			paymentKey,
			credentialTag,
			stakingKey,
			from,
			to,
			txn.Metadata(),
		)
	}
	// Without a complete utxo_address index, match each candidate's decoded
	// outputs instead. This reads every candidate's history.
	txs, err := d.getTransactionsByExactAddress(
		ctx,
		addr,
		0,
		0,
		"desc",
		from,
		to,
		txn,
	)
	if err != nil {
		return 0, err
	}
	return len(txs), nil
}

// HasTransactionsByAddress reports whether at least one transaction involves
// the given exact address.
func (d *Database) HasTransactionsByAddress(
	ctx context.Context,
	addr lcommon.Address,
	txn *Txn,
) (bool, error) {
	txs, err := d.getTransactionsByExactAddress(
		ctx,
		addr,
		1,
		0,
		"desc",
		nil,
		nil,
		txn,
	)
	if err != nil {
		return false, err
	}
	return len(txs) > 0, nil
}

// CountTransactionsByPaymentCred returns the total number of transactions
// involving a payment credential across every address that carries it,
// regardless of staking part. paymentScript selects a script credential
// rather than a key credential sharing the hash.
func (d *Database) CountTransactionsByPaymentCred(
	ctx context.Context,
	paymentKey []byte,
	paymentScript bool,
	txn *Txn,
) (int, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("CountTransactionsByPaymentCred"); err != nil {
		return 0, err
	}
	count, err := d.transactionStore().CountTransactionsByPaymentCred(
		paymentKey,
		paymentScript,
		txn.Metadata(),
	)
	if err != nil {
		return 0, fmt.Errorf(
			"count txs by payment cred %x: %w",
			paymentKey,
			err,
		)
	}
	return count, nil
}

// CountTransactionsByPaymentKey returns the number of transactions touching
// any address whose payment part is paymentKey, key or script, within the
// inclusive (slot, block index) range [from, to]. A nil bound is open.
func (d *Database) CountTransactionsByPaymentKey(
	ctx context.Context,
	paymentKey []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn *Txn,
) (int, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("CountTransactionsByPaymentKey"); err != nil {
		return 0, err
	}
	count, err := d.transactionStore().CountTransactionsByPaymentKey(
		paymentKey, from, to, txn.Metadata(),
	)
	if err != nil {
		return 0, fmt.Errorf("count txs by payment key %x: %w", paymentKey, err)
	}
	return count, nil
}

// GetTransactionsByPaymentKey returns one page of the transactions
// CountTransactionsByPaymentKey counts, each once, in chain order (slot, then
// block index) or its reverse.
func (d *Database) GetTransactionsByPaymentKey(
	ctx context.Context,
	paymentKey []byte,
	limit int,
	offset int,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn *Txn,
) ([]models.Transaction, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetTransactionsByPaymentKey"); err != nil {
		return nil, err
	}
	txs, err := d.transactionStore().GetTransactionsByPaymentKey(
		paymentKey, limit, offset, order, from, to, txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf("get txs by payment key %x: %w", paymentKey, err)
	}
	return txs, nil
}

// GetAddressesByCredential returns distinct address mappings for a stake credential.
func (d *Database) GetAddressesByCredential(
	ctx context.Context,
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	txn *Txn,
) ([]models.AddressTransaction, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetAddressesByCredential"); err != nil {
		return nil, err
	}
	addresses, err := d.transactionStore().GetAddressesByCredential(
		credentialTag,
		stakingKey,
		limit,
		offset,
		order,
		txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get addresses by credential tag=%d key=%x limit=%d offset=%d: %w",
			credentialTag,
			stakingKey,
			limit,
			offset,
			err,
		)
	}
	return addresses, nil
}

// CountAddressesByCredential returns the total number of distinct address mappings for a stake credential.
func (d *Database) CountAddressesByCredential(
	ctx context.Context,
	credentialTag uint8,
	stakingKey []byte,
	txn *Txn,
) (int, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("CountAddressesByCredential"); err != nil {
		return 0, err
	}
	count, err := d.transactionStore().CountAddressesByCredential(
		credentialTag,
		stakingKey,
		txn.Metadata(),
	)
	if err != nil {
		return 0, fmt.Errorf(
			"count addresses by credential tag=%d key=%x: %w",
			credentialTag,
			stakingKey,
			err,
		)
	}
	return count, nil
}

// GetTransactionsByMetadataLabel returns transactions that include metadata
// for a given label key.
func (d *Database) GetTransactionsByMetadataLabel(
	ctx context.Context,
	label uint64,
	limit int,
	offset int,
	descending bool,
	txn *Txn,
) ([]models.Transaction, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetTransactionsByMetadataLabel"); err != nil {
		return nil, err
	}
	txs, err := d.transactionStore().GetTransactionsByMetadataLabel(
		label,
		limit,
		offset,
		descending,
		txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get txs by metadata label %d limit=%d offset=%d descending=%t: %w",
			label,
			limit,
			offset,
			descending,
			err,
		)
	}
	return txs, nil
}

// ListMetadataLabelCounts returns the transaction metadata labels in use with
// their transaction counts, in numeric label order (highest first when
// descending).
func (d *Database) ListMetadataLabelCounts(
	ctx context.Context,
	limit int,
	offset int,
	descending bool,
	txn *Txn,
) ([]models.MetadataLabelCount, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("ListMetadataLabelCounts"); err != nil {
		return nil, err
	}
	labels, err := d.transactionStore().ListMetadataLabelCounts(
		limit,
		offset,
		descending,
		txn.Metadata(),
	)
	if err != nil {
		return nil, fmt.Errorf("list metadata label counts: %w", err)
	}
	return labels, nil
}

// CountMetadataLabels returns the number of distinct transaction metadata
// labels in use.
func (d *Database) CountMetadataLabels(
	ctx context.Context,
	txn *Txn,
) (int, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("CountMetadataLabels"); err != nil {
		return 0, err
	}
	count, err := d.transactionStore().CountMetadataLabels(txn.Metadata())
	if err != nil {
		return 0, fmt.Errorf("count metadata labels: %w", err)
	}
	return count, nil
}

// CountTransactionsByMetadataLabel returns the total number of transactions
// that include metadata for a given label key.
func (d *Database) CountTransactionsByMetadataLabel(
	ctx context.Context,
	label uint64,
	txn *Txn,
) (int, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("CountTransactionsByMetadataLabel"); err != nil {
		return 0, err
	}
	count, err := d.transactionStore().CountTransactionsByMetadataLabel(
		label,
		txn.Metadata(),
	)
	if err != nil {
		return 0, fmt.Errorf(
			"count txs by metadata label %d: %w",
			label,
			err,
		)
	}
	return count, nil
}

// DeleteTransactionMetadataLabelsAfterSlot removes transaction metadata
// label index records added after the given slot.
func (d *Database) DeleteTransactionMetadataLabelsAfterSlot(
	ctx context.Context,
	slot uint64,
	txn *Txn,
) error {
	if err := d.requireStore("DeleteTransactionMetadataLabelsAfterSlot"); err != nil {
		return err
	}
	return d.withMetadataWriteTxn(ctx, txn, func(txn *Txn) error {
		if err := d.transactionStore().DeleteTransactionMetadataLabelsAfterSlot(
			slot,
			txn.Metadata(),
		); err != nil {
			return fmt.Errorf(
				"delete transaction metadata labels after slot %d: %w",
				slot,
				err,
			)
		}
		return nil
	})
}

// deleteTxBlobs deletes blob data for the given transaction hashes. Metadata
// remains the source of truth. When the caller provides a blob transaction,
// deletions stay coupled to that outer commit. A temporary blob-only
// transaction is used only as a fallback when no blob handle is available.
//
// Failures do not stop the remaining deletes, but they are counted and
// reported as [ErrBlobDeleteIncomplete]: the caller goes on to remove the
// metadata that names these objects, after which nothing can reach them
// again. The count is deferred to the enclosing transaction's commit for the
// reason given on deleteUtxoBlobs.
func deleteTxBlobs(d *Database, txHashes [][]byte, txn *Txn) error {
	const batchSize = 500
	// Report an absent blob store up front, so an empty txHashes slice
	// reports it the same way a populated one does rather than silently
	// succeeding because the batch loop never ran.
	if d.Blob() == nil {
		return types.ErrBlobStoreUnavailable
	}
	if len(txHashes) == 0 {
		return nil
	}

	var deleteErrors int
	deleteBatch := func(
		store blob.BlobStore,
		blobTxn types.Txn,
		batch [][]byte,
	) int {
		var batchDeleteErrors int
		for _, txHash := range batch {
			if err := store.DeleteTx(blobTxn, txHash); err != nil {
				deleteErrors++
				batchDeleteErrors++
				d.logger.Warn(
					"failed to delete TX blob data",
					"txHash", hex.EncodeToString(txHash),
					"error", err,
				)
			}
		}
		return batchDeleteErrors
	}

	// The store used for each delete comes from whichever transaction owns
	// the handle that delete runs through, so a concurrent SetBlobStore
	// cannot leave a handle from one store being deleted through another.
	if txn != nil && txn.Blob() != nil {
		blob := txn.BlobStore()
		if blob == nil {
			return types.ErrBlobStoreUnavailable
		}
		// Stage only what this transaction can still hold. Past its budget
		// the store rejects every further staged write, including the
		// rollback's own writes after this set, so an unbounded stage costs
		// the caller its whole commit rather than just the tail of this set.
		// What is left unstaged is counted with the deletes that failed and reported
		// through ErrBlobDeleteIncomplete below: the metadata naming these
		// objects goes away either way, so both are orphans rather than
		// silently dropped work.
		staged := len(txHashes)
		staged = stagedBlobDeleteLimit(
			blob,
			txn.Blob(),
			len(types.TxBlobKey(txHashes[0])),
			staged,
		)
		deleteBatch(blob, txn.Blob(), txHashes[:staged])
		if skipped := len(txHashes) - staged; skipped > 0 {
			deleteErrors += skipped
			d.logger.Warn(
				"TX blob deletes left unstaged to keep the transaction committable",
				"skipped",
				skipped,
				"staged",
				staged,
				"total",
				len(txHashes),
			)
		}
	} else if store, h, release, ok := indexerEntryWriter(txn); ok {
		deleteBatch(store, h, txHashes)
		release()
	} else {
		for start := 0; start < len(txHashes); start += batchSize {
			end := min(start+batchSize, len(txHashes))
			batch := txHashes[start:end]
			batchTxn := NewBlobOnlyTxn(d, true)
			blob := batchTxn.BlobStore()
			if blob == nil {
				batchTxn.Release()
				return types.ErrBlobStoreUnavailable
			}
			batchBlobTxn := batchTxn.Blob()
			if batchBlobTxn == nil {
				batchTxn.Release()
				return types.ErrNilTxn
			}
			batchDeleteErrors := deleteBatch(blob, batchBlobTxn, batch)
			if err := batchTxn.Commit(); err != nil {
				deleteErrors += len(batch) - batchDeleteErrors
				_ = batchTxn.Rollback()
				d.logger.Warn(
					"TX blob delete batch commit failed",
					"batch_start", start,
					"batch_end", end,
					"batch_size", len(batch),
					"error", err,
				)
			}
		}
	}
	if deleteErrors > 0 {
		recordBlobOrphansOnCommit(txn, deleteErrors)
		d.logger.Warn(
			"TX blob deletion completed with errors",
			"failed",
			deleteErrors,
			"total",
			len(txHashes),
		)
		return fmt.Errorf(
			"%w: %d of %d transaction blobs",
			ErrBlobDeleteIncomplete,
			deleteErrors,
			len(txHashes),
		)
	}

	return nil
}

// DeleteTransactionOffsets removes the offset entries of the transactions
// with hashes, committing a blob transaction per batch. A delete that fails
// leaves an unreachable object and is reported through
// ErrBlobDeleteIncomplete once every batch has run.
func (d *Database) DeleteTransactionOffsets(hashes [][]byte) error {
	return deleteTxBlobs(d, hashes, nil)
}

// TransactionsDeleteRolledback deletes transaction offset blobs and metadata
// for transactions added after the given slot. This is used during rollback
// to clean up both blob storage and metadata for rolled-back transactions.
func (d *Database) TransactionsDeleteRolledback(
	ctx context.Context,
	slot uint64,
	txn *Txn,
) error {
	owned := false
	if txn == nil {
		txn = d.Transaction(ctx, true)
		owned = true
		defer func() {
			if owned {
				txn.Rollback() //nolint:errcheck
			}
		}()
	}
	// Get transaction hashes that will be deleted
	if err := d.requireStore("TransactionsDeleteRolledback"); err != nil {
		return err
	}
	txHashes, err := d.transactionStore().GetTransactionHashesAfterSlot(
		slot,
		txn.Metadata(),
	)
	if err != nil {
		return fmt.Errorf(
			"failed to get transaction hashes after slot %d: %w",
			slot,
			err,
		)
	}

	if d.txIndex != nil {
		// The metadata store keeps no rows for the transactions the ledger
		// applied, so the LedgerDB names the ones this rollback drops.
		indexed, err := d.txIndex.TxHashesAfterSlot(txn.Metadata(), slot)
		if err != nil {
			return fmt.Errorf(
				"list indexed transactions after slot %d: %w", slot, err,
			)
		}
		txHashes = append(txHashes, indexed...)
	}

	// Delete blob data first (best effort)
	// A blob delete failure must not stop the metadata cleanup below: a
	// rolled-back transaction cannot stay addressable. The objects it strands
	// are counted and logged rather than dropped.
	if blobErr := deleteTxBlobs(d, txHashes, txn); blobErr != nil {
		d.logger.Error(
			"rolled-back transaction blob delete left unreachable objects",
			"error", blobErr,
			"slot", slot,
			"transactions", len(txHashes),
		)
	}

	// Then delete metadata (source of truth)
	if err := d.transactionStore().DeleteAddressTransactionsAfterSlot(
		slot,
		txn.Metadata(),
	); err != nil {
		return fmt.Errorf(
			"failed to delete address transaction mappings after slot %d: %w",
			slot,
			err,
		)
	}
	if err := d.transactionStore().DeleteTransactionMetadataLabelsAfterSlot(
		slot,
		txn.Metadata(),
	); err != nil {
		return fmt.Errorf(
			"failed to delete transaction metadata labels after slot %d: %w",
			slot,
			err,
		)
	}

	if err := d.restoreUtxoAddressesAfterSlot(ctx, slot, txn); err != nil {
		return fmt.Errorf(
			"restore UTxO addresses before deleting transactions after slot %d: %w",
			slot,
			err,
		)
	}

	err = d.transactionStore().DeleteTransactionsAfterSlot(slot, txn.Metadata())
	if err != nil {
		return fmt.Errorf(
			"failed to delete transactions after slot %d: %w",
			slot,
			err,
		)
	}

	if owned {
		if err := txn.Commit(); err != nil {
			return fmt.Errorf("commit transaction: %w", err)
		}
		owned = false
	}

	return nil
}
