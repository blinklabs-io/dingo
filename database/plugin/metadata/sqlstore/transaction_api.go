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
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

func (s *Store) applyTransactionMetadataLabels(
	rows *rowBatch,
	transactionID int64,
	slot uint64,
	labels []labelcodec.Entry,
) {
	if s.storageMode != types.StorageModeAPI {
		return
	}
	// A multi-row upsert may not name one (transaction_id, label) key twice,
	// so a repeated label keeps only its last value, as one upsert per label
	// did.
	last := make(map[uint64]int, len(labels))
	for i, label := range labels {
		last[label.Label] = i
	}
	for i, label := range labels {
		if last[label.Label] != i {
			continue
		}
		var jsonValue any
		if label.JSONError == nil {
			jsonValue = label.JsonValue
		}
		rows.add(
			metadataLabelShape,
			transactionID,
			decimalUint64(types.Uint64(label.Label)),
			slot,
			label.CborValue,
			jsonValue,
		)
	}
}

func (s *Store) applyTransactionAssetMintBurn(
	transaction lcommon.Transaction,
	hash []byte,
	slot uint64,
	index uint32,
	rows *rowBatch,
) {
	if s.storageMode != types.StorageModeAPI || !transaction.IsValid() {
		return
	}
	for _, asset := range models.ConvertMintToAssetMintBurnModels(
		transaction.AssetMint(),
		hash,
		slot,
		index,
	) {
		rows.add(
			assetMintBurnShape,
			asset.TxHash,
			asset.PolicyId,
			asset.Name,
			asset.Fingerprint,
			asset.Slot,
			asset.Quantity,
			asset.TxIndex,
		)
	}
}

func (s *Store) applyTransactionAPIDetails(
	ctx context.Context,
	db queryer,
	transactionID int64,
	transaction lcommon.Transaction,
	slot uint64,
	index uint32,
	produced []models.Utxo,
	rows *rowBatch,
	transactionIsNew bool,
	locate locateFunc,
	queue *replayQueue,
	// contentQueued reports that the rows queueTransactionContent queues
	// were queued from rows prepared ahead.
	contentQueued bool,
) error {
	if s.storageMode != types.StorageModeAPI {
		return nil
	}
	if queue != nil {
		queue.stageEdges(
			transactionID, transaction.Collateral(),
			transaction.ReferenceInputs(),
		)
	} else {
		if err := s.markTransactionUtxoReferences(
			ctx,
			db,
			transaction.Collateral(),
			utxoCollateralEdgeTable,
			transactionID,
		); err != nil {
			return fmt.Errorf("mark collateral inputs: %w", err)
		}
		if err := s.markTransactionUtxoReferences(
			ctx,
			db,
			transaction.ReferenceInputs(),
			utxoReferenceEdgeTable,
			transactionID,
		); err != nil {
			return fmt.Errorf("mark reference inputs: %w", err)
		}
	}
	var err error
	if queue != nil {
		err = s.stageTransactionAddresses(
			ctx, db, queue, transactionID, transaction, slot, index,
			produced, transactionIsNew,
		)
	} else {
		err = s.indexTransactionAddresses(
			ctx,
			db,
			rows,
			transactionID,
			transaction,
			slot,
			index,
			produced,
			s.dialect.ParameterLimit(),
			transactionIsNew,
		)
	}
	if err != nil {
		return err
	}
	if !transactionIsNew {
		if err := s.deleteTransactionWitnesses(
			ctx, db, transactionID,
		); err != nil {
			return err
		}
	}
	if !contentQueued {
		if err := queueTransactionWitnessRows(
			rows, transactionID, transaction, slot, locate,
		); err != nil {
			return err
		}
	}
	if err := s.storeRedeemerScripts(
		ctx,
		db,
		rows,
		transactionID,
		transaction,
		slot,
		index,
		transactionIsNew,
	); err != nil {
		return err
	}
	if contentQueued {
		return nil
	}
	if err := storeTransactionIndexedScripts(
		rows,
		transaction,
		slot,
		locate,
	); err != nil {
		return err
	}
	return storeTransactionDatumIndex(rows, transaction, slot, locate)
}

// Edge tables hold one row per (output, transaction) pair for the outputs a
// transaction names as collateral or reference inputs. One output can be named
// by many transactions, so the relation lives here and not on the utxo row.
const (
	utxoCollateralEdgeTable = "utxo_collateral_edge"
	utxoReferenceEdgeTable  = "utxo_reference_edge"
)

// utxoReferenceInsertBatchQuery is the edge insert for a batch of inputCount
// references. The first argument is the naming transaction's row id, then
// the references, then the transaction id again for the existence check.
func utxoReferenceInsertBatchQuery(
	edgeTable string,
	inputCount int,
) string {
	predicates := make([]string, inputCount)
	for i := range predicates {
		predicates[i] = "(" + refEqAlias + ")"
	}
	return `-- name: InsertUtxoReferenceBatch :execrows
INSERT INTO ` + edgeTable + ` (utxo_id, tx_id)
SELECT u.id, ? FROM utxo AS u
WHERE (` + strings.Join(predicates, " OR ") + `)
  AND NOT EXISTS (
      SELECT 1 FROM ` + edgeTable + ` AS r
      WHERE r.utxo_id = u.id AND r.tx_id = ?
  )`
}

func (u *utxoSQL) appendReferenceArgs(
	args []any,
	inputs []lcommon.TransactionInput,
	querySize int,
) []any {
	for _, input := range inputs {
		args = u.bindRef(args, input.Id().Bytes(), input.Index())
	}
	for padding := len(inputs); padding < querySize; padding++ {
		args = u.bindRef(args, nil, uint32(0))
	}
	return args
}

func (s *Store) markTransactionUtxoReferences(
	ctx context.Context,
	db queryer,
	inputs []lcommon.TransactionInput,
	edgeTable string,
	transactionID int64,
) error {
	if edgeTable != utxoCollateralEdgeTable &&
		edgeTable != utxoReferenceEdgeTable {
		return fmt.Errorf("unsupported UTxO edge table %q", edgeTable)
	}
	u := s.utxoSQL()
	batchSize := min(
		max(1, (s.dialect.ParameterLimit()-2)/u.refParams()),
		maxCachedAddressInputQuerySize,
	)
	for start := 0; start < len(inputs); start += batchSize {
		end := min(start+batchSize, len(inputs))
		batch := inputs[start:end]
		querySize := 1
		for querySize < len(batch) {
			querySize *= 2
		}
		args := make([]any, 0, querySize*u.refParams()+2)
		args = append(args, transactionID)
		args = u.appendReferenceArgs(args, batch, querySize)
		args = append(args, transactionID)
		if _, err := s.execCached(
			ctx, db, u.edgeInsertQuery(edgeTable, querySize), args...,
		); err != nil {
			return err
		}
	}
	return nil
}

type addressIndexKey struct {
	payment       string
	paymentScript bool
	tag           uint8
	staking       string
}

const (
	deleteAddressTransactionSQL    = "-- name: DeleteAddressTransactionByTransaction :exec\nDELETE FROM address_transaction WHERE transaction_id = ?"
	maxCachedAddressInputQuerySize = 32
)

var cachedAddressInputQuerySizes = [...]int{1, 2, 4, 8, 16, 32}

// addressTransactionInputQuery is the input-address lookup for size
// references. Separate lookups keep the planner on the unique index for every
// input.
func addressTransactionInputQuery(size int) string {
	var query strings.Builder
	query.WriteString("-- name: GetAddressTransactionInputs :many")
	for i := range size {
		if i > 0 {
			query.WriteString(" UNION ALL ")
		}
		query.WriteString(`
SELECT payment_key, payment_script, credential_tag, staking_key
FROM utxo WHERE ` + refEq)
	}
	return query.String()
}

func (s *Store) indexTransactionAddresses(
	ctx context.Context,
	db queryer,
	rows *rowBatch,
	transactionID int64,
	transaction lcommon.Transaction,
	slot uint64,
	index uint32,
	produced []models.Utxo,
	parameterLimit int,
	transactionIsNew bool,
) error {
	if !transactionIsNew {
		if _, err := s.execCached(ctx, db, deleteAddressTransactionSQL,
			transactionID,
		); err != nil {
			return fmt.Errorf("delete existing address transactions: %w", err)
		}
	}
	addresses := producedAddresses(produced)
	add := addresses.add
	inputRefs := addressInputRefs(transaction)
	if overlay := retainedOverlayFromQueryer(db); overlay != nil {
		unresolved := make([]models.UtxoId, 0, len(inputRefs))
		for _, ref := range inputRefs {
			if model, ok := overlay.retainedUtxo(newOverlayKey(ref.Hash, ref.Idx)); ok {
				add(
					model.PaymentKey,
					model.PaymentScript,
					model.CredentialTag,
					model.StakingKey,
				)
			} else {
				unresolved = append(unresolved, ref)
			}
		}
		inputRefs = unresolved
	}
	inputBatchSize := 1
	maxInputBatchSize := min(
		maxCachedAddressInputQuerySize,
		parameterLimit/s.utxoSQL().refParams(),
	)
	for inputBatchSize*2 <= maxInputBatchSize {
		inputBatchSize *= 2
	}
	for start := 0; start < len(inputRefs); start += inputBatchSize {
		end := min(start+inputBatchSize, len(inputRefs))
		batch := inputRefs[start:end]
		querySize := 1
		for querySize < len(batch) {
			querySize *= 2
		}
		u := s.utxoSQL()
		args := make([]any, 0, querySize*u.refParams())
		for _, ref := range batch {
			args = u.bindRef(args, ref.Hash, ref.Idx)
		}
		for padding := len(batch); padding < querySize; padding++ {
			args = u.bindRef(args, nil, nil)
		}
		inputRows, err := s.queryRowsCached(
			ctx, db, u.addressInputsQuery(querySize), args...,
		)
		if err != nil {
			return fmt.Errorf(
				"lookup input addresses for transaction %d: %w",
				transactionID,
				err,
			)
		}
		if err := func() (runErr error) {
			defer func() {
				runErr = errors.Join(runErr, inputRows.Close())
			}()
			for inputRows.Next() {
				var (
					payment       []byte
					paymentScript sql.NullBool
					staking       []byte
					tag           uint8
				)
				if err := inputRows.Scan(&payment, &paymentScript, &tag, &staking); err != nil {
					return fmt.Errorf("scan input address for transaction %d: %w", transactionID, err)
				}
				// A NULL payment_script reads as a key credential, as every
				// other utxo read does.
				add(payment, paymentScript.Bool, tag, staking)
			}
			if err := inputRows.Err(); err != nil {
				return fmt.Errorf("iterate input addresses for transaction %d: %w", transactionID, err)
			}
			return nil
		}(); err != nil {
			return err
		}
	}
	addresses.queue(rows, transactionID, slot, index)
	return nil
}

// addressSet is the distinct addresses a transaction touches.
type addressSet map[addressIndexKey]struct{}

func (a addressSet) add(
	payment []byte,
	paymentScript bool,
	tag uint8,
	staking []byte,
) {
	if len(payment) == 0 && len(staking) == 0 {
		return
	}
	a[addressIndexKey{
		payment:       string(payment),
		paymentScript: paymentScript,
		tag:           tag,
		staking:       string(staking),
	}] = struct{}{}
}

// queue queues one address_transaction row per address.
func (a addressSet) queue(
	rows *rowBatch,
	transactionID int64,
	slot uint64,
	index uint32,
) {
	for address := range a {
		rows.add(
			addressTransactionShape,
			[]byte(address.payment),
			address.paymentScript,
			[]byte(address.staking),
			address.tag,
			transactionID,
			slot,
			index,
		)
	}
}

// producedAddresses is the address set of a transaction's outputs.
func producedAddresses(produced []models.Utxo) addressSet {
	addresses := make(addressSet)
	for _, output := range produced {
		addresses.add(
			output.PaymentKey,
			output.PaymentScript,
			output.CredentialTag,
			output.StakingKey,
		)
	}
	return addresses
}

// addressInputRefs is every distinct output a transaction names as an
// input, collateral or reference input.
func addressInputRefs(transaction lcommon.Transaction) []models.UtxoId {
	inputs := transaction.Inputs()
	collateral := transaction.Collateral()
	references := transaction.ReferenceInputs()
	refs := make(
		[]models.UtxoId, 0, len(inputs)+len(collateral)+len(references),
	)
	for _, set := range [][]lcommon.TransactionInput{
		inputs, collateral, references,
	} {
		for _, input := range set {
			refs = append(refs, models.UtxoId{
				Hash: input.Id().Bytes(),
				Idx:  input.Index(),
			})
		}
	}
	return dedupeUtxoIDs(refs)
}

// stageTransactionAddresses is indexTransactionAddresses for a transaction
// of a replay batch: inputs the batch created are resolved from queue, and
// the rest when the queue is written, which also queues the rows.
func (s *Store) stageTransactionAddresses(
	ctx context.Context,
	db queryer,
	queue *replayQueue,
	transactionID int64,
	transaction lcommon.Transaction,
	slot uint64,
	index uint32,
	produced []models.Utxo,
	transactionIsNew bool,
) error {
	if !transactionIsNew {
		if _, err := s.execCached(ctx, db, deleteAddressTransactionSQL,
			transactionID,
		); err != nil {
			return fmt.Errorf("delete existing address transactions: %w", err)
		}
	}
	staged := &pendingAddresses{
		transactionID: transactionID,
		slot:          slot,
		index:         index,
		known:         producedAddresses(produced),
	}
	for _, ref := range addressInputRefs(transaction) {
		if out, ok := queue.outputs[newOverlayKey(ref.Hash, ref.Idx)]; ok {
			staged.known.add(
				out.paymentKey, out.paymentScript, out.tag, out.stakingKey,
			)
			continue
		}
		staged.unresolved = append(staged.unresolved, ref)
	}
	queue.stagedAddresses = staged
	return nil
}

// transactionWitnessTables are the per-transaction detail tables
// deleteTransactionWitnesses clears when a transaction is applied again. Fresh transaction
// IDs have no rows to clear.
var transactionWitnessTables = []string{
	"key_witness",
	"witness_scripts",
	"redeemer",
	"plutus_data",
}

// TransactionWitnessTables lists the tables TransactionWitnessCleanupSQL is
// issued against, in the order deleteTransactionWitnesses clears them.
func TransactionWitnessTables() []string {
	return slices.Clone(transactionWitnessTables)
}

// TransactionWitnessCleanupSQL is the idempotency delete
// deleteTransactionWitnesses runs against one witness table when an API-mode
// transaction is replayed.
//
// Exported so a test can pin its query plan against the statement the store
// actually runs. Replay deletes can still scan while their index is deferred;
// normal import assigns a new transaction ID and skips these deletes.
func TransactionWitnessCleanupSQL(table string) string {
	return "-- name: DeleteTransactionWitnessByTransaction :exec\n" +
		"DELETE FROM " + table + " WHERE transaction_id = ?"
}

// deleteTransactionWitnesses deletes the witness rows of an earlier
// application of the transaction transactionID names.
func (s *Store) deleteTransactionWitnesses(
	ctx context.Context,
	db queryer,
	transactionID int64,
) error {
	for _, table := range transactionWitnessTables {
		if _, err := s.execCached(
			ctx, db, TransactionWitnessCleanupSQL(table), transactionID,
		); err != nil {
			return fmt.Errorf("delete existing %s rows: %w", table, err)
		}
	}
	return nil
}

// queueTransactionWitnessRows queues transaction's witness rows and the
// content rows of its witness scripts.
func queueTransactionWitnessRows(
	rows *rowBatch,
	transactionID int64,
	transaction lcommon.Transaction,
	slot uint64,
	locate locateFunc,
) error {
	witnesses := transaction.Witnesses()
	// Key/bootstrap witnesses and redeemers keep their existing top-level
	// transaction semantics. Nested witness sets extend only the script and
	// datum indexes consumed by chain-index APIs.
	if witnesses != nil {
		for _, witness := range witnesses.Vkey() {
			rows.add(vkeyWitnessShape,
				witness.Vkey,
				witness.Signature,
				transactionID,
				models.KeyWitnessTypeVkey,
			)
		}
		for _, witness := range witnesses.Bootstrap() {
			rows.add(bootstrapWitnessShape,
				witness.Signature,
				witness.PublicKey,
				witness.ChainCode,
				witness.Attributes,
				transactionID,
				models.KeyWitnessTypeBootstrap,
			)
		}
	}

	seenScripts := make(map[witnessScriptKey]struct{})
	seenData := make(map[string]struct{})
	for _, witnessSet := range allTransactionWitnessSets(transaction) {
		if err := storeWitnessScripts(
			rows,
			transactionID,
			uint8(lcommon.ScriptRefTypeNativeScript),
			witnessSet.NativeScripts(),
			slot,
			seenScripts,
			locate,
		); err != nil {
			return err
		}
		if err := storeWitnessScripts(
			rows,
			transactionID,
			uint8(lcommon.ScriptRefTypePlutusV4),
			lcommon.PlutusV4ScriptsFromWitnessSet(witnessSet),
			slot,
			seenScripts,
			locate,
		); err != nil {
			return err
		}
		if err := storeWitnessScripts(
			rows,
			transactionID,
			uint8(lcommon.ScriptRefTypePlutusV1),
			witnessSet.PlutusV1Scripts(),
			slot,
			seenScripts,
			locate,
		); err != nil {
			return err
		}
		if err := storeWitnessScripts(
			rows,
			transactionID,
			uint8(lcommon.ScriptRefTypePlutusV2),
			witnessSet.PlutusV2Scripts(),
			slot,
			seenScripts,
			locate,
		); err != nil {
			return err
		}
		if err := storeWitnessScripts(
			rows,
			transactionID,
			uint8(lcommon.ScriptRefTypePlutusV3),
			witnessSet.PlutusV3Scripts(),
			slot,
			seenScripts,
			locate,
		); err != nil {
			return err
		}
		for _, datum := range witnessSet.PlutusData() {
			raw := datum.Cbor()
			key := string(raw)
			if _, ok := seenData[key]; ok {
				continue
			}
			seenData[key] = struct{}{}
			rows.add(plutusDataShape,
				raw,
				transactionID,
			)
		}
	}
	if witnesses != nil && witnesses.Redeemers() != nil {
		for key, value := range witnesses.Redeemers().Iter() {
			rows.add(redeemerShape,
				value.Data.Cbor(),
				transactionID,
				uint64(max(0, value.ExUnits.Memory)),
				uint64(max(0, value.ExUnits.Steps)),
				key.Index,
				uint8(key.Tag),
			)
		}
	}
	return nil
}

func allTransactionWitnessSets(
	transaction lcommon.Transaction,
) []lcommon.TransactionWitnessSet {
	if transaction == nil {
		return nil
	}
	subTransactionWitnesses := lcommon.SubTransactionWitnessSetsFromTransaction(
		transaction,
	)
	ret := make(
		[]lcommon.TransactionWitnessSet,
		0,
		1+len(subTransactionWitnesses),
	)
	if witnesses := transaction.Witnesses(); witnesses != nil {
		ret = append(ret, witnesses)
	}
	for _, witnesses := range subTransactionWitnesses {
		if witnesses != nil {
			ret = append(ret, witnesses)
		}
	}
	return ret
}

type witnessScriptKey struct {
	hash       lcommon.ScriptHash
	scriptType uint8
}

func storeWitnessScripts[T lcommon.Script](
	rows *rowBatch,
	transactionID int64,
	scriptType uint8,
	scripts []T,
	slot uint64,
	seen map[witnessScriptKey]struct{},
	locate locateFunc,
) error {
	for _, script := range scripts {
		hash := script.Hash()
		key := witnessScriptKey{hash: hash, scriptType: scriptType}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		rows.add(witnessScriptShape,
			hash.Bytes(),
			transactionID,
			scriptType,
		)
		if err := storeScriptContent(rows, script, scriptType, slot, locate); err != nil {
			return err
		}
	}
	return nil
}

// storeScriptContent queues script's content row, written first-wins by
// hash, as datums are.
func storeScriptContent[T lcommon.Script](
	rows *rowBatch,
	script T,
	scriptType uint8,
	slot uint64,
	locate locateFunc,
	container ...[]byte,
) error {
	content, err := locate(script.RawScriptBytes(), container...)
	if err != nil {
		return fmt.Errorf("locate script %s: %w", script.Hash(), err)
	}
	rows.add(scriptShape, script.Hash().Bytes(), content, slot, scriptType)
	return nil
}

func storeTransactionIndexedScripts(
	rows *rowBatch,
	transaction lcommon.Transaction,
	slot uint64,
	locate locateFunc,
) error {
	outputs := make([]lcommon.TransactionOutput, 0)
	for _, produced := range transaction.Produced() {
		if produced.Output != nil {
			outputs = append(outputs, produced.Output)
		}
	}
	outputs = append(
		outputs,
		lcommon.SubTransactionOutputsFromTransaction(transaction)...,
	)
	for _, output := range outputs {
		if output == nil {
			continue
		}
		script := output.ScriptRef()
		if script == nil {
			continue
		}
		scriptType, err := ledgerScriptType(script)
		if err != nil {
			return err
		}
		if err := storeScriptContent(
			rows, script, scriptType, slot, locate, output.Cbor(),
		); err != nil {
			return fmt.Errorf("store reference script: %w", err)
		}
	}
	auxiliary := transaction.AuxiliaryData()
	if auxiliary == nil {
		return nil
	}
	type scriptsWithType struct {
		scriptType uint8
		scripts    []lcommon.Script
	}
	groups := make([]scriptsWithType, 0, 5)
	native, err := auxiliary.NativeScripts()
	if err != nil {
		return fmt.Errorf("decode auxiliary native scripts: %w", err)
	}
	groups = append(groups, scriptsWithType{
		scriptType: uint8(lcommon.ScriptRefTypeNativeScript),
		scripts:    scriptsAsInterfaces(native),
	})
	plutusV1, err := auxiliary.PlutusV1Scripts()
	if err != nil {
		return fmt.Errorf("decode auxiliary Plutus V1 scripts: %w", err)
	}
	groups = append(groups, scriptsWithType{
		scriptType: uint8(lcommon.ScriptRefTypePlutusV1),
		scripts:    scriptsAsInterfaces(plutusV1),
	})
	plutusV2, err := auxiliary.PlutusV2Scripts()
	if err != nil {
		return fmt.Errorf("decode auxiliary Plutus V2 scripts: %w", err)
	}
	groups = append(groups, scriptsWithType{
		scriptType: uint8(lcommon.ScriptRefTypePlutusV2),
		scripts:    scriptsAsInterfaces(plutusV2),
	})
	plutusV3, err := auxiliary.PlutusV3Scripts()
	if err != nil {
		return fmt.Errorf("decode auxiliary Plutus V3 scripts: %w", err)
	}
	groups = append(groups, scriptsWithType{
		scriptType: uint8(lcommon.ScriptRefTypePlutusV3),
		scripts:    scriptsAsInterfaces(plutusV3),
	})
	plutusV4, err := auxiliary.PlutusV4Scripts()
	if err != nil {
		return fmt.Errorf("decode auxiliary Plutus V4 scripts: %w", err)
	}
	groups = append(groups, scriptsWithType{
		scriptType: uint8(lcommon.ScriptRefTypePlutusV4),
		scripts:    scriptsAsInterfaces(plutusV4),
	})
	for _, group := range groups {
		for _, script := range group.scripts {
			if err := storeScriptContent(
				rows,
				script,
				group.scriptType,
				slot,
				locate,
			); err != nil {
				return fmt.Errorf("store auxiliary script: %w", err)
			}
		}
	}
	return nil
}

func scriptsAsInterfaces[T lcommon.Script](scripts []T) []lcommon.Script {
	ret := make([]lcommon.Script, len(scripts))
	for i := range scripts {
		ret[i] = scripts[i]
	}
	return ret
}

func ledgerScriptType(script lcommon.Script) (uint8, error) {
	switch script.(type) {
	case lcommon.NativeScript:
		return uint8(lcommon.ScriptRefTypeNativeScript), nil
	case lcommon.PlutusV1Script:
		return uint8(lcommon.ScriptRefTypePlutusV1), nil
	case lcommon.PlutusV2Script:
		return uint8(lcommon.ScriptRefTypePlutusV2), nil
	case lcommon.PlutusV3Script:
		return uint8(lcommon.ScriptRefTypePlutusV3), nil
	case lcommon.PlutusV4Script:
		return uint8(lcommon.ScriptRefTypePlutusV4), nil
	default:
		return 0, fmt.Errorf("unsupported script type %T", script)
	}
}

func storeTransactionDatumIndex(
	rows *rowBatch,
	transaction lcommon.Transaction,
	slot uint64,
	locate locateFunc,
) error {
	seen := make(map[lcommon.Blake2b256]struct{})
	for _, output := range transaction.Produced() {
		if output.Output == nil {
			continue
		}
		if err := storeDatumIndexRow(
			rows,
			output.Output.Datum(),
			slot,
			seen,
			locate,
			output.Output.Cbor(),
		); err != nil {
			return err
		}
	}
	for _, output := range lcommon.SubTransactionOutputsFromTransaction(transaction) {
		if output == nil {
			continue
		}
		if err := storeDatumIndexRow(rows, output.Datum(), slot, seen, locate, output.Cbor()); err != nil {
			return err
		}
	}
	for _, witnesses := range allTransactionWitnessSets(transaction) {
		for _, datum := range witnesses.PlutusData() {
			copy := datum
			if err := storeDatumIndexRow(rows, &copy, slot, seen, locate, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

// IndexTransactionDatums implements metadata.DatumIndexer. It uses the same
// extraction path as full API transaction ingestion while flushing only datum
// rows.
func (s *Store) IndexTransactionDatums(
	transaction lcommon.Transaction,
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	rows := &rowBatch{}
	if err := storeTransactionDatumIndex(
		rows,
		transaction,
		slot,
		payloadLocate(payloadLocatorFor(txn, nil)),
	); err != nil {
		return err
	}
	if s.indexerProfile != "" {
		// This batch contains only datum rows, all from the same block.
		for _, entry := range rows.entries {
			for _, row := range entry.rows {
				rows.add(datumOccurrenceShape, row...)
			}
		}
	}
	return rows.flush(ctx, db, s, s.dialect.ParameterLimit())
}

// DeleteDatumsAtOrAfterSlot implements metadata.DatumIndexer. The inclusive
// boundary removes rows from an abandoned block when its replacement uses the
// same slot.
func (s *Store) DeleteDatumsAtOrAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if s.indexerProfile != "" {
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(
			"DELETE FROM datum_occurrence WHERE added_slot >= ?",
		), sqlSlot); err != nil {
			return fmt.Errorf("delete datum occurrences at or after slot %d: %w", slot, err)
		}
	}
	query := s.dialect.Rebind(`-- name: DeleteDatumsAtOrAfterSlot :exec
DELETE FROM datum WHERE added_slot >= ?`)
	if _, err := db.ExecContext(
		ctx,
		query,
		sqlSlot,
	); err != nil {
		return fmt.Errorf("delete datums at or after slot %d: %w", slot, err)
	}
	return nil
}

// DeleteDatumsBeforeSlot implements metadata.DatumIndexer. History expiry uses
// it to drop the rows of blocks whose bytes are about to be removed.
func (s *Store) DeleteDatumsBeforeSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if s.indexerProfile != "" {
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(
			"DELETE FROM datum_occurrence WHERE added_slot < ?",
		), sqlSlot); err != nil {
			return fmt.Errorf("delete datum occurrences before slot %d: %w", slot, err)
		}
		// Only look up replacement carriers for rows losing their current
		// carrier. The occurrence hash/slot index supplies the next one.
		const nextCarrier = `
FROM datum_occurrence AS occurrence
WHERE occurrence.hash = datum.hash
ORDER BY occurrence.added_slot
LIMIT 1`
		query := `-- name: RelocateDatumCarriers :exec
UPDATE datum
SET raw_datum = (SELECT occurrence.raw_datum` + nextCarrier + `),
    added_slot = (SELECT occurrence.added_slot` + nextCarrier + `)
WHERE added_slot < ?
  AND EXISTS (SELECT 1 FROM datum_occurrence AS occurrence
              WHERE occurrence.hash = datum.hash)`
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(query), sqlSlot); err != nil {
			return fmt.Errorf("relocate datum carriers before slot %d: %w", slot, err)
		}
	}
	query := s.dialect.Rebind(`-- name: DeleteDatumsBeforeSlot :exec
DELETE FROM datum WHERE added_slot < ?`)
	if _, err := db.ExecContext(ctx, query, sqlSlot); err != nil {
		return fmt.Errorf("delete datums before slot %d: %w", slot, err)
	}
	return nil
}

func storeDatumIndexRow(
	rows *rowBatch,
	datum *lcommon.Datum,
	slot uint64,
	seen map[lcommon.Blake2b256]struct{},
	locate locateFunc,
	container []byte,
) error {
	if datum == nil {
		return nil
	}
	raw := datum.Cbor()
	if len(raw) == 0 {
		var err error
		raw, err = datum.MarshalCBOR()
		if err != nil {
			return fmt.Errorf("marshal datum: %w", err)
		}
	}
	if len(raw) == 0 {
		return nil
	}
	hash := lcommon.Blake2b256Hash(raw)
	if _, ok := seen[hash]; ok {
		return nil
	}
	seen[hash] = struct{}{}
	offset, err := locate(raw, container)
	if err != nil {
		return fmt.Errorf("locate datum %s: %w", hash, err)
	}
	rows.add(datumShape, hash.Bytes(), offset, slot)
	return nil
}
